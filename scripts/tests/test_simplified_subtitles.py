"""Offline coverage of the Simplified Chinese release requirement in V5."""
from __future__ import annotations

import argparse
from hashlib import sha1
from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

import run_pipeline
from pipeline.adapters import FakeMoviePilot, FakeSourceProvider
from pipeline.anime_guard import DiscoveryGuard
from pipeline.candidates import CandidateSelector, SubmissionBudget, simplified_subtitle_exclusion
from pipeline.discovery import DiscoveryService
from pipeline.models import EpisodeKey
from pipeline.services import DownloadService, ReviewService
from pipeline.state import StateStore
from pipeline.torrent_container import has_only_mkv_videos


SUBSCRIPTION = {
    "id": "sub", "name": "Show", "tmdbid": 111, "season": 1,
    "genre_ids": [16], "tmdb_season_air_date": "2026-10-01",
}
WINDOW = {"season_quarter": "2026-10"}
EPISODE = EpisodeKey("tmdb", "111", 1, 1)


def release(suffix, digest, **traits):
    return {"title": f"Show S01E01 {suffix}", "infohash": digest * 40, **traits}


class SimplifiedSubtitleTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(TemporaryDirectory())
        self.path = str(Path(temp) / "state.db")
        self.store = StateStore(self.path)
        self.addCleanup(self.store.close)
        self.moviepilot = FakeMoviePilot(subscriptions=[SUBSCRIPTION])
        self.cloud = Mock()
        self.cloud.find_task.return_value = None
        self.cloud.submit.return_value = "download"
        self.budget = SubmissionBudget(1, 1)
        self.download = DownloadService(
            self.store, self.cloud, budget=self.budget, simplified_only=True,
        )

    def test_release_labels_and_ambiguous_markers(self):
        for label in (
            "简体字幕", "简日内嵌", "[ＣＨＳ]", "[GB]", "GB_MP4", "zh-Hans", "簡體",
            "简繁内封", "繁簡字幕", "[CHS][CHT]", "GB&BIG5", "zh-Hans/zh-TW",
        ):
            with self.subTest(label=label):
                self.assertEqual(simplified_subtitle_exclusion(release(label, "a")), "")
        for label in ("繁體", "[CHT]", "BIG5", "繁日", "zh-TW"):
            with self.subTest(label=label):
                self.assertEqual(simplified_subtitle_exclusion(release(label, "a")),
                                 "traditional_subtitles_only")
        for label in ("", "中文", "1.2 GB", "Japanese", "xCHSx", "无简体字幕", "不含简体", "[RAW]"):
            with self.subTest(label=label):
                self.assertEqual(simplified_subtitle_exclusion(release(label, "a")),
                                 "simplified_subtitles_unconfirmed")

    def test_cli_dry_run_reports_exclusions_and_writes_no_candidates(self):
        episode_id = self.store.get_or_create_episode({"key": EPISODE})
        self.store.add_candidate(episode_id, release("[CHT]", "d"))
        provider = FakeSourceProvider([
            release("[CHS] [MKV]", "a"),
            release("[CHS]", "b", subtitle_language="zh-Hant", container="mkv"),
            release("1080p", "c", language="Chinese"), release("[CHT]", "e"),
            release("[CHS] [MP4]", "f"), release("[CHS]", "1"),
        ])
        moviepilot = FakeMoviePilot(subscriptions=[{**SUBSCRIPTION, "name": "测试动画", "names": ["Show"]}])
        runtime = SimpleNamespace(moviepilot=moviepilot, providers=(provider,))
        args = argparse.Namespace(config="unused", details=True)
        config = SimpleNamespace(paths=SimpleNamespace(
            state_directory=str(Path(self.path).parent), litepan_output_root=str(Path(self.path).parent),
        ))
        with (
            patch.object(run_pipeline, "_config_mapping", return_value=({}, config)),
            patch.object(run_pipeline, "_window", return_value=WINDOW),
            patch.object(run_pipeline, "build_runtime", return_value=runtime),
            patch.object(run_pipeline, "build_discovery_guard", return_value=DiscoveryGuard()),
            patch.object(run_pipeline, "_open_readonly", return_value=run_pipeline._ReadOnlyStore(self.path)),
            patch.object(run_pipeline, "_secret_values", return_value=()),
            patch.object(run_pipeline, "_json_output") as output,
        ):
            self.assertEqual(run_pipeline.cmd_dry_run(args), 0)
        decisions = output.call_args.args[0]["decision_details"]
        self.assertEqual([entry["reason"] for entry in decisions], [
            "eligible", "eligible", "simplified_subtitles_unconfirmed", "traditional_subtitles_only",
            "non_mkv_container", "mkv_container_unconfirmed",
        ])
        self.assertEqual([item["infohash"] for item in self.store.get_candidates(episode_id)], ["d" * 40])

    def test_traditional_rss_result_triggers_simplified_history_search(self):
        self.moviepilot.list_season_episodes = Mock(return_value=[
            {"season_number": 1, "episode_number": 1, "air_date": "2026-10-01"},
        ])
        provider = FakeSourceProvider([release("[CHT]", "b")])
        provider.discover_episode = Mock(return_value=[
            release("", "a", languages=["GB", "Japanese"]),
        ])
        config = SimpleNamespace(limits=SimpleNamespace(max_recursive_files=10, max_reconcile_batch=2))
        discovery = DiscoveryService(
            self.store, self.moviepilot, [provider], config=config, simplified_only=True,
        )
        plan = discovery.prepare({**WINDOW, "auto_backfill": True, "as_of_date": "2026-10-02"})
        self.assertFalse(plan.errors, plan.errors)
        provider.discover_episode.assert_called_once()
        episode_id = self.store.get_episode_by_key(EPISODE)["id"]
        stored = self.store.get_candidates(episode_id)
        self.assertEqual([candidate["infohash"] for candidate in stored], ["a" * 40])
        self.assertEqual(simplified_subtitle_exclusion(stored[0]), "")

    def test_old_pending_release_waits_for_replacement_on_the_same_episode(self):
        episode_id = self.store.get_or_create_episode({"key": EPISODE, "status": "download_pending"})
        self.store.add_candidate(episode_id, release("[CHT] 2160p", "b"), selected=True)

        result = self.download.advance(episode_id)
        self.assertEqual(result.status, "discovered")
        self.assertEqual(result.detail["subreason"], "traditional_subtitles_only")
        self.cloud.find_task.assert_not_called()
        self.cloud.submit.assert_not_called()
        self.assertEqual(self.budget.total, 0)

        provider = FakeSourceProvider([release("[CHS][CHT] 1080p", "a"), release("[CHT]", "c")])
        discovery = DiscoveryService(
            self.store, self.moviepilot, [provider], guard=DiscoveryGuard(), simplified_only=True,
        )
        plan = discovery.prepare(WINDOW)
        self.assertFalse(plan.errors, plan.errors)
        self.assertEqual(len(self.store.all_episodes()), 1)
        self.assertEqual(len(self.store.get_candidates(episode_id)), 2)
        selector = CandidateSelector(self.store, simplified_only=True)
        selected = self.store.get_candidate(selector.select(episode_id).candidate_id)
        self.assertEqual(selected["infohash"], "a" * 40)

        self.store.transition(episode_id, "download_pending")
        self.assertEqual(self.download.advance(episode_id).status, "submitted")
        self.cloud.submit.assert_called_once_with("magnet:?xt=urn:btih:" + "a" * 40)

    def test_preexisting_manual_choice_cannot_override_language_policy(self):
        episode_id = self.store.get_or_create_episode({"key": EPISODE})
        traditional = self.store.add_candidate(episode_id, release("[CHT]", "b"))
        self.store.review_duplicate_candidates(episode_id, {"candidate_ids": [traditional]})
        ReviewService(self.store).resolve(episode_id, {"candidate_id": traditional})
        selector = CandidateSelector(self.store, simplified_only=True)
        self.assertIsNone(selector.select(episode_id).candidate_id)
        self.assertIsNone(self.store.get_review(episode_id))
        replacement = self.store.add_candidate(episode_id, release("简中", "a"))
        self.assertEqual(selector.select(episode_id).candidate_id, replacement)

    def test_an_unselected_simplified_release_cannot_be_submitted(self):
        episode_id = self.store.get_or_create_episode({"key": EPISODE, "status": "download_pending"})
        self.store.add_candidate(episode_id, release("[CHS]", "a"))
        self.assertEqual(self.download.advance(episode_id).status, "discovered")
        self.cloud.submit.assert_not_called()

    def test_existing_mp4_selection_is_sent_back_for_new_mkv_source(self):
        episode_id = self.store.get_or_create_episode({"key": EPISODE, "status": "download_pending"})
        self.store.add_candidate(episode_id, release("[CHS][MP4]", "b"), selected=True)
        service = DownloadService(self.store, self.cloud, budget=self.budget, simplified_only=True, mkv_only=True)
        result = service.advance(episode_id)
        self.assertEqual(result.status, "discovered")
        self.assertEqual(result.detail["subreason"], "non_mkv_container")
        self.cloud.submit.assert_not_called()
        self.store.add_candidate(episode_id, release("[CHS]", "a", container="mkv"))
        selector = CandidateSelector(self.store, simplified_only=True, mkv_only=True)
        candidate = self.store.get_candidate(selector.select(episode_id).candidate_id)
        self.assertEqual(candidate["infohash"], "a" * 40)

    def test_torrent_inventory_proof_requires_the_exact_infohash(self):
        info = b"d6:lengthi42e4:name9:video.mkve"
        torrent = b"d4:info" + info + b"e"
        self.assertTrue(has_only_mkv_videos(torrent, sha1(info).hexdigest()))
        self.assertFalse(has_only_mkv_videos(torrent, "f" * 40))
        self.assertFalse(has_only_mkv_videos(torrent[:-1], sha1(info).hexdigest()))
        mp4 = info.replace(b".mkv", b".mp4")
        self.assertFalse(has_only_mkv_videos(b"d4:info" + mp4 + b"e", sha1(mp4).hexdigest()))

    def test_mkv_proof_survives_discovery_and_saved_candidate_selection(self):
        url = "https://index.invalid/episode.torrent"
        provider = FakeSourceProvider([release("[简繁内封]", "a", torrent_url=url)])
        provider.release_container = Mock(return_value="mkv")
        discovery = DiscoveryService(
            self.store, self.moviepilot, [provider], simplified_only=True, mkv_only=True,
        )
        plan = discovery.prepare(WINDOW)
        self.assertFalse(plan.errors)
        provider.release_container.assert_called_once_with(url, "a" * 40)
        self.assertEqual(plan.decisions[0].container, "mkv")
        episode_id = self.store.get_episode_by_key(EPISODE)["id"]
        result = CandidateSelector(self.store, simplified_only=True, mkv_only=True).select(episode_id)
        self.assertIsNotNone(result.candidate_id)

    def test_previous_attempt_is_reconciled_without_a_new_submission(self):
        episode_id = self.store.get_or_create_episode({"key": EPISODE, "status": "download_pending"})
        self.store.add_candidate(episode_id, release("[CHT]", "b"), selected=True)
        self.store.transition(episode_id, "download_pending", {"reason": "download_submit_intent"})
        self.cloud.find_task.return_value = {"task_id": "existing"}
        self.assertEqual(self.download.advance(episode_id).status, "submitted")
        self.cloud.find_task.assert_called_once_with("b" * 40)
        self.cloud.submit.assert_not_called()
        self.assertEqual(self.budget.total, 0)
