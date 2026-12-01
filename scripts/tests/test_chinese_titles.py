from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from pipeline.adapters import EmbyInventoryError, FakeMoviePilot, FakeSourceProvider
from pipeline.chinese_titles import ChineseTitles
from pipeline.discovery import DiscoveryService
from pipeline.evidence import EvidenceResult
from pipeline.models import EpisodeKey
from pipeline.real_adapters import EmbyClient
from pipeline.services import MetadataService
from pipeline.state import StateStore


class ChineseTitleTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.store = StateStore(self.root / "state.db")
        self.addCleanup(self.store.close)
        self.policy = ChineseTitles(str(self.root), str(self.root))
        self.path = self.root / "测试动画" / "Season 1" / "测试动画 - S01E02.strm"
        self.path.parent.mkdir(parents=True)
        self.show = self.path.parent.parent / "tvshow.nfo"
        self.episode = self.path.with_suffix(".nfo")
        self.row = {"media_source": "themoviedb", "media_id": "11", "season": 1,
                    "episode": 2, "canonical_work": "测试动画"}
        self.show.write_text(
            "<tvshow><title>原作の名前</title><originaltitle>原作の名前</originaltitle><tmdbid>11</tmdbid></tvshow>"
        )
        self.episode.write_text(
            "<episodedetails><title>第 2 集</title><tmdbid>121</tmdbid>"
            "<season>1</season><episode>2</episode></episodedetails>"
        )

    def test_discovery_reuses_established_series_directory_and_keeps_search_alias(self):
        self.store.get_or_create_episode({
            "key": EpisodeKey("themoviedb", "11", 1, 1), "canonical_work": "测试动画", "status": "library_ready",
        })
        moviepilot = FakeMoviePilot(subscriptions=[{
            "id": "sub", "name": "原作の名前", "tmdbid": 11, "media_source": "themoviedb",
            "season": 1, "tmdb_season_air_date": "2026-10-02",
        }])
        source = FakeSourceProvider([{"title": "原作の名前 S01E02 [CHS][MKV]", "infohash": "a" * 40}])
        plan = DiscoveryService(
            self.store, moviepilot, [source], chinese_titles=self.policy, simplified_only=True, mkv_only=True,
        ).prepare({"season_quarter": "2026-10"})
        self.assertFalse(plan.errors)
        self.assertEqual(plan.subscriptions[0].work, "测试动画")
        self.assertIn("原作の名前", plan.subscriptions[0].aliases)
        self.assertEqual(self.store.get_episode_by_key(EpisodeKey("themoviedb", "11", 1, 2))["canonical_work"], "测试动画")

    def test_localization_rewrites_display_titles_only_after_matching_tmdb_identity(self):
        title = "中文 & 标题"
        with patch.object(self.policy, "_translation", return_value=(title, "999")):
            self.assertIsNone(self.policy.reconcile_sidecars(self.row, str(self.path), apply=True))
        self.assertIn("<title>原作の名前</title>", self.show.read_text())
        with patch.object(self.policy, "_translation", return_value=(title, "121")):
            self.assertIsNone(self.policy.reconcile_sidecars(self.row, str(self.path), apply=False))
            self.assertEqual(self.policy.reconcile_sidecars(self.row, str(self.path), apply=True), ("测试动画", title))
        self.assertIn("<originaltitle>原作の名前</originaltitle>", self.show.read_text())
        self.assertIn("中文 &amp; 标题", self.episode.read_text())
        self.assertEqual(self.policy.reconcile_sidecars(self.row, str(self.path), apply=False), ("测试动画", title))

    def test_translation_selects_mainland_chinese_payload(self):
        response = {
            "id": 121,
            "translations": [
                {"iso_639_1": "ja", "iso_3166_1": "JP", "data": {"name": "日本語の題"}},
                {"iso_639_1": "zh", "iso_3166_1": "TW", "data": {"name": "臺灣譯名"}},
                {"iso_639_1": "zh", "iso_3166_1": "CN", "data": {"name": "大陆译名"}},
            ],
        }
        with (
            patch("pipeline.chinese_titles._load_tmdb_secret", return_value={"api_key": "fixture"}),
            patch("pipeline.chinese_titles._get_json", return_value=response),
        ):
            self.assertEqual(self.policy._translation("11", 1, 2), ("大陆译名", "121"))

    def test_missing_translation_waits_without_marking_metadata_ready_or_scraping_again(self):
        episode_id = self.store.get_or_create_episode({
            **self.row, "strm_path": str(self.path), "status": "scrape_pending",
            "cloud_path": "/cloud/测试动画/Season 1/测试动画 - S01E02.mkv",
        })
        with self.store.conn:
            self.store.conn.execute("UPDATE episodes_v5 SET strm_path=? WHERE id=?", (str(self.path), episode_id))
        evidence = Mock()
        evidence.validate.return_value = EvidenceResult(True, detail={"reason": "complete"})
        moviepilot = Mock()
        mapper = Mock()
        mapper.cloud_to_published_litepan.return_value = str(self.path)
        service = MetadataService(self.store, moviepilot, evidence, mapper=mapper, chinese_titles=self.policy)
        with patch.object(self.policy, "_translation", return_value=("", "121")):
            result = service.advance(episode_id)
        self.assertEqual(result.status, "scrape_pending")
        self.assertEqual(result.detail["reason"], "chinese_sidecar_title_unavailable")
        moviepilot.scrape_in_place.assert_not_called()


class EmbyChineseTitleTests(unittest.TestCase):
    def test_item_and_parent_updates_are_scoped_to_verified_ids(self):
        path = "/media/测试动画/Season 1/测试动画 - S01E02.strm"
        episode = {"Id": "52", "Type": "Episode", "Path": path, "SeriesId": "50",
                   "IndexNumber": 2, "ParentIndexNumber": 1, "ProviderIds": {"Tmdb": "121"},
                   "Name": "第 2 集", "SeriesName": "原作の名前"}
        series = {"Id": "50", "Type": "Series", "Path": "/media/测试动画",
                  "ProviderIds": {"Tmdb": "11"}, "Name": "原作の名前"}
        stored = {"52": dict(episode), "50": series}
        emby = EmbyClient("https://emby.invalid", api_key="fixture")

        def request(method, endpoint, **kwargs):
            if endpoint == "/emby/Users":
                return 200, [{"Id": "admin", "Policy": {"IsAdministrator": True}}]
            if endpoint == "/emby/Items/52/Refresh":
                return 204, None
            self.assertEqual(method, "GET")
            return 200, stored[endpoint.rsplit("/", 1)[-1]]

        def update(method, url, **kwargs):
            ident = url.rsplit("/", 1)[-1]
            self.assertEqual(method, "POST")
            stored[ident] = kwargs["body"]
            return 204, None

        with (
            patch.object(emby, "_request", side_effect=request) as query,
            patch("pipeline.real_adapters._http_json", side_effect=update) as write,
        ):
            with self.assertRaises(EmbyInventoryError):
                emby.reconcile_chinese_titles(episode, path, "999", ("测试动画", "中文标题"))
            write.assert_not_called()
            emby.reconcile_chinese_titles(episode, path, "11", ("测试动画", "中文标题"))
        self.assertEqual(write.call_count, 2)
        self.assertEqual(stored["50"]["Name"], "测试动画")
        self.assertEqual(stored["52"]["Name"], "中文标题")
        self.assertEqual(query.call_args.args, ("POST", "/emby/Items/52/Refresh"))
