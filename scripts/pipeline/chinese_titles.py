"""Chinese display titles for the V5 TV discovery and metadata stages."""
from __future__ import annotations

from dataclasses import replace
import os
from pathlib import Path
import re
import stat
from typing import Mapping
import urllib.parse
import xml.etree.ElementTree as ET
from xml.sax.saxutils import escape

from .anime_guard import TMDB_MEDIA_SOURCES
from .episode_stills import _get_json, _load_tmdb_secret, _opener


_HAN = re.compile(r"[\u3400-\u4dbf\u4e00-\u9fff]")
_KANA = re.compile(r"[\u3041-\u3096\u309d-\u309f\u30a1-\u30fa\u30fd-\u30ff\uff66-\uff9f]")
_GENERIC_EPISODE = re.compile(r"第\s*\d+\s*[集话話]|[Ee]pisode\s*\d+")
_NFO_TITLE = re.compile(rb"<title>.*?</title>", re.DOTALL)
_NFO_LIMIT = 1024 * 1024


def chinese_title(value: object, *, episode: bool = False) -> bool:
    return bool(
        isinstance(value, str) and _HAN.search(value) and not _KANA.search(value)
        and not (episode and _GENERIC_EPISODE.fullmatch(value.strip()))
    )


class ChineseTitles:
    def __init__(self, state_directory: str, published_root: str) -> None:
        self.state_directory = state_directory
        self.published_root = published_root
        self._translations: dict[str, tuple[str, str]] = {}
        self._episode_rows: list[dict] | None = None

    def subscription(self, sub, store):
        """Keep an established Chinese season folder when subscription names drift."""
        if sub.media_source not in TMDB_MEDIA_SOURCES:
            return sub
        reader = getattr(store, "all_episodes", None)
        if self._episode_rows is None:
            self._episode_rows = list(reader()) if callable(reader) else []
        works = (
            row["canonical_work"] for row in self._episode_rows
            if row.get("media_source") in TMDB_MEDIA_SOURCES
            and str(row.get("media_id")) == sub.media_id and row.get("season") == sub.season
            and row.get("status") in {"library_ready", "notified"}
            and chinese_title(row.get("canonical_work"))
        )
        existing = next(works, "")
        if existing:
            work = existing
        elif chinese_title(sub.work):
            work = sub.work
        else:
            work, _ = self._translation(sub.media_id)
        if not work:
            return None
        if work == sub.work:
            return sub
        aliases = tuple(dict.fromkeys((*sub.aliases, sub.work)))
        return replace(sub, work=work, aliases=aliases)

    def _translation(self, media_id: str, season: int | None = None, episode: int | None = None) -> tuple[str, str]:
        if not re.fullmatch(r"[1-9][0-9]*", media_id):
            return "", ""
        key = f"tv/{media_id}" if episode is None else f"tv/{media_id}/season/{season}/episode/{episode}"
        if key in self._translations:
            return self._translations[key]
        secret = _load_tmdb_secret(self.state_directory)
        api_key = secret.get("api_key")
        if not isinstance(api_key, str) or not api_key:
            return "", ""
        query = urllib.parse.urlencode({"api_key": api_key})
        payload = _get_json(_opener(secret.get("proxy")), f"https://api.themoviedb.org/3/{key}/translations?{query}")
        if not payload:
            return "", ""
        provider_id = str(payload.get("id") or "")
        if not re.fullmatch(r"[1-9][0-9]*", provider_id) or (episode is None and provider_id != media_id):
            return "", ""
        translations = payload.get("translations")
        if not isinstance(translations, list):
            return "", ""
        candidates = {
            item["data"]["name"].strip()
            for item in translations
            if isinstance(item, Mapping) and item.get("iso_639_1") == "zh" and item.get("iso_3166_1") == "CN"
            and isinstance(item.get("data"), Mapping) and chinese_title(item["data"].get("name"), episode=episode is not None)
        }
        result = (next(iter(candidates)), provider_id) if len(candidates) == 1 else ("", provider_id)
        self._translations[key] = result
        return result

    def reconcile_sidecars(self, row: Mapping, strm_path: str, *, apply: bool) -> tuple[str, str] | None:
        """Validate NFO identity before reading or replacing its display title."""
        path = Path(strm_path)
        root = Path(self.published_root).resolve()
        if not path.is_absolute() or not path.parent.resolve().is_relative_to(root):
            return None
        season, episode = row.get("season"), row.get("episode")
        media_id = str(row.get("media_id") or "")
        if type(season) is not int or type(episode) is not int or min(season, episode) < 1:
            return None
        if row.get("media_source") not in TMDB_MEDIA_SOURCES:
            return None
        try:
            with _Nfo(path.parent.parent / "tvshow.nfo") as show, _Nfo(path.with_suffix(".nfo")) as item:
                if (show.xml.tag != "tvshow" or item.xml.tag != "episodedetails"
                        or _tmdb_id(show.xml) != media_id or item.xml.findtext("season") != str(season)
                        or item.xml.findtext("episode") != str(episode)):
                    return None
                canonical = str(row.get("canonical_work") or "")
                show_title = canonical if chinese_title(canonical) else (show.xml.findtext("title") or "").strip()
                episode_title = (item.xml.findtext("title") or "").strip()
                if not chinese_title(show_title):
                    show_title, _ = self._translation(media_id)
                if (not chinese_title(episode_title, episode=True)
                        or episode_title == (item.xml.findtext("originaltitle") or "").strip()):
                    episode_title, verified_id = self._translation(media_id, season, episode)
                    local_id = _tmdb_id(item.xml)
                    if local_id and local_id != verified_id:
                        return None
                if not chinese_title(show_title) or not chinese_title(episode_title, episode=True):
                    return None
                changes = [(nfo, title) for nfo, title in ((show, show_title), (item, episode_title))
                           if (nfo.xml.findtext("title") or "").strip() != title]
                if changes and not apply:
                    return None
                for nfo, title in changes:
                    nfo.replace_title(title)
                return show_title, episode_title
        except (OSError, ValueError, ET.ParseError):
            return None


def _tmdb_id(root: ET.Element) -> str:
    values = {value for value in (
        root.findtext("tmdbid"), *(element.text for element in root.findall("uniqueid") if element.get("type") == "tmdb")
    ) if value}
    if len(values) > 1:
        raise ValueError("conflicting NFO TMDB identity")
    return next(iter(values), "")


class _Nfo:
    def __init__(self, path: Path) -> None:
        self.path = path

    def __enter__(self):
        self.fd = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(self.fd)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise ValueError("unsafe NFO")
            self.identity = (info.st_dev, info.st_ino)
            self.content = os.pread(self.fd, _NFO_LIMIT + 1, 0)
            if len(self.content) > _NFO_LIMIT:
                raise ValueError("NFO too large")
            self.xml = ET.fromstring(self.content)
            return self
        except BaseException:
            os.close(self.fd)
            raise

    def __exit__(self, *_):
        os.close(self.fd)

    def replace_title(self, title: str) -> None:
        match = list(_NFO_TITLE.finditer(self.content))
        if len(match) != 1 or len(self.xml.findall("title")) != 1:
            raise ValueError("NFO title is ambiguous")
        start, end = match[0].span()
        content = self.content[:start] + f"<title>{escape(title)}</title>".encode("utf-8") + self.content[end:]
        if ET.fromstring(content).findtext("title") != title:
            raise ValueError("NFO title could not be serialized")
        fd = os.open(self.path, os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            live = os.fstat(fd)
            if (live.st_dev, live.st_ino) != self.identity or os.pread(fd, _NFO_LIMIT + 1, 0) != self.content:
                raise ValueError("NFO changed during localization")

            def write(data):
                if os.pwrite(fd, data, 0) != len(data):
                    raise OSError("short NFO write")
                os.ftruncate(fd, len(data))
                os.fsync(fd)

            try:
                write(content)
                if os.pread(fd, _NFO_LIMIT + 1, 0) != content:
                    raise OSError("NFO readback failed")
            except OSError:
                write(self.content)
                raise
        finally:
            os.close(fd)
