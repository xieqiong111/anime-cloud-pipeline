"""Bounded container evidence from the torrent attached to a KissSub release."""
from __future__ import annotations

import hashlib
from pathlib import PurePosixPath
import re
import urllib.parse
import urllib.request

from .video import DEFAULT_VIDEO_EXTENSIONS


_MAX_BYTES = 2 * 1024 * 1024
_MAX_ITEMS = 50_000
_LENGTH = re.compile(rb"(0|[1-9][0-9]{0,6}):")
_INTEGER = re.compile(rb"i(0|-?[1-9][0-9]{0,18})e")


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def kisssub_mkv_evidence(origin: str, location: str, infohash: str, timeout: int) -> str:
    """Read the public enclosure and return MKV only when bound to this hash."""
    base = urllib.parse.urlsplit(origin)
    url = urllib.parse.urljoin(origin + "/", location)
    try:
        target = urllib.parse.urlsplit(url)
        if (not location or target.scheme not in {"http", "https"}
                or target.hostname not in {base.hostname, "v2.uploadbt.com"}
                or target.port not in (None, 80, 443) or target.username or target.password
                or target.fragment or not re.fullmatch(r"[0-9a-f]{40}", infohash)):
            return ""
        opener = urllib.request.build_opener(_NoRedirect())
        request = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0", "Referer": origin})
        with opener.open(request, timeout=min(timeout, 12)) as response:
            data = response.read(_MAX_BYTES + 1)
        return "mkv" if has_only_mkv_videos(data, infohash) else ""
    except (OSError, ValueError):
        return ""


def has_only_mkv_videos(data: bytes, infohash: str) -> bool:
    if not data.startswith(b"d") or len(data) > _MAX_BYTES:
        return False
    try:
        decoder = _Bencode(data)
        value, end = decoder.read(0, 0)
        if end != len(data) or decoder.info_span is None:
            return False
        start, stop = decoder.info_span
        if hashlib.sha1(data[start:stop]).hexdigest() != infohash:
            return False
        info = value[b"info"]
        files = info.get(b"files")
        if files is None:
            entries = [(info.get(b"name.utf-8") or info[b"name"], info[b"length"])]
        else:
            entries = [((entry.get(b"path.utf-8") or entry[b"path"])[-1], entry[b"length"]) for entry in files]
        video_extensions = DEFAULT_VIDEO_EXTENSIONS | {".iso", ".wmv", ".mpeg", ".mpg", ".rmvb", ".ogv"}
        videos = [
            (PurePosixPath(name.decode("utf-8", "replace")).suffix.casefold(), size)
            for name, size in entries
        ]
        videos = [(suffix, size) for suffix, size in videos if suffix in video_extensions]
        return bool(videos) and all(suffix == ".mkv" and type(size) is int and size > 0 for suffix, size in videos)
    except (ValueError, KeyError, IndexError, TypeError, AttributeError):
        return False


class _Bencode:
    """Read a complete v1 metainfo document and keep the original info bytes."""

    def __init__(self, data: bytes):
        self.data = data
        self.items = 0
        self.info_span: tuple[int, int] | None = None

    def read(self, start: int, depth: int):
        self.items += 1
        if self.items > _MAX_ITEMS or depth > 24 or start >= len(self.data):
            raise ValueError("torrent metadata inventory exceeded")
        token = self.data[start:start + 1]
        if token == b"i":
            match = _INTEGER.match(self.data, start)
            if match is None:
                raise ValueError("invalid torrent integer")
            return int(match[1]), match.end()
        if token in (b"l", b"d"):
            return self._collection(start + 1, depth, mapping=token == b"d")
        match = _LENGTH.match(self.data, start)
        if match is None or match.end() + int(match[1]) > len(self.data):
            raise ValueError("invalid torrent bytes")
        stop = match.end() + int(match[1])
        return self.data[match.end():stop], stop

    def _collection(self, cursor: int, depth: int, *, mapping: bool):
        members = {} if mapping else []
        while self.data[cursor:cursor + 1] != b"e":
            item, cursor = self.read(cursor, depth + 1)
            if not mapping:
                members.append(item)
                continue
            if not isinstance(item, bytes) or item in members:
                raise ValueError("invalid torrent dictionary")
            start = cursor
            value, cursor = self.read(cursor, depth + 1)
            members[item] = value
            if depth == 0 and item == b"info":
                self.info_span = (start, cursor)
        return members, cursor + 1
