#!/usr/bin/env python3

from __future__ import annotations

import argparse
import asyncio
from collections import deque
import contextlib
from difflib import SequenceMatcher
import json
import math
import os
import re
import shlex
import shutil
import ssl
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Sequence
from urllib import error as urlerror
from urllib import parse as urlparse
from urllib import request as urlrequest

import pyatv
from aiohttp import web
import certifi
from pyatv.const import DeviceModel, Protocol
from pyatv.interface import BaseConfig, BaseService
from pyatv.storage.file_storage import FileStorage
from pyatv.support import net


DEFAULT_STORAGE = ".pyatv.conf"
DEFAULT_REMOTE_NAME = "airplay.py"
DEFAULT_OPENSUBTITLES_API_KEY = "02WzVTIcNbbJ0IOQH3vZIATriQj9slZx"
DEFAULT_OPENSUBTITLES_USER_AGENT = "IINAPlugin v0.0.1"
OPENSUBTITLES_ENDPOINT = "https://api.opensubtitles.com/api/v1"
VIDEO_FILENAME_TOKENS = {
    "1080p",
    "720p",
    "2160p",
    "480p",
    "web",
    "webrip",
    "web-dl",
    "webdl",
    "bluray",
    "brrip",
    "hdtv",
    "x264",
    "x265",
    "hevc",
    "av1",
    "amzn",
    "nf",
    "ddp5",
    "ddp5.1",
    "aac",
    "ac3",
    "eac3",
    "ntb",
    "ethel",
    "megusta",
    "psa",
    "playweb",
    "proper",
    "repack",
}
APPLE_SUPPORT_SOURCES = {
    "AppleTV5,3": "https://support.apple.com/en-euro/111928",
    "AppleTV6,2": "https://support.apple.com/en-us/111929",
    "AppleTV11,1": "https://support.apple.com/en-us/111922",
    "AppleTV14,1": "https://support.apple.com/kb/sp886",
}


def load_env_file(path: Path) -> None:
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        key = key.strip()
        value = value.strip().strip("'").strip('"')
        os.environ.setdefault(key, value)


load_env_file(Path(".env"))


def default_opensubtitles_api_key() -> str:
    return os.environ.get("OPENSUBTITLES_API_KEY", DEFAULT_OPENSUBTITLES_API_KEY)


@dataclass(frozen=True)
class VideoRule:
    codec: str
    max_width: int
    max_height: int
    max_fps: float
    allowed_profiles: frozenset[str]
    preferred_pix_fmts: frozenset[str]


@dataclass(frozen=True)
class CapabilityProfile:
    name: str
    model_hint: str
    supported_containers: frozenset[str]
    video_rules: tuple[VideoRule, ...]
    supported_audio_codecs: frozenset[str]
    preferred_audio_codecs: frozenset[str]
    source_url: str | None


@dataclass
class StreamInfo:
    index: int
    codec_name: str
    codec_type: str
    profile: str | None
    width: int | None
    height: int | None
    pix_fmt: str | None
    avg_frame_rate: float | None
    channels: int | None
    codec_tag_string: str | None
    language: str | None
    title: str | None


@dataclass
class MediaProbe:
    path: Path
    format_names: tuple[str, ...]
    duration_seconds: float | None
    video: StreamInfo | None
    audio: StreamInfo | None
    subtitles: tuple[StreamInfo, ...]


@dataclass
class CompatibilityReport:
    profile: CapabilityProfile
    direct_play_supported: bool
    needs_prepare: bool
    preferred_output_name: str
    issues: list[str]
    actions: list[str]
    ffmpeg_args: list[str] | None
    selected_subtitle: SubtitleSelection | None
    selected_subtitle_mode: str


@dataclass
class SubtitleSelection:
    source_kind: str
    display_name: str
    codec_name: str
    language: str | None
    title: str | None
    input_path: Path | None
    map_spec: str


@dataclass(frozen=True)
class SegmentInfo:
    index: int
    start_seconds: float
    end_seconds: float

    @property
    def duration_seconds(self) -> float:
        return max(0.0, self.end_seconds - self.start_seconds)


@dataclass(frozen=True)
class ParsedQuery:
    query: str
    media_type: str
    season_number: int | None
    episode_number: int | None
    year: int | None
    original_name: str


@dataclass(frozen=True)
class SubtitleCandidate:
    subtitle_id: str
    file_id: int
    language: str
    fps: float | None
    download_count: int
    new_download_count: int
    trusted: bool
    hearing_impaired: bool
    release: str
    file_name: str
    url: str
    uploader: str


@dataclass(frozen=True)
class DownloadedSubtitle:
    candidate: SubtitleCandidate
    path: Path


@dataclass(frozen=True)
class HlsSubtitleTrack:
    language: str
    title: str
    vtt_name: str
    playlist_name: str
    default: bool


class HlsTranscodeSession:
    def __init__(
        self,
        ffmpeg_args: Sequence[str],
        address: str,
        master_name: str = "master.m3u8",
        media_name: str = "stream.m3u8",
    ):
        self.ffmpeg_args = list(ffmpeg_args)
        self.address = address
        self.master_name = master_name
        self.media_name = media_name
        self._tempdir = tempfile.TemporaryDirectory(prefix="airplay-hls-")
        self.work_dir = Path(self._tempdir.name)
        self.app = web.Application()
        self.app.router.add_route("*", "/{path:.*}", self.handle)
        self.runner = web.AppRunner(self.app)
        self.site: web.TCPSite | None = None
        self.port: int | None = None
        self.proc: asyncio.subprocess.Process | None = None
        self.stderr_tail: deque[str] = deque(maxlen=120)
        self.stderr_task: asyncio.Task[None] | None = None

    @property
    def url(self) -> str:
        if self.port is None:
            raise RuntimeError("server not started")
        return f"http://{self.address}:{self.port}/{self.master_name}"

    async def start(self) -> None:
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, self.address, 0)
        await self.site.start()
        sockets = getattr(self.site, "_server").sockets
        self.port = sockets[0].getsockname()[1]
        self.proc = await asyncio.create_subprocess_exec(
            *self.ffmpeg_args,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.PIPE,
        )
        self.stderr_task = asyncio.create_task(self._drain_stderr())
        await self.wait_until_ready()

    async def close(self) -> None:
        if self.proc is not None and self.proc.returncode is None:
            self.proc.terminate()
            with contextlib.suppress(asyncio.TimeoutError):
                await asyncio.wait_for(self.proc.wait(), timeout=3.0)
            if self.proc.returncode is None:
                self.proc.kill()
                with contextlib.suppress(Exception):
                    await self.proc.wait()
        if self.stderr_task is not None:
            with contextlib.suppress(asyncio.CancelledError):
                await self.stderr_task
        await self.runner.cleanup()
        self._tempdir.cleanup()

    async def wait_until_ready(self, timeout: float = 30.0) -> None:
        deadline = asyncio.get_running_loop().time() + timeout
        master_path = self.work_dir / self.master_name
        media_path = self.work_dir / self.media_name
        while True:
            if self.proc is not None and self.proc.returncode is not None:
                raise RuntimeError(
                    f"ffmpeg exited with {self.proc.returncode}: {self.stderr_summary()}"
                )
            if master_path.exists() and media_path.exists() and self._playlist_has_segment(media_path):
                return
            if asyncio.get_running_loop().time() >= deadline:
                raise RuntimeError(
                    "timed out waiting for live HLS output to become ready: "
                    f"{self.stderr_summary()}"
                )
            await asyncio.sleep(0.2)

    async def _drain_stderr(self) -> None:
        if self.proc is None or self.proc.stderr is None:
            return
        while True:
            line = await self.proc.stderr.readline()
            if not line:
                return
            self.stderr_tail.append(line.decode(errors="replace").rstrip())

    def stderr_summary(self) -> str:
        if not self.stderr_tail:
            return "no ffmpeg stderr output captured"
        return "\n".join(self.stderr_tail)

    def _playlist_has_segment(self, playlist_path: Path) -> bool:
        try:
            text = playlist_path.read_text(encoding="utf-8", errors="replace")
        except OSError:
            return False
        return ".m4s" in text or ".ts" in text

    def _content_type_for(self, path: Path) -> str | None:
        return {
            ".m3u8": "application/vnd.apple.mpegurl",
            ".m4s": "video/iso.segment",
            ".mp4": "video/mp4",
            ".vtt": "text/vtt; charset=utf-8",
        }.get(path.suffix.lower())

    async def handle(self, request: web.Request) -> web.StreamResponse:
        relative = request.match_info.get("path", "") or self.master_name
        requested = (self.work_dir / relative).resolve()
        try:
            requested.relative_to(self.work_dir.resolve())
        except ValueError as error:
            raise web.HTTPForbidden() from error
        if not requested.exists() or not requested.is_file():
            raise web.HTTPNotFound()

        response = web.FileResponse(requested, headers={"Cache-Control": "no-store"})
        content_type = self._content_type_for(requested)
        if content_type is not None:
            response.content_type = content_type
        return response


class StaticPackageWebServer:
    def __init__(self, package_root: Path, address: str, entrypoint: str):
        self.package_root = package_root.resolve()
        self.address = address
        self.entrypoint = entrypoint
        self.app = web.Application()
        self.app.router.add_route("*", "/{path:.*}", self.handle)
        self.runner = web.AppRunner(self.app)
        self.site: web.TCPSite | None = None
        self.port: int | None = None

    @property
    def url(self) -> str:
        if self.port is None:
            raise RuntimeError("server not started")
        return f"http://{self.address}:{self.port}/{self.entrypoint}"

    async def start(self) -> None:
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, self.address, 0)
        await self.site.start()
        sockets = getattr(self.site, "_server").sockets
        self.port = sockets[0].getsockname()[1]

    async def close(self) -> None:
        await self.runner.cleanup()

    def _content_type_for(self, path: Path) -> str | None:
        return {
            ".m3u8": "application/vnd.apple.mpegurl",
            ".m4s": "video/iso.segment",
            ".mp4": "video/mp4",
            ".vtt": "text/vtt; charset=utf-8",
        }.get(path.suffix.lower())

    async def handle(self, request: web.Request) -> web.StreamResponse:
        relative = request.match_info.get("path", "") or self.entrypoint
        requested = (self.package_root / relative).resolve()
        try:
            requested.relative_to(self.package_root)
        except ValueError as error:
            raise web.HTTPForbidden() from error
        if not requested.exists() or not requested.is_file():
            raise web.HTTPNotFound()

        response = web.FileResponse(requested, headers={"Cache-Control": "no-store"})
        content_type = self._content_type_for(requested)
        if content_type is not None:
            response.content_type = content_type
        return response


class LazyVodHlsServer:
    def __init__(
        self,
        source: Path,
        address: str,
        segments: Sequence[SegmentInfo],
        include_audio: bool,
        selected_subtitle: SubtitleSelection | None,
        cache_limit: int = 12,
    ):
        self.source = source
        self.address = address
        self.segments = list(segments)
        self.include_audio = include_audio
        self.selected_subtitle = selected_subtitle
        self.cache_limit = cache_limit
        self._tempdir = tempfile.TemporaryDirectory(prefix="airplay-vod-")
        self.work_dir = Path(self._tempdir.name)
        self.segment_dir = self.work_dir / "segments"
        self.segment_dir.mkdir(parents=True, exist_ok=True)
        self.app = web.Application()
        self.app.router.add_get("/master.m3u8", self.handle_master)
        self.app.router.add_get("/stream.m3u8", self.handle_media)
        self.app.router.add_route("*", "/init.mp4", self.handle_init)
        self.app.router.add_route("*", "/segments/{index}.m4s", self.handle_segment)
        self.runner = web.AppRunner(self.app)
        self.site: web.TCPSite | None = None
        self.port: int | None = None
        self.segment_locks: dict[int, asyncio.Lock] = {}
        self.cache_order: dict[int, float] = {}

    @property
    def url(self) -> str:
        if self.port is None:
            raise RuntimeError("server not started")
        return f"http://{self.address}:{self.port}/stream.m3u8"

    async def start(self) -> None:
        await self.runner.setup()
        self.site = web.TCPSite(self.runner, self.address, 0)
        await self.site.start()
        sockets = getattr(self.site, "_server").sockets
        self.port = sockets[0].getsockname()[1]

    async def close(self) -> None:
        await self.runner.cleanup()
        self._tempdir.cleanup()

    def master_playlist(self) -> str:
        max_bandwidth = 3_200_000 if self.include_audio else 2_800_000
        average_bandwidth = 2_400_000 if self.include_audio else 2_200_000
        return (
            "#EXTM3U\n"
            "#EXT-X-VERSION:6\n"
            f"#EXT-X-STREAM-INF:BANDWIDTH={max_bandwidth},AVERAGE-BANDWIDTH={average_bandwidth}\n"
            "stream.m3u8\n"
        )

    def media_playlist(self) -> str:
        target_duration = max(1, math.ceil(max(segment.duration_seconds for segment in self.segments)))
        lines = [
            "#EXTM3U",
            "#EXT-X-VERSION:7",
            f"#EXT-X-TARGETDURATION:{target_duration}",
            "#EXT-X-PLAYLIST-TYPE:VOD",
            "#EXT-X-MEDIA-SEQUENCE:0",
            "#EXT-X-INDEPENDENT-SEGMENTS",
            '#EXT-X-MAP:URI="init.mp4"',
        ]
        for segment in self.segments:
            lines.append(f"#EXTINF:{segment.duration_seconds:.3f},")
            lines.append(f"segments/{segment.index}.m4s")
        lines.append("#EXT-X-ENDLIST")
        return "\n".join(lines) + "\n"

    def segment_path(self, index: int) -> Path:
        return self.segment_dir / f"{index:05d}.m4s"

    def init_path(self) -> Path:
        return self.work_dir / "init.mp4"

    def segment_args(self, segment: SegmentInfo, output_dir: Path) -> list[str]:
        args = [
            "ffmpeg",
            "-y",
            "-ss",
            f"{segment.start_seconds:.3f}",
            "-i",
            str(self.source),
            "-t",
            f"{segment.duration_seconds:.3f}",
            "-map",
            "0:v:0",
        ]
        if self.include_audio:
            args.extend(["-map", "0:a:0"])
        if self.selected_subtitle is not None:
            raise SystemExit("lazy VOD subtitles are not implemented yet")
        args.extend(["-c:v", "copy", "-tag:v", "hvc1"])
        if self.include_audio:
            args.extend(["-c:a", "aac", "-ac", "2", "-b:a", "192k"])
        else:
            args.append("-an")
        args.extend(
            [
                "-f",
                "hls",
                "-hls_time",
                "100",
                "-hls_list_size",
                "0",
                "-hls_segment_type",
                "fmp4",
                "-hls_fmp4_init_filename",
                "init.mp4",
                "-hls_segment_filename",
                str(output_dir / "segment_%05d.m4s"),
                str(output_dir / "stream.m3u8"),
            ]
        )
        return args

    async def ensure_init(self) -> Path:
        init_path = self.init_path()
        if init_path.exists():
            return init_path
        await self.ensure_segment(0)
        if not init_path.exists():
            raise RuntimeError("failed to generate init.mp4")
        return init_path

    async def ensure_segment(self, index: int) -> Path:
        if index < 0 or index >= len(self.segments):
            raise web.HTTPNotFound()
        segment_path = self.segment_path(index)
        lock = self.segment_locks.setdefault(index, asyncio.Lock())
        async with lock:
            if segment_path.exists():
                self.cache_order[index] = asyncio.get_running_loop().time()
                return segment_path
            staging_dir = self.work_dir / f"build-{index:05d}"
            staging_dir.mkdir(parents=True, exist_ok=True)
            args = self.segment_args(self.segments[index], staging_dir)
            proc = await asyncio.create_subprocess_exec(
                *args,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.PIPE,
            )
            stderr = await proc.stderr.read() if proc.stderr is not None else b""
            returncode = await proc.wait()
            if returncode != 0:
                if segment_path.exists():
                    with contextlib.suppress(OSError):
                        segment_path.unlink()
                detail = stderr.decode(errors="replace").strip()
                raise RuntimeError(f"ffmpeg exited with {returncode}: {detail}")
            generated_init = staging_dir / "init.mp4"
            generated_segment = staging_dir / "segment_00000.m4s"
            if not generated_init.exists() or not generated_segment.exists():
                raise RuntimeError("ffmpeg did not produce expected fMP4 HLS files")
            if not self.init_path().exists():
                generated_init.replace(self.init_path())
            else:
                with contextlib.suppress(OSError):
                    generated_init.unlink()
            generated_segment.replace(segment_path)
            with contextlib.suppress(OSError):
                (staging_dir / "stream.m3u8").unlink()
            with contextlib.suppress(OSError):
                staging_dir.rmdir()
            self.cache_order[index] = asyncio.get_running_loop().time()
            self.evict_cache(keep_index=index)
            return segment_path

    def evict_cache(self, keep_index: int) -> None:
        cached = sorted(self.cache_order.items(), key=lambda item: item[1], reverse=True)
        for index, _ in cached[self.cache_limit :]:
            if index == keep_index:
                continue
            path = self.segment_path(index)
            with contextlib.suppress(OSError):
                path.unlink()
            self.cache_order.pop(index, None)

    async def handle_master(self, request: web.Request) -> web.Response:
        print(f"HTTP {request.method} /master.m3u8", flush=True)
        return web.Response(
            text=self.master_playlist(),
            headers={"Cache-Control": "no-store"},
            content_type="application/vnd.apple.mpegurl",
        )

    async def handle_media(self, request: web.Request) -> web.Response:
        print(f"HTTP {request.method} /stream.m3u8", flush=True)
        return web.Response(
            text=self.media_playlist(),
            headers={"Cache-Control": "no-store"},
            content_type="application/vnd.apple.mpegurl",
        )

    async def handle_init(self, request: web.Request) -> web.StreamResponse:
        print(f"HTTP {request.method} /init.mp4", flush=True)
        init_path = await self.ensure_init()
        return web.FileResponse(init_path, headers={"Cache-Control": "no-store"})

    async def handle_segment(self, request: web.Request) -> web.StreamResponse:
        try:
            index = int(request.match_info["index"])
        except ValueError as error:
            raise web.HTTPNotFound() from error
        print(f"HTTP {request.method} /segments/{index}.m4s", flush=True)
        segment_path = await self.ensure_segment(index)
        return web.FileResponse(segment_path, headers={"Cache-Control": "no-store"})


PROFILES = {
    "AppleTV5,3": CapabilityProfile(
        name="Apple TV HD",
        model_hint="AppleTV5,3",
        supported_containers=frozenset({".mp4", ".m4v", ".mov"}),
        video_rules=(
            VideoRule(
                codec="h264",
                max_width=1920,
                max_height=1080,
                max_fps=60.0,
                allowed_profiles=frozenset({"Baseline", "Main", "High"}),
                preferred_pix_fmts=frozenset({"yuv420p"}),
            ),
            VideoRule(
                codec="hevc",
                max_width=1920,
                max_height=1080,
                max_fps=30.0,
                allowed_profiles=frozenset({"Main", "Main 10"}),
                preferred_pix_fmts=frozenset({"yuv420p", "yuv420p10le"}),
            ),
        ),
        supported_audio_codecs=frozenset(
            {"aac", "ac3", "eac3", "mp3", "alac", "flac", "pcm_s16le", "pcm_s24le"}
        ),
        preferred_audio_codecs=frozenset({"aac"}),
        source_url=APPLE_SUPPORT_SOURCES["AppleTV5,3"],
    ),
    "AppleTV6,2": CapabilityProfile(
        name="Apple TV 4K (1st generation)",
        model_hint="AppleTV6,2",
        supported_containers=frozenset({".mp4", ".m4v", ".mov"}),
        video_rules=(
            VideoRule(
                codec="h264",
                max_width=1920,
                max_height=1080,
                max_fps=60.0,
                allowed_profiles=frozenset({"Baseline", "Main", "High"}),
                preferred_pix_fmts=frozenset({"yuv420p"}),
            ),
            VideoRule(
                codec="hevc",
                max_width=3840,
                max_height=2160,
                max_fps=60.0,
                allowed_profiles=frozenset({"Main", "Main 10"}),
                preferred_pix_fmts=frozenset({"yuv420p", "yuv420p10le"}),
            ),
        ),
        supported_audio_codecs=frozenset(
            {"aac", "ac3", "eac3", "mp3", "alac", "flac", "pcm_s16le", "pcm_s24le"}
        ),
        preferred_audio_codecs=frozenset({"aac"}),
        source_url=APPLE_SUPPORT_SOURCES["AppleTV6,2"],
    ),
    "AppleTV11,1": CapabilityProfile(
        name="Apple TV 4K (2nd generation)",
        model_hint="AppleTV11,1",
        supported_containers=frozenset({".mp4", ".m4v", ".mov"}),
        video_rules=(
            VideoRule(
                codec="h264",
                max_width=1920,
                max_height=1080,
                max_fps=60.0,
                allowed_profiles=frozenset({"Baseline", "Main", "High"}),
                preferred_pix_fmts=frozenset({"yuv420p"}),
            ),
            VideoRule(
                codec="hevc",
                max_width=3840,
                max_height=2160,
                max_fps=60.0,
                allowed_profiles=frozenset({"Main", "Main 10"}),
                preferred_pix_fmts=frozenset({"yuv420p", "yuv420p10le"}),
            ),
        ),
        supported_audio_codecs=frozenset(
            {"aac", "ac3", "eac3", "mp3", "alac", "flac", "pcm_s16le", "pcm_s24le"}
        ),
        preferred_audio_codecs=frozenset({"aac"}),
        source_url=APPLE_SUPPORT_SOURCES["AppleTV11,1"],
    ),
    "AppleTV14,1": CapabilityProfile(
        name="Apple TV 4K (3rd generation)",
        model_hint="AppleTV14,1",
        supported_containers=frozenset({".mp4", ".m4v", ".mov"}),
        video_rules=(
            VideoRule(
                codec="h264",
                max_width=1920,
                max_height=1080,
                max_fps=60.0,
                allowed_profiles=frozenset({"Baseline", "Main", "High"}),
                preferred_pix_fmts=frozenset({"yuv420p"}),
            ),
            VideoRule(
                codec="hevc",
                max_width=3840,
                max_height=2160,
                max_fps=60.0,
                allowed_profiles=frozenset({"Main", "Main 10"}),
                preferred_pix_fmts=frozenset({"yuv420p", "yuv420p10le"}),
            ),
        ),
        supported_audio_codecs=frozenset(
            {"aac", "ac3", "eac3", "mp3", "alac", "flac", "pcm_s16le", "pcm_s24le"}
        ),
        preferred_audio_codecs=frozenset({"aac"}),
        source_url=APPLE_SUPPORT_SOURCES["AppleTV14,1"],
    ),
}


GENERIC_PROFILES = {
    DeviceModel.Gen4K: PROFILES["AppleTV6,2"],
    DeviceModel.AppleTV4KGen2: PROFILES["AppleTV11,1"],
    DeviceModel.AppleTV4KGen3: PROFILES["AppleTV14,1"],
    DeviceModel.Gen4: PROFILES["AppleTV5,3"],
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Inspect Apple TV AirPlay compatibility, pair locally, prepare video "
            "with ffmpeg, and start playback with pyatv."
        )
    )
    parser.add_argument(
        "--storage",
        default=DEFAULT_STORAGE,
        help=f"pyatv settings file to use (default: {DEFAULT_STORAGE})",
    )
    parser.add_argument(
        "--scan-timeout",
        type=int,
        default=5,
        help="mDNS scan timeout in seconds (default: 5)",
    )

    subparsers = parser.add_subparsers(dest="command", required=True)

    scan_parser = subparsers.add_parser("scan", help="scan for Apple TVs")
    add_selector_args(scan_parser)

    pair_parser = subparsers.add_parser("pair", help="pair with a device for AirPlay")
    add_selector_args(pair_parser)
    pair_parser.add_argument(
        "--protocol",
        choices=["airplay", "raop", "companion", "mrp"],
        default="airplay",
        help="protocol to pair (default: airplay)",
    )
    pair_parser.add_argument(
        "--remote-name",
        default=DEFAULT_REMOTE_NAME,
        help=f"name presented during pairing (default: {DEFAULT_REMOTE_NAME})",
    )

    inspect_parser = subparsers.add_parser(
        "inspect",
        help="inspect Apple TV capability profile and optionally a local media file",
    )
    add_selector_args(inspect_parser)
    add_subtitle_args(inspect_parser)
    inspect_parser.add_argument("path", nargs="?", help="media file to inspect")

    prepare_parser = subparsers.add_parser(
        "prepare", help="prepare a local media file for safer AirPlay playback"
    )
    add_selector_args(prepare_parser)
    add_subtitle_args(prepare_parser)
    prepare_parser.add_argument("path", help="source media file")
    prepare_parser.add_argument(
        "--output",
        help="prepared output path (default: source stem + .mp4 or .airplay)",
    )
    prepare_parser.add_argument(
        "--overwrite",
        action="store_true",
        help="overwrite the output file if it exists",
    )

    stream_parser = subparsers.add_parser(
        "stream", help="inspect, optionally prepare, then start playback"
    )
    add_selector_args(stream_parser)
    add_subtitle_args(stream_parser)
    stream_parser.add_argument("path", help="source media file")
    stream_parser.add_argument(
        "--output",
        help="prepared output path if conversion is needed (.mp4 or .airplay)",
    )
    stream_parser.add_argument(
        "--no-prepare",
        action="store_true",
        help="fail instead of preparing the file when direct play is not supported",
    )
    stream_parser.add_argument(
        "--overwrite",
        action="store_true",
        help="overwrite a prepared output file if it exists",
    )
    stream_parser.add_argument(
        "--position",
        type=int,
        default=0,
        help="start position in seconds (default: 0)",
    )

    play_parser = subparsers.add_parser(
        "play",
        help="search/download subtitles, prepare a local MP4, and start playback",
    )
    add_selector_args(play_parser)
    play_parser.add_argument("path", help="source media file")
    play_parser.add_argument(
        "--output",
        help="prepared output path (default: source stem + .mp4 or .airplay)",
    )
    play_parser.add_argument(
        "--overwrite",
        action="store_true",
        help="overwrite the prepared output file if it exists",
    )
    play_parser.add_argument(
        "--position",
        type=int,
        default=0,
        help="start position in seconds (default: 0)",
    )
    play_parser.add_argument(
        "--api-key",
        default=default_opensubtitles_api_key(),
        help="OpenSubtitles API key to use",
    )
    play_parser.add_argument(
        "--subtitle-group",
        action="append",
        default=[],
        help=(
            "language bucket and count in LANG:COUNT form; repeat as needed. "
            "Built-in buckets: en, pt (pt-BR then pt-PT), pt-br, pt-pt. "
            "Default: en:1 and pt:1"
        ),
    )
    play_parser.add_argument(
        "--skip-subtitles",
        action="store_true",
        help="do not search/download subtitles; only prepare and play",
    )

    subtitles_parser = subparsers.add_parser(
        "subtitles",
        help="search OpenSubtitles by parsed filename and print the top matches",
    )
    subtitles_parser.add_argument("path", help="source media file")
    subtitles_parser.add_argument(
        "--api-key",
        default=default_opensubtitles_api_key(),
        help="OpenSubtitles API key to use",
    )
    subtitles_parser.add_argument(
        "--limit",
        type=int,
        default=5,
        help="results to show per language bucket (default: 5)",
    )
    return parser.parse_args()


def add_selector_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--id", help="device identifier")
    parser.add_argument("--name", help="device name")
    parser.add_argument("--address", help="device IPv4 address")


def add_subtitle_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--subtitles",
        choices=["auto", "none"],
        default="auto",
        help=(
            "when preparing for playback, carry the selected text subtitle into the "
            "prepared output (default: auto)"
        ),
    )
    parser.add_argument(
        "--subtitle-index",
        type=int,
        default=0,
        help="subtitle stream ordinal to use when --subtitles=auto (default: 0)",
    )
    parser.add_argument(
        "--subtitle-file",
        help=(
            "external subtitle file to carry into the prepared output; if omitted, "
            "auto-detects <video-stem>.srt"
        ),
    )


def require_path(path_str: str) -> Path:
    path = Path(path_str).expanduser().resolve()
    if not path.exists():
        raise SystemExit(f"file not found: {path}")
    return path


def normalize_profile(profile: str | None) -> str | None:
    return profile.strip() if profile else None


def parse_fraction(raw: str | None) -> float | None:
    if not raw or raw in {"0/0", "N/A"}:
        return None
    numerator, denominator = raw.split("/", 1)
    try:
        num = float(numerator)
        den = float(denominator)
    except ValueError:
        return None
    if den == 0:
        return None
    return num / den


def ffprobe_media(path: Path) -> MediaProbe:
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-print_format",
        "json",
        "-show_format",
        "-show_streams",
        str(path),
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    payload = json.loads(result.stdout)

    streams = payload.get("streams", [])
    video = None
    audio = None
    subtitles: list[StreamInfo] = []
    for stream in streams:
        tags = stream.get("tags", {}) or {}
        info = StreamInfo(
            index=stream.get("index", -1),
            codec_name=stream.get("codec_name", "unknown"),
            codec_type=stream.get("codec_type", "unknown"),
            profile=normalize_profile(stream.get("profile")),
            width=stream.get("width"),
            height=stream.get("height"),
            pix_fmt=stream.get("pix_fmt"),
            avg_frame_rate=parse_fraction(stream.get("avg_frame_rate")),
            channels=stream.get("channels"),
            codec_tag_string=stream.get("codec_tag_string"),
            language=tags.get("language"),
            title=tags.get("title"),
        )
        if info.codec_type == "video" and video is None:
            video = info
        elif info.codec_type == "audio" and audio is None:
            audio = info
        elif info.codec_type == "subtitle":
            subtitles.append(info)

    format_payload = payload.get("format", {})
    duration = None
    if "duration" in format_payload:
        try:
            duration = float(format_payload["duration"])
        except (TypeError, ValueError):
            duration = None

    format_names = tuple(
        item.strip() for item in format_payload.get("format_name", "").split(",") if item
    )
    return MediaProbe(
        path=path,
        format_names=format_names,
        duration_seconds=duration,
        video=video,
        audio=audio,
        subtitles=tuple(subtitles),
    )


def ffprobe_keyframes(path: Path) -> list[float]:
    cmd = [
        "ffprobe",
        "-v",
        "error",
        "-select_streams",
        "v:0",
        "-skip_frame",
        "nokey",
        "-show_entries",
        "frame=best_effort_timestamp_time",
        "-of",
        "json",
        str(path),
    ]
    result = subprocess.run(cmd, capture_output=True, text=True, check=True)
    payload = json.loads(result.stdout)
    keyframes: list[float] = []
    for frame in payload.get("frames", []):
        raw = frame.get("best_effort_timestamp_time")
        if raw is None:
            continue
        try:
            value = float(raw)
        except (TypeError, ValueError):
            continue
        if not keyframes or value > keyframes[-1] + 0.001:
            keyframes.append(value)
    return keyframes


def normalize_filename_query(source: Path) -> ParsedQuery:
    name = source.stem
    normalized = re.sub(r"[\[\(\{].*?[\]\)\}]", " ", name)
    normalized = normalized.replace("_", " ").replace(".", " ").replace("-", " ")
    normalized = re.sub(r"\s+", " ", normalized).strip()

    episode_match = re.search(r"\bS(\d{1,2})E(\d{1,2})\b", normalized, re.IGNORECASE)
    year_match = re.search(r"\b(19\d{2}|20\d{2})\b", normalized)

    if episode_match:
        title_part = normalized[: episode_match.start()].strip()
        query = title_part or normalized
        return ParsedQuery(
            query=query,
            media_type="episode",
            season_number=int(episode_match.group(1)),
            episode_number=int(episode_match.group(2)),
            year=None,
            original_name=name,
        )

    tokens = normalized.split()
    kept_tokens: list[str] = []
    year: int | None = None
    for token in tokens:
        lowered = token.lower()
        if re.fullmatch(r"(19\d{2}|20\d{2})", token):
            year = int(token)
            break
        if lowered in VIDEO_FILENAME_TOKENS:
            break
        kept_tokens.append(token)
    query = " ".join(kept_tokens) or normalized
    if year is None and year_match:
        year = int(year_match.group(1))
    return ParsedQuery(
        query=query,
        media_type="movie",
        season_number=None,
        episode_number=None,
        year=year,
        original_name=name,
    )


def fps_matches(candidate_fps: float | None, media_fps: float | None) -> bool:
    if candidate_fps is None or media_fps is None:
        return False
    return abs(candidate_fps - media_fps) <= 0.02


def normalize_release_text(value: str) -> str:
    normalized = value.rsplit(".", 1)[0]
    normalized = normalized.lower()
    normalized = re.sub(r"[\[\(\{].*?[\]\)\}]", " ", normalized)
    normalized = normalized.replace("_", " ").replace(".", " ").replace("-", " ")
    normalized = re.sub(r"[^a-z0-9]+", " ", normalized)
    return re.sub(r"\s+", " ", normalized).strip()


def release_match_tuple(source_name: str, candidate: SubtitleCandidate) -> tuple[int, int, int, int]:
    source_text = normalize_release_text(source_name)
    candidate_text = normalize_release_text(candidate.release or candidate.file_name)
    if not source_text or not candidate_text:
        return (0, 0, 0, 0)

    source_tokens = source_text.split()
    candidate_tokens = candidate_text.split()
    source_set = set(source_tokens)
    candidate_set = set(candidate_tokens)

    overlap = len(source_set & candidate_set)
    exactish = int(source_text in candidate_text or candidate_text in source_text)
    missing = len(source_set - candidate_set)
    ratio = int(SequenceMatcher(None, source_text, candidate_text).ratio() * 1000)
    return (exactish, overlap, ratio, -missing)


def subtitle_candidate_sort_key(
    source_name: str,
    candidate: SubtitleCandidate,
    *,
    language_preference: int = 0,
) -> tuple[int, int, int, int, int, int, int]:
    exactish, overlap, ratio, missing_penalty = release_match_tuple(source_name, candidate)
    trusted = 1 if candidate.trusted else 0
    return (
        exactish,
        overlap,
        ratio,
        trusted,
        -language_preference,
        candidate.download_count,
        candidate.new_download_count,
    )


def parse_subtitle_groups(raw_specs: Sequence[str]) -> list[tuple[str, int]]:
    if not raw_specs:
        return [("en", 1), ("pt", 1)]
    parsed: list[tuple[str, int]] = []
    for spec in raw_specs:
        if ":" not in spec:
            raise SystemExit(f"invalid subtitle group {spec!r}; expected LANG:COUNT")
        language, count_raw = spec.split(":", 1)
        language = language.strip().lower()
        try:
            count = int(count_raw)
        except ValueError as error:
            raise SystemExit(f"invalid subtitle group count in {spec!r}") from error
        if count < 0:
            raise SystemExit(f"subtitle group count must be >= 0 in {spec!r}")
        parsed.append((language, count))
    return parsed


def opensubtitles_search(parsed: ParsedQuery, api_key: str) -> dict[str, Any]:
    params: dict[str, Any] = {
        "query": parsed.query,
        "languages": "en,pt-br,pt-pt",
        "order_by": "download_count",
        "order_direction": "desc",
        "page": 1,
    }
    if parsed.media_type == "episode":
        params["type"] = "episode"
        params["season_number"] = parsed.season_number
        params["episode_number"] = parsed.episode_number
    elif parsed.year is not None:
        params["year"] = parsed.year

    request = urlrequest.Request(
        f"{OPENSUBTITLES_ENDPOINT}/subtitles?{urlparse.urlencode(params)}",
        headers={
            "Api-Key": api_key,
            "User-Agent": DEFAULT_OPENSUBTITLES_USER_AGENT,
            "Accept": "application/json",
        },
    )
    try:
        ssl_context = ssl.create_default_context(cafile=certifi.where())
        with urlrequest.urlopen(request, timeout=20, context=ssl_context) as response:
            payload = response.read().decode("utf-8")
    except urlerror.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise SystemExit(f"OpenSubtitles request failed: HTTP {error.code}\n{detail}") from error
    except urlerror.URLError as error:
        raise SystemExit(f"OpenSubtitles request failed: {error}") from error
    return json.loads(payload)


def subtitle_candidates_from_payload(payload: dict[str, Any]) -> list[SubtitleCandidate]:
    candidates: list[SubtitleCandidate] = []
    for item in payload.get("data", []):
        attributes = item.get("attributes", {})
        files = attributes.get("files") or []
        if not files:
            continue
        file_entry = files[0]
        fps = attributes.get("fps")
        try:
            parsed_fps = float(fps) if fps not in (None, "") else None
        except (TypeError, ValueError):
            parsed_fps = None
        uploader = attributes.get("uploader", {}) or {}
        candidates.append(
            SubtitleCandidate(
                subtitle_id=str(attributes.get("subtitle_id") or item.get("id")),
                file_id=int(file_entry["file_id"]),
                language=str(attributes.get("language") or ""),
                fps=parsed_fps,
                download_count=int(attributes.get("download_count") or 0),
                new_download_count=int(attributes.get("new_download_count") or 0),
                trusted=bool(attributes.get("from_trusted")),
                hearing_impaired=bool(attributes.get("hearing_impaired")),
                release=str(attributes.get("release") or ""),
                file_name=str(file_entry.get("file_name") or ""),
                url=str(attributes.get("url") or ""),
                uploader=str(uploader.get("name") or "unknown"),
            )
        )
    return candidates


def sort_portuguese_candidates(
    candidates: Sequence[SubtitleCandidate],
    source_name: str,
) -> list[SubtitleCandidate]:
    def key(candidate: SubtitleCandidate) -> tuple[int, int, int, int, int, int, int]:
        language = candidate.language.lower()
        preference = 2
        if language == "pt-br":
            preference = 0
        elif language == "pt-pt":
            preference = 1
        return subtitle_candidate_sort_key(
            source_name,
            candidate,
            language_preference=preference,
        )

    return sorted(candidates, key=key, reverse=True)


def select_candidates_for_groups(
    candidates: Sequence[SubtitleCandidate],
    media_fps: float | None,
    groups: Sequence[tuple[str, int]],
    source_name: str,
) -> list[SubtitleCandidate]:
    exact_fps = [candidate for candidate in candidates if fps_matches(candidate.fps, media_fps)]
    selected: list[SubtitleCandidate] = []
    seen_file_ids: set[int] = set()

    def ranked(items: Sequence[SubtitleCandidate]) -> list[SubtitleCandidate]:
        return sorted(
            items,
            key=lambda item: subtitle_candidate_sort_key(source_name, item),
            reverse=True,
        )

    for language, count in groups:
        if count == 0:
            continue
        lowered = language.lower()
        if lowered == "en":
            pool = ranked(
                [candidate for candidate in exact_fps if candidate.language.lower().startswith("en")]
            )
        elif lowered == "pt":
            pool = sort_portuguese_candidates(
                [
                    candidate
                    for candidate in exact_fps
                    if candidate.language.lower() in {"pt-br", "pt-pt"}
                ],
                source_name,
            )
        else:
            pool = ranked(
                [candidate for candidate in exact_fps if candidate.language.lower() == lowered]
            )
        added = 0
        for candidate in pool:
            if candidate.file_id in seen_file_ids:
                continue
            selected.append(candidate)
            seen_file_ids.add(candidate.file_id)
            added += 1
            if added >= count:
                break
    return selected


def opensubtitles_download(candidate: SubtitleCandidate, api_key: str, target_dir: Path) -> DownloadedSubtitle:
    payload = json.dumps({"file_id": candidate.file_id, "sub_format": "srt"}).encode("utf-8")
    request = urlrequest.Request(
        f"{OPENSUBTITLES_ENDPOINT}/download",
        data=payload,
        method="POST",
        headers={
            "Api-Key": api_key,
            "User-Agent": DEFAULT_OPENSUBTITLES_USER_AGENT,
            "Accept": "*/*",
            "Content-Type": "application/json",
        },
    )
    ssl_context = ssl.create_default_context(cafile=certifi.where())
    try:
        with urlrequest.urlopen(request, timeout=20, context=ssl_context) as response:
            meta = json.loads(response.read().decode("utf-8"))
    except urlerror.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise SystemExit(
            f"OpenSubtitles download failed for file_id={candidate.file_id}: "
            f"HTTP {error.code}\n{detail}"
        ) from error
    except urlerror.URLError as error:
        raise SystemExit(
            f"OpenSubtitles download failed for file_id={candidate.file_id}: {error}"
        ) from error

    file_name = str(meta.get("file_name") or candidate.file_name or f"{candidate.file_id}.srt")
    safe_name = re.sub(r"[^A-Za-z0-9._-]+", "_", file_name).strip("._") or f"{candidate.file_id}.srt"
    if not safe_name.lower().endswith(".srt"):
        safe_name += ".srt"
    target_path = target_dir / safe_name
    download_request = urlrequest.Request(
        str(meta["link"]),
        headers={"User-Agent": DEFAULT_OPENSUBTITLES_USER_AGENT, "Accept": "*/*"},
    )
    try:
        with urlrequest.urlopen(download_request, timeout=30, context=ssl_context) as response:
            target_path.write_bytes(response.read())
    except urlerror.HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise SystemExit(
            f"OpenSubtitles file fetch failed for file_id={candidate.file_id}: "
            f"HTTP {error.code}\n{detail}"
        ) from error
    except urlerror.URLError as error:
        raise SystemExit(
            f"OpenSubtitles file fetch failed for file_id={candidate.file_id}: {error}"
        ) from error
    return DownloadedSubtitle(candidate=candidate, path=target_path)


def build_lazy_segments(duration_seconds: float, keyframes: Sequence[float], target_seconds: float) -> list[SegmentInfo]:
    if duration_seconds <= 0:
        return [SegmentInfo(0, 0.0, 0.1)]

    starts = [0.0]
    cursor = target_seconds
    keyframe_index = 0
    while cursor < duration_seconds - 0.25:
        while keyframe_index < len(keyframes) and keyframes[keyframe_index] < cursor - 0.001:
            keyframe_index += 1
        if keyframe_index >= len(keyframes):
            break
        candidate = keyframes[keyframe_index]
        if candidate <= starts[-1] + 0.25:
            cursor += target_seconds
            continue
        starts.append(candidate)
        cursor = candidate + target_seconds

    segments: list[SegmentInfo] = []
    for index, start in enumerate(starts):
        end = starts[index + 1] if index + 1 < len(starts) else duration_seconds
        if end <= start + 0.05:
            continue
        segments.append(SegmentInfo(index, start, end))
    if not segments:
        segments.append(SegmentInfo(0, 0.0, duration_seconds))
    return segments


def profile_for_device(device: BaseConfig) -> CapabilityProfile | None:
    raw_model = device.device_info.raw_model
    if raw_model and raw_model in PROFILES:
        return PROFILES[raw_model]
    return GENERIC_PROFILES.get(device.device_info.model)


def describe_protocol(service: BaseService) -> str:
    return (
        f"{service.protocol.name.lower()} port={service.port} "
        f"pairing={service.pairing.name.lower()} "
        f"credentials={'yes' if service.credentials else 'no'}"
    )


def device_matches(device: BaseConfig, args: argparse.Namespace) -> bool:
    if args.id and args.id not in device.all_identifiers:
        return False
    if args.name and args.name != device.name:
        return False
    if args.address and args.address != str(device.address):
        return False
    return True


async def load_storage(storage_path: str, loop: asyncio.AbstractEventLoop) -> FileStorage:
    storage = FileStorage(Path(storage_path).resolve().as_posix(), loop)
    await storage.load()
    return storage


async def discover_devices(args: argparse.Namespace) -> list[BaseConfig]:
    loop = asyncio.get_running_loop()
    storage = await load_storage(args.storage, loop)
    hosts = [args.address] if args.address else None
    devices = await pyatv.scan(
        loop,
        timeout=args.scan_timeout,
        hosts=hosts,
        storage=storage,
    )
    if args.command == "scan":
        return [device for device in devices if device_matches(device, args)]
    matched = [device for device in devices if device_matches(device, args)]
    if not matched:
        selector = args.id or args.name or args.address or "selector"
        raise SystemExit(f"no device matched {selector}")
    if len(matched) > 1:
        raise SystemExit("multiple devices matched, narrow the selector with --id")
    return matched


def render_device_summary(device: BaseConfig) -> str:
    profile = profile_for_device(device)
    lines = [
        device.name,
        f"  address: {device.address}",
        f"  identifiers: {', '.join(device.all_identifiers)}",
        f"  model: {device.device_info.model_str}",
        f"  raw model: {device.device_info.raw_model or 'unknown'}",
        f"  os: {device.device_info}",
    ]
    if profile:
        lines.append(f"  capability profile: {profile.name}")
        lines.append(f"  containers: {', '.join(sorted(profile.supported_containers))}")
        lines.append(f"  source: {profile.source_url}")
    else:
        lines.append("  capability profile: unknown")
        lines.append(
            "  source: AirPlay discovery does not publish a codec matrix; "
            "no local profile matched this model."
        )
    lines.append("  services:")
    for service in device.services:
        lines.append(f"    - {describe_protocol(service)}")
    return "\n".join(lines)


def estimate_output_path(source: Path, explicit_output: str | None, kind: str = "mp4") -> Path:
    if explicit_output:
        return Path(explicit_output).expanduser().resolve()
    if kind == "mp4":
        return source.with_suffix(".mp4")
    if kind == "hls":
        return source.with_suffix(".airplay")
    raise ValueError(f"unsupported output kind: {kind}")


def hls_package_entrypoint(package_root: Path) -> Path:
    return package_root / "master.m3u8"


def hls_package_ready(package_root: Path) -> bool:
    master = package_root / "master.m3u8"
    media = package_root / "stream.m3u8"
    init = package_root / "init.mp4"
    if not master.exists() or not media.exists() or not init.exists():
        return False
    return any(package_root.glob("segment_*.m4s"))


def subtitle_display_name(language: str | None, title: str | None, fallback: str) -> str:
    if title:
        return title
    lowered = (language or "").lower()
    if lowered == "pt-br":
        return "Portuguese (Brazil)"
    if lowered == "pt-pt":
        return "Portuguese (Portugal)"
    if lowered.startswith("pt"):
        return "Portuguese"
    if lowered.startswith("en"):
        return "English"
    return fallback


def canonical_language_tag(language: str | None) -> str:
    if not language:
        return "und"
    parts = language.replace("_", "-").split("-")
    if len(parts) == 1:
        return parts[0].lower()
    return f"{parts[0].lower()}-{parts[1].upper()}"


def subtitle_codec_is_text(codec_name: str) -> bool:
    return codec_name in {"subrip", "srt", "ass", "ssa", "webvtt", "text"}


def resolve_external_subtitle_path(source: Path, explicit_path: str | None) -> Path | None:
    if explicit_path:
        return require_path(explicit_path)
    candidate = source.with_suffix(".srt")
    if candidate.exists():
        return candidate.resolve()
    return None


def select_subtitle_stream(
    media: MediaProbe,
    subtitle_mode: str,
    subtitle_index: int,
    external_subtitle_path: Path | None,
) -> SubtitleSelection | None:
    if subtitle_mode == "none":
        return None
    if subtitle_index < 0:
        raise SystemExit("--subtitle-index must be >= 0")
    if external_subtitle_path is not None:
        subtitle_probe = ffprobe_media(external_subtitle_path)
        if not subtitle_probe.subtitles:
            raise SystemExit(f"no subtitle stream found in {external_subtitle_path}")
        subtitle = subtitle_probe.subtitles[0]
        if not subtitle_codec_is_text(subtitle.codec_name):
            return None
        return SubtitleSelection(
            source_kind="external",
            display_name=external_subtitle_path.name,
            codec_name=subtitle.codec_name,
            language=subtitle.language,
            title=subtitle.title,
            input_path=external_subtitle_path,
            map_spec="1:s:0",
        )
    if subtitle_index >= len(media.subtitles):
        return None
    subtitle = media.subtitles[subtitle_index]
    if not subtitle_codec_is_text(subtitle.codec_name):
        return None
    return SubtitleSelection(
        source_kind="embedded",
        display_name=f"embedded stream {subtitle_index}",
        codec_name=subtitle.codec_name,
        language=subtitle.language,
        title=subtitle.title,
        input_path=None,
        map_spec=f"0:s:{subtitle_index}",
    )


def fits_rule(video: StreamInfo, rule: VideoRule) -> tuple[bool, list[str]]:
    issues: list[str] = []
    if video.codec_name != rule.codec:
        issues.append(f"video codec {video.codec_name} != {rule.codec}")
        return False, issues
    if video.profile and video.profile not in rule.allowed_profiles:
        issues.append(
            f"video profile {video.profile} not in {', '.join(sorted(rule.allowed_profiles))}"
        )
    if video.width and video.height:
        if video.width > rule.max_width or video.height > rule.max_height:
            issues.append(
                f"video size {video.width}x{video.height} exceeds "
                f"{rule.max_width}x{rule.max_height}"
            )
    if video.avg_frame_rate and video.avg_frame_rate > rule.max_fps + 0.1:
        issues.append(f"frame rate {video.avg_frame_rate:.3f} exceeds {rule.max_fps:.0f} fps")
    if video.pix_fmt and video.pix_fmt not in rule.preferred_pix_fmts:
        issues.append(
            f"pixel format {video.pix_fmt} not in {', '.join(sorted(rule.preferred_pix_fmts))}"
        )
    return not issues, issues


def assess_compatibility(
    profile: CapabilityProfile,
    media: MediaProbe,
    subtitle_mode: str,
    subtitle_index: int,
    external_subtitle_path: Path | None,
) -> CompatibilityReport:
    issues: list[str] = []
    actions: list[str] = []

    if media.video is None:
        raise SystemExit("no video stream found")

    extension = media.path.suffix.lower()
    container_ok = extension in profile.supported_containers
    if not container_ok:
        issues.append(
            f"container {extension or '(none)'} is outside the safe AirPlay set "
            f"{', '.join(sorted(profile.supported_containers))}"
        )
        actions.append("remux to MP4/M4V/MOV-compatible output")

    matching_rule: VideoRule | None = None
    rule_issues: list[str] = []
    for rule in profile.video_rules:
        ok, candidate_issues = fits_rule(media.video, rule)
        if ok:
            matching_rule = rule
            break
        if media.video.codec_name == rule.codec:
            rule_issues.extend(candidate_issues)

    if matching_rule is None:
        if rule_issues:
            issues.extend(rule_issues)
        else:
            issues.append(f"video codec {media.video.codec_name} is not in the device profile")
        actions.append("transcode video to a compatible profile")

    audio_ok = True
    preferred_audio = True
    if media.audio is None:
        issues.append("no audio stream found")
        actions.append("add a compatible audio track")
        audio_ok = False
        preferred_audio = False
    else:
        if media.audio.codec_name not in profile.supported_audio_codecs:
            issues.append(
                f"audio codec {media.audio.codec_name} is not in the device profile"
            )
            actions.append("transcode audio to AAC-LC")
            audio_ok = False
            preferred_audio = False
        elif media.audio.codec_name not in profile.preferred_audio_codecs:
            actions.append(
                f"audio codec {media.audio.codec_name} is device-supported, "
                "but AAC-LC is the safer AirPlay default"
            )
            preferred_audio = False

    if media.video.codec_name == "hevc" and container_ok and media.video.codec_tag_string != "hvc1":
        issues.append(
            f"HEVC sample entry is {media.video.codec_tag_string or 'unknown'}, "
            "not hvc1"
        )
        actions.append("retag HEVC stream as hvc1 during MP4 remux")
        container_ok = False

    subtitle_requires_prepare = False
    selected_subtitle = select_subtitle_stream(
        media, subtitle_mode, subtitle_index, external_subtitle_path
    )
    if subtitle_mode == "auto":
        if external_subtitle_path is not None:
            if selected_subtitle is None:
                issues.append(
                    f"external subtitle {external_subtitle_path.name} is not safely "
                    "convertible to MP4 text subtitles"
                )
                actions.append("use a plain text .srt or disable subtitles")
            else:
                actions.append(
                    f"convert external subtitle {external_subtitle_path.name} "
                    "to a text subtitle track during preparation"
                )
                subtitle_requires_prepare = True
        elif media.subtitles:
            if subtitle_index >= len(media.subtitles):
                issues.append(
                    f"subtitle stream ordinal {subtitle_index} does not exist "
                    f"(file has {len(media.subtitles)})"
                )
                actions.append("pick a smaller --subtitle-index or use --subtitles none")
            elif selected_subtitle is None:
                issues.append(
                    f"subtitle stream {subtitle_index} codec "
                    f"{media.subtitles[subtitle_index].codec_name} "
                    "is not safely convertible to MP4 text subtitles"
                )
                actions.append("omit subtitles or add burn-in support later")
            else:
                actions.append(
                    f"convert subtitle stream {subtitle_index} "
                    f"({selected_subtitle.codec_name}) to a text subtitle track during preparation"
                )
                if selected_subtitle.codec_name != "mov_text" or not container_ok:
                    subtitle_requires_prepare = True

    direct_play_supported = container_ok and matching_rule is not None and audio_ok
    needs_prepare = not direct_play_supported or not preferred_audio or subtitle_requires_prepare
    output_name = f"{media.path.stem}.mp4"

    ffmpeg_args: list[str] | None = None
    if needs_prepare:
        ffmpeg_args = build_ffmpeg_plan(profile, media, output_name, selected_subtitle)

    return CompatibilityReport(
        profile=profile,
        direct_play_supported=direct_play_supported,
        needs_prepare=needs_prepare,
        preferred_output_name=output_name,
        issues=issues,
        actions=actions,
        ffmpeg_args=ffmpeg_args,
        selected_subtitle=selected_subtitle,
        selected_subtitle_mode=subtitle_mode,
    )


def build_ffmpeg_plan(
    profile: CapabilityProfile,
    media: MediaProbe,
    output_name: str,
    selected_subtitle: SubtitleSelection | None,
) -> list[str]:
    if media.video is None:
        raise SystemExit("no video stream found")

    video_copy_ok = False
    for rule in profile.video_rules:
        fits, _ = fits_rule(media.video, rule)
        if fits:
            video_copy_ok = True
            break

    args = ["ffmpeg", "-i", str(media.path)]
    if selected_subtitle is not None and selected_subtitle.input_path is not None:
        args.extend(["-i", str(selected_subtitle.input_path)])
    args.extend(["-map", "0:v:0", "-map", "0:a:0"])
    if selected_subtitle is not None:
        args.extend(["-map", selected_subtitle.map_spec])

    if video_copy_ok:
        args.extend(["-c:v", "copy"])
        if media.video.codec_name == "hevc":
            args.extend(["-tag:v", "hvc1"])
    else:
        target_width = media.video.width or 1920
        target_height = media.video.height or 1080
        if profile.model_hint == "AppleTV5,3" and (
            target_width > 1920 or target_height > 1080
        ):
            args.extend(["-vf", "scale=1920:1080:force_original_aspect_ratio=decrease"])
        args.extend(
            [
                "-c:v",
                "libx264",
                "-pix_fmt",
                "yuv420p",
                "-profile:v",
                "high",
                "-level:v",
                "4.2",
                "-crf",
                "20",
                "-preset",
                "medium",
            ]
        )

    args.extend(["-c:a", "aac", "-ac", "2", "-b:a", "192k"])
    if selected_subtitle is not None:
        args.extend(["-c:s", "mov_text"])
    args.extend(["-movflags", "+faststart", output_name])
    return args


def build_ffmpeg_plan_with_downloaded_subtitles(
    profile: CapabilityProfile,
    media: MediaProbe,
    output_name: str,
    subtitles: Sequence[DownloadedSubtitle],
) -> list[str]:
    if media.video is None:
        raise SystemExit("no video stream found")

    video_copy_ok = False
    for rule in profile.video_rules:
        fits, _ = fits_rule(media.video, rule)
        if fits:
            video_copy_ok = True
            break

    args = ["ffmpeg", "-i", str(media.path)]
    for subtitle in subtitles:
        args.extend(["-i", str(subtitle.path)])
    args.extend(["-map", "0:v:0", "-map", "0:a:0"])
    for index, _subtitle in enumerate(subtitles, start=1):
        args.extend(["-map", f"{index}:0"])

    if video_copy_ok:
        args.extend(["-c:v", "copy"])
        if media.video.codec_name == "hevc":
            args.extend(["-tag:v", "hvc1"])
    else:
        args.extend(
            [
                "-c:v",
                "libx264",
                "-pix_fmt",
                "yuv420p",
                "-profile:v",
                "high",
                "-level:v",
                "4.2",
                "-crf",
                "20",
                "-preset",
                "medium",
            ]
        )

    args.extend(["-c:a", "aac", "-ac", "2", "-b:a", "192k", "-c:s", "mov_text"])
    for index, subtitle in enumerate(subtitles):
        args.extend(["-metadata:s:s:" + str(index), f"language={subtitle.candidate.language.lower()}"])
        title = subtitle.candidate.release or subtitle.candidate.file_name
        if title:
            args.extend(["-metadata:s:s:" + str(index), f"title={title}"])
    args.extend(["-movflags", "+faststart", output_name])
    return args


def build_ffmpeg_hls_args(
    profile: CapabilityProfile,
    media: MediaProbe,
    output_dir: Path,
) -> list[str]:
    if media.video is None or media.audio is None:
        raise SystemExit("video and audio streams are required for HLS preparation")

    video_copy_ok = False
    for rule in profile.video_rules:
        fits, _ = fits_rule(media.video, rule)
        if fits:
            video_copy_ok = True
            break

    args = [
        "ffmpeg",
        "-y",
        "-i",
        str(media.path),
        "-map",
        "0:v:0",
        "-map",
        "0:a:0",
    ]

    if video_copy_ok:
        args.extend(["-c:v", "copy"])
        if media.video.codec_name == "hevc":
            args.extend(["-tag:v", "hvc1"])
    else:
        target_width = media.video.width or 1920
        target_height = media.video.height or 1080
        if profile.model_hint == "AppleTV5,3" and (
            target_width > 1920 or target_height > 1080
        ):
            args.extend(["-vf", "scale=1920:1080:force_original_aspect_ratio=decrease"])
        args.extend(
            [
                "-c:v",
                "libx264",
                "-pix_fmt",
                "yuv420p",
                "-profile:v",
                "high",
                "-level:v",
                "4.2",
                "-crf",
                "20",
                "-preset",
                "medium",
            ]
        )

    args.extend(
        [
            "-c:a",
            "aac",
            "-ac",
            "2",
            "-b:a",
            "192k",
            "-f",
            "hls",
            "-hls_time",
            "6",
            "-hls_playlist_type",
            "vod",
            "-hls_list_size",
            "0",
            "-hls_flags",
            "independent_segments",
            "-hls_segment_type",
            "fmp4",
            "-hls_fmp4_init_filename",
            "init.mp4",
            "-hls_segment_filename",
            str(output_dir / "segment_%05d.m4s"),
            str(output_dir / "stream.m3u8"),
        ]
    )
    return args


def build_ffmpeg_webvtt_args(
    source_media: Path,
    subtitle_map_spec: str,
    output_path: Path,
    extra_inputs: Sequence[Path] = (),
) -> list[str]:
    args = ["ffmpeg", "-y", "-i", str(source_media)]
    for extra_input in extra_inputs:
        args.extend(["-i", str(extra_input)])
    args.extend(["-map", subtitle_map_spec, "-c:s", "webvtt", str(output_path)])
    return args


def write_subtitle_playlist(playlist_path: Path, vtt_name: str, duration_seconds: float) -> None:
    target_duration = max(1, math.ceil(duration_seconds))
    playlist_path.write_text(
        "\n".join(
            [
                "#EXTM3U",
                "#EXT-X-VERSION:3",
                f"#EXT-X-TARGETDURATION:{target_duration}",
                "#EXT-X-PLAYLIST-TYPE:VOD",
                "#EXT-X-MEDIA-SEQUENCE:0",
                f"#EXTINF:{duration_seconds:.3f},",
                vtt_name,
                "#EXT-X-ENDLIST",
                "",
            ]
        ),
        encoding="utf-8",
    )


def write_master_playlist(
    package_root: Path,
    media: MediaProbe,
    subtitles: Sequence[HlsSubtitleTrack],
) -> None:
    bandwidth = 3_200_000 if media.audio is not None else 2_800_000
    average_bandwidth = 2_400_000 if media.audio is not None else 2_200_000
    lines = ["#EXTM3U", "#EXT-X-VERSION:7"]
    if subtitles:
        language_counts: dict[str, int] = {}
        unique_names: set[str] = set()
        for track in subtitles:
            language_counts[track.language] = language_counts.get(track.language, 0) + 1
        for track in subtitles:
            default_flag = "YES" if track.default else "NO"
            autoselect_flag = (
                "YES"
                if track.default or language_counts.get(track.language, 0) == 1
                else "NO"
            )
            name = track.title
            if name in unique_names:
                suffix = 2
                while f"{track.title} ({suffix})" in unique_names:
                    suffix += 1
                name = f"{track.title} ({suffix})"
            unique_names.add(name)
            lines.append(
                "#EXT-X-MEDIA:"
                f"TYPE=SUBTITLES,GROUP-ID=\"subs\",NAME=\"{name}\","
                f"LANGUAGE=\"{track.language}\",AUTOSELECT={autoselect_flag},DEFAULT={default_flag},"
                f"URI=\"{track.playlist_name}\""
            )
    stream_inf = (
        "#EXT-X-STREAM-INF:"
        f"BANDWIDTH={bandwidth},AVERAGE-BANDWIDTH={average_bandwidth}"
    )
    if media.video and media.video.width and media.video.height:
        stream_inf += f",RESOLUTION={media.video.width}x{media.video.height}"
    if subtitles:
        stream_inf += ',SUBTITLES="subs"'
    lines.extend([stream_inf, "stream.m3u8", ""])
    (package_root / "master.m3u8").write_text("\n".join(lines), encoding="utf-8")


def prepare_hls_package(
    profile: CapabilityProfile,
    media: MediaProbe,
    output_dir: Path,
    *,
    selected_subtitle: SubtitleSelection | None = None,
    downloaded_subtitles: Sequence[DownloadedSubtitle] = (),
    overwrite: bool = False,
) -> None:
    if output_dir.exists():
        if overwrite:
            shutil.rmtree(output_dir)
        elif not hls_package_ready(output_dir):
            raise SystemExit(
                f"output already exists but is not a ready HLS package: {output_dir}\n"
                "pass --overwrite to replace it"
            )
        else:
            return

    output_dir.mkdir(parents=True, exist_ok=True)
    run_ffmpeg(
        build_ffmpeg_hls_args(profile, media, output_dir),
        duration_seconds=media.duration_seconds,
        label="prepare",
    )

    subtitle_tracks: list[HlsSubtitleTrack] = []
    duration_seconds = media.duration_seconds or 1.0
    subtitle_jobs: list[tuple[list[str], HlsSubtitleTrack]] = []

    if selected_subtitle is not None:
        language = canonical_language_tag(selected_subtitle.language)
        title = subtitle_display_name(language, selected_subtitle.title, "Subtitle 1")
        track = HlsSubtitleTrack(
            language=language,
            title=title,
            vtt_name="subtitle_00.vtt",
            playlist_name="subtitle_00.m3u8",
            default=True,
        )
        extra_inputs = [selected_subtitle.input_path] if selected_subtitle.input_path is not None else []
        subtitle_jobs.append(
            (
                build_ffmpeg_webvtt_args(
                    media.path,
                    selected_subtitle.map_spec,
                    output_dir / track.vtt_name,
                    extra_inputs=extra_inputs,
                ),
                track,
            )
        )

    for index, subtitle in enumerate(downloaded_subtitles, start=len(subtitle_jobs)):
        language = canonical_language_tag(subtitle.candidate.language)
        fallback = f"Subtitle {index + 1}"
        title = subtitle_display_name(
            language,
            subtitle.candidate.release or subtitle.candidate.file_name,
            fallback,
        )
        track = HlsSubtitleTrack(
            language=language,
            title=title,
            vtt_name=f"subtitle_{index:02d}.vtt",
            playlist_name=f"subtitle_{index:02d}.m3u8",
            default=index == 0,
        )
        subtitle_jobs.append(
            (
                ["ffmpeg", "-y", "-i", str(subtitle.path), "-c:s", "webvtt", str(output_dir / track.vtt_name)],
                track,
            )
        )

    for subtitle_index, (args, track) in enumerate(subtitle_jobs, start=1):
        run_ffmpeg(args, label=f"subtitle {subtitle_index}/{len(subtitle_jobs)}")
        write_subtitle_playlist(output_dir / track.playlist_name, track.vtt_name, duration_seconds)
        subtitle_tracks.append(track)

    write_master_playlist(output_dir, media, subtitle_tracks)

def shell_join(argv: Sequence[str]) -> str:
    return " ".join(shlex.quote(part) for part in argv)


def build_ffmpeg_live_args(
    file_args: Sequence[str],
    output_dir: Path,
    include_subtitles: bool,
) -> list[str]:
    live_args = ["ffmpeg", "-re"]
    idx = 1
    while idx < len(file_args) - 1:
        arg = file_args[idx]
        if arg == "-movflags" and idx + 1 < len(file_args) - 1:
            idx += 2
            continue
        if arg == "-c:s" and idx + 1 < len(file_args) - 1:
            live_args.extend(["-c:s", "webvtt"])
            idx += 2
            continue
        live_args.append(arg)
        idx += 1

    live_args.extend(
        [
            "-f",
            "hls",
            "-hls_time",
            "4",
            "-hls_list_size",
            "6",
            "-hls_delete_threshold",
            "2",
            "-hls_flags",
            "delete_segments+independent_segments+append_list+omit_endlist+temp_file",
            "-hls_segment_type",
            "fmp4",
            "-hls_fmp4_init_filename",
            "init.mp4",
            "-hls_segment_filename",
            str(output_dir / "stream_%05d.m4s"),
            "-master_pl_name",
            "master.m3u8",
        ]
    )
    if include_subtitles:
        live_args.extend(
            ["-var_stream_map", "v:0,a:0,s:0,sgroup:subs,sname:Default"]
        )
    live_args.append(str(output_dir / "stream.m3u8"))
    return live_args


async def cmd_scan(args: argparse.Namespace) -> int:
    devices = await discover_devices(args)
    if not devices:
        print("no devices found")
        return 1
    for index, device in enumerate(devices):
        if index:
            print()
        print(render_device_summary(device))
    return 0


async def cmd_pair(args: argparse.Namespace) -> int:
    device = (await discover_devices(args))[0]
    profile = profile_for_device(device)
    if profile:
        print(f"device: {device.name} -> {profile.name}")
    else:
        print(f"device: {device.name}")

    protocol = {
        "airplay": Protocol.AirPlay,
        "raop": Protocol.RAOP,
        "companion": Protocol.Companion,
        "mrp": Protocol.MRP,
    }[args.protocol]

    loop = asyncio.get_running_loop()
    storage = await load_storage(args.storage, loop)
    pairing = await pyatv.pair(
        device,
        protocol,
        loop,
        storage=storage,
        name=args.remote_name,
    )
    try:
        await pairing.begin()
        if pairing.device_provides_pin:
            pin = input("Enter PIN shown on the Apple TV: ").strip()
            pairing.pin(pin)
        else:
            pin = "1234"
            pairing.pin(pin)
            input(
                f'Use PIN {pin} to pair "{args.remote_name}" on the Apple TV, '
                "then press Enter here."
            )
        await pairing.finish()
        if not pairing.has_paired:
            print("pairing failed")
            return 1
        await storage.save()
        print("pairing succeeded")
        print(f"protocol: {args.protocol}")
        print(f"credentials: {pairing.service.credentials}")
        print(f"saved to: {Path(args.storage).resolve()}")
        return 0
    finally:
        await pairing.close()


def print_media_probe(media: MediaProbe) -> None:
    print(f"file: {media.path}")
    print(f"container: {', '.join(media.format_names) or 'unknown'}")
    if media.duration_seconds is not None:
        print(f"duration: {media.duration_seconds:.1f}s")
    if media.video:
        fps = f"{media.video.avg_frame_rate:.3f}" if media.video.avg_frame_rate else "unknown"
        print(
            "video: "
            f"{media.video.codec_name} "
            f"profile={media.video.profile or 'unknown'} "
            f"size={media.video.width or '?'}x{media.video.height or '?'} "
            f"fps={fps} "
            f"pix_fmt={media.video.pix_fmt or 'unknown'} "
            f"tag={media.video.codec_tag_string or 'unknown'}"
        )
    if media.audio:
        print(
            "audio: "
            f"{media.audio.codec_name} "
            f"channels={media.audio.channels or '?'}"
        )
    if media.subtitles:
        print("subtitles:")
        for ordinal, subtitle in enumerate(media.subtitles):
            label = subtitle.language or "und"
            title = f" title={subtitle.title}" if subtitle.title else ""
            print(
                f"  [{ordinal}] codec={subtitle.codec_name} "
                f"language={label}{title}"
            )


def print_report(report: CompatibilityReport) -> None:
    print(f"profile: {report.profile.name}")
    print("capability source: inferred from scanned model identifier and Apple tech specs")
    if report.profile.source_url:
        print(f"spec url: {report.profile.source_url}")
    print(f"direct play: {'yes' if report.direct_play_supported else 'no'}")
    if report.selected_subtitle_mode == "auto":
        if report.selected_subtitle is not None:
            print(
                "subtitle plan: "
                f"{report.selected_subtitle.display_name} "
                f"({report.selected_subtitle.codec_name}) -> prepared text subtitle track"
            )
        else:
            print("subtitle plan: none")
    if report.issues:
        print("issues:")
        for item in report.issues:
            print(f"  - {item}")
    if report.actions:
        print("recommended actions:")
        for item in report.actions:
            print(f"  - {item}")
    if report.ffmpeg_args:
        print("ffmpeg plan:")
        print(f"  {shell_join(report.ffmpeg_args)}")


async def inspect_selected_device(args: argparse.Namespace) -> tuple[BaseConfig, CapabilityProfile]:
    device = (await discover_devices(args))[0]
    print(render_device_summary(device))
    profile = profile_for_device(device)
    if profile is None:
        raise SystemExit(
            "no capability profile matched the scanned model; "
            "the device can still pair and play, but file compatibility cannot be inferred safely"
        )
    return device, profile


async def cmd_inspect(args: argparse.Namespace) -> int:
    _, profile = await inspect_selected_device(args)
    if not args.path:
        return 0
    print()
    source = require_path(args.path)
    media = ffprobe_media(source)
    external_subtitle_path = resolve_external_subtitle_path(source, args.subtitle_file)
    print_media_probe(media)
    if external_subtitle_path is not None:
        print(f"external subtitle candidate: {external_subtitle_path}")
    report = assess_compatibility(
        profile,
        media,
        args.subtitles,
        args.subtitle_index,
        external_subtitle_path,
    )
    print()
    print_report(report)
    return 0


def ensure_output_allowed(output_path: Path, overwrite: bool) -> None:
    if output_path.exists() and not overwrite:
        raise SystemExit(
            f"output already exists: {output_path}\n"
            "pass --overwrite to replace it"
        )


def format_progress_time(seconds: float) -> str:
    total_seconds = max(0, int(seconds))
    hours, remainder = divmod(total_seconds, 3600)
    minutes, secs = divmod(remainder, 60)
    if hours:
        return f"{hours:d}:{minutes:02d}:{secs:02d}"
    return f"{minutes:02d}:{secs:02d}"


def render_progress_line(
    current_seconds: float | None,
    duration_seconds: float | None,
    speed: str | None,
) -> str:
    width = max(12, min(40, shutil.get_terminal_size((80, 20)).columns - 38))
    percent_text = "--.-%"
    bar = "-" * width
    time_text = "??:??/??:??"

    if current_seconds is not None:
        current_label = format_progress_time(current_seconds)
        if duration_seconds and duration_seconds > 0:
            ratio = max(0.0, min(1.0, current_seconds / duration_seconds))
            filled = min(width, int(ratio * width))
            if 0 < filled < width:
                bar = "=" * (filled - 1) + ">" + "-" * (width - filled)
            elif filled >= width:
                bar = "=" * width
            percent_text = f"{ratio * 100:5.1f}%"
            time_text = f"{current_label}/{format_progress_time(duration_seconds)}"
        else:
            bar = "=" * min(width, max(1, int((current_seconds % width) + 1)))
            percent_text = "  n/a"
            time_text = f"{current_label}/??:??"

    speed_text = speed or "?"
    return f"[{bar}] {percent_text} {time_text} {speed_text}"


def run_ffmpeg(
    args: Sequence[str],
    *,
    duration_seconds: float | None = None,
    label: str = "ffmpeg",
) -> None:
    print(shell_join(args))
    progress_args = list(args)
    if progress_args:
        progress_args = [
            progress_args[0],
            "-hide_banner",
            "-loglevel",
            "error",
            "-progress",
            "pipe:1",
            "-nostats",
            *progress_args[1:],
        ]

    proc = subprocess.Popen(
        progress_args,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
    )

    current_seconds: float | None = 0.0
    speed = "?"
    last_line = ""
    if proc.stdout is not None:
        for raw_line in proc.stdout:
            line = raw_line.strip()
            if not line or "=" not in line:
                continue
            key, value = line.split("=", 1)
            if key == "out_time_us":
                try:
                    current_seconds = max(0.0, int(value) / 1_000_000.0)
                except ValueError:
                    pass
            elif key == "out_time_ms":
                try:
                    current_seconds = max(0.0, int(value) / 1_000_000.0)
                except ValueError:
                    pass
            elif key == "speed":
                speed = value
            elif key == "progress":
                if value == "end" and duration_seconds:
                    current_seconds = duration_seconds
            if sys.stdout.isatty():
                line_text = render_progress_line(current_seconds, duration_seconds, speed)
                sys.stdout.write(f"\r{label}: {line_text}")
                sys.stdout.flush()
                last_line = line_text

    stderr_output = proc.stderr.read() if proc.stderr is not None else ""
    returncode = proc.wait()
    if sys.stdout.isatty() and last_line:
        sys.stdout.write("\n")
        sys.stdout.flush()
    if returncode != 0:
        if stderr_output.strip():
            print(stderr_output.strip(), file=sys.stderr)
        raise SystemExit(returncode)

    if not sys.stdout.isatty():
        print(f"{label}: completed")


async def cmd_prepare(args: argparse.Namespace) -> int:
    _, profile = await inspect_selected_device(args)
    source = require_path(args.path)
    media = ffprobe_media(source)
    external_subtitle_path = resolve_external_subtitle_path(source, args.subtitle_file)
    print()
    print_media_probe(media)
    if external_subtitle_path is not None:
        print(f"external subtitle candidate: {external_subtitle_path}")
    report = assess_compatibility(
        profile,
        media,
        args.subtitles,
        args.subtitle_index,
        external_subtitle_path,
    )
    print()
    print_report(report)
    use_hls = report.selected_subtitle is not None
    if report.ffmpeg_args is None and not use_hls:
        print()
        print("no preparation needed")
        return 0

    print()
    if use_hls:
        output_path = estimate_output_path(source, args.output, kind="hls")
        if hls_package_ready(output_path) and not args.overwrite:
            print(f"reusing prepared HLS package: {output_path}")
        else:
            prepare_hls_package(
                profile,
                media,
                output_path,
                selected_subtitle=report.selected_subtitle,
                overwrite=args.overwrite,
            )
    else:
        output_path = estimate_output_path(source, args.output, kind="mp4")
        ensure_output_allowed(output_path, args.overwrite)
        ffmpeg_args = report.ffmpeg_args[:-1] + [str(output_path)]
        run_ffmpeg(ffmpeg_args, duration_seconds=media.duration_seconds, label="prepare")
    print(f"prepared: {output_path}")
    return 0


async def connect_for_stream(device: BaseConfig, storage_path: str):
    loop = asyncio.get_running_loop()
    storage = await load_storage(storage_path, loop)
    atv = await pyatv.connect(device, loop, storage=storage)
    return atv


async def wait_for_remote_playback(
    atv,
    play_task: asyncio.Task[None],
    *,
    startup_timeout: float = 45.0,
    poll_interval: float = 1.0,
    idle_grace_polls: int = 5,
) -> None:
    loop = asyncio.get_running_loop()
    startup_deadline = loop.time() + startup_timeout
    started = False
    idle_polls = 0
    detached_play_task = False
    last_state = None

    while True:
        if not detached_play_task and play_task.done():
            try:
                await play_task
            except asyncio.CancelledError:
                print("playback control task ended early; checking remote playback state")
                detached_play_task = True
            except Exception:
                if not started:
                    raise
                print("playback control task failed after start; keeping server alive")
                detached_play_task = True
            else:
                if started:
                    return
                detached_play_task = True

        try:
            playing = await atv.metadata.playing()
            state = playing.device_state
        except Exception:
            state = None

        if state != last_state and state is not None:
            print(f"playback state: {state.name.lower()}")
            last_state = state

        if state in {
            pyatv.const.DeviceState.Loading,
            pyatv.const.DeviceState.Playing,
            pyatv.const.DeviceState.Paused,
            pyatv.const.DeviceState.Seeking,
        }:
            started = True
            idle_polls = 0
        elif started and state in {pyatv.const.DeviceState.Idle, pyatv.const.DeviceState.Stopped}:
            idle_polls += 1
            if idle_polls >= idle_grace_polls:
                return
        elif not started and loop.time() >= startup_deadline and detached_play_task:
            raise SystemExit("playback never reached an active state")

        if detached_play_task and started and state is None:
            await asyncio.sleep(poll_interval)
            continue

        await asyncio.sleep(poll_interval)


async def play_with_local_package_server(
    device: BaseConfig,
    storage_path: str,
    package_root: Path,
    entrypoint: str,
    position: int,
) -> None:
    server_address = net.get_local_address_reaching(device.address)
    server = StaticPackageWebServer(package_root, str(server_address), entrypoint)
    await server.start()
    atv = await connect_for_stream(device, storage_path)
    try:
        print(f"serving package: {server.url}")
        play_task = asyncio.create_task(atv.stream.play_url(server.url, position=position))
        try:
            await wait_for_remote_playback(atv, play_task)
        finally:
            if not play_task.done():
                play_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await play_task
    finally:
        atv.close()
        await server.close()


async def cmd_stream(args: argparse.Namespace) -> int:
    device, profile = await inspect_selected_device(args)
    source = require_path(args.path)
    media = ffprobe_media(source)
    external_subtitle_path = resolve_external_subtitle_path(source, args.subtitle_file)
    print()
    print_media_probe(media)
    if external_subtitle_path is not None:
        print(f"external subtitle candidate: {external_subtitle_path}")
    report = assess_compatibility(
        profile,
        media,
        args.subtitles,
        args.subtitle_index,
        external_subtitle_path,
    )
    print()
    print_report(report)

    use_hls = report.selected_subtitle is not None
    stream_url_or_path = str(source)
    package_root: Path | None = None
    if report.ffmpeg_args is not None or use_hls:
        if args.no_prepare:
            raise SystemExit("remux/transcode is required and --no-prepare was set")
        print()
        if use_hls:
            output_path = estimate_output_path(source, args.output, kind="hls")
            if hls_package_ready(output_path) and not args.overwrite:
                print(f"reusing prepared HLS package: {output_path}")
            else:
                print("preparing local HLS package:")
                prepare_hls_package(
                    profile,
                    media,
                    output_path,
                    selected_subtitle=report.selected_subtitle,
                    overwrite=args.overwrite,
                )
            package_root = output_path
        else:
            output_path = estimate_output_path(source, args.output, kind="mp4")
            ffmpeg_args = report.ffmpeg_args[:-1] + [str(output_path)]
            if output_path.exists() and not args.overwrite:
                print(f"reusing prepared file: {output_path}")
            else:
                ensure_output_allowed(output_path, args.overwrite)
                print("preparing local MP4:")
                run_ffmpeg(ffmpeg_args, duration_seconds=media.duration_seconds, label="prepare")
            stream_url_or_path = str(output_path)
    elif args.output:
        print()
        print("note: --output was ignored because direct play is already supported")

    print()
    if package_root is not None:
        print(f"starting playback: {hls_package_entrypoint(package_root)}")
        await play_with_local_package_server(
            device,
            args.storage,
            package_root,
            "master.m3u8",
            args.position,
        )
    else:
        print(f"starting playback: {stream_url_or_path}")
        atv = await connect_for_stream(device, args.storage)
        try:
            try:
                await atv.stream.play_url(stream_url_or_path, position=args.position)
            except asyncio.CancelledError:
                print("playback cancelled")
                return 130
        finally:
            atv.close()
    return 0


async def cmd_play(args: argparse.Namespace) -> int:
    device, profile = await inspect_selected_device(args)
    source = require_path(args.path)
    media = ffprobe_media(source)
    print()
    print_media_probe(media)

    stream_url_or_path = str(source)
    package_root: Path | None = None
    downloaded_subtitles: list[DownloadedSubtitle] = []
    selected: list[SubtitleCandidate] = []

    if not args.skip_subtitles:
            parsed = normalize_filename_query(source)
            groups = parse_subtitle_groups(args.subtitle_group)
            payload = opensubtitles_search(parsed, args.api_key)
            candidates = subtitle_candidates_from_payload(payload)
            selected = select_candidates_for_groups(
                candidates,
                media.video.avg_frame_rate if media.video else None,
                groups,
                source.name,
            )
            print()
            print("selected subtitles:")
            if not selected:
                print("  none")
            for candidate in selected:
                fps = f"{candidate.fps:.3f}" if candidate.fps is not None else "unknown"
                print(
                    f"  - {candidate.language} fps={fps} downloads={candidate.download_count} "
                    f"file_id={candidate.file_id} release={candidate.release or candidate.file_name}"
                )
    if selected:
        output_path = estimate_output_path(source, args.output, kind="hls")
        if hls_package_ready(output_path) and not args.overwrite:
            print()
            print(f"reusing prepared HLS package: {output_path}")
            package_root = output_path
        else:
            with tempfile.TemporaryDirectory(prefix="airplay-subs-") as temp_dir:
                temp_path = Path(temp_dir)
                for candidate in selected:
                    downloaded_subtitles.append(
                        opensubtitles_download(candidate, args.api_key, temp_path)
                    )
                print()
                print("preparing local HLS package with downloaded subtitles:")
                prepare_hls_package(
                    profile,
                    media,
                    output_path,
                    downloaded_subtitles=downloaded_subtitles,
                    overwrite=args.overwrite,
                )
                package_root = output_path
    else:
        report = assess_compatibility(
            profile,
            media,
            "none",
            0,
            None,
        )
        output_path = estimate_output_path(source, args.output, kind="mp4")
        ffmpeg_args = report.ffmpeg_args[:-1] + [str(output_path)] if report.ffmpeg_args else None
        print()
        if ffmpeg_args is None:
            print("source already supports direct play; using original file")
            stream_url_or_path = str(source)
        else:
            if output_path.exists() and not args.overwrite:
                print(f"reusing prepared file: {output_path}")
            else:
                print("preparing local MP4 without subtitles:")
                run_ffmpeg(ffmpeg_args, duration_seconds=media.duration_seconds, label="prepare")
            stream_url_or_path = str(output_path)

    print()
    if package_root is not None:
        print(f"starting playback: {hls_package_entrypoint(package_root)}")
        await play_with_local_package_server(
            device,
            args.storage,
            package_root,
            "master.m3u8",
            args.position,
        )
    else:
        print(f"starting playback: {stream_url_or_path}")
        atv = await connect_for_stream(device, args.storage)
        try:
            try:
                await atv.stream.play_url(stream_url_or_path, position=args.position)
            except asyncio.CancelledError:
                print("playback cancelled")
                return 130
        finally:
            atv.close()
    return 0


def print_subtitle_candidates(
    title: str,
    candidates: Sequence[SubtitleCandidate],
    limit: int,
) -> None:
    print(title)
    if not candidates:
        print("  none")
        return
    for index, candidate in enumerate(candidates[:limit], start=1):
        fps = f"{candidate.fps:.3f}" if candidate.fps is not None else "unknown"
        flags: list[str] = []
        if candidate.trusted:
            flags.append("trusted")
        if candidate.hearing_impaired:
            flags.append("hi")
        flag_text = f" [{' '.join(flags)}]" if flags else ""
        print(
            f"  {index}. lang={candidate.language} fps={fps} "
            f"downloads={candidate.download_count} file_id={candidate.file_id}{flag_text}"
        )
        print(f"     release: {candidate.release or candidate.file_name}")
        print(f"     uploader: {candidate.uploader}")
        print(f"     url: {candidate.url}")


async def cmd_subtitles(args: argparse.Namespace) -> int:
    source = require_path(args.path)
    media = ffprobe_media(source)
    if media.video is None:
        raise SystemExit("no video stream found")
    parsed = normalize_filename_query(source)
    print(f"source: {source}")
    print(f"search mode: filename")
    print(f"query: {parsed.query}")
    print(f"type: {parsed.media_type}")
    if parsed.season_number is not None and parsed.episode_number is not None:
        print(f"season/episode: S{parsed.season_number:02d}E{parsed.episode_number:02d}")
    if parsed.year is not None:
        print(f"year: {parsed.year}")
    if media.video.avg_frame_rate is not None:
        print(f"target fps: {media.video.avg_frame_rate:.3f}")

    payload = opensubtitles_search(parsed, args.api_key)
    candidates = subtitle_candidates_from_payload(payload)
    media_fps = media.video.avg_frame_rate
    exact_fps = [candidate for candidate in candidates if fps_matches(candidate.fps, media_fps)]

    english = [candidate for candidate in exact_fps if candidate.language.lower().startswith("en")]
    portuguese = [
        candidate
        for candidate in exact_fps
        if candidate.language.lower() in {"pt-br", "pt-pt"}
    ]
    english.sort(
        key=lambda item: subtitle_candidate_sort_key(source.name, item),
        reverse=True,
    )
    portuguese = sort_portuguese_candidates(portuguese, source.name)

    print()
    print(f"results fetched: {len(candidates)}")
    print(f"exact fps matches: {len(exact_fps)}")
    print_subtitle_candidates("English", english, args.limit)
    print_subtitle_candidates("Portuguese (pt-BR first, then pt-PT)", portuguese, args.limit)
    return 0


async def run(args: argparse.Namespace) -> int:
    if args.command == "scan":
        return await cmd_scan(args)
    if args.command == "pair":
        return await cmd_pair(args)
    if args.command == "inspect":
        return await cmd_inspect(args)
    if args.command == "prepare":
        return await cmd_prepare(args)
    if args.command == "stream":
        return await cmd_stream(args)
    if args.command == "play":
        return await cmd_play(args)
    if args.command == "subtitles":
        return await cmd_subtitles(args)
    raise SystemExit(f"unknown command: {args.command}")


def main() -> int:
    args = parse_args()
    try:
        return asyncio.run(run(args))
    except KeyboardInterrupt:
        return 130
    except subprocess.CalledProcessError as error:
        if error.stderr:
            print(error.stderr, file=sys.stderr, end="")
        return error.returncode


if __name__ == "__main__":
    raise SystemExit(main())
