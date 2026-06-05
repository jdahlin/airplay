# AirPlay CLI

Local helper around `pyatv`, `ffprobe`, and `ffmpeg` for:

- scanning Apple TVs
- pairing AirPlay credentials into a local `.pyatv.conf`
- inferring codec/container limits from the scanned Apple TV model
- checking a media file against that profile
- preparing a safer cached output when needed
- starting playback with AirPlay

The capability check is inferred from the Apple TV model identifier plus Apple tech specs. AirPlay discovery itself does not advertise a codec/container matrix.

## Requirements

- Python 3.12+
- [`uv`](https://docs.astral.sh/uv/) for dependency management
- `ffmpeg` and `ffprobe` on your `PATH` (e.g. `sudo apt install ffmpeg` on Debian/Ubuntu, `brew install ffmpeg` on macOS)

## Setup

Install the dependencies into a managed virtualenv:

```bash
uv sync
```

(Optional) provide your own OpenSubtitles API key. Copy the example file and fill it in; the tool reads `.env` from the working directory:

```bash
cp .env.example .env
# then edit .env and set OPENSUBTITLES_API_KEY
```

Run the tool with:

```bash
uv run airplay.py --help
```

The first time you use a device, pair it (this writes credentials to a local `.pyatv.conf`):

```bash
uv run airplay.py pair --name <DeviceName>
```

## Common flow

Scan:

```bash
uv run airplay.py scan
```

Pair AirPlay for a specific device:

```bash
uv run airplay.py pair --name Vardagsrum
```

Inspect a file against that Apple TV:

```bash
uv run airplay.py inspect --name Vardagsrum 'Outlander.S08E05.1080p.x265-ELiTE[EZTVx.to].mkv'
```

Inspect with an external sidecar subtitle:

```bash
uv run airplay.py inspect --name Vardagsrum --subtitle-file /path/to/subs.srt 'Outlander.S08E05.1080p.x265-ELiTE[EZTVx.to].mkv'
```

Prepare a safer output:

```bash
uv run airplay.py prepare --name Vardagsrum 'Outlander.S08E05.1080p.x265-ELiTE[EZTVx.to].mkv'
```

Inspect, prepare a cached local output next to the source if needed, and start playback:

```bash
uv run airplay.py stream --name Vardagsrum 'Outlander.S08E05.1080p.x265-ELiTE[EZTVx.to].mkv'
```

One-shot flow: search/download subtitles, prepare cached HLS with WebVTT subtitles, and start playback:

```bash
uv run airplay.py play --name Vardagsrum 'Outlander.S08E05.1080p.x265-ELiTE[EZTVx.to].mkv'
```

Customize subtitle language buckets and counts:

```bash
uv run airplay.py play \
  --name Vardagsrum \
  --subtitle-group en:1 \
  --subtitle-group pt:1 \
  'Outlander.S08E05.1080p.x265-ELiTE[EZTVx.to].mkv'
```

Search OpenSubtitles by parsed filename and print the top English and Portuguese matches with the same FPS:

```bash
uv run airplay.py subtitles 'Outlander.S08E05.1080p.x265-ELiTE[EZTVx.to].mkv'
```

## Notes

- `stream` uses `pyatv`'s AirPlay `play_url` path for video. For direct local-file playback, `pyatv` serves the file over a temporary local HTTP server and tells the Apple TV to pull it.
- If the source is not directly suitable for AirPlay, `stream` prepares a local `.mp4` next to the original file and reuses it on later runs unless `--overwrite` is passed.
- If subtitles are requested, `stream` and `play` prepare a cached static HLS package next to the source, using `fMP4` video/audio segments plus `WebVTT` subtitle tracks, and then serve that package locally during playback.
- The default HLS cache path is `<video-stem>.airplay/`. The default MP4 cache path is `<video-stem>.mp4`.
- For HEVC in MP4, the tool tags the stream as `hvc1` during remux.
- Subtitle handling defaults to `--subtitles auto`. If an explicit `--subtitle-file` is provided, it is preferred. Otherwise the tool auto-detects a same-basename `.srt` sidecar and, failing that, falls back to an embedded text subtitle track.
- Downloaded or selected text subtitles are converted to `WebVTT` for the HLS path. Bitmap subtitles are currently not converted.
- `subtitles` uses the OpenSubtitles REST API with the same API key and user-agent shape used by the IINA OpenSubtitles plugin. It searches by parsed filename, filters to exact FPS matches, then prints the top 5 English results and the top 5 Portuguese results with `pt-BR` preferred over `pt-PT`.
- The default settings file is local to this directory: `.pyatv.conf`.
