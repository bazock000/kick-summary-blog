#!/usr/bin/env python3
"""Summarize a Kick long live-stream archive into a Japanese blog article.

Pipeline (runs in GitHub Actions; heavy work stays out of Muse):
  1. Metadata: yt-dlp --dump-json (no download). When yt-dlp returns
     only a generic title (Kick's own video API answers nothing for a
     VOD id), the video page itself is fetched and its JSON-LD
     VideoObject (+ the embedded getVideo data for the category) fills
     in title / date / duration / streamer / category.
  2. Audio: yt-dlp best audio -> ffmpeg mono 32kbps MP3 -> 30-min chunks.
     ffmpeg silencedetect / volumedetect finds silent gaps and loud peaks.
  3. Analysis: each chunk uploaded to the Gemini Files API, analysed in
     Japanese (timestamped event list). After every chunk, its note is
     saved to notes/<stream>.json, so a later run for the same URL can
     reuse finished chunks instead of analysing them again. The file is
     committed even when the run fails, so a re-run resumes where the
     previous run stopped.
  4. Two-stage writing: "構成作家" (outline) then "編集者" (full article).

  Retries: yt-dlp metadata / download and Gemini file uploads are
  retried (transient errors only; a 402 prepayment error is fatal and
  is never retried).

  DeepL mode (--use-deepl): for a stream in a foreign language,
  chunk notes are written in the language spoken in the audio and then
  translated to Japanese with the DeepL API, so the outline / article
  stages work from Japanese notes exactly as usual. The notes file
  keeps both the original text ("note_source") and the Japanese
  translation ("note"), so a re-run reuses the Japanese note and does
  not pay for the translation again. DeepL API Free allows 500,000
  characters/month; a 10h stream's notes are roughly 10,000-30,000
  characters. The key goes in the DEEPL_API_KEY secret; a key ending
  in ":fx" uses https://api-free.deepl.com, any other key uses
  https://api.deepl.com (DEEPL_API_URL overrides the endpoint).

Provider design (switchable for a later Vertex AI migration):
  - SUMMARIZE_PROVIDER: "gemini_api" (default) or "vertex" (not implemented).
  - GEMINI_API_KEY: Google AI Studio key, from GitHub Secrets.
  - GEMINI_MODEL: writing model for outline + article,
    default "gemini-3.8-flash" (free tier: about 20 requests/day).
  - GEMINI_CHUNK_MODEL: chunk-analysis model,
    default "gemini-3.5-flash-lite" (free tier: about 500 requests/day).
    A 10h stream needs about 20 chunk calls + 2 writing calls, so chunk
    calls use Flash-Lite and only the 2 writing calls use 3.8 Flash.
  - GEMINI_FALLBACK_MODEL: default "gemini-3.5-flash-lite".
  - DEEPL_API_KEY: DeepL API key, from GitHub Secrets (only needed
    with --use-deepl).

Usage:
  python scripts/summarize.py --kick-url <URL> [--output-dir articles]
                               [--notes-dir notes]
                               [--model gemini-3.8-flash]
                               [--chunk-model gemini-3.5-flash-lite]
                               [--use-deepl] [--source-lang EN]
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from zoneinfo import ZoneInfo

PROVIDER = os.environ.get("SUMMARIZE_PROVIDER", "gemini_api").strip().lower()
GEMINI_API_KEY = os.environ.get("GEMINI_API_KEY", "")
PRIMARY_MODEL = os.environ.get("GEMINI_MODEL", "gemini-3.8-flash").strip()
CHUNK_MODEL = os.environ.get(
    "GEMINI_CHUNK_MODEL", "gemini-3.5-flash-lite"
).strip()
FALLBACK_MODEL = os.environ.get(
    "GEMINI_FALLBACK_MODEL", "gemini-3.5-flash-lite"
).strip()
DEEPL_API_KEY = os.environ.get("DEEPL_API_KEY", "").strip()
DEEPL_API_URL = os.environ.get("DEEPL_API_URL", "").strip()

CHUNK_SECONDS = 30 * 60
SILENCE_NOISE_DB = -35
SILENCE_MIN_SECONDS = 5.0
SKIP_IF_SILENT_SECONDS = 1500
MAX_RETRIES = 3
RETRY_BASE_SECONDS = 10.0
METADATA_MAX_RETRIES = 2
DOWNLOAD_MAX_RETRIES = 2
UPLOAD_MAX_RETRIES = 3
DEEPL_MAX_RETRIES = 3
DEEPL_MAX_TEXTS_PER_REQUEST = 50
DEEPL_TARGET_LANG = "JA"

JST = ZoneInfo("Asia/Tokyo")
log = logging.getLogger("summarize")


def fmt_hms(total_seconds: float) -> str:
    """Seconds since stream start -> HH:MM:SS."""
    total = max(0, int(total_seconds))
    h, rem = divmod(total, 3600)
    m, s = divmod(rem, 60)
    return f"{h:02d}:{m:02d}:{s:02d}"


def run_cmd(cmd, *, check=True, capture=True):
    """Run a subprocess, logging the command (never any secret)."""
    log.debug("run: %s", " ".join(cmd))
    result = subprocess.run(cmd, capture_output=capture, text=True, check=False)
    if check and result.returncode != 0:
        raise RuntimeError(
            "command failed (%s): %s\n%s"
            % (result.returncode, " ".join(cmd), (result.stderr or "")[-2000:])
        )
    return result


def which_or_fallback(tool, module):
    """Prefer a binary on PATH, else `python -m <module>`."""
    path = shutil.which(tool)
    if path:
        return [path]
    return [sys.executable, "-m", module]


# ---------------------------------------------------------------------------
# Step 1 - metadata via yt-dlp --dump-json (no download)
# ---------------------------------------------------------------------------

def parse_iso8601_duration(text):
    """"PT54M48S" -> 3288 (seconds); anything unparsable -> None."""
    if not text:
        return None
    match = re.fullmatch(
        r"PT(?:(\d+)H)?(?:(\d+)M)?(?:(\d+(?:\.\d+)?)S)?", (text or "").strip()
    )
    if not match:
        return None
    hours, minutes, seconds = match.groups()
    total = (int(hours or 0) * 3600 + int(minutes or 0) * 60
             + float(seconds or 0))
    return int(total) if total > 0 else None


def parse_upload_date(text):
    """"2026-11-15T19:40:34.000Z" -> ("20261115", epoch seconds)."""
    if not text:
        return "", None
    try:
        dt = datetime.fromisoformat((text or "").strip().replace("Z", "+00:00"))
    except ValueError:
        return "", None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.strftime("%Y%m%d"), int(dt.timestamp())


def fetch_metadata_from_page(kick_url):
    """Fallback metadata from the video page itself (no login needed).

    Kick's own video API (/api/v2/videos/<uuid>) returns an empty
    {"message": ""}, so yt-dlp falls back to a generic
    "kick-vod video #<id>" title with no duration / uploader — but the
    page carries everything: a JSON-LD VideoObject (title, uploadDate,
    duration as ISO 8601, language, creator, views) and the embedded
    getVideo data (category, channel username, duration in seconds).
    Returns the fields found (possibly an empty dict); never raises.
    """
    try:
        req = urllib.request.Request(
            kick_url,
            headers={"User-Agent": "Mozilla/5.0 (X11; Linux x86_64) "
                     "AppleWebKit/537.36 (KHTML, like Gecko) "
                     "Chrome/120.0 Safari/537.36"},
        )
        with urllib.request.urlopen(req, timeout=30) as resp:
            html = resp.read().decode("utf-8", "replace")
    except Exception as exc:
        log.warning("Video-page metadata fetch failed: %s", exc)
        return {}
    out = {}
    # 1. JSON-LD VideoObject: title / date / duration / language.
    for block in re.finditer(
            r'<script type="application/ld\+json">(.*?)</script>',
            html, re.S):
        try:
            data = json.loads(block.group(1))
        except (json.JSONDecodeError, ValueError):
            continue
        nodes = []
        if isinstance(data, dict):
            nodes = data.get("@graph", []) or []
            if data.get("@type") == "VideoObject":
                nodes = [data]
        for node in nodes:
            if not isinstance(node, dict) or node.get("@type") != "VideoObject":
                continue
            if node.get("name"):
                out["title"] = node["name"]
            upload_date, timestamp = parse_upload_date(node.get("uploadDate"))
            if upload_date:
                out["upload_date"] = upload_date
            if timestamp:
                out["timestamp"] = timestamp
            duration = parse_iso8601_duration(node.get("duration"))
            if duration:
                out["duration"] = duration
            creator = node.get("creator") or {}
            creator_id = creator.get("@id", "") if isinstance(creator, dict) else ""
            slug = re.search(r"kick\.com/([^#/]+)", creator_id)
            if slug:
                out["uploader"] = slug.group(1)
            if node.get("inLanguage"):
                out["language"] = node["inLanguage"]
            break
        if out:
            break
    # 2. Embedded getVideo data (this VOD only): category + channel
    #    username + duration in seconds. The blob is JSON-escaped inside
    #    the page, so unescape before matching, and scope the search to
    #    the text right after the getVideo marker.
    marker = html.find("getVideo")
    if marker >= 0:
        window = html[marker:marker + 6000].replace('\\"', '"')
        cat = re.search(r'"category":\{"id":\d+,"name":"([^"]+)"', window)
        if cat:
            out.setdefault("game", cat.group(1))
        chan = re.search(
            r'"channel":\{"id":\d+,"slug":"[^"]+","username":"([^"]+)"',
            window)
        if chan:
            out["uploader"] = chan.group(1)
        dur = re.search(r'"duration":(\d+)', window)
        if dur:
            out.setdefault("duration", int(dur.group(1)))
    # 3. Streamer handle from the URL itself, as a last resort.
    if not out.get("uploader"):
        slug = re.search(r"kick\.com/([^/]+)/videos/", kick_url)
        if slug:
            out["uploader"] = slug.group(1)
    if out:
        log.info("Video-page metadata: title=%r streamer=%r game=%r "
                 "date=%s duration=%s",
                 out.get("title"), out.get("uploader"), out.get("game"),
                 out.get("upload_date"), out.get("duration"))
    return out


def fetch_metadata(kick_url):
    """Return title / streamer / game / date info; missing fields tolerated.

    Retried once: a transient yt-dlp / network failure must not kill a
    run before it even starts. If yt-dlp fails outright, or returns
    only a generic title with no duration / uploader (the usual Kick
    VOD case), the video page itself is fetched as a fallback.
    """
    log.info("Fetching metadata (yt-dlp --dump-json, no download)...")
    yt_dlp = which_or_fallback("yt-dlp", "yt_dlp")
    last_exc = None
    result = None
    for attempt in range(1, METADATA_MAX_RETRIES + 1):
        try:
            result = run_cmd(
                yt_dlp + ["--dump-json", "--no-download", "--no-playlist",
                          kick_url],
                check=True,
            )
            break
        except Exception as exc:
            last_exc = exc
            log.warning("Metadata fetch attempt %d/%d failed: %s",
                        attempt, METADATA_MAX_RETRIES, exc)
            if attempt < METADATA_MAX_RETRIES:
                time.sleep(RETRY_BASE_SECONDS)
    info = {}
    if result is None:
        log.warning("yt-dlp --dump-json failed (%s); trying the video "
                    "page instead.", last_exc)
    else:
        first_line = next(
            (ln for ln in result.stdout.splitlines() if ln.strip()), ""
        )
        try:
            info = json.loads(first_line) if first_line else {}
        except json.JSONDecodeError:
            log.warning("Could not parse yt-dlp metadata JSON; continuing.")
            info = {}
    categories = info.get("categories") or []
    meta = {
        "title": info.get("title") or "",
        "uploader": info.get("uploader") or info.get("channel") or "",
        "uploader_id": info.get("uploader_id") or "",
        "game": categories[0] if categories else (info.get("game") or ""),
        "categories": categories,
        "upload_date": info.get("upload_date") or "",
        "timestamp": info.get("timestamp"),
        "duration": info.get("duration"),
        "webpage_url": info.get("webpage_url") or kick_url,
        "video_id": str(info.get("id") or ""),
    }
    needs_page = (
        not meta["title"] or meta["title"].startswith("kick-vod video #")
        or not meta["duration"] or not meta["uploader"]
    )
    if needs_page:
        page = fetch_metadata_from_page(kick_url)
        for key in ("title", "uploader", "game", "upload_date",
                    "timestamp", "duration"):
            if page.get(key) and (
                    not meta.get(key)
                    or (key == "title"
                        and meta["title"].startswith("kick-vod video #"))):
                meta[key] = page[key]
    log.info("Metadata: title=%r streamer=%r game=%r date=%s duration=%s",
             meta["title"], meta["uploader"], meta["game"],
             meta["upload_date"], meta["duration"])
    return meta


def fmt_duration(total_seconds):
    """Seconds -> '約29時間5分' style duration for prompts."""
    if not total_seconds:
        return ""
    total = int(total_seconds)
    h, rem = divmod(total, 3600)
    m = rem // 60
    if h:
        return "約%d時間%d分" % (h, m)
    if m:
        return "約%d分" % m
    return "約%d秒" % total


def metadata_context(meta):
    """Short context block prepended to every Gemini prompt."""
    lines = [
        "[配信情報] 固有名詞の参考にすること。別の名前にしないこと。",
        "- 配信タイトル: " + (meta.get("title") or "不明"),
        "- 配信者: " + (meta.get("uploader") or "不明"),
        "- カテゴリ/ゲーム: " + (meta.get("game") or "不明"),
        "- 配信日: " + (meta.get("upload_date") or "不明"),
    ]
    duration = fmt_duration(meta.get("duration"))
    if duration:
        lines.append("- 配信時間: " + duration)
    return "\n".join(lines) + "\n"


# ---------------------------------------------------------------------------
# Step 2 - audio: download, convert, silence / volume analysis, chunking
# ---------------------------------------------------------------------------

def download_and_convert(kick_url, workdir):
    """Download best audio only and convert to mono 32kbps MP3.

    yt-dlp retries fragments itself (--retries / --fragment-retries);
    the whole download is also retried once, so one dropped connection
    does not fail the run.
    """
    log.info("Downloading best audio only (yt-dlp)...")
    yt_dlp = which_or_fallback("yt-dlp", "yt_dlp")
    raw_pattern = workdir / "audio.%(ext)s"
    last_exc = None
    for attempt in range(1, DOWNLOAD_MAX_RETRIES + 1):
        try:
            run_cmd(
                yt_dlp + ["-f", "bestaudio/best", "--no-playlist",
                          "--no-warnings", "--retries", "5",
                          "--fragment-retries", "5", "--retry-sleep", "10",
                          "-o", str(raw_pattern), kick_url],
                check=True,
            )
            break
        except Exception as exc:
            last_exc = exc
            log.warning("Download attempt %d/%d failed: %s",
                        attempt, DOWNLOAD_MAX_RETRIES, exc)
            for p in workdir.glob("audio.*"):
                p.unlink(missing_ok=True)
            if attempt < DOWNLOAD_MAX_RETRIES:
                time.sleep(RETRY_BASE_SECONDS)
    else:
        raise RuntimeError("yt-dlp download failed: %s" % last_exc)
    mp3_path = workdir / "audio.mp3"
    if mp3_path.exists():
        raw = mp3_path
    else:
        raw_files = [p for p in workdir.glob("audio.*")
                     if p.suffix.lower() != ".mp3"]
        if not raw_files:
            raise RuntimeError("yt-dlp download produced no audio file.")
        raw = raw_files[0]
    ffmpeg = which_or_fallback("ffmpeg", "ffmpeg")
    full_mp3 = workdir / "full.mp3"
    log.info("Converting to mono 32kbps MP3 with ffmpeg...")
    run_cmd(
        ffmpeg + ["-y", "-i", str(raw), "-vn", "-ac", "1", "-b:a", "32k",
                  str(full_mp3)],
        check=True,
    )
    raw.unlink(missing_ok=True)
    if not full_mp3.exists() or full_mp3.stat().st_size == 0:
        raise RuntimeError("ffmpeg conversion produced no audio.")
    return full_mp3


def probe_duration(path):
    ffprobe = shutil.which("ffprobe")
    if not ffprobe:
        log.warning("ffprobe not found; duration unknown.")
        return 0.0
    result = run_cmd(
        [ffprobe, "-v", "error", "-show_entries", "format=duration",
         "-of", "json", str(path)],
        check=False,
    )
    try:
        return float(json.loads(result.stdout)["format"]["duration"])
    except (KeyError, ValueError, json.JSONDecodeError):
        return 0.0


def find_silences(path):
    """Return [(silence_start, silence_end), ...] via ffmpeg silencedetect."""
    ffmpeg = which_or_fallback("ffmpeg", "ffmpeg")
    result = run_cmd(
        ffmpeg + ["-i", str(path), "-af",
                  "silencedetect=noise=%sdB:d=%s" % (SILENCE_NOISE_DB,
                                                     SILENCE_MIN_SECONDS),
                  "-f", "null", "-"],
        check=False,
    )
    text = result.stderr or ""
    starts = [float(x) for x in re.findall(r"silence_start:\s*([0-9.]+)", text)]
    ends = [float(x) for x in re.findall(r"silence_end:\s*([0-9.]+)", text)]
    silences = list(zip(starts, ends))
    total_silence = sum(e - s for s, e in silences)
    log.info("Silence detection: %d silent segments, %.0f s total",
             len(silences), total_silence)
    return silences


def chunk_volume(path):
    """Mean / max volume (dB) of one chunk via volumedetect; None on failure."""
    ffmpeg = which_or_fallback("ffmpeg", "ffmpeg")
    result = run_cmd(
        ffmpeg + ["-i", str(path), "-af", "volumedetect", "-f", "null", "-"],
        check=False,
    )
    text = result.stderr or ""
    mean = re.search(r"mean_volume:\s*(-?[0-9.]+)", text)
    maximum = re.search(r"max_volume:\s*(-?[0-9.]+)", text)
    return (
        float(mean.group(1)) if mean else None,
        float(maximum.group(1)) if maximum else None,
    )


def silence_in_range(silences, start, end):
    """Seconds of silence overlapping [start, end)."""
    total = 0.0
    for s, e in silences:
        total += max(0.0, min(e, end) - max(s, start))
    return total


def split_chunks(full_mp3, duration, workdir, silences):
    """Split into 30-min chunks; return metadata incl. silence / volume info."""
    ffmpeg = which_or_fallback("ffmpeg", "ffmpeg")
    if duration > 0:
        n_chunks = max(1, int((duration + CHUNK_SECONDS - 1) // CHUNK_SECONDS))
    else:
        n_chunks = 1
    log.info("Splitting into %d chunk(s) of %d minutes...",
             n_chunks, CHUNK_SECONDS // 60)
    chunks = []
    for i in range(n_chunks):
        start = i * CHUNK_SECONDS
        if duration > 0:
            end = min(duration, start + CHUNK_SECONDS)
        else:
            end = start + CHUNK_SECONDS
        chunk_path = workdir / ("chunk_%03d.mp3" % i)
        run_cmd(
            ffmpeg + ["-y", "-i", str(full_mp3), "-ss", str(start),
                      "-t", str(end - start), "-c", "copy", str(chunk_path)],
            check=True,
        )
        silent_seconds = silence_in_range(silences, start, end)
        mean_vol, max_vol = chunk_volume(chunk_path)
        chunk = {
            "index": i,
            "path": chunk_path,
            "start": start,
            "end": end,
            "start_hms": fmt_hms(start),
            "end_hms": fmt_hms(end),
            "silent_seconds": silent_seconds,
            "skip": silent_seconds >= SKIP_IF_SILENT_SECONDS,
            "mean_volume": mean_vol,
            "max_volume": max_vol,
        }
        log.info("Chunk %d: %s-%s silent=%.0fs mean_vol=%s max_vol=%s %s",
                 i, chunk["start_hms"], chunk["end_hms"], silent_seconds,
                 mean_vol, max_vol,
                 "(SKIP: mostly silent)" if chunk["skip"] else "")
        chunks.append(chunk)
    return chunks


# ---------------------------------------------------------------------------
# Step 3 - Gemini (Developer API via google-genai)
# ---------------------------------------------------------------------------

TIMESTAMP_RE = re.compile(r"(\d{1,3}):([0-5]\d):([0-5]\d)")


def validate_note_timestamps(note, chunk):
    """Return the list of HH:MM:SS strings in `note` that fall outside
    this chunk's [start, end] range (with a 60 s tolerance for rounding).

    Chunk notes must use absolute stream timestamps; a model that writes
    chunk-relative times (e.g. 00:30:00 inside a 28:30:00 chunk) is
    caught here so the caller can ask for a fix.
    """
    bad = []
    for h, m, s in TIMESTAMP_RE.findall(note or ""):
        total = int(h) * 3600 + int(m) * 60 + int(s)
        if total < chunk["start"] - 60 or total > chunk["end"] + 60:
            bad.append("%s:%s:%s" % (h, m, s))
    return bad


def count_note_timestamps(note):
    """How many HH:MM:SS stamps a note contains (translation check)."""
    return len(TIMESTAMP_RE.findall(note or ""))


def sanitize_note_timestamps(note, chunk):
    """Drop HH:MM:SS stamps that fall outside this chunk's [start, end]
    range (60 s tolerance, same as the validation).

    Gemini sometimes invents a long transcript whose timestamps run far
    past the chunk's end (e.g. up to 24:03:08 for a 54-minute stream);
    the one correction attempt cannot repair that many stamps. Removing
    the impossible stamps — the event text stays — guarantees the
    outline / article stages can only use timestamps inside this
    chunk, so the timeline can never run past the stream's end. A
    line-leading stamp is removed together with the ":" or " - "
    separator that followed it; a stamp anywhere else in the text is
    removed on its own. Returns (note, removed_count).
    """
    if not note:
        return note, 0
    start, end = chunk["start"] - 60, chunk["end"] + 60
    removed = [0]

    def in_range(h, m, s):
        total = int(h) * 3600 + int(m) * 60 + int(s)
        return start <= total <= end

    stamp_line_re = re.compile(
        r"^(\s*(?:[-*]\s+)?)(?:\**\s*)?"
        r"(\d{1,3}:[0-5]\d:[0-5]\d)(?:\**)?")

    def clean_line(line):
        match = stamp_line_re.match(line)
        if not match:
            return line
        h, m, s = match.group(2).split(":")
        if in_range(h, m, s):
            return line
        removed[0] += 1
        rest = line[match.end():]
        rest = re.sub(r"^\s*(?::\s*)?(?:-\s*)?", "", rest)
        return match.group(1) + rest

    note = "\n".join(clean_line(line) for line in note.splitlines())

    def strip_bad(match):
        if in_range(match.group(1), match.group(2), match.group(3)):
            return match.group(0)
        removed[0] += 1
        return ""

    note = TIMESTAMP_RE.sub(strip_bad, note)
    return note, removed[0]


class DeepLClient:
    """Translate chunk notes to Japanese via the DeepL API (stdlib only).

    Endpoint is picked from the key: a key ending in ":fx" is a DeepL
    API Free key and goes to https://api-free.deepl.com; any other key
    goes to https://api.deepl.com. DEEPL_API_URL overrides the choice.
    The key is sent only in the Authorization header, never in a URL
    or a log line.

    The source language is NEVER sent: DeepL rejected an explicit
    source_lang with HTTP 400 ("Value for source_lang not supported")
    for both ES (run #6) and EN (run #8) on 2026-12-02, so the API
    always auto-detects the source language. --source-lang is still
    accepted on the command line, but only as a hint for the Gemini
    chunk-analysis prompt (which language to write the note in).
    """

    def __init__(self, api_key=None):
        key = (api_key if api_key is not None else DEEPL_API_KEY).strip()
        if not key:
            raise RuntimeError(
                "DEEPL_API_KEY is not set. "
                "Add it as a GitHub Actions secret (DeepL API Free key)."
            )
        if DEEPL_API_URL:
            self.base_url = DEEPL_API_URL.rstrip("/")
        elif key.endswith(":fx"):
            self.base_url = "https://api-free.deepl.com"
        else:
            self.base_url = "https://api.deepl.com"
        self.key = key
        self.chars_sent = 0
        log.info("DeepL: endpoint %s (source language auto-detected)",
                 self.base_url)

    def _request(self, path, data):
        """POST form-encoded; return parsed JSON.

        Retries 429 / 529 (rate limits) with Retry-After; 456 means the
        free monthly quota is exhausted and is fatal; 401 / 403 means a
        bad key or wrong endpoint and is fatal.
        """
        url = self.base_url + path
        body = urllib.parse.urlencode(data, doseq=True).encode("utf-8")
        req = urllib.request.Request(url, data=body, method="POST")
        req.add_header("Authorization", "DeepL-Auth-Key " + self.key)
        req.add_header("Content-Type",
                       "application/x-www-form-urlencoded")
        last_exc = None
        for attempt in range(1, DEEPL_MAX_RETRIES + 1):
            try:
                with urllib.request.urlopen(req, timeout=120) as resp:
                    return json.loads(resp.read().decode("utf-8"))
            except urllib.error.HTTPError as exc:
                last_exc = exc
                status = exc.code
                if status == 456:
                    raise RuntimeError(
                        "DeepL monthly character quota is exhausted "
                        "(HTTP 456). The run stops here; wait for the "
                        "next billing period or switch to a Pro key."
                    ) from exc
                if status in (401, 403):
                    raise RuntimeError(
                        "DeepL rejected the API key (HTTP %d). Check that "
                        "DEEPL_API_KEY is correct and matches this "
                        "endpoint (Free keys end in :fx and must use "
                        "api-free.deepl.com)." % status
                    ) from exc
                retry_after = 0
                try:
                    retry_after = int(
                        (exc.headers or {}).get("Retry-After") or 0)
                except ValueError:
                    retry_after = 0
                if status in (429, 529) and attempt < DEEPL_MAX_RETRIES:
                    wait = retry_after or RETRY_BASE_SECONDS * attempt
                    log.warning("DeepL HTTP %d; retrying in %ds "
                                "(attempt %d/%d).",
                                status, wait, attempt, DEEPL_MAX_RETRIES)
                    time.sleep(wait)
                    continue
                raise RuntimeError(
                    "DeepL request failed (HTTP %d): %s"
                    % (status, (exc.read() or b"")[:500].decode(
                        "utf-8", "replace"))
                ) from exc
            except (urllib.error.URLError, TimeoutError) as exc:
                last_exc = exc
                if attempt < DEEPL_MAX_RETRIES:
                    time.sleep(RETRY_BASE_SECONDS * attempt)
                    continue
                raise RuntimeError(
                    "DeepL request failed: %s" % exc) from exc
        raise RuntimeError("DeepL request failed: %s" % last_exc)

    def usage(self):
        """Log the current monthly character usage (free call)."""
        try:
            data = self._request("/v2/usage", {})
            log.info("DeepL usage: %s / %s characters this period.",
                     data.get("character_count"),
                     data.get("character_limit"))
        except Exception as exc:
            log.warning("Could not read DeepL usage: %s", exc)

    def translate_texts(self, texts):
        """Translate a list of texts to Japanese; return the list in order.

        DeepL allows at most 50 texts per request, so long notes are
        sent in batches (a chunk note can have 240 timestamped lines;
        sending them all at once came back 400 and the whole chunk
        stayed untranslated). source_lang is deliberately not sent
        (auto-detect); see the class docstring.
        """
        translated_all = []
        for i in range(0, len(texts), DEEPL_MAX_TEXTS_PER_REQUEST):
            batch = texts[i:i + DEEPL_MAX_TEXTS_PER_REQUEST]
            data = [("target_lang", DEEPL_TARGET_LANG)]
            for text in batch:
                data.append(("text", text))
            result = self._request("/v2/translate", data)
            translated = [item.get("text", "")
                          for item in result.get("translations", [])]
            if len(translated) != len(batch):
                raise RuntimeError(
                    "DeepL returned %d translations for %d texts."
                    % (len(translated), len(batch)))
            self.chars_sent += sum(len(t) for t in batch)
            translated_all.extend(translated)
        return translated_all

    def translate_note(self, note, chunk):
        """Translate one chunk note to Japanese, keeping timestamps intact.

        The whole note is translated as one text (best context). If the
        result lost or broke timestamps, retry line by line, translating
        only the text after a leading HH:MM:SS stamp and re-attaching
        the stamp untouched. Returns (japanese_note, translated_ok).
        """
        if not (note or "").strip():
            return note, True
        try:
            translated = self.translate_texts([note])[0]
        except Exception as exc:
            log.warning("Chunk %d: DeepL translation failed (%s); "
                        "keeping the original-language note.",
                        chunk["index"], exc)
            return note, False
        if (count_note_timestamps(translated)
                == count_note_timestamps(note)
                and not validate_note_timestamps(translated, chunk)):
            return translated, True
        log.warning("Chunk %d: translated note lost or broke timestamps; "
                    "retrying line by line.", chunk["index"])
        stamp_re = re.compile(
            r"^(\s*(?:[-*]\s*)?(?:\**\s*)?\d{1,3}:[0-5]\d:[0-5]\d(?:\**)?)"
            r"(.*)$")
        lines = note.splitlines()
        stamps = {}
        bodies = []
        for i, line in enumerate(lines):
            match = stamp_re.match(line)
            if match:
                stamps[i] = match.group(1)
                bodies.append(match.group(2))
            else:
                bodies.append(line)
        try:
            done = self.translate_texts(bodies)
        except Exception as exc:
            log.warning("Chunk %d: line-by-line DeepL translation failed "
                        "(%s); keeping the original-language note.",
                        chunk["index"], exc)
            return note, False
        result = "\n".join(
            (stamps[i] + done[i]) if i in stamps else done[i]
            for i in range(len(lines)))
        if (count_note_timestamps(result) == count_note_timestamps(note)
                and not validate_note_timestamps(result, chunk)):
            return result, True
        log.warning("Chunk %d: line-by-line translation still broke "
                    "timestamps; keeping the original-language note.",
                    chunk["index"])
        return note, False


class GeminiClient:
    """Thin wrapper: model + fallback, retries, file upload/delete."""

    def __init__(self):
        if PROVIDER == "vertex":
            raise NotImplementedError(
                "SUMMARIZE_PROVIDER=vertex is not implemented yet. "
                "Future path: authenticate with a GCP service-account key "
                "(GCP_SA_KEY secret) and use the Vertex AI Gemini endpoint; "
                "the chunking / writing code does not need to change."
            )
        if PROVIDER != "gemini_api":
            raise ValueError("Unknown SUMMARIZE_PROVIDER: %r" % PROVIDER)
        if not GEMINI_API_KEY:
            raise RuntimeError(
                "GEMINI_API_KEY is not set. "
                "Add it as a GitHub Actions secret."
            )
        try:
            from google import genai
        except ImportError as exc:
            raise RuntimeError(
                "google-genai is not installed. "
                "pip install -r scripts/requirements.txt"
            ) from exc
        self.client = genai.Client(api_key=GEMINI_API_KEY)
        self.model = PRIMARY_MODEL
        self.chunk_model = CHUNK_MODEL
        self.fallback_model = FALLBACK_MODEL

    @staticmethod
    def _error_kind(exc):
        text = str(exc)
        code = getattr(exc, "code", None)
        if code in (404, "404") or "404" in text or "NOT_FOUND" in text:
            return "not_found"
        if code in (429, "429") or "429" in text or "RESOURCE_EXHAUSTED" in text:
            return "rate_limited"
        if code in (500, 502, 503) or "503" in text or "UNAVAILABLE" in text:
            return "transient"
        return "other"

    def generate(self, contents, *, task, model=None):
        """generate_content with exponential-backoff retries + fallback.

        model: the model to try first (default: writing model).
        On 404 / rate limits / transient errors (e.g. 503 overload),
        fall back once to FALLBACK_MODEL for this call only, so chunk
        calls stay on Flash-Lite and writing calls stay on 3.8 Flash
        unless they fail.
        """
        use_model = model or self.model
        last_exc = None
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                response = self.client.models.generate_content(
                    model=use_model, contents=contents
                )
                text = (response.text or "").strip()
                if not text:
                    raise RuntimeError("Gemini returned an empty response.")
                return text
            except Exception as exc:
                last_exc = exc
                kind = self._error_kind(exc)
                log.warning("%s: attempt %d/%d failed (%s): %s",
                            task, attempt, MAX_RETRIES, kind, exc)
                if attempt < MAX_RETRIES and kind in ("rate_limited", "transient"):
                    time.sleep(RETRY_BASE_SECONDS * (2 ** (attempt - 1)))
                    continue
                if kind in ("not_found", "rate_limited", "transient") and use_model != self.fallback_model:
                    log.warning("Model %s failed (%s); falling back to %s for this call.",
                                use_model, kind, self.fallback_model)
                    try:
                        response = self.client.models.generate_content(
                            model=self.fallback_model, contents=contents
                        )
                        text = (response.text or "").strip()
                        if text:
                            return text
                    except Exception as exc2:
                        last_exc = exc2
                break
        raise RuntimeError("%s failed after retries: %s" % (task, last_exc))

    def analyse_chunk(self, chunk, meta, note_lang="日本語"):
        """Upload one chunk, get a timestamped event list, delete the upload.

        note_lang is the language the note is written in. In DeepL mode
        it is the language spoken in the audio, so the note can be
        translated to Japanese afterwards; otherwise it is Japanese.
        """
        log.info("Analysing chunk %d (%s-%s)...",
                 chunk["index"], chunk["start_hms"], chunk["end_hms"])
        prompt = (
            metadata_context(meta)
            + "あなたは配信の音声を聞いて内容を記録するアナリストです。\n"
            + "この音声は配信開始から " + chunk["start_hms"] + "〜"
            + chunk["end_hms"] + " の30分間です。\n"
            + "【タイムスタンプの決まり - 必ず守ること】\n"
            + "タイムスタンプは配信開始からの絶対時刻（HH:MM:SS）で書くこと。"
            + "区間の開始時刻 " + chunk["start_hms"] + " に、区間内の経過時間"
            + "を足したものがタイムスタンプになる。\n"
            + "例: この区間の開始から5分後の出来事は、"
            + fmt_hms(chunk["start"] + 300) + " と書く。"
            + "00:05:00 のような区間内の相対時刻は絶対に書かないこと。\n"
            + "すべてのタイムスタンプは " + chunk["start_hms"] + "〜"
            + chunk["end_hms"] + " の範囲内に入ること。\n"
            + "音量の目安: 平均 " + str(chunk["mean_volume"]) + " dB、最大 "
            + str(chunk["max_volume"]) + " dB。"
            + "声が大きくなっている盛り上がりの場面は見逃さず拾ってください。\n"
            + "出力は" + note_lang + "の箇条書きで、起きた出来事・話題・"
            + "印象的な発言を、タイムスタンプ付きで時系列に列挙して"
            + "ください。"
            + ("日本語に訳さないでください。"
               if note_lang != "日本語" else "")
            + "出来事が特にない場合は、その旨を1行で書いてください。"
            + "推測で出来事を作らず、聞き取れた内容だけを書いてください。"
        )
        uploaded = self.upload_chunk_file(chunk)
        try:
            note = self.generate([uploaded, prompt],
                                 task="chunk %d analysis" % chunk["index"],
                                 model=self.chunk_model)
            bad = validate_note_timestamps(note, chunk)
            if bad:
                log.warning("Chunk %d: note has out-of-range timestamps %s; "
                            "asking the model to fix them once.",
                            chunk["index"], bad)
                fix_prompt = (
                    metadata_context(meta)
                    + "以下のメモは配信開始から " + chunk["start_hms"]
                    + "〜" + chunk["end_hms"] + " の区間のものです。"
                    + "しかしタイムスタンプ " + ", ".join(bad)
                    + " がこの範囲の外にあります。"
                    + "これは区間内の相対時刻を書いてしまった間違いです。\n"
                    + "区間の開始時刻 " + chunk["start_hms"]
                    + " に区間内の経過時間を足した絶対時刻に直し、"
                    + "すべてのタイムスタンプが " + chunk["start_hms"]
                    + "〜" + chunk["end_hms"]
                    + " の範囲内に入るよう、メモ全体を書き直してください。"
                    + ("書き直しも" + note_lang + "で行い、日本語に訳さ"
                       "ないこと。\n\n" if note_lang != "日本語"
                       else "\n\n")
                    + "出来事の内容は変えず、タイムスタンプだけを直すこと。\n\n"
                    + "[メモ]\n" + note
                )
                try:
                    fixed = self.generate([uploaded, fix_prompt],
                                          task="chunk %d timestamp fix"
                                          % chunk["index"],
                                          model=self.chunk_model)
                    if not validate_note_timestamps(fixed, chunk):
                        note = fixed
                        log.info("Chunk %d: timestamps fixed.",
                                 chunk["index"])
                    else:
                        log.warning("Chunk %d: fix attempt still has "
                                    "out-of-range timestamps; keeping the "
                                    "original note.", chunk["index"])
                except Exception as exc:
                    log.warning("Chunk %d: timestamp fix failed (%s); "
                                "keeping the original note.",
                                chunk["index"], exc)
            # Whatever the fix attempt produced, never let an impossible
            # timestamp reach the saved note: strip stamps outside this
            # chunk (the event text stays), so the outline / article can
            # only use timestamps inside the chunk.
            remaining = validate_note_timestamps(note, chunk)
            if remaining:
                note, removed = sanitize_note_timestamps(note, chunk)
                log.warning("Chunk %d: stripped %d out-of-range timestamp(s) "
                            "from the note (%s).",
                            chunk["index"], removed,
                            ", ".join(remaining[:5]))
            return note
        finally:
            try:
                self.client.files.delete(name=uploaded.name)
            except Exception as exc:
                log.warning("Could not delete uploaded file %s: %s",
                            uploaded.name, exc)

    def upload_chunk_file(self, chunk):
        """Upload one chunk MP3, retrying transient failures.

        A 402 / prepayment error is fatal (billing, not transient) and
        is never retried: retrying it would burn the same failing call.
        """
        last_exc = None
        for attempt in range(1, UPLOAD_MAX_RETRIES + 1):
            try:
                return self.client.files.upload(file=str(chunk["path"]))
            except Exception as exc:
                last_exc = exc
                text = str(exc)
                if "402" in text or "prepayment" in text.lower():
                    log.error("Chunk %d upload failed with a billing error "
                              "(402); not retrying: %s",
                              chunk["index"], exc)
                    raise
                kind = self._error_kind(exc)
                log.warning("Chunk %d upload attempt %d/%d failed (%s): %s",
                            chunk["index"], attempt, UPLOAD_MAX_RETRIES,
                            kind, exc)
                if attempt < UPLOAD_MAX_RETRIES:
                    time.sleep(RETRY_BASE_SECONDS * (2 ** (attempt - 1)))
        raise RuntimeError("Chunk %d upload failed after retries: %s"
                           % (chunk["index"], last_exc))


# ---------------------------------------------------------------------------
# Step 4 - two-stage writing: 構成作家 (outline) -> 編集者 (article)
# ---------------------------------------------------------------------------

def make_outline(client, meta, notes):
    log.info("Stage 1/2: 構成作家 - title, 3 highlights, outline...")
    prompt = (
        metadata_context(meta)
        + "あなたはベテランの構成作家です。以下は長時間配信を30分ごとに"
        + "分析したメモです。このメモだけを材料に、読者向けブログ記事の"
        + "構成案を作ってください。\n\n"
        + "[分析メモ]\n" + "\n\n".join(notes) + "\n\n"
        + "出力は日本語で、以下の形式でお願いします。\n"
        + "1. 記事タイトル（1つ、魅力的で内容を表すもの）\n"
        + "2. 見どころ3選（各1〜2行。各項目の先頭に必ず HH:MM:SS の"
        + "タイムスタンプを付けること）\n"
        + "3. 見出し構成（アウトライン、見出しのみの箇条書き）\n"
        + "タイムラインや見どころのタイムスタンプは、配信開始からの絶対時刻"
        + "で、時系列順（単調増加）に並べること。タイムスタンプは必ず"
        + " HH:MM:SS 形式で書くこと（MM:SS 形式は使わないこと）。"
        + "配信時間の範囲外の時刻は使わないこと。メモにない出来事を"
        + "でっち上げないでください。"
    )
    return client.generate(prompt, task="outline (構成作家)",
                             model=client.model)


def write_article(client, meta, notes, outline):
    log.info("Stage 2/2: 編集者 - full Markdown article...")
    prompt = (
        metadata_context(meta)
        + "あなたは読者に寄り添う編集者です。以下の構成案と分析メモをもとに、"
        + "日本語のブログ記事を Markdown で執筆してください。\n\n"
        + "[構成案]\n" + outline + "\n\n"
        + "[分析メモ]\n" + "\n\n".join(notes) + "\n\n"
        + "記事の要件:\n"
        + "- 冒頭の導入文で配信日と配信時間を明記すること。\n"
        + "  配信日は配信情報にある日付で、YYYYMMDD の形のときは「2026年11月15日」\n"
        + "  のように読みやすい形に直すこと。日付が「不明」のときは書かなくてよい。\n"
        + "  導入文で自分自身（編集者・AIなど）について語らないこと。\n"
        + "- 「本日のタイムライン」として、HH:MM:SS 形式のタイムスタンプ付き"
        + "  目次（表または箇条書き）を入れること。時刻は必ず HH:MM:SS 形式"
        + "  で書くこと。MM:SS 形式（例: 01:18）は使わないこと（正しくは"
        + "  00:01:18）。タイムラインは配信全体をカバーし、時系列順"
        + "  （単調増加）に並べること。出来事のあった区間はできるだけ拾い、"
        + "  各時間帯の主な出来事が抜けないようにすること。\n"
        + "  配信時間の範囲外の時刻は使わないこと。\n"
        + "- 見どころ3選のセクションを入れること。各項目の先頭に必ず"
        + "  HH:MM:SS のタイムスタンプを付けること。\n"
        + "- メモに印象的な発言がある場合は、必ず引用として入れること"
        + "  （メモにあるものだけ。ない場合は無理に入れないこと）。\n"
        + "- 最後にまとめを入れること。\n"
        + "- 全体を読みやすい日本語の Markdown にすること。"
        + "メモにない出来事をでっち上げないでください。"
    )
    return client.generate(prompt, task="article (編集者)",
                             model=client.model)


# ---------------------------------------------------------------------------
# Output
# ---------------------------------------------------------------------------

def output_stem(meta):
    """YYYYMMDD_HHMMSS stem shared by the article and the notes file."""
    if meta.get("timestamp"):
        dt = datetime.fromtimestamp(meta["timestamp"], tz=JST)
    elif meta.get("upload_date") and len(meta["upload_date"]) == 8:
        dt = datetime.strptime(meta["upload_date"], "%Y%m%d").replace(tzinfo=JST)
    else:
        dt = datetime.now(JST)
    return dt.strftime("%Y%m%d_%H%M%S")


def output_filename(meta, output_dir):
    """articles/YYYYMMDD_HHMMSS.md - stream date if known, else JST now."""
    base = output_stem(meta)
    candidate = output_dir / ("%s.md" % base)
    suffix = 1
    while candidate.exists():
        suffix += 1
        candidate = output_dir / ("%s_%d.md" % (base, suffix))
    return candidate


# ---------------------------------------------------------------------------
# Chunk notes: incremental persistence + resume
# ---------------------------------------------------------------------------
# notes/<stem>.json holds one entry per chunk, in order:
#   {"kick_url", "title", "uploader", "duration", "chunks": [
#     {"index", "start", "end", "start_hms", "end_hms",
#      "status": "ok" | "skipped" | "failed", "note": str,
#      "note_source": str, "translated": bool}]}
# "note" is always the Japanese text used for the outline / article.
# In DeepL mode the chunk is first analysed in the spoken language and
# then translated; "note_source" keeps the original text and
# "translated" says whether the translation succeeded. A re-run reuses
# "note" (already Japanese), so it never pays for the translation again.
# Chunking is deterministic from the audio duration, so a chunk is
# reusable when its index and start/end match the saved entry and the
# saved URL is the same stream. The file is written after every chunk,
# so a run that fails later still leaves its finished work behind, and
# the workflow commits it even on failure. A re-run for the same URL
# then skips the finished chunks instead of paying for them again.

def notes_path(notes_dir, stem):
    return Path(notes_dir) / ("%s.json" % stem)


def load_notes(path, kick_url):
    """Return the saved notes dict if it belongs to this URL, else None."""
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        log.info("No usable saved notes at %s (%s); starting fresh.",
                 path, exc)
        return None
    saved_urls = (data.get("kick_url") or "", data.get("webpage_url") or "")
    if kick_url not in saved_urls:
        log.info("Saved notes at %s are for another stream; ignoring.",
                 path)
        return None
    if not isinstance(data.get("chunks"), list):
        log.info("Saved notes at %s have no chunk list; ignoring.", path)
        return None
    log.info("Loaded saved notes from %s (%d chunk entries).",
             path, len(data["chunks"]))
    return data


def find_saved_entry(saved_chunks, chunk):
    """The saved entry for this chunk, if any (index + start/end match)."""
    for entry in saved_chunks or []:
        if (entry.get("index") == chunk["index"]
                and entry.get("start") == chunk["start"]
                and entry.get("end") == chunk["end"]):
            return entry
    return None


def carry_reused_fields(entry, saved_entry):
    """Keep a reused note's translation fields.

    When a chunk is reused, the entry is rebuilt from scratch, so the
    saved note's `translated` flag and `note_source` would be lost and
    the re-saved notes would claim translated=None for a note that is
    already Japanese. Copy them over so the notes file stays truthful.
    """
    if saved_entry is not None:
        for key in ("translated", "note_source"):
            if key in saved_entry:
                entry[key] = saved_entry[key]
    return entry


def reusable_note(saved_chunks, chunk):
    """Return the saved note text for this chunk, or None.

    Only an "ok" entry whose start/end match this chunk counts: the
    chunk boundaries are derived from the same duration, so a mismatch
    means the stream (or its chunking) changed. An entry whose
    translation explicitly failed (translated is False) is never
    reused: its note is in the spoken language, not Japanese, so the
    chunk must be re-analysed (and re-translated in DeepL mode).
    Entries from a run without DeepL have no "translated" field and
    are already Japanese, so they are reusable as-is.
    """
    entry = find_saved_entry(saved_chunks, chunk)
    if (entry is not None
            and entry.get("status") == "ok"
            and entry.get("translated") is not False):
        return entry.get("note") or ""
    return None


def save_notes(path, meta, kick_url, entries):
    """Write the notes file atomically (temp file + rename)."""
    data = {
        "kick_url": kick_url,
        "webpage_url": meta.get("webpage_url") or kick_url,
        "title": meta.get("title") or "",
        "uploader": meta.get("uploader") or "",
        "duration": meta.get("duration"),
        "upload_date": meta.get("upload_date") or "",
        "timestamp": meta.get("timestamp"),
        "chunks": entries,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".json.tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, indent=2),
                   encoding="utf-8")
    tmp.replace(path)


# ---------------------------------------------------------------------------
# Main
# ---------------------------------------------------------------------------

def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--kick-url", required=True, help="Kick archive URL")
    parser.add_argument("--output-dir", default="articles",
                        help="Output directory for the Markdown article")
    parser.add_argument("--notes-dir", default="notes",
                        help="Directory for per-chunk notes JSON "
                             "(saved incrementally, reused on re-run)")
    parser.add_argument("--model", default=None,
                        help="Writing Gemini model for outline + article "
                             "(default: GEMINI_MODEL env or gemini-3.8-flash)")
    parser.add_argument("--chunk-model", default=None,
                        help="Chunk-analysis Gemini model "
                             "(default: GEMINI_CHUNK_MODEL env or "
                             "gemini-3.5-flash-lite)")
    parser.add_argument("--use-deepl", action="store_true",
                        help="Translate chunk notes to Japanese with the "
                             "DeepL API (needs DEEPL_API_KEY). Chunk notes "
                             "are written in the spoken language first, "
                             "then translated; outline / article stay the "
                             "same.")
    parser.add_argument("--source-lang", default=None,
                        help="Spoken language of the stream, e.g. EN "
                             "(default: auto-detect). Only a hint for the "
                             "chunk-analysis prompt; DeepL itself always "
                             "auto-detects the source language.")
    parser.add_argument("--verbose", action="store_true", help="Debug logging")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )

    global PRIMARY_MODEL, CHUNK_MODEL
    if args.model:
        PRIMARY_MODEL = args.model
    if args.chunk_model:
        CHUNK_MODEL = args.chunk_model
    log.info("Models: chunk=%s, writing=%s, fallback=%s",
             CHUNK_MODEL, PRIMARY_MODEL, FALLBACK_MODEL)
    if args.use_deepl:
        log.info("DeepL mode: chunk notes will be translated to Japanese "
                 "(source_lang=%s).", args.source_lang or "auto")

    if "kick.com" not in args.kick_url:
        log.warning("URL does not look like a Kick URL: %s", args.kick_url)

    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    try:
        meta = fetch_metadata(args.kick_url)
    except Exception as exc:
        log.error("Failed to fetch metadata / download info: %s", exc)
        return 1

    # Saved chunk notes from an earlier run for the same URL (if any).
    stem = output_stem(meta)
    notes_file = notes_path(args.notes_dir, stem)
    saved = load_notes(notes_file, args.kick_url)
    saved_chunks = saved.get("chunks", []) if saved else []

    try:
        client = GeminiClient()
    except (NotImplementedError, RuntimeError, ValueError) as exc:
        log.error("%s", exc)
        return 1

    deepl = None
    note_lang = "日本語"
    if args.use_deepl:
        try:
            deepl = DeepLClient()
            deepl.usage()
        except RuntimeError as exc:
            log.error("%s", exc)
            return 1
        lang_names = {"EN": "英語", "KO": "韓国語", "ZH": "中国語",
                      "ES": "スペイン語", "FR": "フランス語",
                      "DE": "ドイツ語", "PT": "ポルトガル語",
                      "RU": "ロシア語", "JA": "日本語"}
        if args.source_lang:
            note_lang = lang_names.get(args.source_lang.strip().upper(),
                                       args.source_lang.strip().upper())
        else:
            note_lang = "配信で話されている言語"

    notes = []
    entries = []
    try:
        with tempfile.TemporaryDirectory(prefix="kick-summary-") as tmp:
            workdir = Path(tmp)
            try:
                full_mp3 = download_and_convert(args.kick_url, workdir)
            except Exception as exc:
                log.error("Audio download / conversion failed: %s", exc)
                return 1
            duration = probe_duration(full_mp3)
            log.info("Total audio duration: %s",
                     fmt_hms(duration) if duration else "unknown")
            if not meta.get("duration") and duration:
                # Last resort for the intro: the probed audio length.
                meta["duration"] = duration
                log.info("Duration from audio probe: %s", fmt_hms(duration))
            silences = find_silences(full_mp3)
            chunks = split_chunks(full_mp3, duration, workdir, silences)
            analysed = 0
            for chunk in chunks:
                entry = {
                    "index": chunk["index"],
                    "start": chunk["start"],
                    "end": chunk["end"],
                    "start_hms": chunk["start_hms"],
                    "end_hms": chunk["end_hms"],
                }
                if chunk["skip"]:
                    entry["status"] = "skipped"
                    entry["note"] = "無音・離席が多く、特筆すべき出来事なし。"
                    notes.append("[%s-%s] %s"
                                 % (chunk["start_hms"], chunk["end_hms"],
                                    entry["note"]))
                    entries.append(entry)
                    save_notes(notes_file, meta, args.kick_url, entries)
                    continue
                reused = reusable_note(saved_chunks, chunk)
                if reused is not None:
                    log.info("Chunk %d: reusing saved note "
                             "(no Gemini call).", chunk["index"])
                    entry["status"] = "ok"
                    entry["note"] = reused
                    carry_reused_fields(
                        entry, find_saved_entry(saved_chunks, chunk))
                    notes.append("[%s-%s]\n%s"
                                 % (chunk["start_hms"], chunk["end_hms"],
                                    reused))
                    entries.append(entry)
                    analysed += 1
                    save_notes(notes_file, meta, args.kick_url, entries)
                    continue
                try:
                    note = client.analyse_chunk(chunk, meta,
                                                note_lang=note_lang)
                    if deepl is not None:
                        note_ja, ok = deepl.translate_note(note, chunk)
                        entry["note_source"] = note
                        entry["translated"] = ok
                        note = note_ja
                    entry["status"] = "ok"
                    entry["note"] = note
                    notes.append(
                        "[%s-%s]\n%s"
                        % (chunk["start_hms"], chunk["end_hms"], note)
                    )
                    analysed += 1
                except Exception as exc:
                    log.warning("Chunk %d analysis failed, continuing: %s",
                                chunk["index"], exc)
                    entry["status"] = "failed"
                    entry["note"] = "（この区間の解析に失敗しました）"
                    notes.append(
                        "[%s-%s] %s"
                        % (chunk["start_hms"], chunk["end_hms"],
                           entry["note"])
                    )
                entries.append(entry)
                save_notes(notes_file, meta, args.kick_url, entries)
            if analysed == 0:
                log.error("All chunk analyses failed; no article will be created.")
                return 1
    except Exception as exc:
        log.error("Audio processing failed: %s", exc)
        return 1

    if deepl is not None:
        log.info("DeepL: translated %d characters this run.",
                 deepl.chars_sent)

    # Two-stage writing - never a one-shot article from raw notes.
    try:
        outline = make_outline(client, meta, notes)
        article = write_article(client, meta, notes, outline)
    except Exception as exc:
        log.error("Article generation failed: %s", exc)
        return 1

    if not article.strip():
        log.error("Gemini returned an empty article; no file will be created.")
        return 1

    out_path = output_filename(meta, output_dir)
    header = (
        "<!-- Generated from %s -->\n"
        % (meta.get("webpage_url") or args.kick_url)
        + "<!-- Streamer: %s | Game: %s -->\n\n"
        % (meta.get("uploader") or "unknown", meta.get("game") or "unknown")
    )
    out_path.write_text(header + article.strip() + "\n", encoding="utf-8")
    log.info("Wrote article: %s", out_path)
    return 0


if __name__ == "__main__":
    sys.exit(main())
