import os
import json
import subprocess
import threading
import time
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
import re
import logging
import shutil

import pika
import yt_dlp

from db import SessionLocal
from config import Config
from models import DownloadJob
from utils import get_clean_youtube_url, init_db
from presets import PRESETS, AUDIO_PRESETS
from services import MAIN_QUEUE, DLQ_QUEUE, RETRY_TIERS, declare_job_queues, publish_job, detect_platform

# =========================
# LOGGING
# =========================
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s"
)
log = logging.getLogger("worker")

# =========================
# CONFIG
# =========================
DOWNLOAD_DIR = Config.DOWNLOAD_DIR
FFMPEG_CONTAINER = Config.FFMPEG_CONTAINER
COOKIES_PATH = getattr(Config, "COOKIES_PATH", None)

# Progress layout (percent of the whole job)
PREP_END = 5      # fetching metadata
DL_END = 65       # downloading streams
PROC_END = 99     # ffmpeg (merge / convert); 100 = done

# Shared thread pool: video + audio + thumbnail are downloaded in parallel
POOL = ThreadPoolExecutor(max_workers=4)


# =========================
# REAL-TIME PROGRESS
# =========================

def fmt_bytes(n: float | None) -> str:
    if not n:
        return "0 B"
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024 or unit == "GB":
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024


def fmt_eta(sec: float | None) -> str:
    if sec is None:
        return "--"
    sec = int(sec)
    m, s = divmod(sec, 60)
    h, m = divmod(m, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def update_job(job_id: int, **kwargs):
    with SessionLocal() as db:
        job = db.get(DownloadJob, job_id)
        if not job:
            return
        for k, v in kwargs.items():
            setattr(job, k, v)
        db.add(job)
        db.commit()


class JobReporter:
    """Throttled, monotonic progress writer (safe to call from many threads)."""

    def __init__(self, job_id: int, min_interval: float = 0.4):
        self.job_id = job_id
        self.min_interval = min_interval
        self.lock = threading.Lock()
        self.last_t = 0.0
        self.last_pct = -1
        self.last_status = None
        self.last_detail = None

    def report(self, status: str, pct: float, detail: str | None = None, force: bool = False):
        pct = int(min(100, max(0, pct)))
        with self.lock:
            now = time.monotonic()
            if status == self.last_status:
                pct = max(pct, self.last_pct)          # never go backwards inside a stage
            changed = status != self.last_status
            if not (force or changed):
                if now - self.last_t < self.min_interval:
                    return
                if pct == self.last_pct and detail == self.last_detail:
                    return
            self.last_t, self.last_pct = now, pct
            self.last_status, self.last_detail = status, detail
            try:
                update_job(self.job_id, status=status, progress=pct, detail=detail)
            except Exception as e:      # progress must never break the job
                log.warning(f"progress update failed: {e}")


class DownloadTracker:
    """Combines yt-dlp progress hooks of parallel streams into one overall progress."""

    def __init__(self, reporter: JobReporter):
        self.rep = reporter
        self.streams: dict[str, dict] = {}
        self.lock = threading.Lock()

    def hook(self, d):
        key = d.get("filename") or str(d.get("info_dict", {}).get("format_id"))
        status = d.get("status")
        with self.lock:
            s = self.streams.setdefault(key, {"dl": 0, "total": 0, "speed": 0, "eta": None})
            if status == "downloading":
                s["dl"] = d.get("downloaded_bytes") or 0
                s["total"] = d.get("total_bytes") or d.get("total_bytes_estimate") or s["total"]
                s["speed"] = d.get("speed") or 0
                s["eta"] = d.get("eta")
            elif status == "finished":
                s["dl"] = s["total"] = d.get("total_bytes") or d.get("downloaded_bytes") or s["total"]
                s["speed"], s["eta"] = 0, 0
            dl = sum(x["dl"] for x in self.streams.values())
            total = sum(x["total"] for x in self.streams.values())
            speed = sum(x["speed"] for x in self.streams.values())
            etas = [x["eta"] for x in self.streams.values() if x["eta"]]
            eta = max(etas) if etas else None

        frac = (dl / total) if total else 0
        pct = PREP_END + (DL_END - PREP_END) * min(1.0, frac)
        parts = [f"{fmt_bytes(dl)} / {fmt_bytes(total)}"]
        if speed:
            parts.append(f"{fmt_bytes(speed)}/s")
        if eta is not None:
            parts.append(f"ETA {fmt_eta(eta)}")
        self.rep.report("downloading", pct, " · ".join(parts))


class JobContext:
    def __init__(self, reporter: JobReporter, duration: float | None):
        self.reporter = reporter
        self.tracker = DownloadTracker(reporter)
        self.duration = duration


_ctx: JobContext | None = None   # worker handles one job at a time (prefetch_count=1)
_active_job_lock = threading.Lock()
_active_job_id: int | None = None

MAX_RETRIES = len(RETRY_TIERS)    # 4 delayed retries -> 5 total attempts

# Errors that will NEVER succeed on retry (fail fast so user isn't kept waiting)
_PERMANENT_ERROR_PATTERNS = (
    "private video",
    "this video is private",
    "video unavailable",
    "this video is unavailable",
    "has been removed",
    "account associated with this video has been terminated",
    "copyright claim",
    "members-only content",
    "join this channel to get access",
    "this live event will begin",
    "premieres in",
    "is a live stream",
    "live stream recording is not available",
    "invalid youtube url",
    "not a valid url",
)


def is_permanent_error(err: Exception | str) -> bool:
    msg = str(err or "").lower()
    if any(p in msg for p in _PERMANENT_ERROR_PATTERNS):
        return True
    # Age-restricted without cookies will never pass on retry
    if "sign in to confirm your age" in msg and not (COOKIES_PATH and os.path.exists(COOKIES_PATH)):
        return True
    return False


def friendly_error_message(err: Exception | str) -> str:
    raw = str(err or "Unknown error").strip()
    low = raw.lower()
    if "private video" in low:
        return "This video is private and cannot be downloaded."
    if "video unavailable" in low or "has been removed" in low:
        return "This video is unavailable or has been removed on YouTube."
    if "members-only" in low or "join this channel" in low:
        return "This video is members-only on YouTube."
    if "copyright" in low or "terminated" in low:
        return "This video is blocked due to copyright or channel removal."
    if "live event will begin" in low or "premieres in" in low or "is a live stream" in low:
        return "Live streams and upcoming premieres cannot be downloaded until they finish."
    if "sign in to confirm your age" in low:
        return "This video is age-restricted on YouTube."
    return raw[:300]


# =========================
# UTIL
# =========================

def quality_to_format(q: str | None) -> str | None:
    """
    Map a quality label to a yt-dlp format string.
    Explicitly EXCLUDES AV1 (av01) and VP9 (vp09) — both play only in VLC.
    H.264 (avc1) works on Windows Explorer, QuickTime, iOS, Android, TVs.
    """
    if not q:
        return None

    mapping = {
        "2160p": "bestvideo[vcodec^=avc1][vcodec!*=av01][vcodec!*=vp09][height<=2160]",
        "1440p": "bestvideo[vcodec^=avc1][vcodec!*=av01][vcodec!*=vp09][height<=1440]",
        "1080p": "bestvideo[vcodec^=avc1][vcodec!*=av01][vcodec!*=vp09][height<=1080]",
        "720p":  "bestvideo[vcodec^=avc1][vcodec!*=av01][vcodec!*=vp09][height<=720]",
        "480p":  "bestvideo[vcodec^=avc1][vcodec!*=av01][vcodec!*=vp09][height<=480]",
        "360p":  "bestvideo[vcodec^=avc1][vcodec!*=av01][vcodec!*=vp09][height<=360]",
    }
    if re.fullmatch(r"\d+", str(q)):
        return f"{q}/bestvideo[vcodec^=avc1]/bestvideo"
    return mapping.get(q, None)


def safe_filename(name: str, max_length: int = 150) -> str:
    name = re.sub(r'[\\/*?:"<>|]', "", name)
    return name.strip()[:max_length] or "video"


def file_nonempty(path: str) -> bool:
    try:
        return os.path.getsize(path) > 0
    except OSError:
        return False


def download_thumbnail(url: str, dest: str) -> str | None:
    """Download the thumbnail to dest with a hard timeout. Returns path or None."""
    try:
        req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
        with urllib.request.urlopen(req, timeout=10) as resp, open(dest, "wb") as out:
            shutil.copyfileobj(resp, out)
        if file_nonempty(dest):
            log.info(f"Thumbnail saved: {dest}")
            return dest
    except Exception as e:
        log.warning(f"Thumbnail download failed: {e}")
    return None


# =========================
# FFMPEG
# =========================

def run_ffmpeg(cmd: list[str], label: str = "Processing"):
    """
    Run ffmpeg (inside the helper container) and stream real-time progress
    from `-progress pipe:1` into the job record.
    """
    idx = cmd.index("ffmpeg")
    cmd = cmd[:idx + 1] + ["-nostats", "-progress", "pipe:1"] + cmd[idx + 1:]
    log.info(f"ffmpeg cmd: {' '.join(cmd)}")

    ctx = _ctx
    duration = ctx.duration if ctx else None

    proc = subprocess.Popen(
        cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        text=True, bufsize=1, errors="replace",
    )
    err_tail: deque[str] = deque(maxlen=30)

    def drain_stderr():
        for line in proc.stderr:
            err_tail.append(line.rstrip())

    t = threading.Thread(target=drain_stderr, daemon=True)
    t.start()

    speed = ""
    for line in proc.stdout:
        key, _, val = line.strip().partition("=")
        if key == "speed":
            speed = val
        elif key in ("out_time_us", "out_time_ms") and ctx:
            try:
                secs = int(val) / 1_000_000
            except ValueError:
                continue
            if duration:
                frac = min(1.0, secs / duration)
                pct = DL_END + (PROC_END - DL_END) * frac
                detail = f"{label} · {int(frac * 100)}%"
                if speed and speed != "N/A":
                    detail += f" · {speed} speed"
                ctx.reporter.report("converting", pct, detail)

    rc = proc.wait()
    t.join(timeout=2)
    if rc != 0:
        raise RuntimeError("ffmpeg failed: " + " | ".join(list(err_tail)[-5:]))


def run_ffmpeg_merge(video_path: str, audio_path: str, output_path: str,
                     thumb_path: str | None = None):
    """
    Merge video + audio into an MP4.
    - Forces H.264 video copy + AAC audio (universal compatibility).
    - Embeds thumbnail as attached_pic when available.
    - movflags +faststart moves the moov atom to the front for web/streaming.
    """
    cmd = [
        "docker", "exec", FFMPEG_CONTAINER,
        "ffmpeg", "-y",
        "-i", video_path,
        "-i", audio_path,
    ]

    if thumb_path:
        cmd += ["-i", thumb_path]
        cmd += [
            "-map", "0:v:0",
            "-map", "1:a:0?",
            "-map", "2:v:0",            # thumbnail as third stream
            "-c:v:0", "copy",           # copy main video (H.264 already)
            "-c:a:0", "aac",
            "-c:v:1", "mjpeg",          # encode thumbnail as MJPEG for MP4
            "-disposition:v:1", "attached_pic",  # mark as cover art
        ]
    else:
        cmd += [
            "-map", "0:v:0",
            "-map", "1:a:0?",
            "-c:v", "copy",
            "-c:a", "aac",
        ]

    cmd += ["-movflags", "+faststart", output_path]
    try:
        run_ffmpeg(cmd, "Merging")
    except RuntimeError as e:
        if thumb_path:
            log.warning(f"Merge failed with thumbnail ({e}) — retrying without cover art")
            run_ffmpeg_merge(video_path, audio_path, output_path, thumb_path=None)
            return
        raise


def run_ffmpeg_mp3(input_path: str, output_path: str, thumb_path: str | None = None):
    """Convert audio to MP3. Embeds thumbnail as ID3 cover art when available."""
    cmd = ["docker", "exec", FFMPEG_CONTAINER, "ffmpeg", "-y", "-i", input_path]

    if thumb_path:
        cmd += [
            "-i", thumb_path,
            "-map", "0:a:0",
            "-map", "1:v:0",
            "-c:a", "libmp3lame",
            "-q:a", "2",
            "-c:v", "mjpeg",
            "-id3v2_version", "3",
            "-metadata:s:v", "title=Album cover",
            "-metadata:s:v", "comment=Cover (front)",
        ]
    else:
        cmd += ["-vn", "-c:a", "libmp3lame", "-q:a", "2"]

    cmd.append(output_path)
    try:
        run_ffmpeg(cmd, "Converting to MP3")
    except RuntimeError as e:
        if thumb_path:
            log.warning(f"MP3 encode failed with thumbnail ({e}) — retrying without cover art")
            run_ffmpeg_mp3(input_path, output_path, thumb_path=None)
            return
        raise


def probe_codec(path: str) -> str:
    r = subprocess.run(
        ["docker", "exec", FFMPEG_CONTAINER, "ffprobe", "-v", "error",
         "-select_streams", "v:0", "-show_entries", "stream=codec_name",
         "-of", "default=noprint_wrappers=1:nokey=1", path],
        capture_output=True, text=True,
    )
    return r.stdout.strip()


def run_ffmpeg_preset(video_path: str, audio_path: str, output_path: str,
                      preset: dict, thumb_path: str | None = None):
    """
    Re-encode to a platform preset (H.264 + AAC MP4).
    Scales to fit the target size and fills the rest with a blurred copy of the video.
    """
    size = preset.get("size")
    fps = preset.get("fps")
    codec = probe_codec(video_path)

    # "Best quality": stream copy when the source is already H.264
    if not size and not fps and codec == "h264":
        return run_ffmpeg_merge(video_path, audio_path, output_path, thumb_path)

    if size:
        w, h = size
        tail = f",fps={fps}" if fps else ""
        filters = (
            f"[0:v]split=2[a][b];"
            f"[a]scale={w}:{h}:force_original_aspect_ratio=increase,crop={w}:{h},boxblur=25:5[bg];"
            f"[b]scale={w}:{h}:force_original_aspect_ratio=decrease[fg];"
            f"[bg][fg]overlay=(W-w)/2:(H-h)/2,setsar=1{tail},format=yuv420p[v]"
        )
    elif fps:
        filters = f"[0:v]fps={fps},format=yuv420p[v]"
    else:
        filters = "[0:v]format=yuv420p[v]"

    cmd = [
        "docker", "exec", FFMPEG_CONTAINER, "ffmpeg", "-y",
        "-i", video_path, "-i", audio_path,
    ]
    if thumb_path:
        cmd += ["-i", thumb_path]
    cmd += ["-filter_complex", filters, "-map", "[v]", "-map", "1:a:0?"]
    if thumb_path:
        cmd += ["-map", "2:v:0"]

    cmd += [
        "-c:v:0", "libx264", "-profile:v:0", "high",
        "-preset:v:0", preset.get("x264_preset", "medium"),
        "-crf:v:0", str(preset.get("crf", 20)),
        "-threads", "0",
        "-c:a:0", "aac", "-b:a:0", preset.get("abr", "192k"),
    ]
    if preset.get("maxrate"):
        mr = int(preset["maxrate"].rstrip("k"))
        cmd += ["-maxrate:v:0", preset["maxrate"], "-bufsize:v:0", f"{mr * 2}k"]
    if thumb_path:
        cmd += ["-c:v:1", "mjpeg", "-disposition:v:1", "attached_pic"]

    cmd += ["-movflags", "+faststart", output_path]
    try:
        run_ffmpeg(cmd, "Encoding")
    except RuntimeError as e:
        if thumb_path:
            log.warning(f"Preset encode failed with thumbnail ({e}) — retrying without cover art")
            run_ffmpeg_preset(video_path, audio_path, output_path, preset, thumb_path=None)
            return
        raise


def run_ffmpeg_audio(input_path: str, output_path: str, ap: dict, thumb_path: str | None = None):
    """Convert audio to a preset format (mp3 / m4a / opus / wav)."""
    cmd = ["docker", "exec", FFMPEG_CONTAINER, "ffmpeg", "-y", "-i", input_path]
    use_thumb = bool(thumb_path) and ap.get("thumb")
    if use_thumb:
        cmd += ["-i", thumb_path, "-map", "0:a:0", "-map", "1:v:0", "-c:v", "mjpeg"]
        if ap["ext"] == "mp3":
            cmd += ["-id3v2_version", "3",
                    "-metadata:s:v", "title=Album cover",
                    "-metadata:s:v", "comment=Cover (front)"]
        else:
            cmd += ["-disposition:v:0", "attached_pic"]
    else:
        cmd += ["-vn"]
    cmd += ap["args"] + [output_path]
    try:
        run_ffmpeg(cmd, f"Converting to {ap['ext'].upper()}")
    except RuntimeError as e:
        if use_thumb:
            log.warning(f"Audio encode failed with thumbnail ({e}) — retrying without cover art")
            run_ffmpeg_audio(input_path, output_path, ap, thumb_path=None)
            return
        raise


# =========================
# YT-DLP OPTIONS
# =========================

def get_ytdl_opts(outtmpl=None, fmt=None, progress=False, retry_count: int = 0, platform: str = "youtube"):
    """
    Build yt-dlp options with platform-aware defaults and escalating retry strategy.
    Supports YouTube, Facebook, Instagram, and TikTok cleanly.
    """
    is_yt = (platform == "youtube")
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,
        "nocheckcertificate": True,
        "noplaylist": True,
        "socket_timeout": 25,
        "retries": 5,
        "fragment_retries": 6,
        "concurrent_fragment_downloads": 4 if retry_count == 0 else 1,
        # ⚠️  DO NOT set allow_unplayable_formats=True — it overrides format filters.
        # ⚠️  DO NOT override http_headers["User-Agent"] — causes HTTP 403 Forbidden.
        "format_sort": ["vcodec:avc1", "res", "fps"],  # prefer H.264 globally
    }

    if is_yt:
        opts["remote_components"] = ["ejs:github"]     # enable Deno JS challenge solver for YouTube

    if retry_count >= 1:
        opts["source_address"] = "0.0.0.0"             # force IPv4 (avoids IPv6 403/throttle)
        opts["cachedir"] = False                       # bypass stale player/session cache
    if is_yt and retry_count == 2:
        opts["extractor_args"] = {"youtube": {"player_client": ["tv", "web"]}}
    elif is_yt and retry_count == 3:
        opts["extractor_args"] = {"youtube": {"player_client": ["mweb", "android_vr", "tv"]}}

    if outtmpl:
        opts["outtmpl"] = outtmpl
    if fmt:
        opts["format"] = fmt
    if progress and _ctx:
        opts["progress_hooks"] = [_ctx.tracker.hook]

    if COOKIES_PATH and os.path.exists(COOKIES_PATH):
        opts["cookiefile"] = COOKIES_PATH
    if getattr(Config, "YTDLP_PROXY", None):
        opts["proxy"] = Config.YTDLP_PROXY

    return opts


def _download_combined_media(url: str, tmp_dir: str, max_height: int | None, retry_count: int, platform: str):
    """
    Download Facebook / Instagram / TikTok video cleanly.
    Handles both single-stream muxed MP4s (TikTok/Reels) and DASH video+audio streams.
    """
    media_tmpl = os.path.join(tmp_dir, "media.%(ext)s")
    if max_height:
        chain = [
            f"bestvideo[height<={max_height}][ext=mp4]+bestaudio[ext=m4a]/bestvideo[height<={max_height}]+bestaudio/best[height<={max_height}]/best",
            "bestvideo+bestaudio/best",
            "best",
        ]
    else:
        chain = [
            "bestvideo[ext=mp4]+bestaudio[ext=m4a]/bestvideo+bestaudio/best[ext=mp4]/best",
            "best",
        ]

    last_err = None
    for f in chain:
        try:
            log.info(f"Trying {platform} format (attempt {retry_count + 1}): {f}")
            opts = get_ytdl_opts(media_tmpl, f, progress=True, retry_count=retry_count, platform=platform)
            opts["merge_output_format"] = "mp4"
            with yt_dlp.YoutubeDL(opts) as ydl:
                ydl.download([url])
            last_err = None
            break
        except Exception as e:
            log.warning(f"{platform} format failed: {f} -> {e}")
            last_err = e
            if is_permanent_error(e):
                raise

    if last_err:
        raise last_err

    files = [p for p in Path(tmp_dir).glob("media.*") if not p.name.endswith(".part")]
    if not files or not file_nonempty(str(files[0])):
        raise RuntimeError(f"Missing downloaded {platform} media file")
    return str(files[0])


# =========================
# DOWNLOAD CORE
# =========================

def _download_video_stream(url: str, tmp_dir: str, fmt: str | None, any_codec: bool, retry_count: int = 0):
    video_tmpl = os.path.join(tmp_dir, "video.%(ext)s")
    # On retry >= 2 allow any codec (we will auto-transcode AV1/VP9 to H.264 instead of failing)
    allow_any = any_codec or retry_count >= 2

    def build_format_chain(user_fmt):
        if allow_any:
            chain = [user_fmt, "bestvideo", "best[height<=1080]/best"] if user_fmt else ["bestvideo", "best"]
            return [c for c in chain if c]

        no_av1_vp9 = "[vcodec!*=av01][vcodec!*=vp09]"
        if user_fmt:
            return [
                user_fmt,
                f"bestvideo[vcodec^=avc1]{no_av1_vp9}",
                f"bestvideo[ext=mp4]{no_av1_vp9}",
                f"bestvideo{no_av1_vp9}",
                "bestvideo",   # final fallback: will auto-transcode to H.264 if AV1/VP9
            ]
        return [
            f"bestvideo[vcodec^=avc1]{no_av1_vp9}",
            f"bestvideo[ext=mp4]{no_av1_vp9}",
            f"bestvideo{no_av1_vp9}",
            "bestvideo",
        ]

    last_error = None
    for f in build_format_chain(fmt):
        try:
            log.info(f"Trying video format (attempt {retry_count + 1}): {f}")
            with yt_dlp.YoutubeDL(get_ytdl_opts(video_tmpl, f, progress=True, retry_count=retry_count)) as ydl:
                ydl.download([url])
            last_error = None
            break
        except Exception as e:
            log.warning(f"Format failed: {f} -> {e}")
            last_error = e
            if is_permanent_error(e):
                raise

    if last_error:
        raise last_error

    video_files = list(Path(tmp_dir).glob("video.*"))
    if not video_files:
        raise RuntimeError("Missing video file after download")
    return str(video_files[0])


def _download_audio_stream(url: str, tmp_dir: str, retry_count: int = 0):
    audio_tmpl = os.path.join(tmp_dir, "audio.%(ext)s")
    log.info(f"Downloading audio stream (attempt {retry_count + 1})...")
    last_err = None
    for afmt in ("bestaudio[ext=m4a]/bestaudio", "bestaudio/best"):
        try:
            with yt_dlp.YoutubeDL(get_ytdl_opts(audio_tmpl, afmt, progress=True, retry_count=retry_count)) as ydl:
                ydl.download([url])
            last_err = None
            break
        except Exception as e:
            log.warning(f"Audio format failed: {afmt} -> {e}")
            last_err = e
            if is_permanent_error(e):
                raise
    if last_err:
        raise last_err
    audio = list(Path(tmp_dir).glob("audio.*"))
    if not audio:
        raise RuntimeError("Missing audio file after download")
    return str(audio[0])


def download_video_audio(url: str, tmp_dir: str, fmt: str | None, any_codec: bool = False, retry_count: int = 0):
    """Download video and audio streams (parallel on attempt 0, sequential on retries to avoid YouTube throttling)."""
    if retry_count == 0:
        fv = POOL.submit(_download_video_stream, url, tmp_dir, fmt, any_codec, retry_count)
        fa = POOL.submit(_download_audio_stream, url, tmp_dir, retry_count)
        return fv.result(), fa.result()
    v = _download_video_stream(url, tmp_dir, fmt, any_codec, retry_count)
    a = _download_audio_stream(url, tmp_dir, retry_count)
    return v, a


# =========================
# WORKER CALLBACK
# =========================

def _route_to_retry_or_dlq(ch, payload: dict, job_id: int | None, err: Exception):
    """
    Non-blocking RabbitMQ retry pattern:
    - Permanent error (private/deleted/copyright): fail immediately & send to DLQ.
    - Transient error & retries left: publish to delayed TTL retry queue (10s/30s/90s/180s),
      keeping job status = 'queued' so customer never sees a failure or has to retry!
    - Retries exhausted: mark job failed with friendly message & preserve payload in DLQ.
    """
    retry_count = int(payload.get("retry_count", 0))
    permanent = is_permanent_error(err)
    friendly = friendly_error_message(err)

    if not permanent and retry_count < MAX_RETRIES:
        delay_sec, retry_queue = RETRY_TIERS[retry_count]
        next_payload = dict(payload)
        next_payload["retry_count"] = retry_count + 1
        next_payload["last_error"] = str(err)[:300]
        try:
            ch.basic_publish(
                exchange="",
                routing_key=retry_queue,
                body=json.dumps(next_payload),
                properties=pika.BasicProperties(delivery_mode=2),
            )
        except Exception:
            publish_job(next_payload, queue_name=retry_queue)

        attempt_num = retry_count + 2
        total_attempts = MAX_RETRIES + 1
        log.warning(
            f"Job {job_id} transient error ({str(err)[:160]}) → "
            f"scheduled automatic retry {attempt_num}/{total_attempts} via {retry_queue}"
        )
        if job_id:
            update_job(
                job_id,
                status="queued",
                progress=0,
                error_message=None,
                detail=f"Auto-retrying ({attempt_num}/{total_attempts}) in {delay_sec}s…",
            )
        return

    # Permanent error or retries exhausted → send copy to DLQ & mark failed
    dlq_payload = dict(payload)
    dlq_payload["retry_count"] = retry_count
    dlq_payload["permanent"] = permanent
    dlq_payload["error"] = str(err)[:500]
    dlq_payload["failed_at"] = datetime.utcnow().isoformat() + "Z"
    try:
        ch.basic_publish(
            exchange="",
            routing_key=DLQ_QUEUE,
            body=json.dumps(dlq_payload),
            properties=pika.BasicProperties(delivery_mode=2),
        )
    except Exception:
        try:
            publish_job(dlq_payload, queue_name=DLQ_QUEUE)
        except Exception as dlq_err:
            log.error(f"Failed to publish job {job_id} to DLQ: {dlq_err}")

    log.error(f"Job {job_id} permanently failed (attempts={retry_count + 1}, permanent={permanent}): {friendly}")
    if job_id:
        update_job(job_id, status="failed", error_message=friendly, detail=None)


def process_job(ch, method, properties, body):
    global _ctx, _active_job_id
    job_id = None
    tmp_dir = None
    payload = {}

    try:
        log.info("========== NEW JOB RECEIVED ==========")

        payload = json.loads(body)
        job_id = payload["job_id"]
        retry_count = int(payload.get("retry_count", 0))
        url = get_clean_youtube_url(payload["url"])
        quality = payload.get("quality")
        audio_only = payload.get("audio_only", False)

        # Idempotency check: skip if job was deleted or already completed on disk
        with SessionLocal() as db:
            existing = db.get(DownloadJob, job_id)
            if not existing:
                log.warning(f"Job {job_id} not found in DB — acknowledging and skipping.")
                ch.basic_ack(delivery_tag=method.delivery_tag)
                return
            if existing.status == "done" and existing.output_file:
                if os.path.exists(os.path.join(DOWNLOAD_DIR, existing.output_file)):
                    log.info(f"Job {job_id} already DONE ({existing.output_file}) — skipping duplicate.")
                    ch.basic_ack(delivery_tag=method.delivery_tag)
                    return

        with _active_job_lock:
            _active_job_id = job_id

        platform = detect_platform(url) or "youtube"
        preset_key = quality[7:] if (quality and quality.startswith("preset:")) else None
        preset = PRESETS.get(preset_key) if preset_key else None
        audio_preset_key = quality[8:] if (quality and quality.startswith("apreset:")) else None
        audio_preset = AUDIO_PRESETS.get(audio_preset_key) if audio_preset_key else None
        if preset:
            fmt = f"bestvideo[height<={preset['src_height']}]"
        else:
            fmt = quality_to_format(quality)

        log.info(f"Job ID : {job_id} [{platform}] (attempt {retry_count + 1}/{MAX_RETRIES + 1})")
        log.info(f"URL    : {url}")
        log.info(f"Quality: {quality} → format: {fmt}")

        reporter = JobReporter(job_id)
        _ctx = JobContext(reporter, None)
        prep_msg = "Fetching video info…" if retry_count == 0 else f"Retrying automatically ({retry_count + 1}/{MAX_RETRIES + 1})…"
        reporter.report("preparing", 1, prep_msg, force=True)

        tmp_dir = os.path.join(DOWNLOAD_DIR, f"tmp-{job_id}")
        if os.path.exists(tmp_dir):
            shutil.rmtree(tmp_dir, ignore_errors=True)
        os.makedirs(tmp_dir, exist_ok=True)

        # ── Extract metadata + thumbnail URL (single network call) ────────
        with yt_dlp.YoutubeDL(get_ytdl_opts(retry_count=retry_count, platform=platform)) as ydl:
            info = ydl.extract_info(url, download=False)
            raw_title = info.get("title") or info.get("fulltitle") or info.get("description") or f"{platform}-{job_id}"
            title = safe_filename(str(raw_title).splitlines()[0])
        if info.get("is_live"):
            raise RuntimeError("This video is a live stream and cannot be downloaded until it ends.")
        _ctx.duration = info.get("duration")
        update_job(job_id, title=str(raw_title).splitlines()[0][:200])

        thumb_url = None
        thumbnails = info.get("thumbnails") or []
        if thumbnails:
            jpeg_thumbs = [t for t in thumbnails if str(t.get("url", "")).endswith(".jpg")]
            thumb_url = (jpeg_thumbs[-1] if jpeg_thumbs else thumbnails[-1]).get("url")
        if not thumb_url:
            thumb_url = info.get("thumbnail")

        # Thumbnail downloads in the background while the media downloads
        thumb_future = None
        if thumb_url:
            thumb_future = POOL.submit(download_thumbnail, thumb_url, os.path.join(tmp_dir, "thumb.jpg"))

        reporter.report("downloading", PREP_END, "Starting download…", force=True)

        def get_thumb():
            return thumb_future.result() if thumb_future else None

        # ── Audio-only path ───────────────────────────────────────────────
        if audio_only:
            if quality and re.fullmatch(r"\d+", str(quality)):
                audio_fmt = f"{quality}/bestaudio/best"
            else:
                audio_fmt = "bestaudio[ext=m4a]/bestaudio/best"
            audio_raw = os.path.join(tmp_dir, "audio.%(ext)s")
            with yt_dlp.YoutubeDL(get_ytdl_opts(audio_raw, audio_fmt, progress=True, retry_count=retry_count, platform=platform)) as ydl:
                ydl.download([url])

            audio_files = list(Path(tmp_dir).glob("audio.*"))
            if not audio_files or not file_nonempty(str(audio_files[0])):
                raise RuntimeError("Downloaded audio file is empty")
            audio_src = str(audio_files[0])

            thumb_file = get_thumb()
            reporter.report("converting", DL_END, "Converting audio…", force=True)
            if audio_preset:
                final = f"{title}{audio_preset['suffix']}.{audio_preset['ext']}"
                run_ffmpeg_audio(audio_src, os.path.join(DOWNLOAD_DIR, final), audio_preset, thumb_file)
            else:
                final = f"{title}.mp3"
                run_ffmpeg_mp3(audio_src, os.path.join(DOWNLOAD_DIR, final), thumb_file)

        # ── Platform preset path ──────────────────────────────────────────
        elif preset:
            if platform == "youtube":
                video_file, audio_file = download_video_audio(
                    url, tmp_dir, fmt, any_codec=True, retry_count=retry_count
                )
            else:
                media_file = _download_combined_media(url, tmp_dir, preset.get("src_height"), retry_count, platform)
                video_file, audio_file = media_file, media_file
            if not file_nonempty(video_file) or not file_nonempty(audio_file):
                raise RuntimeError("Downloaded media is empty")

            final = f"{title} [{preset_key}].mp4"
            reporter.report("converting", DL_END, "Starting encoder…", force=True)
            run_ffmpeg_preset(video_file, audio_file, os.path.join(DOWNLOAD_DIR, final),
                              preset, thumb_path=get_thumb())

        # ── Video + Audio path ────────────────────────────────────────────
        else:
            if platform == "youtube":
                video_file, audio_file = download_video_audio(
                    url, tmp_dir, fmt, any_codec=False, retry_count=retry_count
                )
            else:
                m_h = re.match(r"^(\d{3,4})p", str(quality or ""))
                max_h = int(m_h.group(1)) if m_h else None
                media_file = _download_combined_media(url, tmp_dir, max_h, retry_count, platform)
                video_file, audio_file = media_file, media_file

            if not file_nonempty(video_file):
                raise RuntimeError("Video file is empty")
            if not file_nonempty(audio_file):
                raise RuntimeError("Audio file is empty")

            final = f"{title}.mp4"
            detected = probe_codec(video_file)
            if detected and detected != "h264":
                # Auto-transcode AV1/VP9 to universally compatible H.264 instead of failing!
                log.info(f"Source codec is {detected} — auto-transcoding to H.264 MP4")
                reporter.report("converting", DL_END, "Encoding to H.264 MP4…", force=True)
                run_ffmpeg_preset(
                    video_file, audio_file, os.path.join(DOWNLOAD_DIR, final),
                    {"size": None, "fps": None, "crf": 20, "x264_preset": "veryfast", "abr": "192k"},
                    thumb_path=get_thumb(),
                )
            else:
                reporter.report("merging", DL_END, "Merging video and audio…", force=True)
                run_ffmpeg_merge(video_file, audio_file, os.path.join(DOWNLOAD_DIR, final),
                                 thumb_path=get_thumb())

        # ── Verify final output exists and is non-empty ───────────────────
        final_path = os.path.join(DOWNLOAD_DIR, final)
        if not file_nonempty(final_path):
            raise RuntimeError("Output file is missing or empty after processing")

        # ── Done ──────────────────────────────────────────────────────────
        update_job(job_id, status="done", progress=100, output_file=final, error_message=None, detail="Ready to download")
        ch.basic_ack(delivery_tag=method.delivery_tag)
        log.info(f"Job {job_id} DONE → {final}")

    except Exception as e:
        log.exception(f"Worker error on job {job_id}")
        _route_to_retry_or_dlq(ch, payload, job_id, e)
        # Always ACK after routing to retry queue or DLQ so RabbitMQ never tight-loops
        try:
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:
            pass

    finally:
        _ctx = None
        with _active_job_lock:
            _active_job_id = None
        if tmp_dir and os.path.exists(tmp_dir):
            shutil.rmtree(tmp_dir, ignore_errors=True)


# =========================
# ORPHAN RECOVERY (NEVER LOSE JOBS ON CRASH / RESTART)
# =========================

def _total_queued_messages(ch) -> int:
    total = 0
    for qname in (MAIN_QUEUE, *(q for _, q in RETRY_TIERS)):
        try:
            res = ch.queue_declare(queue=qname, passive=True)
            total += int(res.method.message_count or 0)
        except Exception:
            pass
    return total


def recover_orphaned_jobs(ch=None, include_empty_queued: bool = False):
    """
    Re-queue jobs interrupted by a worker crash, OOM, deploy, or RabbitMQ restart:
    1. Any job in ('preparing', 'downloading', 'converting', 'merging') not currently
       running on this worker is guaranteed interrupted -> re-queue to yt_jobs.
    2. If RabbitMQ queues are completely empty and recent 'queued' jobs exist (>3 min old),
       re-publish them so even a RabbitMQ restart never loses a customer job.
    """
    with _active_job_lock:
        running_id = _active_job_id

    cutoff = datetime.utcnow() - timedelta(hours=6)
    in_flight = ("preparing", "downloading", "converting", "merging")

    recovered = 0
    with SessionLocal() as db:
        stuck = (
            db.query(DownloadJob)
            .filter(DownloadJob.status.in_(in_flight), DownloadJob.created_at >= cutoff)
            .all()
        )
        for job in stuck:
            if job.id == running_id:
                continue
            job.status = "queued"
            job.progress = 0
            job.detail = "Resuming automatically after restart…"
            db.commit()
            publish_job({
                "job_id": job.id,
                "url": job.youtube_url,
                "quality": job.quality,
                "audio_only": bool(job.audio_only),
                "user_id": job.user_id,
                "retry_count": 1,
            })
            recovered += 1
            log.warning(f"Recovered interrupted job #{job.id} → re-queued to {MAIN_QUEUE}")

        if include_empty_queued and ch is not None and _total_queued_messages(ch) == 0:
            stale_queued_cutoff = datetime.utcnow() - timedelta(minutes=3)
            orphaned_q = (
                db.query(DownloadJob)
                .filter(
                    DownloadJob.status == "queued",
                    DownloadJob.created_at >= cutoff,
                    DownloadJob.created_at <= stale_queued_cutoff,
                )
                .all()
            )
            for job in orphaned_q:
                if job.id == running_id:
                    continue
                job.detail = "Re-queued automatically…"
                db.commit()
                publish_job({
                    "job_id": job.id,
                    "url": job.youtube_url,
                    "quality": job.quality,
                    "audio_only": bool(job.audio_only),
                    "user_id": job.user_id,
                    "retry_count": 1,
                })
                recovered += 1
                log.warning(f"Recovered orphaned queued job #{job.id} → re-queued to {MAIN_QUEUE}")

    if recovered:
        log.info(f"Orphan recovery complete: {recovered} job(s) restored.")


def _recovery_watchdog():
    """Periodic safety sweep every 3 minutes in case a job ever becomes orphaned."""
    while True:
        time.sleep(180)
        try:
            recover_orphaned_jobs(ch=None, include_empty_queued=False)
        except Exception as e:
            log.warning(f"Recovery watchdog error: {e}")


# =========================
# MAIN (AUTO-RECONNECT CONSUMER LOOP)
# =========================

def main():
    log.info("Worker starting...")
    init_db()

    threading.Thread(target=_recovery_watchdog, daemon=True).start()

    backoff = 2
    while True:
        connection = None
        try:
            params = pika.URLParameters(Config.RABBITMQ_URL)
            params.heartbeat = 1800
            params.blocked_connection_timeout = 1800

            connection = pika.BlockingConnection(params)
            channel = connection.channel()

            declare_job_queues(channel)
            channel.basic_qos(prefetch_count=1)

            # Recover any jobs interrupted by a previous crash or RabbitMQ restart
            recover_orphaned_jobs(ch=channel, include_empty_queued=True)

            channel.basic_consume(
                queue=MAIN_QUEUE,
                on_message_callback=process_job,
            )

            backoff = 2
            log.info("Waiting for jobs (with 4-tier delayed retry queue + DLQ)...")
            channel.start_consuming()
        except KeyboardInterrupt:
            log.info("Worker shutting down...")
            break
        except Exception as e:
            log.error(f"RabbitMQ connection lost ({e}) — reconnecting in {backoff}s…")
            time.sleep(backoff)
            backoff = min(15, backoff * 2)
        finally:
            if connection and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    pass


if __name__ == "__main__":
    main()
