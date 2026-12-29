import os
import json
import subprocess
import threading
import time
import urllib.request
from collections import deque
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
import re
import logging
import shutil

import pika
import yt_dlp

from db import SessionLocal
from config import Config
from models import DownloadJob
from utils import get_clean_youtube_url
from presets import PRESETS, AUDIO_PRESETS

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
    return mapping.get(q, None)


def safe_filename(name: str, max_length: int = 150) -> str:
    name = re.sub(r'[\\/*?:"<>|]', "", name)
    return name.strip()[:max_length]


def file_nonempty(path: str) -> bool:
    try:
        return os.path.getsize(path) > 0
    except OSError:
        return False


def download_thumbnail(url: str, dest: str) -> str | None:
    """Download the thumbnail to dest. Returns the path on success, None on failure."""
    try:
        urllib.request.urlretrieve(url, dest)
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
            "-map", "1:a:0",
            "-map", "2:v:0",            # thumbnail as third stream
            "-c:v:0", "copy",           # copy main video (H.264 already)
            "-c:a:0", "aac",
            "-c:v:1", "mjpeg",          # encode thumbnail as MJPEG for MP4
            "-disposition:v:1", "attached_pic",  # mark as cover art
        ]
    else:
        cmd += [
            "-map", "0:v:0",
            "-map", "1:a:0",
            "-c:v", "copy",
            "-c:a", "aac",
        ]

    cmd += ["-movflags", "+faststart", output_path]
    run_ffmpeg(cmd, "Merging")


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
    run_ffmpeg(cmd, "Converting to MP3")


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
    cmd += ["-filter_complex", filters, "-map", "[v]", "-map", "1:a:0"]
    if thumb_path:
        cmd += ["-map", "2:v:0"]

    cmd += [
        "-c:v:0", "libx264", "-profile:v", "high",
        "-preset", preset.get("x264_preset", "medium"),
        "-crf", str(preset.get("crf", 20)),
        "-threads", "0",
        "-c:a", "aac", "-b:a", preset.get("abr", "192k"),
    ]
    if preset.get("maxrate"):
        mr = int(preset["maxrate"].rstrip("k"))
        cmd += ["-maxrate", preset["maxrate"], "-bufsize", f"{mr * 2}k"]
    if thumb_path:
        cmd += ["-c:v:1", "mjpeg", "-disposition:v:1", "attached_pic"]

    cmd += ["-movflags", "+faststart", output_path]
    run_ffmpeg(cmd, "Encoding")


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
    run_ffmpeg(cmd, f"Converting to {ap['ext'].upper()}")


# =========================
# YT-DLP OPTIONS
# =========================

def get_ytdl_opts(outtmpl=None, fmt=None, progress=False):
    opts = {
        "quiet": True,
        "no_warnings": True,
        "noprogress": True,
        "nocheckcertificate": True,
        "socket_timeout": 20,
        "retries": 5,
        "fragment_retries": 5,
        "concurrent_fragment_downloads": 8,   # faster DASH/HLS downloads
        # ⚠️  DO NOT set allow_unplayable_formats=True — it overrides format filters
        #     and lets yt-dlp grab AV1/VP9 even when you explicitly excluded them.
        "format_sort": ["vcodec:avc1", "res", "fps"],  # prefer H.264 globally
        "http_headers": {
            "User-Agent": "Mozilla/5.0 Chrome/120 Safari/537.36"
        }
    }

    if outtmpl:
        opts["outtmpl"] = outtmpl
    if fmt:
        opts["format"] = fmt
    if progress and _ctx:
        opts["progress_hooks"] = [_ctx.tracker.hook]

    if COOKIES_PATH and os.path.exists(COOKIES_PATH):
        opts["cookiefile"] = COOKIES_PATH

    return opts


# =========================
# DOWNLOAD CORE
# =========================

def _download_video_stream(url: str, tmp_dir: str, fmt: str | None, any_codec: bool):
    video_tmpl = os.path.join(tmp_dir, "video.%(ext)s")

    def build_format_chain(user_fmt):
        """
        Every entry HARD-EXCLUDES av01 and vp09 so yt-dlp can never
        silently fall through to an incompatible codec (unless any_codec).
        """
        if any_codec:
            # presets re-encode anyway, so any source codec is fine
            return [user_fmt, "bestvideo"] if user_fmt else ["bestvideo"]

        no_av1_vp9 = "[vcodec!*=av01][vcodec!*=vp09]"
        if user_fmt:
            return [
                user_fmt,
                f"bestvideo[vcodec^=avc1]{no_av1_vp9}",
                f"bestvideo[ext=mp4]{no_av1_vp9}",
                f"bestvideo{no_av1_vp9}",
            ]
        return [
            f"bestvideo[vcodec^=avc1]{no_av1_vp9}",
            f"bestvideo[ext=mp4]{no_av1_vp9}",
            f"bestvideo{no_av1_vp9}",
        ]

    last_error = None
    for f in build_format_chain(fmt):
        try:
            log.info(f"Trying video format: {f}")
            with yt_dlp.YoutubeDL(get_ytdl_opts(video_tmpl, f, progress=True)) as ydl:
                ydl.download([url])
            last_error = None
            break
        except Exception as e:
            log.warning(f"Format failed: {f} -> {e}")
            last_error = e

    if last_error and any_codec:
        raise last_error
    if last_error:
        log.warning("All format attempts failed → fallback: best excluding AV1/VP9")
        with yt_dlp.YoutubeDL(get_ytdl_opts(
                video_tmpl, "bestvideo[vcodec!*=av01][vcodec!*=vp09]", progress=True)) as ydl:
            ydl.download([url])

    video_files = list(Path(tmp_dir).glob("video.*"))
    if video_files and not any_codec:
        detected = probe_codec(str(video_files[0]))
        log.info(f"Downloaded video codec: {detected}")
        if detected in ("av1", "vp9"):
            raise RuntimeError(
                f"Downloaded video is {detected.upper()} — incompatible with most players. "
                "No H.264 stream was available for this video on YouTube."
            )

    if not video_files:
        raise RuntimeError("Missing video file after download")
    return str(video_files[0])


def _download_audio_stream(url: str, tmp_dir: str):
    audio_tmpl = os.path.join(tmp_dir, "audio.%(ext)s")
    log.info("Downloading audio stream (m4a/bestaudio)...")
    with yt_dlp.YoutubeDL(get_ytdl_opts(audio_tmpl, "bestaudio[ext=m4a]/bestaudio", progress=True)) as ydl:
        ydl.download([url])
    audio = list(Path(tmp_dir).glob("audio.*"))
    if not audio:
        raise RuntimeError("Missing audio file after download")
    return str(audio[0])


def download_video_audio(url: str, tmp_dir: str, fmt: str | None, any_codec: bool = False):
    """Download the video and audio streams IN PARALLEL."""
    fv = POOL.submit(_download_video_stream, url, tmp_dir, fmt, any_codec)
    fa = POOL.submit(_download_audio_stream, url, tmp_dir)
    return fv.result(), fa.result()


# =========================
# WORKER CALLBACK
# =========================

def process_job(ch, method, properties, body):
    global _ctx
    job_id = None
    tmp_dir = None

    try:
        log.info("========== NEW JOB RECEIVED ==========")

        payload = json.loads(body)
        job_id  = payload["job_id"]
        url     = get_clean_youtube_url(payload["url"])
        quality = payload.get("quality")
        audio_only = payload.get("audio_only", False)
        preset_key = quality[7:] if (quality and quality.startswith("preset:")) else None
        preset = PRESETS.get(preset_key) if preset_key else None
        audio_preset_key = quality[8:] if (quality and quality.startswith("apreset:")) else None
        audio_preset = AUDIO_PRESETS.get(audio_preset_key) if audio_preset_key else None
        if preset:
            fmt = f"bestvideo[height<={preset['src_height']}]"
        else:
            fmt = quality_to_format(quality)

        log.info(f"Job ID : {job_id}")
        log.info(f"URL    : {url}")
        log.info(f"Quality: {quality} → format: {fmt}")

        reporter = JobReporter(job_id)
        _ctx = JobContext(reporter, None)
        reporter.report("preparing", 1, "Fetching video info…", force=True)

        tmp_dir = os.path.join(DOWNLOAD_DIR, f"tmp-{job_id}")
        os.makedirs(tmp_dir, exist_ok=True)

        # ── Extract metadata + thumbnail URL (single network call) ────────
        with yt_dlp.YoutubeDL(get_ytdl_opts()) as ydl:
            info  = ydl.extract_info(url, download=False)
            title = safe_filename(info.get("title", f"file-{job_id}"))
        _ctx.duration = info.get("duration")

        thumb_url  = None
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
                audio_fmt = f"{quality}/bestaudio"
            else:
                audio_fmt = "bestaudio"
            audio_raw = os.path.join(tmp_dir, "audio.m4a")
            with yt_dlp.YoutubeDL(get_ytdl_opts(audio_raw, audio_fmt, progress=True)) as ydl:
                ydl.download([url])

            thumb_file = get_thumb()
            reporter.report("converting", DL_END, "Converting audio…", force=True)
            if audio_preset:
                final = f"{title}{audio_preset['suffix']}.{audio_preset['ext']}"
                run_ffmpeg_audio(audio_raw, os.path.join(DOWNLOAD_DIR, final), audio_preset, thumb_file)
            else:
                final = f"{title}.mp3"
                run_ffmpeg_mp3(audio_raw, os.path.join(DOWNLOAD_DIR, final), thumb_file)

        # ── Platform preset path ──────────────────────────────────────────
        elif preset:
            video_file, audio_file = download_video_audio(url, tmp_dir, fmt, any_codec=True)
            if not file_nonempty(video_file) or not file_nonempty(audio_file):
                raise RuntimeError("Downloaded media is empty")

            final = f"{title} [{preset_key}].mp4"
            reporter.report("converting", DL_END, "Starting encoder…", force=True)
            run_ffmpeg_preset(video_file, audio_file, os.path.join(DOWNLOAD_DIR, final),
                              preset, thumb_path=get_thumb())

        # ── Video + Audio path ────────────────────────────────────────────
        else:
            video_file, audio_file = download_video_audio(url, tmp_dir, fmt)

            if not file_nonempty(video_file):
                raise RuntimeError("Video file is empty")
            if not file_nonempty(audio_file):
                raise RuntimeError("Audio file is empty")

            final = f"{title}.mp4"
            reporter.report("merging", DL_END, "Merging video and audio…", force=True)
            run_ffmpeg_merge(video_file, audio_file, os.path.join(DOWNLOAD_DIR, final),
                             thumb_path=get_thumb())

        # ── Done ──────────────────────────────────────────────────────────
        update_job(job_id, status="done", progress=100, output_file=final, detail="Ready to download")
        ch.basic_ack(delivery_tag=method.delivery_tag)
        log.info(f"Job {job_id} DONE → {final}")

    except Exception as e:
        log.exception(f"Worker error on job {job_id}")
        if job_id:
            update_job(job_id, status="failed", error_message=str(e), detail=None)
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    finally:
        _ctx = None
        if tmp_dir and os.path.exists(tmp_dir):
            shutil.rmtree(tmp_dir, ignore_errors=True)


# =========================
# MAIN
# =========================

def main():
    log.info("Worker starting...")

    params = pika.URLParameters(Config.RABBITMQ_URL)
    params.heartbeat = 1800
    params.blocked_connection_timeout = 1800

    connection = pika.BlockingConnection(params)
    channel = connection.channel()

    channel.queue_declare(queue="yt_jobs", durable=True)
    channel.basic_qos(prefetch_count=1)

    channel.basic_consume(
        queue="yt_jobs",
        on_message_callback=process_job
    )

    log.info("Waiting for jobs...")
    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        log.info("Worker shutting down...")
        channel.stop_consuming()
    finally:
        connection.close()


if __name__ == "__main__":
    main()
