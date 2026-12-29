import os
import json
import subprocess
import urllib.request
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

    # Pattern: require avc1, block av01+vp09, cap height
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


def update_job(job_id: int, **kwargs):
    with SessionLocal() as db:
        job = db.get(DownloadJob, job_id)
        if not job:
            return
        for k, v in kwargs.items():
            setattr(job, k, v)
        db.add(job)
        db.commit()


def file_nonempty(path: str) -> bool:
    try:
        return os.path.getsize(path) > 0
    except OSError:
        return False


def download_thumbnail(url: str, dest: str) -> str | None:
    """
    Download the best available thumbnail to dest.
    Returns the saved path on success, None on failure.
    """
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
    log.info(f"ffmpeg merge cmd: {' '.join(cmd)}")
    subprocess.check_call(cmd)


def run_ffmpeg_mp3(input_path: str, output_path: str, thumb_path: str | None = None):
    """
    Convert audio to MP3.
    Embeds thumbnail as ID3 cover art when available.
    """
    cmd = [
        "docker", "exec", FFMPEG_CONTAINER,
        "ffmpeg", "-y",
        "-i", input_path,
    ]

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
        cmd += [
            "-vn",
            "-c:a", "libmp3lame",
            "-q:a", "2",
        ]

    cmd.append(output_path)
    log.info(f"ffmpeg mp3 cmd: {' '.join(cmd)}")
    subprocess.check_call(cmd)


# =========================
# YT-DLP OPTIONS
# =========================

def get_ytdl_opts(outtmpl=None, fmt=None):
    opts = {
        "quiet": True,
        "no_warnings": True,
        "nocheckcertificate": True,
        "socket_timeout": 20,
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

    if COOKIES_PATH and os.path.exists(COOKIES_PATH):
        opts["cookiefile"] = COOKIES_PATH

    return opts


# =========================
# DOWNLOAD CORE
# =========================

def download_video_audio(url: str, tmp_dir: str, fmt: str | None):
    video_tmpl = os.path.join(tmp_dir, "video.%(ext)s")
    audio_tmpl = os.path.join(tmp_dir, "audio.%(ext)s")

    def build_format_chain(user_fmt):
        """
        Every entry HARD-EXCLUDES av01 and vp09 so yt-dlp can never
        silently fall through to an incompatible codec.
        H.264 (avc1) is universally supported; AV1/VP9 play only in VLC.
        """
        # Reusable exclusion suffix
        no_av1_vp9 = "[vcodec!*=av01][vcodec!*=vp09]"

        if user_fmt:
            return [
                user_fmt,                                               # e.g. avc1 1080p
                f"bestvideo[vcodec^=avc1]{no_av1_vp9}",               # best H.264 any height
                f"bestvideo[ext=mp4]{no_av1_vp9}",                    # mp4 container, no AV1/VP9
                f"bestvideo{no_av1_vp9}",                              # any codec except AV1/VP9
            ]
        return [
            f"bestvideo[vcodec^=avc1]{no_av1_vp9}",
            f"bestvideo[ext=mp4]{no_av1_vp9}",
            f"bestvideo{no_av1_vp9}",
        ]

    last_error = None

    # Probe (optional — helps warm up yt-dlp cache)
    try:
        with yt_dlp.YoutubeDL(get_ytdl_opts()) as probe:
            probe.extract_info(url, download=False)
    except Exception as e:
        log.warning(f"Probe failed (ignored): {e}")

    # 1. Download video stream
    for f in build_format_chain(fmt):
        try:
            log.info(f"Trying video format: {f}")
            with yt_dlp.YoutubeDL(get_ytdl_opts(video_tmpl, f)) as ydl:
                ydl.download([url])
            last_error = None
            break
        except Exception as e:
            log.warning(f"Format failed: {f} -> {e}")
            last_error = e

    if last_error:
        log.warning("All format attempts failed → fallback: best excluding AV1/VP9")
        with yt_dlp.YoutubeDL(get_ytdl_opts(video_tmpl, "bestvideo[vcodec!*=av01][vcodec!*=vp09]")) as ydl:
            ydl.download([url])

    # Verify the downloaded video codec — log a warning if AV1/VP9 slipped through
    video_files = list(Path(tmp_dir).glob("video.*"))
    if video_files:
        try:
            probe_result = subprocess.run(
                ["docker", "exec", FFMPEG_CONTAINER,
                 "ffprobe", "-v", "error", "-select_streams", "v:0",
                 "-show_entries", "stream=codec_name",
                 "-of", "default=noprint_wrappers=1:nokey=1",
                 str(video_files[0])],
                capture_output=True, text=True
            )
            detected_codec = probe_result.stdout.strip()
            log.info(f"Downloaded video codec: {detected_codec}")
            if detected_codec in ("av1", "vp9"):
                raise RuntimeError(
                    f"Downloaded video is {detected_codec.upper()} — incompatible with most players. "
                    "No H.264 stream was available for this video on YouTube."
                )
        except subprocess.CalledProcessError:
            log.warning("ffprobe codec check failed (non-fatal)")

    # 2. Download audio stream — M4A for perfect AAC merge into MP4
    log.info("Downloading audio stream (m4a/bestaudio)...")
    with yt_dlp.YoutubeDL(get_ytdl_opts(audio_tmpl, "bestaudio[ext=m4a]/bestaudio")) as ydl:
        ydl.download([url])

    video = list(Path(tmp_dir).glob("video.*"))
    audio = list(Path(tmp_dir).glob("audio.*"))

    if not video:
        raise RuntimeError("Missing video file after download")
    if not audio:
        raise RuntimeError("Missing audio file after download")

    return str(video[0]), str(audio[0])


# =========================
# WORKER CALLBACK
# =========================

def process_job(ch, method, properties, body):
    job_id = None
    tmp_dir = None

    try:
        log.info("========== NEW JOB RECEIVED ==========")

        payload = json.loads(body)
        job_id  = payload["job_id"]
        url     = get_clean_youtube_url(payload["url"])
        quality = payload.get("quality")
        fmt     = quality_to_format(quality)
        audio_only = payload.get("audio_only", False)

        log.info(f"Job ID : {job_id}")
        log.info(f"URL    : {url}")
        log.info(f"Quality: {quality} → format: {fmt}")

        tmp_dir = os.path.join(DOWNLOAD_DIR, f"tmp-{job_id}")
        os.makedirs(tmp_dir, exist_ok=True)

        update_job(job_id, status="downloading", progress=10)

        # ── Extract metadata + thumbnail URL ──────────────────────────────
        with yt_dlp.YoutubeDL(get_ytdl_opts()) as ydl:
            info  = ydl.extract_info(url, download=False)
            title = safe_filename(info.get("title", f"file-{job_id}"))

        # Pick the best thumbnail (yt-dlp lists them largest-first sometimes)
        thumb_url  = None
        thumbnails = info.get("thumbnails") or []
        if thumbnails:
            # prefer the highest-resolution JPEG
            jpeg_thumbs = [t for t in thumbnails if str(t.get("url", "")).endswith(".jpg")]
            thumb_url = (jpeg_thumbs[-1] if jpeg_thumbs else thumbnails[-1]).get("url")
        if not thumb_url:
            thumb_url = info.get("thumbnail")  # fallback to single field

        # Download thumbnail
        thumb_file = None
        if thumb_url:
            thumb_dest = os.path.join(tmp_dir, "thumb.jpg")
            thumb_file = download_thumbnail(thumb_url, thumb_dest)

        # ── Audio-only path ───────────────────────────────────────────────
        if audio_only:
            audio_raw = os.path.join(tmp_dir, "audio.m4a")
            with yt_dlp.YoutubeDL(get_ytdl_opts(audio_raw, "bestaudio[ext=m4a]/bestaudio")) as ydl:
                ydl.download([url])

            output = os.path.join(DOWNLOAD_DIR, f"{title}.mp3")
            update_job(job_id, status="converting", progress=70)
            run_ffmpeg_mp3(audio_raw, output, thumb_path=thumb_file)
            final = f"{title}.mp3"

        # ── Video + Audio path ────────────────────────────────────────────
        else:
            video_file, audio_file = download_video_audio(url, tmp_dir, fmt)

            if not file_nonempty(video_file):
                raise RuntimeError("Video file is empty")
            if not file_nonempty(audio_file):
                raise RuntimeError("Audio file is empty")

            output = os.path.join(DOWNLOAD_DIR, f"{title}.mp4")
            update_job(job_id, status="merging", progress=80)
            run_ffmpeg_merge(video_file, audio_file, output, thumb_path=thumb_file)
            final = f"{title}.mp4"

        # ── Done ──────────────────────────────────────────────────────────
        update_job(job_id, status="done", progress=100, output_file=final)
        ch.basic_ack(delivery_tag=method.delivery_tag)
        log.info(f"Job {job_id} DONE → {final}")

    except Exception as e:
        log.exception(f"Worker error on job {job_id}")
        if job_id:
            update_job(job_id, status="failed", error_message=str(e))
        ch.basic_nack(delivery_tag=method.delivery_tag, requeue=False)

    finally:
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