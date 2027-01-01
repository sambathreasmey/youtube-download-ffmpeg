import os
from datetime import timedelta

class Config:
    DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+psycopg2://ytuser:ytpass@localhost:5432/ytdb")
    RABBITMQ_URL = os.getenv("RABBITMQ_URL", "amqp://guest:guest@localhost:5672/")
    DOWNLOAD_DIR = os.getenv("DOWNLOAD_DIR", "/downloads")
    FFMPEG_CONTAINER = os.getenv("FFMPEG_CONTAINER", "ffmpeg-helper")

    FREE_TRIAL_DAYS = 7
    FREE_TRIAL_DAILY_LIMIT = 10
    VIP_DAILY_LIMIT = 250

    # comma-separated emails that are auto-promoted to admin
    ADMIN_EMAILS = [e.strip().lower() for e in os.getenv("ADMIN_EMAILS", "").split(",") if e.strip()]

    # shared by web + bot (signs download links) - set a long random value in production
    SECRET_KEY = os.getenv("SECRET_KEY", "super-secret-change-me")

    # Telegram bot
    TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    TELEGRAM_BOT_USERNAME = os.getenv("TELEGRAM_BOT_USERNAME", "").strip().lstrip("@")
    PUBLIC_BASE_URL = os.getenv("PUBLIC_BASE_URL", "http://localhost:5000").rstrip("/")
    TELEGRAM_MAX_UPLOAD_MB = int(os.getenv("TELEGRAM_MAX_UPLOAD_MB", "49"))  # Bot API limit is 50 MB

    # Serverless worker bridge & yt-dlp helpers
    WORKER_API_SECRET = os.getenv("WORKER_API_SECRET", "").strip()
    COOKIES_PATH = os.getenv("COOKIES_PATH", "").strip() or None
    YTDLP_PROXY = os.getenv("YTDLP_PROXY", "").strip() or None
