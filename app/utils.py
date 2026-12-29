from datetime import datetime, timedelta
from sqlalchemy import select, func, text
from db import SessionLocal, engine
from config import Config
from models import User, DownloadJob, Setting
from urllib.parse import urlparse, parse_qs

# Editable limits (stored in DB "settings" table, defaults from Config)
SETTING_DEFAULTS = {
    "free_trial_days": Config.FREE_TRIAL_DAYS,
    "free_trial_daily_limit": Config.FREE_TRIAL_DAILY_LIMIT,
    "vip_daily_limit": Config.VIP_DAILY_LIMIT,
}


def migrate_schema():
    """Add new columns to existing tables (create_all doesn't alter tables)."""
    with engine.begin() as conn:
        conn.execute(text("ALTER TABLE users ADD COLUMN IF NOT EXISTS is_admin BOOLEAN NOT NULL DEFAULT FALSE"))
        conn.execute(text("ALTER TABLE users ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE"))
        conn.execute(text("ALTER TABLE users ADD COLUMN IF NOT EXISTS daily_limit INTEGER"))
        conn.execute(text("ALTER TABLE download_jobs ADD COLUMN IF NOT EXISTS detail VARCHAR"))


def promote_configured_admins():
    if not Config.ADMIN_EMAILS:
        return
    db = SessionLocal()
    for u in db.query(User).filter(User.email.in_(Config.ADMIN_EMAILS)).all():
        u.is_admin = True
    db.commit()
    db.close()


def get_settings() -> dict:
    db = SessionLocal()
    rows = {s.key: s.value for s in db.query(Setting).all()}
    db.close()
    out = {}
    for k, default in SETTING_DEFAULTS.items():
        try:
            out[k] = int(rows.get(k, default))
        except (TypeError, ValueError):
            out[k] = default
    return out


def save_settings(values: dict):
    db = SessionLocal()
    for k, v in values.items():
        if k not in SETTING_DEFAULTS:
            continue
        row = db.get(Setting, k)
        if row:
            row.value = str(v)
        else:
            db.add(Setting(key=k, value=str(v)))
    db.commit()
    db.close()


def get_user_limit(user: User, settings: dict | None = None) -> int:
    settings = settings or get_settings()
    if user.daily_limit is not None:
        return user.daily_limit
    now = datetime.utcnow()
    trial_expiry = (user.trial_start or now) + timedelta(days=settings["free_trial_days"])
    if user.is_vip or now > trial_expiry:
        return settings["vip_daily_limit"]
    return settings["free_trial_daily_limit"]


def count_downloads_today(user_id: int) -> int:
    db = SessionLocal()
    start_of_day = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
    n = db.execute(
        select(func.count(DownloadJob.id)).where(
            DownloadJob.user_id == user_id,
            DownloadJob.created_at >= start_of_day,
        )
    ).scalar_one()
    db.close()
    return n


def get_or_create_user(email: str):
    db = SessionLocal()
    user = db.execute(select(User).where(User.email == email)).scalar_one_or_none()
    if not user:
        user = User(email=email)
        db.add(user)
        db.commit()
        db.refresh(user)
    db.close()
    return user


def can_download_today(user: User) -> bool:
    if not user.is_active:
        return False
    return count_downloads_today(user.id) < get_user_limit(user)


def get_clean_youtube_url(full_url):
    # Parse the URL into components
    parsed_url = urlparse(full_url)

    # Parse the query string into a dictionary
    query_params = parse_qs(parsed_url.query)

    # Get the 'v' parameter (the unique video ID)
    video_id = query_params.get("v")

    if video_id:
        # Reconstruct the URL using the base path and the video ID
        return f"{parsed_url.scheme}://{parsed_url.netloc}{parsed_url.path}?v={video_id[0]}"

    # Return the original URL if no 'v' parameter is found
    return full_url
