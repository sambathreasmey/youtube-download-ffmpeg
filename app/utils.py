import os
import time
from datetime import datetime, timedelta
from sqlalchemy import select, func, text
from db import SessionLocal, engine, Base
from config import Config
from models import User, DownloadJob, Setting, Plan, Payment, PromoCode, PromoRedemption, AuditLog
from urllib.parse import urlparse, parse_qs

# Typed settings stored in the "settings" table
INT_SETTINGS = {
    "free_trial_days": Config.FREE_TRIAL_DAYS,
    "free_trial_daily_limit": Config.FREE_TRIAL_DAILY_LIMIT,
    "expired_daily_limit": 2,
    "vip_daily_limit": Config.VIP_DAILY_LIMIT,
    "global_daily_cap": 0,            # 0 = unlimited
    "max_concurrent_user_jobs": 3,
    "auto_cleanup_hours": 48,
}

BOOL_SETTINGS = {
    "maintenance_mode": False,
    "allow_registration": True,
}

STR_SETTINGS = {
    "site_name": "YT Studio Pro",
    "site_tagline": "Download 4K videos, social presets & studio audio in seconds.",
    "support_contact": "@support",
    "announcement": "",
    "currency_symbol": "$",
    "bank_account_info": "ABA Bank / KHQR / PayPal / USDT — set your account details in Admin → Settings",
    "payment_methods_note": "Transfer the exact plan amount, then submit your Transaction ID or receipt below. Your plan activates as soon as it is verified.",
    "payment_qr_url": "",
}

SETTING_DEFAULTS = {**INT_SETTINGS, **BOOL_SETTINGS, **STR_SETTINGS}

DEFAULT_PLANS = [
    {
        "slug": "free",
        "name": "Free",
        "description": "Try out standard downloads after your free trial ends.",
        "price_usd": 0.0,
        "duration_days": 30,
        "daily_limit": 3,
        "max_resolution": 720,
        "allow_social_presets": False,
        "allow_audio_presets": True,
        "allow_telegram": True,
        "badge": "",
        "features": "3 downloads per day\nUp to 720p HD video\nStandard MP3 audio\nTelegram bot notifications",
        "sort_order": 1,
    },
    {
        "slug": "starter",
        "name": "Starter",
        "description": "Great for everyday creators and music lovers.",
        "price_usd": 4.99,
        "duration_days": 30,
        "daily_limit": 30,
        "max_resolution": 1080,
        "allow_social_presets": True,
        "allow_audio_presets": True,
        "allow_telegram": True,
        "badge": "Popular",
        "features": "30 downloads per day\nFull HD 1080p video\nAll Social Presets (TikTok, Reels, Shorts)\nMP3 320k, M4A, Opus & WAV\nPriority Telegram bot access",
        "sort_order": 2,
    },
    {
        "slug": "pro",
        "name": "Pro",
        "description": "High volume 4K UHD & studio audio for heavy users.",
        "price_usd": 9.99,
        "duration_days": 30,
        "daily_limit": 120,
        "max_resolution": 2160,
        "allow_social_presets": True,
        "allow_audio_presets": True,
        "allow_telegram": True,
        "badge": "Best Value",
        "features": "120 downloads per day\n4K UHD & 2K QHD support\nAll Social & Studio Audio presets\nDirect Telegram file delivery\nPriority processing & support",
        "sort_order": 3,
    },
    {
        "slug": "vip",
        "name": "VIP Business",
        "description": "Maximum daily quota for teams and agencies.",
        "price_usd": 24.99,
        "duration_days": 30,
        "daily_limit": 500,
        "max_resolution": 2160,
        "allow_social_presets": True,
        "allow_audio_presets": True,
        "allow_telegram": True,
        "badge": "VIP",
        "features": "500 downloads per day\n4K UHD max quality\nAll Social & Audio presets\nDedicated priority support\nCustom quota on request",
        "sort_order": 4,
    },
]


def _is_postgres() -> bool:
    return engine.dialect.name == "postgresql"


def migrate_schema():
    """Add new columns to existing tables (create_all doesn't alter tables). Idempotent."""
    if not _is_postgres():
        return
    stmts = [
        # admin / limits
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS is_admin BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS is_active BOOLEAN NOT NULL DEFAULT TRUE",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS daily_limit INTEGER",
        "ALTER TABLE download_jobs ADD COLUMN IF NOT EXISTS detail VARCHAR",
        # profile & subscription
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS full_name VARCHAR",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS avatar_url VARCHAR",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS phone VARCHAR",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS notes TEXT",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS created_at TIMESTAMP DEFAULT NOW()",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS last_login_at TIMESTAMP",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS plan_id INTEGER REFERENCES plans(id)",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS subscription_status VARCHAR DEFAULT 'trial'",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS subscription_start TIMESTAMP",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS subscription_end TIMESTAMP",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS bonus_credits INTEGER NOT NULL DEFAULT 0",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS bonus_credits_date VARCHAR",
        # telegram
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS telegram_chat_id BIGINT",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS telegram_username VARCHAR",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS telegram_notify BOOLEAN NOT NULL DEFAULT TRUE",
        "ALTER TABLE users ADD COLUMN IF NOT EXISTS telegram_linked_at TIMESTAMP",
        "CREATE UNIQUE INDEX IF NOT EXISTS ix_users_telegram_chat_id ON users (telegram_chat_id)",
        # duplicate detection + notifications
        "ALTER TABLE download_jobs ADD COLUMN IF NOT EXISTS quality VARCHAR",
        "ALTER TABLE download_jobs ADD COLUMN IF NOT EXISTS audio_only BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE download_jobs ADD COLUMN IF NOT EXISTS video_id VARCHAR",
        "ALTER TABLE download_jobs ADD COLUMN IF NOT EXISTS title VARCHAR",
        "ALTER TABLE download_jobs ADD COLUMN IF NOT EXISTS source VARCHAR DEFAULT 'web'",
        "ALTER TABLE download_jobs ADD COLUMN IF NOT EXISTS tg_chat_id BIGINT",
        "ALTER TABLE download_jobs ADD COLUMN IF NOT EXISTS tg_message_id BIGINT",
        # existing rows start as already-notified (TRUE) so old jobs never spam Telegram
        "ALTER TABLE download_jobs ADD COLUMN IF NOT EXISTS notified BOOLEAN NOT NULL DEFAULT TRUE",
        "ALTER TABLE download_jobs ALTER COLUMN notified SET DEFAULT FALSE",
        "CREATE INDEX IF NOT EXISTS ix_download_jobs_video_id ON download_jobs (video_id)",
    ]
    with engine.begin() as conn:
        conn.execute(text("SELECT pg_advisory_xact_lock(727201)"))   # web + bot start together
        for s in stmts:
            conn.execute(text(s))


def seed_default_plans():
    with SessionLocal() as db:
        if db.execute(select(func.count(Plan.id))).scalar_one() == 0:
            for p in DEFAULT_PLANS:
                db.add(Plan(**p))
            db.commit()


def init_db(retries: int = 6):
    """create_all + migrations + default plans, safe to run from several containers at once."""
    for attempt in range(retries):
        try:
            Base.metadata.create_all(bind=engine)
            migrate_schema()
            seed_default_plans()
            return
        except Exception:
            if attempt == retries - 1:
                raise
            time.sleep(2)


def promote_configured_admins():
    if not Config.ADMIN_EMAILS:
        return
    with SessionLocal() as db:
        for u in db.query(User).filter(User.email.in_(Config.ADMIN_EMAILS)).all():
            u.is_admin = True
        db.commit()


def get_settings() -> dict:
    with SessionLocal() as db:
        rows = {s.key: s.value for s in db.query(Setting).all()}
    out = {}
    for k, default in INT_SETTINGS.items():
        try:
            out[k] = int(rows.get(k, default))
        except (TypeError, ValueError):
            out[k] = default
    for k, default in BOOL_SETTINGS.items():
        raw = rows.get(k)
        out[k] = default if raw is None else str(raw).lower() in ("1", "true", "yes", "on")
    for k, default in STR_SETTINGS.items():
        out[k] = rows.get(k, default) if k in rows else default
    return out


def save_settings(values: dict):
    with SessionLocal() as db:
        for k, v in values.items():
            if k not in SETTING_DEFAULTS:
                continue
            val = ("1" if v else "0") if k in BOOL_SETTINGS else str(v)
            row = db.get(Setting, k)
            if row:
                row.value = val
            else:
                db.add(Setting(key=k, value=val))
        db.commit()


def today_utc_str() -> str:
    return datetime.utcnow().strftime("%Y-%m-%d")


def get_bonus_today(user: User) -> int:
    if user.bonus_credits and user.bonus_credits_date == today_utc_str():
        return max(0, int(user.bonus_credits))
    return 0


def count_downloads_today(user_id: int) -> int:
    with SessionLocal() as db:
        start_of_day = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
        return db.execute(
            select(func.count(DownloadJob.id)).where(
                DownloadJob.user_id == user_id,
                DownloadJob.created_at >= start_of_day,
                DownloadJob.status != "failed",
            )
        ).scalar_one()


def count_global_downloads_today() -> int:
    with SessionLocal() as db:
        start_of_day = datetime.utcnow().replace(hour=0, minute=0, second=0, microsecond=0)
        return db.execute(
            select(func.count(DownloadJob.id)).where(
                DownloadJob.created_at >= start_of_day,
                DownloadJob.status != "failed",
            )
        ).scalar_one()


def get_user_subscription(user: User, settings: dict | None = None, plan: Plan | None = None) -> dict:
    """Resolve effective plan, limits, expiry, and feature flags for a user."""
    settings = settings or get_settings()
    now = datetime.utcnow()
    if plan is None and user.plan_id:
        with SessionLocal() as db:
            plan = db.get(Plan, user.plan_id)

    has_active_plan = (
        plan is not None
        and (user.subscription_end is None or user.subscription_end > now)
        and (user.subscription_status in ("active", None) or plan.price_usd == 0)
    )

    trial_end = (user.trial_start or now) + timedelta(days=settings["free_trial_days"])
    in_trial = now <= trial_end
    bonus = get_bonus_today(user)

    if user.is_admin:
        status = "admin"
        plan_name = plan.name if (has_active_plan and plan) else "Admin"
        plan_slug = plan.slug if (has_active_plan and plan) else "admin"
        base_limit = user.daily_limit if user.daily_limit is not None else max(
            plan.daily_limit if (has_active_plan and plan) else 0, settings["vip_daily_limit"]
        )
        max_res = 2160
        allow_social = allow_audio = allow_tg = True
        expires_at = user.subscription_end
    elif has_active_plan and plan and plan.price_usd > 0:
        status = "active"
        plan_name = plan.name
        plan_slug = plan.slug
        base_limit = user.daily_limit if user.daily_limit is not None else plan.daily_limit
        max_res = plan.max_resolution
        allow_social = bool(plan.allow_social_presets)
        allow_audio = bool(plan.allow_audio_presets)
        allow_tg = bool(plan.allow_telegram)
        expires_at = user.subscription_end
    elif user.is_vip:
        status = "vip"
        plan_name = "VIP"
        plan_slug = "vip"
        base_limit = user.daily_limit if user.daily_limit is not None else settings["vip_daily_limit"]
        max_res = 2160
        allow_social = allow_audio = allow_tg = True
        expires_at = user.subscription_end
    elif in_trial:
        status = "trial"
        plan_name = "Free Trial"
        plan_slug = "trial"
        base_limit = user.daily_limit if user.daily_limit is not None else settings["free_trial_daily_limit"]
        max_res = 1080
        allow_social = allow_audio = allow_tg = True
        expires_at = trial_end
    else:
        status = "expired"
        plan_name = plan.name if plan and plan.price_usd == 0 else "Free"
        plan_slug = "free"
        base_limit = user.daily_limit if user.daily_limit is not None else settings["expired_daily_limit"]
        max_res = plan.max_resolution if plan and plan.price_usd == 0 else 720
        allow_social = bool(plan.allow_social_presets) if plan and plan.price_usd == 0 else False
        allow_audio = bool(plan.allow_audio_presets) if plan and plan.price_usd == 0 else True
        allow_tg = bool(plan.allow_telegram) if plan and plan.price_usd == 0 else True
        expires_at = user.subscription_end

    days_left = None
    if expires_at:
        diff = (expires_at - now).total_seconds()
        days_left = max(0, int(diff // 86400) + (1 if diff > 0 else 0))

    total_limit = max(0, int(base_limit) + bonus)
    return {
        "status": status,
        "plan_id": plan.id if plan else None,
        "plan_name": plan_name,
        "plan_slug": plan_slug,
        "is_paid": status in ("active", "vip", "admin"),
        "base_limit": int(base_limit),
        "bonus_today": bonus,
        "limit": total_limit,
        "max_resolution": max_res,
        "allow_social_presets": allow_social,
        "allow_audio_presets": allow_audio,
        "allow_telegram": allow_tg,
        "expires_at": expires_at,
        "days_left": days_left,
    }


def get_user_limit(user: User, settings: dict | None = None) -> int:
    return get_user_subscription(user, settings)["limit"]


def get_or_create_user(email: str):
    with SessionLocal() as db:
        user = db.execute(select(User).where(User.email == email)).scalar_one_or_none()
        if not user:
            user = User(email=email)
            db.add(user)
            db.commit()
            db.refresh(user)
        return user


def can_download_today(user: User) -> bool:
    if not user.is_active:
        return False
    settings = get_settings()
    if settings["maintenance_mode"] and not user.is_admin:
        return False
    if settings["global_daily_cap"] > 0 and not user.is_admin:
        if count_global_downloads_today() >= settings["global_daily_cap"]:
            return False
    return count_downloads_today(user.id) < get_user_limit(user, settings)


def log_audit(actor_id: int | None, action: str, target: str | None = None, detail: str | None = None):
    try:
        with SessionLocal() as db:
            db.add(AuditLog(actor_id=actor_id, action=action, target=target, detail=detail))
            db.commit()
    except Exception:
        pass


def get_clean_youtube_url(full_url):
    parsed_url = urlparse(full_url)
    host = (parsed_url.hostname or "").lower()
    if any(h in host for h in ("youtube.com", "youtu.be", "youtube-nocookie.com")):
        query_params = parse_qs(parsed_url.query)
        video_id = query_params.get("v")
        if video_id:
            return f"{parsed_url.scheme}://{parsed_url.netloc}{parsed_url.path}?v={video_id[0]}"
    return full_url
