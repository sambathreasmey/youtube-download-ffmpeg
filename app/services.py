"""Logic shared by the web app and the Telegram bot:
video-id parsing, duplicate detection, entitlement checks, job queueing,
subscriptions, payments, promo codes, health checks, and Telegram helpers."""
import hashlib
import json
import os
import re
import secrets
import shutil
import subprocess
import time
import urllib.request
from datetime import datetime, timedelta
from urllib.parse import urlparse, parse_qs

import pika
from itsdangerous import URLSafeTimedSerializer, BadSignature, SignatureExpired
from sqlalchemy import select, func, text

from config import Config
from db import SessionLocal, engine
from models import (
    DownloadJob, TelegramLinkToken, User, Plan, Payment, PromoCode, PromoRedemption
)
from presets import PRESETS, AUDIO_PRESETS
from utils import (
    get_settings, get_user_subscription, count_downloads_today,
    count_global_downloads_today, today_utc_str, log_audit,
)

ACTIVE_STATUSES = ("queued", "preparing", "downloading", "converting", "merging")
LINK_TTL_MINUTES = 10
STALE_ACTIVE_HOURS = 3          # an "active" job older than this is considered dead
RESERVED_DIRS = ("_avatars", "_receipts", "_branding")

_YT_ID = re.compile(r"^[A-Za-z0-9_-]{11}$")
_URL_RE = re.compile(r"https?://[^\s<>]+")

_PLATFORM_HOSTS = {
    "youtube": ("youtube.com", "youtu.be", "music.youtube.com", "youtube-nocookie.com"),
    "tiktok": ("tiktok.com", "vm.tiktok.com", "vt.tiktok.com"),
    "instagram": ("instagram.com", "instagr.am"),
    "facebook": ("facebook.com", "fb.watch", "fb.com"),
}


def _strip_host_prefix(host: str) -> str:
    h = (host or "").lower().strip()
    for prefix in ("www.", "m.", "web.", "mobile."):
        if h.startswith(prefix):
            h = h[len(prefix):]
    return h


def detect_platform(url: str | None) -> str | None:
    if not url:
        return None
    try:
        u = urlparse(url.strip())
    except ValueError:
        return None
    if u.scheme not in ("http", "https") or not u.hostname:
        return None
    base = _strip_host_prefix(u.hostname)
    for plat, hosts in _PLATFORM_HOSTS.items():
        if base in hosts:
            return plat
    return None


def parse_media_url(raw_url: str | None) -> tuple[str, str, str] | None:
    """
    Validate and canonicalize a supported media URL (YouTube, Facebook, Instagram, TikTok).
    Returns (platform, media_id, canonical_url) or None.
    Strictly allowlists official domains to prevent SSRF & yt-dlp argument injection.
    """
    if not raw_url:
        return None
    raw = str(raw_url).strip()
    if len(raw) > 1000 or any(c in raw for c in ("\r", "\n", "\x00")) or raw.startswith("-"):
        return None
    try:
        u = urlparse(raw)
    except ValueError:
        return None
    if u.scheme not in ("http", "https") or not u.hostname:
        return None

    host = u.hostname.lower()
    base = _strip_host_prefix(host)
    path = u.path or "/"
    if ".." in path:
        return None

    # 1. YouTube
    if base in _PLATFORM_HOSTS["youtube"]:
        vid = None
        if base == "youtu.be":
            vid = path.lstrip("/").split("/")[0]
        elif path in ("/watch", "/watch/"):
            vid = (parse_qs(u.query).get("v") or [None])[0]
        else:
            parts = [p for p in path.split("/") if p]
            if len(parts) >= 2 and parts[0] in ("shorts", "embed", "live", "v"):
                vid = parts[1]
        if vid and _YT_ID.match(vid):
            return "youtube", vid, f"https://www.youtube.com/watch?v={vid}"
        return None

    # 2. TikTok
    if base in _PLATFORM_HOSTS["tiktok"]:
        parts = [p for p in path.split("/") if p]
        if not parts:
            return None
        clean_host = host if host in ("vm.tiktok.com", "vt.tiktok.com") else "www.tiktok.com"
        clean_path = "/" + "/".join(parts)
        m = re.search(r"/(?:video|photo)/(\d+)", clean_path)
        key = m.group(1) if m else hashlib.sha1(f"{clean_host}{clean_path}".encode()).hexdigest()[:12]
        return "tiktok", f"tt:{key}", f"https://{clean_host}{clean_path}"

    # 3. Instagram
    if base in _PLATFORM_HOSTS["instagram"]:
        parts = [p for p in path.split("/") if p]
        if len(parts) < 2:
            return None
        if parts[0] not in ("reel", "reels", "p", "tv", "share", "stories"):
            return None
        clean_path = "/" + "/".join(parts) + "/"
        code = parts[2] if parts[0] in ("share", "stories") and len(parts) >= 3 else parts[1]
        key = re.sub(r"[^A-Za-z0-9_-]", "", code)[:24] or hashlib.sha1(clean_path.encode()).hexdigest()[:12]
        return "instagram", f"ig:{key}", f"https://www.instagram.com{clean_path}"

    # 4. Facebook
    if base in _PLATFORM_HOSTS["facebook"]:
        parts = [p for p in path.split("/") if p]
        qs = parse_qs(u.query)
        clean_host = "fb.watch" if base == "fb.watch" else "www.facebook.com"
        if base == "fb.watch":
            if not parts:
                return None
            clean_path = "/" + "/".join(parts) + "/"
            key = re.sub(r"[^A-Za-z0-9_-]", "", parts[0])[:24] or hashlib.sha1(clean_path.encode()).hexdigest()[:12]
            return "facebook", f"fb:{key}", f"https://fb.watch{clean_path}"

        safe_q = []
        vid_num = None
        for qk in ("v", "story_fbid", "id"):
            vals = qs.get(qk)
            if vals and re.fullmatch(r"[A-Za-z0-9_.-]{1,64}", vals[0]):
                safe_q.append(f"{qk}={vals[0]}")
                if qk in ("v", "story_fbid") and not vid_num:
                    vid_num = vals[0]
        if not parts and not safe_q:
            return None
        clean_path = "/" + "/".join(parts) if parts else "/"
        canonical = f"https://{clean_host}{clean_path}" + (f"?{'&'.join(safe_q)}" if safe_q else "")
        m = re.search(r"/(?:reel|videos|watch|share/[rv])/([A-Za-z0-9_.-]+)", clean_path)
        key = vid_num or (m.group(1)[:24] if m else hashlib.sha1(canonical.encode()).hexdigest()[:12])
        return "facebook", f"fb:{key}", canonical

    return None


# ---------------------------------------------------------------- URLs / quality
def extract_video_id(url: str | None) -> str | None:
    parsed = parse_media_url(url)
    return parsed[1] if parsed else None


def find_youtube_url(text_in: str) -> str | None:
    """First supported video link (YouTube/Facebook/Instagram/TikTok) inside free text."""
    for m in _URL_RE.finditer(text_in or ""):
        url = m.group(0).rstrip(").,>]")
        if parse_media_url(url):
            return url
    return None


def normalize_quality(quality: str | None) -> str:
    return (quality or "default").strip()[:64]


def quality_label(quality: str | None) -> str:
    q = quality or "default"
    if q.startswith("preset:"):
        p = PRESETS.get(q[7:])
        return p["label"] if p else q
    if q.startswith("apreset:"):
        p = AUDIO_PRESETS.get(q[8:])
        return p["label"] if p else q
    return {"default": "Standard"}.get(q, q)


def requested_height(quality: str | None) -> int | None:
    if not quality:
        return None
    if quality.startswith("preset:"):
        p = PRESETS.get(quality[7:])
        return p.get("src_height") if p else None
    m = re.match(r"^(\d{3,4})p", quality)
    return int(m.group(1)) if m else None


# ---------------------------------------------------------------- entitlement & quota check
def check_download_allowed(db, user: User, quality: str, audio_only: bool,
                           source: str = "web", settings: dict | None = None):
    """Return (True, None, None) or (False, code, user_friendly_message)."""
    settings = settings or get_settings()
    if not user or not user.is_active:
        return False, "disabled", "Your account is disabled. Please contact support."
    if settings["maintenance_mode"] and not user.is_admin:
        return False, "maintenance", "System is currently under maintenance. Please try again shortly."
    if settings["global_daily_cap"] > 0 and not user.is_admin:
        if count_global_downloads_today() >= settings["global_daily_cap"]:
            return False, "global_cap", "System daily capacity reached. Please try again after 00:00 UTC."

    sub = get_user_subscription(user, settings)

    if source == "telegram" and not sub["allow_telegram"] and not user.is_admin:
        return False, "plan_upgrade", "Telegram bot downloads require a Starter or higher plan."

    # Concurrent active jobs guard
    max_conc = settings.get("max_concurrent_user_jobs", 3)
    if max_conc > 0 and not user.is_admin:
        cutoff = datetime.utcnow() - timedelta(hours=STALE_ACTIVE_HOURS)
        active = db.execute(
            select(func.count(DownloadJob.id)).where(
                DownloadJob.user_id == user.id,
                DownloadJob.status.in_(ACTIVE_STATUSES),
                DownloadJob.created_at >= cutoff,
            )
        ).scalar_one()
        if active >= max_conc:
            return False, "concurrent", f"You already have {active} download(s) running. Please wait for one to finish."

    # Plan feature checks
    if not user.is_admin:
        if quality.startswith("preset:") and quality != "preset:best" and not sub["allow_social_presets"]:
            return False, "plan_upgrade", "Social media presets require Starter or higher plan. Upgrade to unlock!"
        if quality.startswith("apreset:") and not sub["allow_audio_presets"]:
            return False, "plan_upgrade", "Studio audio presets require Starter or higher plan. Upgrade to unlock!"
        h = requested_height(quality)
        if not audio_only and h and h > sub["max_resolution"]:
            return False, "plan_upgrade", (
                f"Your {sub['plan_name']} plan supports up to {sub['max_resolution']}p. "
                f"Upgrade to unlock {h}p / 4K downloads."
            )

    # Daily credit check
    used = count_downloads_today(user.id)
    if used >= sub["limit"]:
        return False, "limit", (
            f"Daily limit reached ({used}/{sub['limit']} used today). "
            "Upgrade your plan for more daily credits or wait until 00:00 UTC."
        )
    return True, None, None


# ---------------------------------------------------------------- duplicates
def find_duplicate(db, user_id: int, video_id: str | None, quality: str, audio_only: bool):
    """
    Same user + same video + same quality that is either still running
    or finished with the file still on disk. Failed jobs never count.
    """
    if not video_id:
        return None
    jobs = (
        db.query(DownloadJob)
        .filter(
            DownloadJob.user_id == user_id,
            DownloadJob.video_id == video_id,
            DownloadJob.quality == quality,
            DownloadJob.audio_only == audio_only,
            DownloadJob.status.in_(ACTIVE_STATUSES + ("done",)),
        )
        .order_by(DownloadJob.created_at.desc())
        .limit(10)
        .all()
    )
    now = datetime.utcnow()
    for j in jobs:
        if j.status in ACTIVE_STATUSES:
            if j.created_at and now - j.created_at < timedelta(hours=STALE_ACTIVE_HOURS):
                return j
        elif j.output_file and os.path.exists(os.path.join(Config.DOWNLOAD_DIR, j.output_file)):
            return j
    return None


# ---------------------------------------------------------------- queue
MAIN_QUEUE = "yt_jobs"
DLQ_QUEUE = "yt_jobs.dlq"
RETRY_TIERS: tuple[tuple[int, str], ...] = (
    (10, "yt_jobs.retry.10s"),
    (30, "yt_jobs.retry.30s"),
    (90, "yt_jobs.retry.90s"),
    (180, "yt_jobs.retry.180s"),
)


def declare_job_queues(ch):
    """Declare durable main queue, delayed TTL retry queues, and dead-letter queue."""
    ch.queue_declare(queue=MAIN_QUEUE, durable=True)
    ch.queue_declare(queue=DLQ_QUEUE, durable=True)
    for delay_sec, qname in RETRY_TIERS:
        ch.queue_declare(
            queue=qname,
            durable=True,
            arguments={
                "x-message-ttl": delay_sec * 1000,
                "x-dead-letter-exchange": "",
                "x-dead-letter-routing-key": MAIN_QUEUE,
            },
        )


def publish_job(payload: dict, queue_name: str = MAIN_QUEUE):
    """Publish a persistent job payload with short connection retries."""
    last_err = None
    for attempt in range(3):
        connection = None
        try:
            connection = pika.BlockingConnection(pika.URLParameters(Config.RABBITMQ_URL))
            ch = connection.channel()
            declare_job_queues(ch)
            ch.basic_publish(
                exchange="",
                routing_key=queue_name,
                body=json.dumps(payload),
                properties=pika.BasicProperties(delivery_mode=2),
            )
            return
        except Exception as e:
            last_err = e
            if attempt < 2:
                time.sleep(1.0 * (attempt + 1))
        finally:
            if connection and connection.is_open:
                try:
                    connection.close()
                except Exception:
                    pass
    raise last_err


def queue_job(db, user, url: str, quality: str, audio_only: bool, source: str,
              video_id: str | None = None, title: str | None = None,
              tg_chat_id: int | None = None, tg_message_id: int | None = None) -> DownloadJob:
    job = DownloadJob(
        user_id=user.id, youtube_url=url, itag=None, status="queued",
        quality=quality, audio_only=audio_only,
        video_id=video_id or extract_video_id(url), title=title,
        source=source, tg_chat_id=tg_chat_id, tg_message_id=tg_message_id,
        notified=False,
    )
    db.add(job)
    db.commit()
    db.refresh(job)
    try:
        publish_job({
            "job_id": job.id, "url": url, "quality": quality,
            "audio_only": audio_only, "user_id": user.id,
        })
    except Exception as e:
        job.status = "failed"
        job.error_message = f"Queue unavailable: {e}"
        job.notified = True
        db.commit()
        raise
    return job


# ---------------------------------------------------------------- subscriptions & payments
def activate_subscription(db, user: User, plan: Plan, days: int | None = None, notify: bool = True):
    now = datetime.utcnow()
    add_days = int(days if days is not None else plan.duration_days)
    base = now
    if user.plan_id == plan.id and user.subscription_end and user.subscription_end > now:
        base = user.subscription_end
    user.plan_id = plan.id
    user.subscription_status = "active"
    if not user.subscription_start:
        user.subscription_start = now
    user.subscription_end = base + timedelta(days=add_days) if add_days > 0 else None
    user.is_vip = plan.price_usd > 0
    db.commit()

    if notify and user.telegram_chat_id:
        exp = user.subscription_end.strftime("%d %b %Y") if user.subscription_end else "Lifetime"
        tg_api("sendMessage", {
            "chat_id": user.telegram_chat_id,
            "parse_mode": "HTML",
            "text": (
                f"🎉 <b>Subscription Activated!</b>\n\n"
                f"🏷 Plan: <b>{plan.name}</b>\n"
                f"💳 Daily limit: <b>{plan.daily_limit}/day</b>\n"
                f"🎬 Max quality: <b>{plan.max_resolution}p</b>\n"
                f"📅 Valid until: <b>{exp}</b>\n\n"
                f"Thank you for upgrading! Use /dashboard to check your new credits."
            ),
        })


def approve_payment(db, payment: Payment, admin_id: int, note: str | None = None) -> bool:
    if payment.status == "approved":
        return False
    user = db.get(User, payment.user_id)
    plan = db.get(Plan, payment.plan_id) if payment.plan_id else None
    payment.status = "approved"
    payment.admin_note = note or payment.admin_note
    payment.approved_by = admin_id
    payment.processed_at = datetime.utcnow()
    db.commit()
    if user and plan:
        activate_subscription(db, user, plan, notify=True)
    log_audit(admin_id, "payment_approved", f"payment:{payment.id}",
              f"user={user.email if user else payment.user_id}, amount=${payment.amount_usd:.2f}, plan={plan.name if plan else '-'}")
    return True


def reject_payment(db, payment: Payment, admin_id: int, note: str | None = None) -> bool:
    if payment.status == "rejected":
        return False
    user = db.get(User, payment.user_id)
    payment.status = "rejected"
    payment.admin_note = note or "Payment could not be verified."
    payment.approved_by = admin_id
    payment.processed_at = datetime.utcnow()
    db.commit()
    if user and user.telegram_chat_id:
        tg_api("sendMessage", {
            "chat_id": user.telegram_chat_id,
            "parse_mode": "HTML",
            "text": (
                f"❌ <b>Payment Request Rejected</b>\n"
                f"Ref: <code>{payment.reference or payment.id}</code>\n"
                f"Reason: {payment.admin_note}\n\n"
                f"Please contact support if you believe this is a mistake."
            ),
        })
    log_audit(admin_id, "payment_rejected", f"payment:{payment.id}", f"note={payment.admin_note}")
    return True


def notify_admins_payment(payment: Payment, user: User, plan: Plan | None):
    if not Config.TELEGRAM_BOT_TOKEN:
        return
    with SessionLocal() as db:
        admins = db.execute(
            select(User).where(User.is_admin.is_(True), User.telegram_chat_id.is_not(None))
        ).scalars().all()
    if not admins:
        return
    settings = get_settings()
    sym = settings["currency_symbol"]
    text_msg = (
        f"💰 <b>New Payment Request #{payment.id}</b>\n"
        f"👤 {user.display_name} ({user.email})\n"
        f"🏷 Plan: <b>{plan.name if plan else 'Custom'}</b>\n"
        f"💵 Amount: <b>{sym}{payment.amount_usd:.2f}</b> ({payment.method})\n"
        f"🧾 Ref: <code>{payment.reference or '-'}</code>\n"
        f"🌐 Review in Admin → Payments"
    )
    for a in admins:
        tg_api("sendMessage", {"chat_id": a.telegram_chat_id, "parse_mode": "HTML", "text": text_msg})


def grant_bonus_credits(db, user: User, amount: int):
    today = today_utc_str()
    if user.bonus_credits_date != today:
        user.bonus_credits = 0
        user.bonus_credits_date = today
    user.bonus_credits = max(0, (user.bonus_credits or 0) + int(amount))
    db.commit()


def redeem_promo_code(db, user: User, raw_code: str):
    """Redeem a promo code. Returns (ok: bool, message: str)."""
    code = (raw_code or "").strip().upper()
    if not code:
        return False, "Please enter a promo code."
    promo = db.execute(select(PromoCode).where(PromoCode.code == code)).scalar_one_or_none()
    if not promo or not promo.is_active:
        return False, "Promo code is invalid or inactive."
    now = datetime.utcnow()
    if promo.expires_at and promo.expires_at < now:
        return False, "This promo code has expired."
    if promo.max_uses and promo.used_count >= promo.max_uses:
        return False, "This promo code has reached its redemption limit."
    already = db.execute(
        select(PromoRedemption).where(
            PromoRedemption.promo_id == promo.id, PromoRedemption.user_id == user.id
        )
    ).scalar_one_or_none()
    if already:
        return False, "You have already redeemed this promo code."

    if promo.kind == "credits":
        grant_bonus_credits(db, user, promo.value)
        msg = f"Added +{promo.value} bonus download credits for today!"
    elif promo.kind == "days":
        plan = db.get(Plan, promo.plan_id) if promo.plan_id else (
            db.execute(select(Plan).where(Plan.price_usd > 0).order_by(Plan.sort_order)).scalars().first()
        )
        if not plan:
            return False, "No active plan configured for this promo code."
        activate_subscription(db, user, plan, days=promo.value, notify=False)
        db.add(Payment(
            user_id=user.id, plan_id=plan.id, amount_usd=0.0, method="promo",
            reference=promo.code, status="approved", processed_at=now,
            admin_note=f"Promo code ({promo.value} days)",
        ))
        msg = f"Activated {plan.name} for {promo.value} day(s)!"
    elif promo.kind == "discount":
        return False, f"Code {promo.code} gives {promo.value}% off — apply it at checkout when subscribing to a plan!"
    else:
        return False, "Unsupported promo code type."

    promo.used_count = (promo.used_count or 0) + 1
    db.add(PromoRedemption(promo_id=promo.id, user_id=user.id))
    db.commit()
    return True, msg


def apply_discount_code(db, raw_code: str, base_price: float):
    """Validate a discount code for checkout. Returns (final_price, promo_or_None, note)."""
    code = (raw_code or "").strip().upper()
    if not code:
        return base_price, None, None
    promo = db.execute(select(PromoCode).where(PromoCode.code == code)).scalar_one_or_none()
    now = datetime.utcnow()
    if (
        not promo or not promo.is_active or promo.kind != "discount"
        or (promo.expires_at and promo.expires_at < now)
        or (promo.max_uses and promo.used_count >= promo.max_uses)
    ):
        return base_price, None, None
    pct = min(100, max(0, promo.value))
    final = round(base_price * (100 - pct) / 100.0, 2)
    return final, promo, f"{promo.code} (-{pct}%)"


# ---------------------------------------------------------------- link tokens
def create_link_token(db, user_id: int) -> str:
    """One active token per user; older unused ones are revoked."""
    db.query(TelegramLinkToken).filter(
        TelegramLinkToken.user_id == user_id, TelegramLinkToken.used_at.is_(None)
    ).delete(synchronize_session=False)
    token = secrets.token_urlsafe(16)
    db.add(TelegramLinkToken(
        token=token, user_id=user_id,
        expires_at=datetime.utcnow() + timedelta(minutes=LINK_TTL_MINUTES),
    ))
    db.commit()
    return token


# ---------------------------------------------------------------- signed file links
def _serializer():
    return URLSafeTimedSerializer(Config.SECRET_KEY, salt="tg-download")


def make_download_url(filename: str) -> str:
    ext = os.path.splitext(filename)[1].lower()
    if ext not in (".mp4", ".mp3", ".m4a", ".opus", ".wav", ".webm", ".mkv"):
        ext = ".bin"
    return f"{Config.PUBLIC_BASE_URL}/t/{_serializer().dumps(filename)}/media{ext}"


def read_download_token(token: str, max_age: int = 24 * 3600) -> str | None:
    try:
        return _serializer().loads(token, max_age=max_age)
    except (BadSignature, SignatureExpired):
        return None


# ---------------------------------------------------------------- telegram helpers (web side)
_bot_username_cache: str | None = None


def tg_api(method: str, payload: dict | None = None, timeout: int = 8) -> dict | None:
    if not Config.TELEGRAM_BOT_TOKEN:
        return None
    req = urllib.request.Request(
        f"https://api.telegram.org/bot{Config.TELEGRAM_BOT_TOKEN}/{method}",
        data=json.dumps(payload or {}).encode(),
        headers={"Content-Type": "application/json"},
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read())
    except Exception:
        return None


def get_bot_username() -> str | None:
    global _bot_username_cache
    if Config.TELEGRAM_BOT_USERNAME:
        return Config.TELEGRAM_BOT_USERNAME
    if _bot_username_cache:
        return _bot_username_cache
    res = tg_api("getMe")
    if res and res.get("ok"):
        _bot_username_cache = res["result"].get("username")
    return _bot_username_cache


def is_public_https(url: str) -> bool:
    u = urlparse(url)
    return u.scheme == "https" and (u.hostname or "") not in ("localhost", "127.0.0.1")


# ---------------------------------------------------------------- services health & storage
def get_storage_stats() -> dict:
    d = Config.DOWNLOAD_DIR
    files, total_bytes = 0, 0
    oldest = None
    if os.path.isdir(d):
        for name in os.listdir(d):
            if name in RESERVED_DIRS or name.startswith("tmp-"):
                continue
            p = os.path.join(d, name)
            if os.path.isfile(p):
                files += 1
                try:
                    st = os.stat(p)
                    total_bytes += st.st_size
                    if oldest is None or st.st_mtime < oldest:
                        oldest = st.st_mtime
                except OSError:
                    pass
    free_gb = total_gb = 0.0
    try:
        du = shutil.disk_usage(d if os.path.isdir(d) else ".")
        free_gb = round(du.free / (1024 ** 3), 2)
        total_gb = round(du.total / (1024 ** 3), 2)
    except OSError:
        pass
    return {
        "file_count": files,
        "used_mb": round(total_bytes / (1024 ** 2), 1),
        "free_gb": free_gb,
        "total_gb": total_gb,
        "oldest": datetime.utcfromtimestamp(oldest).strftime("%Y-%m-%d %H:%M") if oldest else "—",
    }


def cleanup_old_downloads(hours: int = 48) -> tuple[int, float]:
    """Delete downloaded media older than `hours` (skips reserved dirs and active jobs)."""
    d = Config.DOWNLOAD_DIR
    if not os.path.isdir(d):
        return 0, 0.0
    cutoff = time.time() - max(0, int(hours)) * 3600
    with SessionLocal() as db:
        active_files = {
            r[0] for r in db.execute(
                select(DownloadJob.output_file).where(
                    DownloadJob.status.in_(ACTIVE_STATUSES),
                    DownloadJob.output_file.is_not(None),
                )
            ).all()
        }
    deleted, freed = 0, 0
    for name in os.listdir(d):
        if name in RESERVED_DIRS or name in active_files:
            continue
        p = os.path.join(d, name)
        try:
            st = os.stat(p)
            if st.st_mtime > cutoff:
                continue
            if os.path.isfile(p):
                size = st.st_size
                os.remove(p)
                deleted += 1
                freed += size
            elif os.path.isdir(p) and name.startswith("tmp-"):
                shutil.rmtree(p, ignore_errors=True)
                deleted += 1
        except OSError:
            pass
    return deleted, round(freed / (1024 ** 2), 1)


def get_services_health() -> dict:
    health = {}

    # 1. PostgreSQL
    t0 = time.monotonic()
    try:
        with engine.connect() as conn:
            conn.execute(text("SELECT 1"))
        health["postgres"] = {"ok": True, "detail": f"Connected ({int((time.monotonic()-t0)*1000)} ms)"}
    except Exception as e:
        health["postgres"] = {"ok": False, "detail": str(e)[:120]}

    # 2. RabbitMQ
    try:
        params = pika.URLParameters(Config.RABBITMQ_URL)
        params.socket_timeout = 3
        conn = pika.BlockingConnection(params)
        ch = conn.channel()
        q = ch.queue_declare(queue="yt_jobs", durable=True, passive=True)
        msgs = q.method.message_count
        consumers = q.method.consumer_count
        conn.close()
        health["rabbitmq"] = {
            "ok": True,
            "detail": f"Queue: {msgs} waiting · {consumers} worker(s) online",
            "messages": msgs, "consumers": consumers,
        }
    except Exception as e:
        health["rabbitmq"] = {"ok": False, "detail": str(e)[:120], "messages": 0, "consumers": 0}

    # 3. FFmpeg helper
    try:
        r = subprocess.run(
            ["docker", "exec", Config.FFMPEG_CONTAINER, "ffmpeg", "-version"],
            capture_output=True, text=True, timeout=4,
        )
        if r.returncode == 0:
            first = (r.stdout.splitlines() or ["FFmpeg ready"])[0][:60]
            health["ffmpeg"] = {"ok": True, "detail": first}
        else:
            health["ffmpeg"] = {"ok": False, "detail": (r.stderr or "Exited non-zero")[:100]}
    except Exception as e:
        health["ffmpeg"] = {"ok": False, "detail": str(e)[:100]}

    # 4. Telegram Bot
    if not Config.TELEGRAM_BOT_TOKEN:
        health["telegram"] = {"ok": False, "detail": "TELEGRAM_BOT_TOKEN not configured"}
    else:
        res = tg_api("getMe", timeout=4)
        if res and res.get("ok"):
            u = res["result"].get("username", "")
            health["telegram"] = {"ok": True, "detail": f"Online as @{u}"}
        else:
            health["telegram"] = {"ok": False, "detail": "Could not reach Telegram API"}

    # 5. Storage
    health["storage"] = get_storage_stats()
    return health
