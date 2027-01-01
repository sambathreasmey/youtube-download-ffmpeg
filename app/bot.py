"""Telegram SaaS Bot:
- One-time account linking with strict 1:1 conflict prevention (UNIQUE + row lock).
- Persistent main menu (Dashboard, Plans & Upgrade, History with 1-click re-send, Redeem, Settings).
- Share any YouTube link -> pick format -> duplicate verification -> live progress -> file delivery.
- In-bot Subscription Checkout (shows Bank/KHQR + QR photo, accepts Transaction ID or receipt photo)
  and notifies admins immediately.
- Best-practice execution: concurrent across chats, serialized per chat via asyncio.Lock,
  DB-persisted state machine (telegram_pending) with atomic UPDATE ... WHERE state IN (...),
  and exactly-once notifications.
"""
import asyncio
import html
import logging
import os
import secrets
from collections import defaultdict
from datetime import datetime, timedelta
from functools import wraps

import yt_dlp
from sqlalchemy import select, update, func
from sqlalchemy.exc import IntegrityError
from telegram import (
    Update, BotCommand, LinkPreviewOptions, ReplyKeyboardMarkup, KeyboardButton,
    InlineKeyboardButton as Btn, InlineKeyboardMarkup as Markup,
)
from telegram.constants import ParseMode, ChatAction
from telegram.error import BadRequest, Forbidden, RetryAfter, TelegramError
from telegram.ext import (
    Application, CommandHandler, CallbackQueryHandler, MessageHandler,
    ContextTypes, filters,
)

from config import Config
from db import SessionLocal
from models import User, Plan, Payment, DownloadJob, TelegramPending, TelegramLinkToken
from presets import PRESETS, AUDIO_PRESETS
from services import (
    ACTIVE_STATUSES, extract_video_id, find_youtube_url, find_duplicate, queue_job,
    quality_label, make_download_url, is_public_https, check_download_allowed,
    redeem_promo_code, notify_admins_payment, requested_height,
)
from utils import (
    init_db, get_user_subscription, count_downloads_today, get_settings,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logging.getLogger("httpx").setLevel(logging.WARNING)
log = logging.getLogger("bot")

esc = html.escape
PENDING_TTL_MIN = 15
NO_PREVIEW = LinkPreviewOptions(is_disabled=True)

MAIN_MENU = ReplyKeyboardMarkup(
    [
        [KeyboardButton("📊 Dashboard"), KeyboardButton("💎 Plans & Upgrade")],
        [KeyboardButton("📜 History"), KeyboardButton("🎁 Redeem Code")],
        [KeyboardButton("⚙️ Settings"), KeyboardButton("🆘 Help & Support")],
    ],
    resize_keyboard=True,
)

QUALITY_BUTTONS = [
    ("🏆 Best quality", "p.best"), ("▶️ YouTube 1080p", "p.youtube"),
    ("📱 TikTok·Reels·Shorts", "p.vertical"), ("📸 Instagram 4:5", "p.ig_feed"),
    ("⬛ Square 1:1", "p.square"), ("🐦 X / Facebook 720p", "p.x_facebook"),
    ("💬 WhatsApp small", "p.whatsapp"), ("🎵 MP3 best", "a.mp3_best"),
    ("🎵 MP3 320k", "a.mp3_320"), ("🎤 MP3 small", "a.mp3_128"),
    ("🍎 M4A (AAC)", "a.m4a"), ("🎧 Opus", "a.opus"), ("🎙 WAV", "a.wav"),
]


def decode_quality(code: str):
    kind, _, key = code.partition(".")
    if kind == "p" and key in PRESETS:
        return f"preset:{key}", False
    if kind == "a" and key in AUDIO_PRESETS:
        return f"apreset:{key}", True
    return None


# =========================================================== helpers
_locks: dict[int, asyncio.Lock] = defaultdict(asyncio.Lock)


def serialized(fn):
    """Run handlers of the same chat one at a time (no double-tap / race conditions)."""
    @wraps(fn)
    async def wrapper(update: Update, context: ContextTypes.DEFAULT_TYPE):
        chat = update.effective_chat
        if not chat:
            return
        async with _locks[chat.id]:
            try:
                return await fn(update, context)
            except RetryAfter as e:
                log.warning("flood control, retry after %s", e.retry_after)
            except TelegramError:
                log.exception("telegram error")
            except Exception:
                log.exception("handler error")
                try:
                    await context.bot.send_message(chat.id, "⚠️ Something went wrong. Please try again.")
                except TelegramError:
                    pass
    return wrapper


def run(fn, *args):
    return asyncio.to_thread(fn, *args)


def progress_bar(pct: float, width: int = 12) -> str:
    filled = int(round(width * max(0, min(100, pct)) / 100))
    return "▓" * filled + "░" * (width - filled)


def fmt_duration(sec) -> str:
    if not sec:
        return ""
    sec = int(sec)
    h, rem = divmod(sec, 3600)
    m, s = divmod(rem, 60)
    return f"{h}:{m:02d}:{s:02d}" if h else f"{m}:{s:02d}"


def website_button(path: str = ""):
    url = Config.PUBLIC_BASE_URL + path
    if is_public_https(url):
        return [Btn("🌐 Open Website", url=url)]
    return []


async def safe_edit(bot, chat_id, message_id, text, markup=None):
    try:
        await bot.edit_message_text(
            chat_id=chat_id, message_id=message_id, text=text, parse_mode=ParseMode.HTML,
            reply_markup=markup, link_preview_options=NO_PREVIEW,
        )
        return True
    except BadRequest as e:
        if "not modified" in str(e).lower():
            return True
        log.warning("edit failed: %s", e)
    return False


# =========================================================== DB (sync, run in threads)
def db_user_by_chat(chat_id: int):
    with SessionLocal() as db:
        return db.execute(select(User).where(User.telegram_chat_id == chat_id)).scalar_one_or_none()


def db_link(chat_id: int, username: str | None, token: str):
    """Claim a one-time link token safely. Returns (status, user)."""
    now = datetime.utcnow()
    with SessionLocal() as db:
        tok = db.execute(
            select(TelegramLinkToken).where(TelegramLinkToken.token == token).with_for_update()
        ).scalar_one_or_none()
        if not tok or tok.used_at or tok.expires_at < now:
            return "invalid", None
        user = db.execute(select(User).where(User.id == tok.user_id).with_for_update()).scalar_one()
        if not user.is_active:
            return "disabled", None
        owner = db.execute(select(User).where(User.telegram_chat_id == chat_id)).scalar_one_or_none()
        if owner and owner.id != user.id:
            return "chat_taken", owner
        if user.telegram_chat_id and user.telegram_chat_id != chat_id:
            return "user_taken", None
        user.telegram_chat_id = chat_id
        user.telegram_username = username
        user.telegram_linked_at = now
        user.telegram_notify = True
        tok.used_at = now
        try:
            db.commit()
        except IntegrityError:
            db.rollback()
            return "chat_taken", None
        return "ok", user


def db_unlink(chat_id: int) -> bool:
    with SessionLocal() as db:
        r = db.execute(update(User).where(User.telegram_chat_id == chat_id).values(
            telegram_chat_id=None, telegram_username=None, telegram_linked_at=None))
        db.commit()
        return r.rowcount == 1


def db_toggle_notify(chat_id: int):
    with SessionLocal() as db:
        u = db.execute(select(User).where(User.telegram_chat_id == chat_id)).scalar_one_or_none()
        if not u:
            return None
        u.telegram_notify = not u.telegram_notify
        db.commit()
        return u.telegram_notify


def db_dashboard(chat_id: int):
    with SessionLocal() as db:
        u = db.execute(select(User).where(User.telegram_chat_id == chat_id)).scalar_one_or_none()
        if not u:
            return None
        settings = get_settings()
        sub = get_user_subscription(u, settings)
        used = count_downloads_today(u.id)
        total = db.execute(select(func.count(DownloadJob.id)).where(DownloadJob.user_id == u.id)).scalar_one()
        done = db.execute(select(func.count(DownloadJob.id)).where(
            DownloadJob.user_id == u.id, DownloadJob.status == "done")).scalar_one()
        failed = db.execute(select(func.count(DownloadJob.id)).where(
            DownloadJob.user_id == u.id, DownloadJob.status == "failed")).scalar_one()
        active = db.execute(select(func.count(DownloadJob.id)).where(
            DownloadJob.user_id == u.id, DownloadJob.status.in_(ACTIVE_STATUSES))).scalar_one()
        pending_pay = db.execute(select(func.count(Payment.id)).where(
            Payment.user_id == u.id, Payment.status == "pending")).scalar_one()
        return {
            "name": u.display_name, "email": u.email, "sub": sub,
            "limit": sub["limit"], "used": used, "bonus": sub["bonus_today"],
            "total": total, "done": done, "failed": failed, "active": active,
            "pending_pay": pending_pay, "notify": bool(u.telegram_notify),
            "site_name": settings["site_name"], "support": settings["support_contact"],
        }


def db_plans():
    settings = get_settings()
    with SessionLocal() as db:
        rows = db.query(Plan).filter(Plan.is_active.is_(True)).order_by(Plan.sort_order, Plan.price_usd).all()
        plans = [{
            "id": p.id, "name": p.name, "price": p.price_usd, "days": p.duration_days,
            "limit": p.daily_limit, "max_res": p.max_resolution, "badge": p.badge,
            "desc": p.description, "features": p.feature_list,
        } for p in rows]
    return plans, settings


def db_plan_by_id(plan_id: int):
    settings = get_settings()
    with SessionLocal() as db:
        p = db.get(Plan, plan_id)
        if not p or not p.is_active:
            return None, settings
        return {
            "id": p.id, "name": p.name, "price": p.price_usd, "days": p.duration_days,
            "limit": p.daily_limit, "max_res": p.max_resolution, "badge": p.badge,
            "desc": p.description, "features": p.feature_list,
        }, settings


def db_history(chat_id: int, n: int = 8):
    with SessionLocal() as db:
        u = db.execute(select(User).where(User.telegram_chat_id == chat_id)).scalar_one_or_none()
        if not u:
            return None
        jobs = db.execute(select(DownloadJob).where(DownloadJob.user_id == u.id)
                          .order_by(DownloadJob.id.desc()).limit(n)).scalars().all()
        out = []
        for j in jobs:
            has_file = bool(j.status == "done" and j.output_file
                            and os.path.exists(os.path.join(Config.DOWNLOAD_DIR, j.output_file)))
            out.append({
                "id": j.id, "title": j.title or j.youtube_url, "status": j.status,
                "quality": quality_label(j.quality), "created": j.created_at,
                "has_file": has_file,
            })
        return out


def db_create_pending(chat_id: int, user_id: int, url: str, video_id, title,
                      state: str = "choosing") -> int:
    now = datetime.utcnow()
    with SessionLocal() as db:
        db.execute(update(TelegramPending).where(
            TelegramPending.chat_id == chat_id,
            TelegramPending.state.in_(("choosing", "confirm_dup", "awaiting_pay_ref", "awaiting_promo")),
        ).values(state="expired"))
        p = TelegramPending(
            chat_id=chat_id, user_id=user_id, url=url, video_id=video_id, title=title,
            state=state, expires_at=now + timedelta(minutes=PENDING_TTL_MIN),
        )
        db.add(p)
        db.commit()
        return p.id


def db_active_input_state(chat_id: int):
    """Return active text-awaiting state (awaiting_pay_ref / awaiting_promo) for this chat, if any."""
    with SessionLocal() as db:
        return db.execute(
            select(TelegramPending).where(
                TelegramPending.chat_id == chat_id,
                TelegramPending.state.in_(("awaiting_pay_ref", "awaiting_promo")),
                TelegramPending.expires_at > datetime.utcnow(),
            ).order_by(TelegramPending.id.desc())
        ).scalars().first()


def db_claim_pending(pid: int, chat_id: int, from_states: tuple, to_state: str,
                     quality: str | None = None, audio_only: bool | None = None):
    vals = {"state": to_state}
    if quality is not None:
        vals["quality"] = quality
    if audio_only is not None:
        vals["audio_only"] = audio_only
    with SessionLocal() as db:
        r = db.execute(update(TelegramPending).where(
            TelegramPending.id == pid, TelegramPending.chat_id == chat_id,
            TelegramPending.state.in_(from_states),
            TelegramPending.expires_at > datetime.utcnow(),
        ).values(**vals))
        db.commit()
        if r.rowcount != 1:
            return None
        return db.get(TelegramPending, pid)


def db_set_pending_state(pid: int, state: str):
    with SessionLocal() as db:
        db.execute(update(TelegramPending).where(TelegramPending.id == pid).values(state=state))
        db.commit()


def db_check_dup(user_id: int, video_id, quality: str, audio_only: bool):
    with SessionLocal() as db:
        d = find_duplicate(db, user_id, video_id, quality, audio_only)
        if not d:
            return None
        return {"id": d.id, "status": d.status, "created_at": d.created_at,
                "file": d.output_file, "title": d.title}


def db_submit_payment(chat_id: int, plan_id: int, reference: str, proof_file: str | None = None):
    with SessionLocal() as db:
        user = db.execute(select(User).where(User.telegram_chat_id == chat_id)).scalar_one_or_none()
        plan = db.get(Plan, plan_id)
        if not user or not plan:
            return None
        pay = Payment(
            user_id=user.id, plan_id=plan.id, amount_usd=plan.price_usd,
            method="telegram", reference=reference[:120] or "Receipt photo",
            proof_file=proof_file, proof_note="Submitted via Telegram bot",
            status="pending",
        )
        db.add(pay)
        db.commit()
        db.refresh(pay)
        notify_admins_payment(pay, user, plan)
        return {"id": pay.id, "plan": plan.name, "amount": pay.amount_usd, "ref": pay.reference}


def db_redeem(chat_id: int, code: str):
    with SessionLocal() as db:
        user = db.execute(select(User).where(User.telegram_chat_id == chat_id)).scalar_one_or_none()
        if not user:
            return False, "Account not linked."
        return redeem_promo_code(db, user, code)


def db_queue(chat_id: int, p: TelegramPending, message_id: int):
    """Returns (code, payload) -> ('ok', job_id) or (error_code, error_message)."""
    with SessionLocal() as db:
        user = db.get(User, p.user_id)
        if not user or not user.is_active or user.telegram_chat_id != chat_id:
            return "disabled", "Your account can't download right now."
        ok, code, err_msg = check_download_allowed(db, user, p.quality, p.audio_only, source="telegram")
        if not ok:
            return code, err_msg
        try:
            job = queue_job(db, user, p.url, p.quality, p.audio_only, "telegram",
                            video_id=p.video_id, title=p.title,
                            tg_chat_id=chat_id, tg_message_id=message_id)
        except Exception:
            log.exception("queue failed")
            return "error", "The download queue is unavailable. Please try again in a moment."
        return "ok", job.id


def db_job_snapshot(job_id: int, user_id: int | None = None):
    with SessionLocal() as db:
        j = db.get(DownloadJob, job_id)
        if not j or (user_id is not None and j.user_id != user_id):
            return None
        return {"id": j.id, "title": j.title, "file": j.output_file,
                "status": j.status, "quality": j.quality}


def fetch_info(url: str) -> dict:
    opts = {"quiet": True, "no_warnings": True, "skip_download": True,
            "noplaylist": True, "socket_timeout": 15}
    cookies = getattr(Config, "COOKIES_PATH", None)
    if cookies and os.path.exists(cookies):
        opts["cookiefile"] = cookies
    with yt_dlp.YoutubeDL(opts) as ydl:
        info = ydl.extract_info(url, download=False)
    return {"id": info.get("id"), "title": info.get("title") or "Untitled",
            "duration": info.get("duration"), "uploader": info.get("uploader"),
            "live": bool(info.get("is_live"))}


# =========================================================== texts & markups
def dashboard_text(d: dict) -> str:
    sub = d["sub"]
    left = max(0, d["limit"] - d["used"])
    pct = (d["used"] / d["limit"] * 100) if d["limit"] else 100
    badge_icon = {"active": "💎", "vip": "⭐", "admin": "🛡", "trial": "🎁", "expired": "👤"}.get(sub["status"], "👤")
    plan_line = f"{badge_icon} <b>{esc(sub['plan_name'])}</b>"
    if sub["expires_at"]:
        plan_line += f" · ends {sub['expires_at'].strftime('%d %b %Y')} ({sub['days_left']}d)"
    max_q = "4K UHD" if sub["max_resolution"] >= 2160 else f"{sub['max_resolution']}p"

    now = datetime.utcnow()
    reset = (now + timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0) - now
    hrs, rem = divmod(int(reset.total_seconds()), 3600)
    bonus_txt = f" (+{d['bonus']} bonus)" if d["bonus"] else ""
    pending_txt = f"\n🧾 Pending payments: <b>{d['pending_pay']}</b>" if d["pending_pay"] else ""

    return (
        f"📊 <b>{esc(d['site_name'])} · Account</b>\n"
        f"👤 {esc(d['name'])} (<code>{esc(d['email'])}</code>)\n"
        f"🏷 Plan: {plan_line}\n"
        f"🎬 Max quality: <b>{max_q}</b>\n\n"
        f"💳 <b>Credits today: {left} left</b>{bonus_txt}\n"
        f"{progress_bar(pct)} {d['used']}/{d['limit']} used\n"
        f"🔄 Resets in {hrs}h {rem // 60}m (00:00 UTC)\n\n"
        f"📥 Total downloads: {d['total']} (✅ {d['done']} · ❌ {d['failed']})\n"
        f"⏳ In progress: {d['active']}{pending_txt}\n"
        f"🔔 Notifications: {'ON' if d['notify'] else 'OFF'}"
    )


def dashboard_markup(d: dict) -> Markup:
    rows = [
        [Btn("💎 Upgrade / Plans", callback_data="m:plans"), Btn("🔄 Refresh", callback_data="m:dash")],
        [Btn("📜 History", callback_data="m:hist"), Btn("🎁 Redeem Code", callback_data="m:redeem")],
        [Btn(f"🔔 Alerts: {'ON' if d['notify'] else 'OFF'}", callback_data="m:notify")],
    ]
    last = website_button("/profile") + [Btn("🔌 Unlink", callback_data="m:unlink")]
    rows.append(last)
    return Markup(rows)


STATUS_ICON = {"done": "✅", "failed": "❌", "queued": "⏳", "preparing": "⏳",
               "downloading": "⬇️", "converting": "⚙️", "merging": "⚙️"}


def job_progress_text(title, quality, status, progress, detail) -> str:
    icon = STATUS_ICON.get(status, "⏳")
    stage = {"queued": "Waiting in queue", "preparing": "Preparing", "downloading": "Downloading",
             "converting": "Processing", "merging": "Merging"}.get(status, status.title())
    lines = [f"{icon} <b>{esc(title or 'Your download')}</b>",
             f"🎚 {esc(quality_label(quality))}", "",
             f"{progress_bar(progress)} <b>{progress}%</b>", f"{stage}"]
    if detail:
        lines[-1] += f" · {esc(detail)}"
    return "\n".join(lines)


def help_text() -> str:
    s = get_settings()
    return (
        f"🎬 <b>{esc(s['site_name'])} Bot</b>\n\n"
        "• Paste or share any YouTube link here to download.\n"
        "• /dashboard – credits, plan &amp; account summary\n"
        "• /plans – view subscription tiers &amp; upgrade\n"
        "• /redeem CODE – redeem bonus credits or free VIP days\n"
        "• /history – recent downloads (with 1-tap re-send)\n"
        "• /notify – toggle finish alerts\n"
        "• /unlink – disconnect this Telegram\n\n"
        f"💬 Support: <b>{esc(s['support_contact'])}</b>\n"
        "Tip: in the YouTube app tap <b>Share → Telegram → this bot</b>."
    )


def unlinked_text() -> str:
    s = get_settings()
    return (
        f"👋 <b>Welcome to {esc(s['site_name'])}!</b>\n\n"
        "Connect your account <b>once</b> to start downloading from Telegram:\n"
        "1️⃣ Log in or sign up on the website\n"
        "2️⃣ Tap <b>Connect Telegram</b> on the home or profile page\n"
        "3️⃣ Press <b>Start</b> when Telegram opens — done!\n\n"
        f"🌐 {esc(Config.PUBLIC_BASE_URL)}"
    )


# =========================================================== handlers
async def need_user(update: Update):
    user = await run(db_user_by_chat, update.effective_chat.id)
    if not user:
        msg = update.effective_message or update.callback_query.message
        await msg.reply_text(unlinked_text(), parse_mode=ParseMode.HTML, link_preview_options=NO_PREVIEW)
        return None
    if not user.is_active:
        await update.effective_chat.send_message("🚫 Your account is disabled. Please contact support.")
        return None
    return user


@serialized
async def cmd_start(update: Update, context: ContextTypes.DEFAULT_TYPE):
    chat = update.effective_chat
    if chat.type != "private":
        return await update.effective_message.reply_text("Please talk to me in a private chat 🙂")
    if context.args:
        status, user = await run(db_link, chat.id, update.effective_user.username, context.args[0])
        if status == "ok":
            await update.effective_message.reply_text(
                f"✅ <b>Account Linked!</b>\nConnected to <b>{esc(user.email)}</b>.\n\n"
                "Send me any YouTube link anytime to download it!",
                parse_mode=ParseMode.HTML, reply_markup=MAIN_MENU)
            return await send_dashboard(update, context)
        msgs = {
            "invalid": "⌛ This link is invalid, expired or already used. Press <b>Connect Telegram</b> on the website again.",
            "disabled": "🚫 That account is disabled.",
            "chat_taken": "⚠️ This Telegram account is already linked to another website account. Use /unlink first.",
            "user_taken": "⚠️ That website account is already linked to a different Telegram account. Disconnect it on the website first.",
        }
        return await update.effective_message.reply_text(msgs[status], parse_mode=ParseMode.HTML)

    user = await run(db_user_by_chat, chat.id)
    if user:
        await update.effective_message.reply_text("👋 Welcome back!", reply_markup=MAIN_MENU)
        return await send_dashboard(update, context)
    await update.effective_message.reply_text(unlinked_text(), parse_mode=ParseMode.HTML,
                                              link_preview_options=NO_PREVIEW)


@serialized
async def cmd_help(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await update.effective_message.reply_text(help_text(), parse_mode=ParseMode.HTML, reply_markup=MAIN_MENU)


async def send_dashboard(update: Update, context, edit_message=None):
    chat_id = update.effective_chat.id
    d = await run(db_dashboard, chat_id)
    if not d:
        return await update.effective_message.reply_text(unlinked_text(), parse_mode=ParseMode.HTML,
                                                         link_preview_options=NO_PREVIEW)
    text, markup = dashboard_text(d), dashboard_markup(d)
    if edit_message:
        await safe_edit(context.bot, chat_id, edit_message.message_id, text, markup)
    else:
        await context.bot.send_message(chat_id, text, parse_mode=ParseMode.HTML, reply_markup=markup)


@serialized
async def cmd_dashboard(update: Update, context: ContextTypes.DEFAULT_TYPE):
    await send_dashboard(update, context)


async def send_plans(update: Update, context, edit_message=None):
    chat_id = update.effective_chat.id
    plans, settings = await run(db_plans)
    sym = settings["currency_symbol"]
    lines = [f"💎 <b>{esc(settings['site_name'])} Plans</b>\n"]
    buttons = []
    for p in plans:
        if p["price"] <= 0:
            continue
        res = "4K UHD" if p["max_res"] >= 2160 else f"{p['max_res']}p"
        badge = f" · <i>{esc(p['badge'])}</i>" if p["badge"] else ""
        lines.append(
            f"<b>{esc(p['name'])}</b>{badge} — <b>{sym}{p['price']:.2f}</b> / {p['days']}d\n"
            f"   💳 {p['limit']}/day · 🎬 up to {res}"
        )
        buttons.append([Btn(f"Subscribe · {p['name']} ({sym}{p['price']:.2f})", callback_data=f"plan:{p['id']}")])
    lines.append("\nTap a plan below to see payment details &amp; activate:")
    buttons.append([Btn("🎁 Redeem Promo Code", callback_data="m:redeem")])
    buttons.append(website_button("/pricing") + [Btn("⬅️ Dashboard", callback_data="m:dash")])
    text, markup = "\n".join(lines), Markup(buttons)
    if edit_message:
        await safe_edit(context.bot, chat_id, edit_message.message_id, text, markup)
    else:
        await context.bot.send_message(chat_id, text, parse_mode=ParseMode.HTML, reply_markup=markup)


@serialized
async def cmd_plans(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if await need_user(update):
        await send_plans(update, context)


async def send_history(update: Update, context, edit_message=None):
    chat_id = update.effective_chat.id
    rows = await run(db_history, chat_id)
    if rows is None:
        return await update.effective_message.reply_text(unlinked_text(), parse_mode=ParseMode.HTML)
    buttons = []
    if not rows:
        text = "📜 <b>History</b>\n\nNo downloads yet. Send me any YouTube link!"
    else:
        lines = ["📜 <b>Recent downloads</b>\n"]
        for i, r in enumerate(rows, 1):
            when = r["created"].strftime("%d %b %H:%M") if r["created"] else ""
            lines.append(f"{i}. {STATUS_ICON.get(r['status'], '•')} {esc((r['title'] or '')[:42])}\n    <i>{esc(r['quality'])} · {when}</i>")
            if r["has_file"] and len(buttons) < 4:
                buttons.append([Btn(f"📥 Re-send #{i}: {(r['title'] or '')[:24]}", callback_data=f"rs:{r['id']}")])
        text = "\n".join(lines)
    buttons.append([Btn("⬅️ Dashboard", callback_data="m:dash")])
    markup = Markup(buttons)
    if edit_message:
        await safe_edit(context.bot, chat_id, edit_message.message_id, text, markup)
    else:
        await context.bot.send_message(chat_id, text, parse_mode=ParseMode.HTML, reply_markup=markup)


@serialized
async def cmd_history(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if await need_user(update):
        await send_history(update, context)


@serialized
async def cmd_redeem(update: Update, context: ContextTypes.DEFAULT_TYPE):
    user = await need_user(update)
    if not user:
        return
    if context.args:
        ok, msg = await run(db_redeem, update.effective_chat.id, context.args[0])
        await update.effective_message.reply_text(("✅ " if ok else "❌ ") + msg, reply_markup=MAIN_MENU)
        if ok:
            await send_dashboard(update, context)
        return
    await run(db_create_pending, update.effective_chat.id, user.id, "promo", None, None, "awaiting_promo")
    await update.effective_message.reply_text(
        "🎁 Send me your <b>promo code</b> now (or tap Cancel):",
        parse_mode=ParseMode.HTML,
        reply_markup=Markup([[Btn("✖ Cancel", callback_data="m:dash")]]),
    )


@serialized
async def cmd_notify(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await need_user(update):
        return
    state = await run(db_toggle_notify, update.effective_chat.id)
    await update.effective_message.reply_text(f"🔔 Notifications are now <b>{'ON' if state else 'OFF'}</b>.",
                                              parse_mode=ParseMode.HTML)


@serialized
async def cmd_unlink(update: Update, context: ContextTypes.DEFAULT_TYPE):
    if not await need_user(update):
        return
    await update.effective_message.reply_text(
        "🔌 Disconnect this Telegram from your account?",
        reply_markup=Markup([[Btn("Yes, unlink", callback_data="m:unlink_yes"),
                              Btn("Cancel", callback_data="m:dash")]]))


def quality_keyboard(pid: int, sub: dict, is_admin: bool) -> Markup:
    rows, row = [], []
    for label, code in QUALITY_BUTTONS:
        decoded = decode_quality(code)
        locked = False
        if decoded and not is_admin:
            q, is_audio = decoded
            if is_audio and not sub["allow_audio_presets"]:
                locked = True
            if not is_audio and q != "preset:best" and not sub["allow_social_presets"]:
                locked = True
            h = requested_height(q)
            if not is_audio and h and h > sub["max_resolution"]:
                locked = True
        btn_lbl = ("🔒 " + label) if locked else label
        row.append(Btn(btn_lbl, callback_data=f"q:{pid}:{code}"))
        if len(row) == 2:
            rows.append(row)
            row = []
    if row:
        rows.append(row)
    rows.append([Btn("💎 Upgrade Plan", callback_data="m:plans"), Btn("✖ Cancel", callback_data=f"x:{pid}")])
    return Markup(rows)


@serialized
async def on_photo(update: Update, context: ContextTypes.DEFAULT_TYPE):
    """Allow users to submit a payment screenshot directly when awaiting_pay_ref."""
    msg = update.effective_message
    if update.effective_chat.type != "private" or not msg or not msg.photo:
        return
    user = await need_user(update)
    if not user:
        return
    pending = await run(db_active_input_state, update.effective_chat.id)
    if not pending or pending.state != "awaiting_pay_ref" or not pending.url.startswith("plan:"):
        return await msg.reply_text("Send me a YouTube link to download, or tap 💎 Plans & Upgrade.", reply_markup=MAIN_MENU)

    plan_id = int(pending.url.split(":", 1)[1])
    folder = os.path.join(Config.DOWNLOAD_DIR, "_receipts")
    os.makedirs(folder, exist_ok=True)
    fname = f"tg_u{user.id}_{secrets.token_hex(5)}.jpg"
    tg_file = await msg.photo[-1].get_file()
    await tg_file.download_to_drive(os.path.join(folder, fname))
    ref = (msg.caption or "").strip() or "Telegram receipt photo"

    res = await run(db_submit_payment, update.effective_chat.id, plan_id, ref, fname)
    await run(db_set_pending_state, pending.id, "queued")
    if res:
        await msg.reply_text(
            f"✅ <b>Payment Receipt Received!</b> (#{res['id']})\n"
            f"🏷 Plan: <b>{esc(res['plan'])}</b>\n"
            f"🧾 Ref: <code>{esc(res['ref'])}</code>\n\n"
            "An admin will verify it shortly — you'll get a notification right here once activated!",
            parse_mode=ParseMode.HTML, reply_markup=MAIN_MENU,
        )


@serialized
async def on_text(update: Update, context: ContextTypes.DEFAULT_TYPE):
    msg = update.effective_message
    if update.effective_chat.type != "private" or not msg or not msg.text:
        return
    txt = msg.text.strip()
    user = await need_user(update)
    if not user:
        return

    # Main ReplyKeyboard shortcuts
    if txt == "📊 Dashboard":
        return await send_dashboard(update, context)
    if txt == "💎 Plans & Upgrade":
        return await send_plans(update, context)
    if txt == "📜 History":
        return await send_history(update, context)
    if txt == "🎁 Redeem Code":
        await run(db_create_pending, update.effective_chat.id, user.id, "promo", None, None, "awaiting_promo")
        return await msg.reply_text("🎁 Send your <b>promo code</b> now:", parse_mode=ParseMode.HTML)
    if txt == "⚙️ Settings":
        d = await run(db_dashboard, update.effective_chat.id)
        return await msg.reply_text(
            f"⚙️ <b>Settings</b>\n\nAccount: <code>{esc(user.email)}</code>\n"
            f"Notifications: <b>{'ON' if d['notify'] else 'OFF'}</b>",
            parse_mode=ParseMode.HTML,
            reply_markup=Markup([
                [Btn(f"🔔 Toggle Alerts ({'ON' if d['notify'] else 'OFF'})", callback_data="m:notify")],
                website_button("/profile") + [Btn("🔌 Unlink Telegram", callback_data="m:unlink")],
            ]),
        )
    if txt == "🆘 Help & Support":
        return await msg.reply_text(help_text(), parse_mode=ParseMode.HTML, reply_markup=MAIN_MENU)

    # Check if waiting for promo code or payment transaction ref
    url = find_youtube_url(txt)
    if not url:
        pending = await run(db_active_input_state, update.effective_chat.id)
        if pending and pending.state == "awaiting_promo":
            await run(db_set_pending_state, pending.id, "queued")
            ok, reply = await run(db_redeem, update.effective_chat.id, txt)
            await msg.reply_text(("✅ " if ok else "❌ ") + reply, reply_markup=MAIN_MENU)
            if ok:
                await send_dashboard(update, context)
            return
        if pending and pending.state == "awaiting_pay_ref" and pending.url.startswith("plan:"):
            plan_id = int(pending.url.split(":", 1)[1])
            await run(db_set_pending_state, pending.id, "queued")
            res = await run(db_submit_payment, update.effective_chat.id, plan_id, txt, None)
            if res:
                return await msg.reply_text(
                    f"✅ <b>Payment Reference Submitted!</b> (#{res['id']})\n"
                    f"🏷 Plan: <b>{esc(res['plan'])}</b>\n"
                    f"🧾 Ref: <code>{esc(res['ref'])}</code>\n\n"
                    "We'll notify you right here as soon as an admin approves it!",
                    parse_mode=ParseMode.HTML, reply_markup=MAIN_MENU,
                )
        return await msg.reply_text("Send me a YouTube link 🔗 or use the menu buttons below.", reply_markup=MAIN_MENU)

    status = await msg.reply_text("🔎 Checking link…")
    await context.bot.send_chat_action(update.effective_chat.id, ChatAction.TYPING)
    try:
        info = await run(fetch_info, url)
    except Exception as e:
        log.info("fetch_info failed: %s", e)
        await safe_edit(context.bot, status.chat_id, status.message_id,
                        "❌ I couldn't read that video (private, removed or region-locked?).")
        return
    if info["live"]:
        await safe_edit(context.bot, status.chat_id, status.message_id, "📡 Live streams aren't supported.")
        return

    video_id = info["id"] or extract_video_id(url)
    pid = await run(db_create_pending, update.effective_chat.id, user.id, url, video_id, info["title"])
    d = await run(db_dashboard, update.effective_chat.id)
    left = max(0, d["limit"] - d["used"]) if d else 0
    sub = d["sub"]
    meta = " · ".join(x for x in (esc(info["uploader"] or ""), fmt_duration(info["duration"])) if x)
    text = (
        f"🎬 <b>{esc(info['title'])}</b>\n{meta}\n\n"
        f"🏷 {esc(sub['plan_name'])} · 💳 {left} credit(s) left today\n\n"
        "<b>Choose a format:</b>"
    )
    await safe_edit(context.bot, status.chat_id, status.message_id, text,
                    quality_keyboard(pid, sub, bool(user.is_admin)))


async def start_job(context, chat_id: int, message_id: int, p: TelegramPending):
    code, result = await run(db_queue, chat_id, p, message_id)
    if code == "ok":
        await run(db_set_pending_state, p.id, "queued")
        await safe_edit(context.bot, chat_id, message_id,
                        job_progress_text(p.title, p.quality, "queued", 0, f"Job #{result}"))
        return
    await run(db_set_pending_state, p.id, "choosing" if code == "error" else "cancelled")
    markup = Markup([[Btn("💎 Upgrade Plan", callback_data="m:plans")]]) if code in ("limit", "plan_upgrade") else None
    await safe_edit(context.bot, chat_id, message_id, f"🚫 {esc(str(result))}", markup)


@serialized
async def on_callback(update: Update, context: ContextTypes.DEFAULT_TYPE):
    q = update.callback_query
    msg = q.message
    if not msg or msg.chat.type != "private":
        return await q.answer()
    chat_id, message_id = msg.chat.id, msg.message_id
    parts = (q.data or "").split(":")

    user = await run(db_user_by_chat, chat_id)
    if not user:
        return await q.answer("Please link your account first.", show_alert=True)
    if not user.is_active:
        return await q.answer("Your account is disabled.", show_alert=True)

    kind = parts[0]

    # ---------------- menu actions
    if kind == "m":
        action = parts[1] if len(parts) > 1 else ""
        await q.answer()
        if action == "dash":
            return await send_dashboard(update, context, edit_message=msg)
        if action == "plans":
            return await send_plans(update, context, edit_message=msg)
        if action == "hist":
            return await send_history(update, context, edit_message=msg)
        if action == "redeem":
            await run(db_create_pending, chat_id, user.id, "promo", None, None, "awaiting_promo")
            return await safe_edit(context.bot, chat_id, message_id,
                                   "🎁 Reply with your <b>promo code</b> now (e.g. <code>WELCOME50</code>):",
                                   Markup([[Btn("✖ Cancel", callback_data="m:dash")]]))
        if action == "notify":
            await run(db_toggle_notify, chat_id)
            return await send_dashboard(update, context, edit_message=msg)
        if action == "unlink":
            return await safe_edit(context.bot, chat_id, message_id,
                                   "🔌 Disconnect this Telegram from your account?",
                                   Markup([[Btn("Yes, unlink", callback_data="m:unlink_yes"),
                                            Btn("Cancel", callback_data="m:dash")]]))
        if action == "unlink_yes":
            await run(db_unlink, chat_id)
            return await safe_edit(context.bot, chat_id, message_id,
                                   "✅ Unlinked. Link again any time from the website.")
        return

    # ---------------- plan details & checkout
    if kind == "plan":
        try:
            plan_id = int(parts[1])
        except (IndexError, ValueError):
            return await q.answer()
        await q.answer()
        plan, settings = await run(db_plan_by_id, plan_id)
        if not plan:
            return await safe_edit(context.bot, chat_id, message_id, "Plan is no longer available.")
        sym = settings["currency_symbol"]
        feats = "\n".join(f"  ✓ {esc(f)}" for f in plan["features"])
        text = (
            f"💎 <b>{esc(plan['name'])}</b> — <b>{sym}{plan['price']:.2f}</b> / {plan['days']} days\n\n"
            f"{feats}\n\n"
            f"<b>Payment Account:</b>\n<code>{esc(settings['bank_account_info'])}</code>\n\n"
            f"{esc(settings['payment_methods_note'])}"
        )
        rows = [
            [Btn("🧾 I Paid — Submit Ref / Screenshot", callback_data=f"pay:{plan_id}")],
            website_button("/pricing") + [Btn("⬅️ All Plans", callback_data="m:plans")],
        ]
        await safe_edit(context.bot, chat_id, message_id, text, Markup(rows))
        # Also send QR image if configured locally
        qr = settings.get("payment_qr_url") or ""
        if qr.startswith("/branding/"):
            qr_path = os.path.join(Config.DOWNLOAD_DIR, "_branding", qr.split("/branding/", 1)[1])
            if os.path.exists(qr_path):
                with open(qr_path, "rb") as f:
                    await context.bot.send_photo(chat_id, photo=f, caption=f"Scan to pay {sym}{plan['price']:.2f} for {plan['name']}")
        return

    if kind == "pay":
        try:
            plan_id = int(parts[1])
        except (IndexError, ValueError):
            return await q.answer()
        await q.answer()
        await run(db_create_pending, chat_id, user.id, f"plan:{plan_id}", None, None, "awaiting_pay_ref")
        return await safe_edit(
            context.bot, chat_id, message_id,
            "🧾 <b>Send your Transaction ID now</b> (or upload a payment screenshot photo).\n\n"
            "An admin will verify it and activate your plan right away!",
            Markup([[Btn("✖ Cancel", callback_data="m:plans")]]),
        )

    # ---------------- re-send history file (free)
    if kind == "rs":
        try:
            jid = int(parts[1])
        except (IndexError, ValueError):
            return await q.answer()
        snap = await run(db_job_snapshot, jid, user.id)
        if not snap or snap["status"] != "done":
            return await q.answer("File no longer available.", show_alert=True)
        await q.answer("Sending file…")
        return await deliver(context.bot, chat_id, snap)

    # ---------------- pending-request actions
    try:
        pid = int(parts[1])
    except (IndexError, ValueError):
        return await q.answer()

    expired = "⌛ This request expired. Send the link again."

    if kind == "x":
        p = await run(db_claim_pending, pid, chat_id, ("choosing", "confirm_dup"), "cancelled")
        await q.answer("Cancelled" if p else expired)
        return await safe_edit(context.bot, chat_id, message_id, "✖ Cancelled.") if p else None

    if kind == "q":
        decoded = decode_quality(parts[2]) if len(parts) > 2 else None
        if not decoded:
            return await q.answer()
        quality, audio_only = decoded
        p = await run(db_claim_pending, pid, chat_id, ("choosing",), "processing", quality, audio_only)
        if not p or p.user_id != user.id:
            return await q.answer(expired, show_alert=True)
        await q.answer()
        dup = await run(db_check_dup, user.id, p.video_id, quality, audio_only)
        if dup:
            await run(db_set_pending_state, pid, "confirm_dup")
            when = dup["created_at"].strftime("%d %b %H:%M") if dup["created_at"] else ""
            if dup["status"] == "done":
                info = f"You already downloaded this in <b>{esc(quality_label(quality))}</b> on {when}."
            else:
                info = f"This is <b>already in progress</b> ({esc(dup['status'])}) in {esc(quality_label(quality))}."
            rows = []
            if dup["status"] == "done":
                rows.append([Btn("📥 Send previous file (free)", callback_data=f"d:{pid}:send")])
            rows.append([Btn("🔁 Download again (−1 credit)", callback_data=f"d:{pid}:again")])
            rows.append([Btn("✖ Cancel", callback_data=f"x:{pid}")])
            return await safe_edit(
                context.bot, chat_id, message_id,
                f"⚠️ <b>Duplicate download</b>\n\n🎬 {esc(p.title or '')}\n{info}\n\nWhat do you want to do?",
                Markup(rows),
            )
        return await start_job(context, chat_id, message_id, p)

    if kind == "d":
        action = parts[2] if len(parts) > 2 else ""
        p = await run(db_claim_pending, pid, chat_id, ("confirm_dup",), "processing")
        if not p or p.user_id != user.id:
            return await q.answer(expired, show_alert=True)
        await q.answer()
        if action == "again":
            return await start_job(context, chat_id, message_id, p)
        if action == "send":
            dup = await run(db_check_dup, user.id, p.video_id, p.quality, p.audio_only)
            await run(db_set_pending_state, pid, "cancelled")
            if dup and dup["status"] == "done":
                await safe_edit(context.bot, chat_id, message_id, "📥 Sending your previous file…")
                snap = await run(db_job_snapshot, dup["id"])
                await deliver(context.bot, chat_id, snap)
                return await safe_edit(context.bot, chat_id, message_id,
                                       f"✅ Sent your previous download of <b>{esc(p.title or '')}</b>.")
            return await safe_edit(context.bot, chat_id, message_id, "The previous file is no longer available.")
    await q.answer()


# =========================================================== delivery + live progress
async def deliver(bot, chat_id: int, snap: dict):
    title = snap.get("title") or "Your file"
    fname = snap.get("file")
    path = os.path.join(Config.DOWNLOAD_DIR, fname) if fname else None
    if not path or not os.path.exists(path):
        return await bot.send_message(chat_id, "⚠️ The file is no longer available on the server.")

    size = os.path.getsize(path)
    if size <= Config.TELEGRAM_MAX_UPLOAD_MB * 1024 * 1024:
        ext = os.path.splitext(fname)[1].lower()
        caption = f"✅ <b>{esc(title)}</b>"
        await bot.send_chat_action(chat_id, ChatAction.UPLOAD_DOCUMENT)
        kw = dict(chat_id=chat_id, caption=caption, parse_mode=ParseMode.HTML,
                  read_timeout=600, write_timeout=600, connect_timeout=30, pool_timeout=30)
        with open(path, "rb") as f:
            if ext == ".mp4":
                await bot.send_video(video=f, supports_streaming=True, filename=fname, **kw)
            elif ext in (".mp3", ".m4a"):
                await bot.send_audio(audio=f, title=title[:64], filename=fname, **kw)
            else:
                await bot.send_document(document=f, filename=fname, **kw)
        return

    url = make_download_url(fname)
    text = (f"✅ <b>{esc(title)}</b>\n📦 {size / 1024 / 1024:.0f} MB is over Telegram's bot upload limit.\n"
            f"Download it here (link valid 24 h):")
    if is_public_https(url):
        await bot.send_message(chat_id, text, parse_mode=ParseMode.HTML,
                               reply_markup=Markup([[Btn("⬇️ Download", url=url)]]))
    else:
        await bot.send_message(chat_id, f"{text}\n{esc(url)}", parse_mode=ParseMode.HTML,
                               link_preview_options=NO_PREVIEW)


def db_active_tg_jobs():
    with SessionLocal() as db:
        rows = db.execute(select(DownloadJob).where(
            DownloadJob.source == "telegram", DownloadJob.tg_message_id.is_not(None),
            DownloadJob.status.in_(ACTIVE_STATUSES))).scalars().all()
        return [(j.id, j.tg_chat_id, j.tg_message_id, j.title, j.quality, j.status,
                 j.progress or 0, j.detail) for j in rows]


def db_claim_finished(limit: int = 10):
    out = []
    with SessionLocal() as db:
        jobs = db.execute(select(DownloadJob).where(
            DownloadJob.notified.is_(False), DownloadJob.status.in_(("done", "failed")))
            .order_by(DownloadJob.id).limit(limit)).scalars().all()
        for j in jobs:
            r = db.execute(update(DownloadJob).where(
                DownloadJob.id == j.id, DownloadJob.notified.is_(False)).values(notified=True))
            if r.rowcount != 1:
                continue
            u = db.get(User, j.user_id)
            if u and u.telegram_chat_id and (j.source == "telegram" or u.telegram_notify):
                out.append({"id": j.id, "chat_id": u.telegram_chat_id, "status": j.status,
                            "title": j.title, "file": j.output_file, "quality": j.quality,
                            "source": j.source, "message_id": j.tg_message_id,
                            "error": j.error_message})
        db.commit()
    return out


def db_unclaim(job_id: int):
    with SessionLocal() as db:
        db.execute(update(DownloadJob).where(DownloadJob.id == job_id).values(notified=False))
        db.commit()


async def announce(bot, snap: dict):
    chat_id = snap["chat_id"]
    title = snap["title"] or "your video"
    if snap["status"] == "done":
        if snap["source"] == "telegram" and snap["message_id"]:
            await safe_edit(bot, chat_id, snap["message_id"],
                            f"✅ <b>{esc(title)}</b>\n🎚 {esc(quality_label(snap['quality']))}\n"
                            f"{progress_bar(100)} <b>100%</b>\nDone – sending your file…")
        else:
            await bot.send_message(chat_id, f"🔔 Your download is ready: <b>{esc(title)}</b>",
                                   parse_mode=ParseMode.HTML)
        await deliver(bot, chat_id, snap)
    else:
        reason = esc((snap["error"] or "Unknown error")[:300])
        text = f"❌ <b>Download failed</b>\n{esc(title)}\n\n<code>{reason}</code>"
        if snap["source"] == "telegram" and snap["message_id"]:
            await safe_edit(bot, chat_id, snap["message_id"], text)
        else:
            await bot.send_message(chat_id, text, parse_mode=ParseMode.HTML)


async def monitor_loop(app: Application):
    last_text: dict[int, str] = {}
    last_edit: dict[int, float] = {}
    attempts: dict[int, int] = defaultdict(int)
    loop = asyncio.get_running_loop()
    log.info("monitor loop started")
    while True:
        try:
            for jid, chat_id, mid, title, quality, status, pct, detail in await run(db_active_tg_jobs):
                text = job_progress_text(title, quality, status, pct, detail)
                now = loop.time()
                if text != last_text.get(jid) and now - last_edit.get(jid, 0) >= 3.0:
                    if await safe_edit(app.bot, chat_id, mid, text):
                        last_text[jid], last_edit[jid] = text, now

            for snap in await run(db_claim_finished):
                try:
                    await announce(app.bot, snap)
                    last_text.pop(snap["id"], None)
                    last_edit.pop(snap["id"], None)
                except Forbidden:
                    log.info("user blocked the bot (job %s)", snap["id"])
                except Exception:
                    attempts[snap["id"]] += 1
                    log.exception("announce failed (job %s, try %s)", snap["id"], attempts[snap["id"]])
                    if attempts[snap["id"]] < 3:
                        await run(db_unclaim, snap["id"])
        except Exception:
            log.exception("monitor error")
        await asyncio.sleep(2)


async def post_init(app: Application):
    await app.bot.set_my_commands([
        BotCommand("dashboard", "Credits, plan & account summary"),
        BotCommand("plans", "View subscription plans & upgrade"),
        BotCommand("redeem", "Redeem a promo / voucher code"),
        BotCommand("history", "Recent downloads & quick re-send"),
        BotCommand("notify", "Toggle completion notifications"),
        BotCommand("unlink", "Disconnect this Telegram"),
        BotCommand("help", "Help & support"),
    ])
    app.bot_data["monitor"] = asyncio.create_task(monitor_loop(app))


async def post_shutdown(app: Application):
    task = app.bot_data.get("monitor")
    if task:
        task.cancel()


def main():
    if not Config.TELEGRAM_BOT_TOKEN:
        log.warning("TELEGRAM_BOT_TOKEN is not set – bot disabled. Set it in .env and restart.")
        import time
        while True:
            time.sleep(3600)

    init_db()
    app = (
        Application.builder()
        .token(Config.TELEGRAM_BOT_TOKEN)
        .concurrent_updates(True)
        .post_init(post_init)
        .post_shutdown(post_shutdown)
        .build()
    )
    app.add_handler(CommandHandler("start", cmd_start))
    app.add_handler(CommandHandler("help", cmd_help))
    app.add_handler(CommandHandler(["dashboard", "menu", "credits"], cmd_dashboard))
    app.add_handler(CommandHandler(["plans", "pricing", "upgrade"], cmd_plans))
    app.add_handler(CommandHandler("redeem", cmd_redeem))
    app.add_handler(CommandHandler("history", cmd_history))
    app.add_handler(CommandHandler("notify", cmd_notify))
    app.add_handler(CommandHandler("unlink", cmd_unlink))
    app.add_handler(CallbackQueryHandler(on_callback))
    app.add_handler(MessageHandler(filters.PHOTO & filters.ChatType.PRIVATE, on_photo))
    app.add_handler(MessageHandler(filters.TEXT & ~filters.COMMAND & filters.ChatType.PRIVATE, on_text))
    log.info("Bot starting (polling)…")
    app.run_polling(allowed_updates=["message", "callback_query"], drop_pending_updates=False)


if __name__ == "__main__":
    main()
