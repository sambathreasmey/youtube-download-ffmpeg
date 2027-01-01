import csv
import hmac
import io
import os
import secrets
from datetime import datetime, timedelta
from functools import wraps

import yt_dlp
from flask import (
    Flask, render_template, request, jsonify, Response,
    send_from_directory, url_for, redirect, session, flash,
)
from sqlalchemy import select, func, or_
from werkzeug.security import generate_password_hash, check_password_hash
from werkzeug.utils import secure_filename

from config import Config
from db import SessionLocal
from models import DownloadJob, User, Plan, Payment, PromoCode, AuditLog
from presets import PRESETS, AUDIO_PRESETS, public_presets, public_audio_presets
from services import (
    ACTIVE_STATUSES, LINK_TTL_MINUTES,
    extract_video_id, parse_media_url, normalize_quality, find_duplicate, queue_job, publish_job,
    check_download_allowed, activate_subscription, approve_payment, reject_payment,
    notify_admins_payment, grant_bonus_credits, redeem_promo_code, apply_discount_code,
    create_link_token, make_download_url, read_download_token, get_bot_username, tg_api,
    get_services_health, cleanup_old_downloads, quality_label,
)
from utils import (
    get_clean_youtube_url, init_db, promote_configured_admins,
    get_settings, save_settings, get_user_subscription, count_downloads_today,
    count_global_downloads_today, INT_SETTINGS, BOOL_SETTINGS, STR_SETTINGS,
    log_audit,
)

app = Flask(__name__)
app.secret_key = Config.SECRET_KEY
app.config["MAX_CONTENT_LENGTH"] = 8 * 1024 * 1024  # 8 MB max image upload

init_db()
promote_configured_admins()

ALLOWED_IMG_EXT = {".png", ".jpg", ".jpeg", ".webp", ".gif"}


def _save_upload(file_storage, subdir: str, prefix: str) -> str | None:
    if not file_storage or not file_storage.filename:
        return None
    ext = os.path.splitext(secure_filename(file_storage.filename))[1].lower()
    if ext not in ALLOWED_IMG_EXT:
        return None
    folder = os.path.join(Config.DOWNLOAD_DIR, subdir)
    os.makedirs(folder, exist_ok=True)
    fname = f"{prefix}_{secrets.token_hex(6)}{ext}"
    file_storage.save(os.path.join(folder, fname))
    return fname


def get_db_user(user_id: int):
    with SessionLocal() as db:
        return db.get(User, user_id)


def login_required(f):
    @wraps(f)
    def wrapper(*args, **kwargs):
        if "user_id" not in session:
            if request.is_json or request.path.startswith(("/download", "/progress", "/telegram/")):
                return jsonify({"error": "Login required"}), 401
            return redirect(url_for("login", next=request.path))
        user = get_db_user(session["user_id"])
        if not user or not user.is_active:
            session.pop("user_id", None)
            flash("Account disabled", "danger")
            return redirect(url_for("login"))
        return f(*args, **kwargs)
    return wrapper


def admin_required(f):
    @wraps(f)
    @login_required
    def wrapper(*args, **kwargs):
        user = get_db_user(session["user_id"])
        if not user or not user.is_admin:
            if request.path.startswith("/admin/jobs") and request.accept_mimetypes.best == "application/json":
                return jsonify({"error": "admin only"}), 403
            flash("Admin access required", "danger")
            return redirect(url_for("index"))
        return f(*args, **kwargs)
    return wrapper


@app.context_processor
def inject_globals():
    settings = get_settings()
    user = get_db_user(session["user_id"]) if "user_id" in session else None
    sub = usage = None
    if user:
        sub = get_user_subscription(user, settings)
        used = count_downloads_today(user.id)
        usage = {
            "used": used,
            "limit": sub["limit"],
            "remaining": max(0, sub["limit"] - used),
            "bonus": sub["bonus_today"],
        }
    return {
        "site": settings,
        "user": user,
        "sub": sub,
        "usage": usage,
        "quality_label": quality_label,
    }


# ============================================================
# PUBLIC & AUTH
# ============================================================

@app.route("/", methods=["GET"])
def index():
    recent = []
    if "user_id" in session:
        with SessionLocal() as db:
            jobs = (
                db.query(DownloadJob)
                .filter(DownloadJob.user_id == session["user_id"])
                .order_by(DownloadJob.id.desc())
                .limit(6)
                .all()
            )
            for j in jobs:
                exists = bool(j.output_file and os.path.exists(os.path.join(Config.DOWNLOAD_DIR, j.output_file)))
                recent.append({
                    "id": j.id, "title": j.title or j.youtube_url,
                    "quality": quality_label(j.quality), "status": j.status,
                    "source": j.source or "web",
                    "created_at": j.created_at,
                    "download_url": url_for("files", filename=j.output_file) if (j.status == "done" and exists) else None,
                })
    return render_template("index.html", recent=recent, tg_enabled=bool(Config.TELEGRAM_BOT_TOKEN))


@app.route("/register", methods=["GET", "POST"])
def register():
    settings = get_settings()
    if not settings["allow_registration"]:
        flash("New registrations are currently paused.", "danger")
        return redirect(url_for("login"))

    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        full_name = request.form.get("full_name", "").strip()[:80] or None
        password = request.form.get("password", "")
        if not email or not password:
            flash("Email and password required", "danger")
            return redirect(url_for("register"))
        if len(password) < 6:
            flash("Password must be at least 6 characters", "danger")
            return redirect(url_for("register"))

        with SessionLocal() as db:
            if db.query(User).filter_by(email=email).first():
                flash("Email already registered", "danger")
                return redirect(url_for("register"))
            user = User(
                email=email,
                full_name=full_name,
                password_hash=generate_password_hash(password),
                is_admin=email in Config.ADMIN_EMAILS,
                last_login_at=datetime.utcnow(),
            )
            db.add(user)
            db.commit()
            db.refresh(user)
            session["user_id"] = user.id
        flash("Welcome! Your free trial is active.", "success")
        return redirect(url_for("index"))

    return render_template("register.html")


@app.route("/login", methods=["GET", "POST"])
def login():
    if request.method == "POST":
        email = request.form.get("email", "").strip().lower()
        password = request.form.get("password", "")
        with SessionLocal() as db:
            user = db.query(User).filter_by(email=email).first()
            if not user or not user.password_hash or not check_password_hash(user.password_hash, password):
                flash("Invalid email or password", "danger")
                return redirect(url_for("login"))
            if not user.is_active:
                flash("Account disabled. Please contact support.", "danger")
                return redirect(url_for("login"))
            user.last_login_at = datetime.utcnow()
            db.commit()
            session["user_id"] = user.id
        nxt = request.args.get("next")
        return redirect(nxt if nxt and nxt.startswith("/") else url_for("index"))

    return render_template("login.html")


@app.route("/logout")
def logout():
    session.pop("user_id", None)
    return redirect(url_for("index"))


# ============================================================
# PRICING, SUBSCRIPTIONS, PROMO CODES & USER PROFILE
# ============================================================

@app.route("/pricing", methods=["GET"])
def pricing():
    with SessionLocal() as db:
        plans = db.query(Plan).filter(Plan.is_active.is_(True)).order_by(Plan.sort_order, Plan.price_usd).all()
        payments = []
        if "user_id" in session:
            rows = (
                db.query(Payment)
                .filter(Payment.user_id == session["user_id"])
                .order_by(Payment.id.desc())
                .limit(10)
                .all()
            )
            plan_map = {p.id: p.name for p in db.query(Plan).all()}
            for p in rows:
                payments.append({
                    "id": p.id, "plan": plan_map.get(p.plan_id, "Custom"),
                    "amount": p.amount_usd, "method": p.method,
                    "reference": p.reference, "status": p.status,
                    "admin_note": p.admin_note, "created_at": p.created_at,
                })
    return render_template("pricing.html", plans=plans, payments=payments)


@app.route("/subscribe", methods=["POST"])
@login_required
def subscribe():
    try:
        plan_id = int(request.form.get("plan_id", ""))
    except ValueError:
        flash("Invalid plan selected", "danger")
        return redirect(url_for("pricing"))

    method = (request.form.get("method") or "khqr").strip()[:30]
    reference = (request.form.get("reference") or "").strip()[:120]
    proof_note = (request.form.get("proof_note") or "").strip()[:400]
    promo_code = (request.form.get("promo_code") or "").strip().upper()
    proof_file = _save_upload(request.files.get("proof_image"), "_receipts", f"u{session['user_id']}")

    with SessionLocal() as db:
        user = db.get(User, session["user_id"])
        plan = db.get(Plan, plan_id)
        if not plan or not plan.is_active:
            flash("Plan is no longer available", "danger")
            return redirect(url_for("pricing"))
        if plan.price_usd <= 0:
            flash("You already have access to the free tier.", "success")
            return redirect(url_for("pricing"))

        final_price, promo, promo_note = apply_discount_code(db, promo_code, plan.price_usd)
        if promo_code and not promo:
            flash("Discount code is invalid or expired.", "danger")
            return redirect(url_for("pricing"))

        # 100% discount activates immediately
        if final_price <= 0 and promo:
            pay = Payment(
                user_id=user.id, plan_id=plan.id, amount_usd=0.0, method="promo",
                reference=promo.code, proof_note=promo_note, status="approved",
                processed_at=datetime.utcnow(), admin_note="100% discount promo",
            )
            promo.used_count = (promo.used_count or 0) + 1
            db.add(pay)
            db.commit()
            activate_subscription(db, user, plan, notify=True)
            flash(f"Subscribed to {plan.name} with promo {promo.code}!", "success")
            return redirect(url_for("profile"))

        if not reference and not proof_file:
            flash("Please provide your Transaction ID or upload a payment receipt.", "danger")
            return redirect(url_for("pricing"))

        full_note = " | ".join(x for x in (promo_note, proof_note) if x)
        pay = Payment(
            user_id=user.id, plan_id=plan.id, amount_usd=final_price,
            method=method, reference=reference or "Receipt uploaded",
            proof_file=proof_file, proof_note=full_note or None, status="pending",
        )
        if promo:
            promo.used_count = (promo.used_count or 0) + 1
        db.add(pay)
        db.commit()
        db.refresh(pay)
        notify_admins_payment(pay, user, plan)

    flash("Payment submitted! Your subscription will activate as soon as an admin verifies it.", "success")
    return redirect(url_for("pricing"))


@app.route("/promo/redeem", methods=["POST"])
@login_required
def promo_redeem():
    code = request.form.get("code", "")
    with SessionLocal() as db:
        user = db.get(User, session["user_id"])
        ok, msg = redeem_promo_code(db, user, code)
    flash(msg, "success" if ok else "danger")
    return redirect(request.referrer or url_for("pricing"))


@app.route("/profile", methods=["GET", "POST"])
@login_required
def profile():
    if request.method == "POST":
        action = request.form.get("action", "profile")
        with SessionLocal() as db:
            user = db.get(User, session["user_id"])
            if action == "profile":
                user.full_name = (request.form.get("full_name") or "").strip()[:80] or None
                user.phone = (request.form.get("phone") or "").strip()[:40] or None
                avatar_url = (request.form.get("avatar_url") or "").strip()[:300]
                uploaded = _save_upload(request.files.get("avatar_file"), "_avatars", f"u{user.id}")
                if uploaded:
                    user.avatar_url = url_for("serve_avatar", filename=uploaded)
                elif request.form.get("remove_avatar") == "1":
                    user.avatar_url = None
                elif avatar_url and avatar_url.startswith(("http://", "https://", "/avatars/")):
                    user.avatar_url = avatar_url
                db.commit()
                flash("Profile updated!", "success")
            elif action == "password":
                cur = request.form.get("current_password", "")
                new = request.form.get("new_password", "")
                if not user.password_hash or not check_password_hash(user.password_hash, cur):
                    flash("Current password is incorrect.", "danger")
                elif len(new) < 6:
                    flash("New password must be at least 6 characters.", "danger")
                else:
                    user.password_hash = generate_password_hash(new)
                    db.commit()
                    flash("Password changed successfully.", "success")
        return redirect(url_for("profile"))

    with SessionLocal() as db:
        uid = session["user_id"]
        total_dl = db.execute(select(func.count(DownloadJob.id)).where(DownloadJob.user_id == uid)).scalar_one()
        done_dl = db.execute(select(func.count(DownloadJob.id)).where(
            DownloadJob.user_id == uid, DownloadJob.status == "done")).scalar_one()
        plan_map = {p.id: p.name for p in db.query(Plan).all()}
        payments = [
            {
                "id": p.id, "plan": plan_map.get(p.plan_id, "Custom"),
                "amount": p.amount_usd, "method": p.method, "reference": p.reference,
                "status": p.status, "admin_note": p.admin_note, "created_at": p.created_at,
            }
            for p in db.query(Payment).filter(Payment.user_id == uid).order_by(Payment.id.desc()).limit(20).all()
        ]
    return render_template(
        "profile.html",
        stats={"total": total_dl, "done": done_dl},
        payments=payments,
        tg_enabled=bool(Config.TELEGRAM_BOT_TOKEN),
    )


@app.route("/history", methods=["GET"])
@login_required
def history():
    with SessionLocal() as db:
        jobs = (
            db.query(DownloadJob)
            .filter(DownloadJob.user_id == session["user_id"])
            .order_by(DownloadJob.id.desc())
            .limit(60)
            .all()
        )
        rows = []
        for j in jobs:
            exists = bool(j.output_file and os.path.exists(os.path.join(Config.DOWNLOAD_DIR, j.output_file)))
            rows.append({
                "id": j.id, "title": j.title or j.youtube_url, "url": j.youtube_url,
                "quality": quality_label(j.quality), "status": j.status,
                "progress": j.progress or 0, "source": j.source or "web",
                "error": j.error_message, "created_at": j.created_at,
                "download_url": url_for("files", filename=j.output_file) if (j.status == "done" and exists) else None,
            })
    return render_template("history.html", rows=rows)


@app.route("/avatars/<path:filename>")
def serve_avatar(filename):
    return send_from_directory(os.path.join(Config.DOWNLOAD_DIR, "_avatars"), filename)


@app.route("/branding/<path:filename>")
def serve_branding(filename):
    return send_from_directory(os.path.join(Config.DOWNLOAD_DIR, "_branding"), filename)


@app.route("/receipts/<path:filename>")
@admin_required
def serve_receipt(filename):
    return send_from_directory(os.path.join(Config.DOWNLOAD_DIR, "_receipts"), filename)


# ============================================================
# DOWNLOADER API
# ============================================================

@app.route("/formats", methods=["POST"])
def formats():
    url = request.form.get("url")
    url = get_clean_youtube_url(url)
    if not url:
        return jsonify({"error": "URL required"}), 400

    ydl_opts = {"skip_download": True, "quiet": True, "remote_components": ["ejs:github"]}
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=False)

    formats_out = []
    for f in info.get("formats", []):
        vcodec = f.get("vcodec")
        acodec = f.get("acodec")
        if vcodec and vcodec != "none":
            if vcodec.startswith(("avc1", "vp09", "av01")):
                formats_out.append({
                    "itag": f.get("format_id"),
                    "resolution": f.get("resolution") or f"{f.get('width','')}x{f.get('height','')}",
                    "height": f.get("height") or 0,
                    "quality": f.get("format_note"),
                    "codec": vcodec,
                    "size": f.get("filesize") or f.get("filesize_approx"),
                    "fps": f.get("fps"),
                    "best_for": "video",
                })
        elif vcodec == "none" and acodec and acodec.startswith(("mp4a", "opus")):
            formats_out.append({
                "itag": f.get("format_id"),
                "quality": f.get("format_note"),
                "codec": acodec,
                "size": f.get("filesize") or f.get("filesize_approx"),
                "abr": f.get("abr"),
                "best_for": "audio",
            })

    def sort_key(x):
        if x["best_for"] == "video":
            try:
                height = int((x.get("resolution") or "").split("x")[-1])
            except Exception:
                height = 0
            return (1, height, x.get("fps") or 0)
        return (0, x.get("abr") or 0, 0)

    formats_out.sort(key=sort_key, reverse=True)
    return jsonify({
        "title": info.get("title"),
        "duration": info.get("duration"),
        "uploader": info.get("uploader"),
        "formats": formats_out,
        "presets": public_presets(),
        "audio_presets": public_audio_presets(),
    })


@app.route("/download", methods=["POST"])
@login_required
def download():
    url = (request.form.get("url") or "").strip()
    quality = normalize_quality(request.form.get("quality"))
    audio_only = request.form.get("audio_only") == "true"
    confirm_dup = request.form.get("confirm_duplicate") == "true"
    if not url:
        return jsonify({"error": "URL required"}), 400
    video_id = extract_video_id(url)

    with SessionLocal() as db:
        try:
            user = db.get(User, session["user_id"])
            ok, code, err_msg = check_download_allowed(db, user, quality, audio_only, source="web")
            if not ok:
                return jsonify({"error": err_msg, "code": code,
                                "upgrade_url": url_for("pricing") if code in ("limit", "plan_upgrade") else None}), 403

            if not confirm_dup:
                dup = find_duplicate(db, user.id, video_id, quality, audio_only)
                if dup:
                    return jsonify({
                        "error": "duplicate", "duplicate": True,
                        "status": dup.status, "title": dup.title,
                        "when": dup.created_at.isoformat() if dup.created_at else None,
                        "download_url": url_for("files", filename=dup.output_file)
                        if dup.status == "done" and dup.output_file else None,
                    }), 409

            job = queue_job(db, user, url, quality, audio_only, "web", video_id=video_id)
            return jsonify({"job_id": job.id})
        except Exception:
            app.logger.exception("download failed")
            return jsonify({"error": "Queue unavailable, please try again"}), 503


@app.route("/progress/<int:job_id>")
@login_required
def progress(job_id):
    with SessionLocal() as db:
        job = db.get(DownloadJob, job_id)
        if not job or job.user_id != session["user_id"]:
            return jsonify({"error": "not found"}), 404
        download_url = url_for("files", filename=job.output_file) if job.output_file else None
        return jsonify({
            "status": job.status,
            "progress": job.progress,
            "output_file": job.output_file,
            "download_url": download_url,
            "error_message": job.error_message,
            "detail": job.detail,
        })


@app.route("/files/<path:filename>")
@login_required
def files(filename):
    return send_from_directory(Config.DOWNLOAD_DIR, filename, as_attachment=True)


# ============================================================
# TELEGRAM LINK ROUTES
# ============================================================

@app.route("/telegram/link", methods=["POST"])
@login_required
def telegram_link():
    if not Config.TELEGRAM_BOT_TOKEN:
        return jsonify({"error": "Telegram bot is not configured"}), 503
    username = get_bot_username()
    if not username:
        return jsonify({"error": "Could not reach Telegram. Check the bot token."}), 503
    with SessionLocal() as db:
        user = db.get(User, session["user_id"])
        if user.telegram_chat_id:
            return jsonify({"error": "Already linked"}), 409
        token = create_link_token(db, user.id)
    return jsonify({"url": f"https://t.me/{username}?start={token}",
                    "expires_in": LINK_TTL_MINUTES * 60})


@app.route("/telegram/status")
@login_required
def telegram_status():
    user = get_db_user(session["user_id"])
    return jsonify({"linked": bool(user.telegram_chat_id), "username": user.telegram_username})


@app.route("/telegram/unlink", methods=["POST"])
@login_required
def telegram_unlink():
    with SessionLocal() as db:
        user = db.get(User, session["user_id"])
        chat_id = user.telegram_chat_id
        user.telegram_chat_id = None
        user.telegram_username = None
        user.telegram_linked_at = None
        db.commit()
    if chat_id:
        tg_api("sendMessage", {"chat_id": chat_id,
                               "text": "🔌 This Telegram was disconnected from your account on the website."})
    return jsonify({"linked": False})


@app.after_request
def _add_security_headers(resp):
    resp.headers.setdefault("X-Content-Type-Options", "nosniff")
    resp.headers.setdefault("Referrer-Policy", "no-referrer")
    resp.headers.setdefault("Permissions-Policy", "geolocation=(), microphone=(), camera=()")
    return resp


@app.route("/t/<token>")
@app.route("/t/<token>/<path:fname>")
def telegram_file(token, fname=None):
    filename = read_download_token(token)
    if not filename:
        return "Link expired or invalid", 410
    # Strict path-traversal & reserved-dir guard
    base = os.path.basename(filename)
    if base != filename or base.startswith((".", "_", "tmp-")) or ".." in filename:
        return "Forbidden", 403
    root = os.path.realpath(Config.DOWNLOAD_DIR)
    target = os.path.realpath(os.path.join(root, base))
    if not target.startswith(root + os.sep) or not os.path.isfile(target):
        return "Not found", 404
    return send_from_directory(root, base, as_attachment=True)


# ============================================================
# PROFESSIONAL ADMIN DASHBOARD
# ============================================================

@app.route("/admin")
@admin_required
def admin_dashboard():
    tab = request.args.get("tab", "overview")
    settings = get_settings()
    now = datetime.utcnow()
    today_start = now.replace(hour=0, minute=0, second=0, microsecond=0)
    days_30 = now - timedelta(days=30)
    days_14 = today_start - timedelta(days=13)
    days_7 = now - timedelta(days=7)

    with SessionLocal() as db:
        plans = db.query(Plan).order_by(Plan.sort_order, Plan.price_usd).all()
        plan_map = {p.id: p for p in plans}

        pending_payments_count = db.execute(
            select(func.count(Payment.id)).where(Payment.status == "pending")
        ).scalar_one()
        active_jobs_count = db.execute(
            select(func.count(DownloadJob.id)).where(DownloadJob.status.in_(ACTIVE_STATUSES))
        ).scalar_one()

        ctx = {
            "tab": tab,
            "settings": settings,
            "plans": plans,
            "plan_map": plan_map,
            "pending_payments_count": pending_payments_count,
            "active_jobs_count": active_jobs_count,
            "me": db.get(User, session["user_id"]),
        }

        if tab == "overview":
            all_users = db.query(User).all()
            paid_users = sum(1 for u in all_users if get_user_subscription(u, settings, plan_map.get(u.plan_id))["is_paid"] and not u.is_admin)
            new_7d = sum(1 for u in all_users if u.created_at and u.created_at >= days_7)
            tg_linked = sum(1 for u in all_users if u.telegram_chat_id)

            rev_total = float(db.execute(
                select(func.coalesce(func.sum(Payment.amount_usd), 0.0)).where(Payment.status == "approved")
            ).scalar_one() or 0.0)
            rev_30d = float(db.execute(
                select(func.coalesce(func.sum(Payment.amount_usd), 0.0)).where(
                    Payment.status == "approved", Payment.created_at >= days_30)
            ).scalar_one() or 0.0)

            dl_today = count_global_downloads_today()
            dl_total = db.execute(select(func.count(DownloadJob.id))).scalar_one()
            dl_done = db.execute(select(func.count(DownloadJob.id)).where(DownloadJob.status == "done")).scalar_one()
            dl_fail = db.execute(select(func.count(DownloadJob.id)).where(DownloadJob.status == "failed")).scalar_one()
            success_rate = round((dl_done / (dl_done + dl_fail)) * 100, 1) if (dl_done + dl_fail) else 100.0

            # 14-day series
            day_keys = [(days_14 + timedelta(days=i)).strftime("%Y-%m-%d") for i in range(14)]
            dl_series = {k: 0 for k in day_keys}
            rev_series = {k: 0.0 for k in day_keys}
            recent_jobs = db.query(DownloadJob).filter(DownloadJob.created_at >= days_14).all()
            for j in recent_jobs:
                k = j.created_at.strftime("%Y-%m-%d")
                if k in dl_series:
                    dl_series[k] += 1
            recent_pays = db.query(Payment).filter(Payment.status == "approved", Payment.created_at >= days_14).all()
            for p in recent_pays:
                k = p.created_at.strftime("%Y-%m-%d")
                if k in rev_series:
                    rev_series[k] += float(p.amount_usd or 0)

            # Top qualities
            q_counts: dict[str, int] = {}
            for j in recent_jobs:
                lbl = quality_label(j.quality)
                q_counts[lbl] = q_counts.get(lbl, 0) + 1
            top_qualities = sorted(q_counts.items(), key=lambda x: x[1], reverse=True)[:6]

            # Top users
            top_u_rows = db.execute(
                select(DownloadJob.user_id, func.count(DownloadJob.id).label("cnt"))
                .group_by(DownloadJob.user_id).order_by(func.count(DownloadJob.id).desc()).limit(5)
            ).all()
            u_map = {u.id: u for u in all_users}
            top_users = [{"user": u_map[uid], "count": cnt} for uid, cnt in top_u_rows if uid in u_map]

            ctx.update({
                "kpi": {
                    "rev_total": rev_total, "rev_30d": rev_30d,
                    "paid_users": paid_users, "total_users": len(all_users),
                    "new_7d": new_7d, "tg_linked": tg_linked,
                    "dl_today": dl_today, "dl_total": dl_total,
                    "success_rate": success_rate, "global_cap": settings["global_daily_cap"],
                },
                "chart_days": [k[5:] for k in day_keys],
                "dl_values": [dl_series[k] for k in day_keys],
                "rev_values": [round(rev_series[k], 2) for k in day_keys],
                "dl_max": max(1, max(dl_series.values())),
                "rev_max": max(1.0, max(rev_series.values())),
                "top_qualities": top_qualities,
                "top_users": top_users,
            })

        elif tab == "users":
            q = (request.args.get("q") or "").strip().lower()
            flt = request.args.get("filter", "all")
            query = db.query(User)
            if q:
                like = f"%{q}%"
                query = query.filter(or_(
                    func.lower(User.email).like(like),
                    func.lower(func.coalesce(User.full_name, "")).like(like),
                    func.lower(func.coalesce(User.telegram_username, "")).like(like),
                ))
            users = query.order_by(User.id.desc()).all()
            rows = []
            for u in users:
                s = get_user_subscription(u, settings, plan_map.get(u.plan_id))
                if flt == "paid" and not s["is_paid"]:
                    continue
                if flt == "trial" and s["status"] != "trial":
                    continue
                if flt == "expired" and s["status"] != "expired":
                    continue
                if flt == "disabled" and u.is_active:
                    continue
                if flt == "telegram" and not u.telegram_chat_id:
                    continue
                if flt == "admin" and not u.is_admin:
                    continue
                rows.append({
                    "user": u, "sub": s,
                    "today": count_downloads_today(u.id),
                })
            ctx.update({"rows": rows, "q": q, "flt": flt})

        elif tab == "payments":
            all_users = db.query(User).order_by(User.email).all()
            u_map = {u.id: u for u in all_users}
            pending = db.query(Payment).filter(Payment.status == "pending").order_by(Payment.id.asc()).all()
            ledger = db.query(Payment).order_by(Payment.id.desc()).limit(100).all()
            ctx.update({"pending": pending, "ledger": ledger, "u_map": u_map, "all_users": all_users})

        elif tab == "promos":
            promos = db.query(PromoCode).order_by(PromoCode.id.desc()).all()
            ctx["promos"] = promos

        elif tab == "daily":
            dl_today = count_global_downloads_today()
            today_rows = db.execute(
                select(DownloadJob.user_id, func.count(DownloadJob.id).label("cnt"))
                .where(DownloadJob.created_at >= today_start, DownloadJob.status != "failed")
                .group_by(DownloadJob.user_id)
                .order_by(func.count(DownloadJob.id).desc())
                .limit(15)
            ).all()
            all_users = db.query(User).order_by(User.email).all()
            u_map = {u.id: u for u in all_users}
            consumers = [
                {
                    "user": u_map[uid],
                    "used": cnt,
                    "sub": get_user_subscription(u_map[uid], settings, plan_map.get(u_map[uid].plan_id)),
                }
                for uid, cnt in today_rows if uid in u_map
            ]
            ctx.update({"dl_today": dl_today, "consumers": consumers, "all_users": all_users})

        elif tab == "jobs":
            jflt = request.args.get("jflt", "all")
            q = db.query(DownloadJob)
            if jflt == "active":
                q = q.filter(DownloadJob.status.in_(ACTIVE_STATUSES))
            elif jflt in ("done", "failed"):
                q = q.filter(DownloadJob.status == jflt)
            jobs = q.order_by(DownloadJob.id.desc()).limit(100).all()
            u_ids = {j.user_id for j in jobs if j.user_id}
            u_map = {u.id: u for u in db.query(User).filter(User.id.in_(u_ids)).all()} if u_ids else {}
            ctx.update({"jobs": jobs, "u_map": u_map, "jflt": jflt})

        elif tab == "services":
            health = get_services_health()
            audits = db.query(AuditLog).order_by(AuditLog.id.desc()).limit(30).all()
            a_ids = {a.actor_id for a in audits if a.actor_id}
            a_map = {u.id: u for u in db.query(User).filter(User.id.in_(a_ids)).all()} if a_ids else {}
            ctx.update({"health": health, "audits": audits, "a_map": a_map})

    return render_template("admin.html", **ctx)


@app.route("/admin/users/<int:user_id>", methods=["GET", "POST"])
@admin_required
def admin_user_detail(user_id):
    settings = get_settings()
    with SessionLocal() as db:
        target = db.get(User, user_id)
        if not target:
            flash("User not found", "danger")
            return redirect(url_for("admin_dashboard", tab="users"))

        if request.method == "POST":
            action = request.form.get("action", "profile")
            is_self = target.id == session["user_id"]

            if action == "profile":
                target.full_name = (request.form.get("full_name") or "").strip()[:80] or None
                target.phone = (request.form.get("phone") or "").strip()[:40] or None
                target.notes = (request.form.get("notes") or "").strip()[:1000] or None
                uploaded = _save_upload(request.files.get("avatar_file"), "_avatars", f"u{target.id}")
                if uploaded:
                    target.avatar_url = url_for("serve_avatar", filename=uploaded)
                elif request.form.get("remove_avatar") == "1":
                    target.avatar_url = None
                elif request.form.get("avatar_url", "").strip():
                    target.avatar_url = request.form.get("avatar_url").strip()[:300]

                target.is_vip = request.form.get("is_vip") == "on"
                if not is_self:
                    target.is_admin = request.form.get("is_admin") == "on"
                    target.is_active = request.form.get("is_active") == "on"

                raw_lim = (request.form.get("daily_limit") or "").strip()
                if raw_lim == "":
                    target.daily_limit = None
                else:
                    try:
                        target.daily_limit = max(0, int(raw_lim))
                    except ValueError:
                        flash("Invalid daily limit", "danger")
                        return redirect(url_for("admin_user_detail", user_id=user_id))
                db.commit()
                log_audit(session["user_id"], "user_updated", f"user:{target.id}", f"email={target.email}")
                flash(f"Saved profile for {target.email}", "success")

            elif action == "subscription":
                plan_id_raw = request.form.get("plan_id", "").strip()
                days_raw = request.form.get("days", "").strip()
                if plan_id_raw == "none":
                    target.plan_id = None
                    target.subscription_status = "cancelled"
                    target.subscription_end = None
                    target.is_vip = False
                    db.commit()
                    log_audit(session["user_id"], "subscription_cancelled", f"user:{target.id}")
                    flash("Subscription removed", "success")
                else:
                    plan = db.get(Plan, int(plan_id_raw))
                    if plan:
                        days = int(days_raw) if days_raw else plan.duration_days
                        activate_subscription(db, target, plan, days=days, notify=request.form.get("notify") == "on")
                        log_audit(session["user_id"], "subscription_granted", f"user:{target.id}",
                                  f"plan={plan.name}, days={days}")
                        flash(f"Activated {plan.name} (+{days} days) for {target.email}", "success")

            elif action == "bonus":
                try:
                    amt = int(request.form.get("amount", "0"))
                except ValueError:
                    amt = 0
                if amt > 0:
                    grant_bonus_credits(db, target, amt)
                    log_audit(session["user_id"], "bonus_credits", f"user:{target.id}", f"+{amt} today")
                    flash(f"Added +{amt} bonus credits today", "success")

            elif action == "reset_password":
                pw = request.form.get("new_password", "")
                if len(pw) < 6:
                    flash("Password must be at least 6 characters", "danger")
                else:
                    target.password_hash = generate_password_hash(pw)
                    db.commit()
                    log_audit(session["user_id"], "password_reset", f"user:{target.id}")
                    flash("Password reset successfully", "success")

            elif action == "unlink_telegram":
                chat_id = target.telegram_chat_id
                target.telegram_chat_id = None
                target.telegram_username = None
                target.telegram_linked_at = None
                db.commit()
                if chat_id:
                    tg_api("sendMessage", {"chat_id": chat_id,
                                           "text": "🔌 An admin disconnected your Telegram from this account."})
                log_audit(session["user_id"], "telegram_unlinked", f"user:{target.id}")
                flash("Telegram unlinked", "success")

            return redirect(url_for("admin_user_detail", user_id=user_id))

        # GET view
        plans = db.query(Plan).order_by(Plan.sort_order, Plan.price_usd).all()
        plan_map = {p.id: p for p in plans}
        t_sub = get_user_subscription(target, settings, plan_map.get(target.plan_id))
        t_today = count_downloads_today(target.id)
        jobs = db.query(DownloadJob).filter(DownloadJob.user_id == target.id).order_by(DownloadJob.id.desc()).limit(30).all()
        payments = db.query(Payment).filter(Payment.user_id == target.id).order_by(Payment.id.desc()).limit(20).all()
        return render_template(
            "admin_user.html", target=target, t_sub=t_sub, t_today=t_today,
            plans=plans, plan_map=plan_map, jobs=jobs, payments=payments,
            me=db.get(User, session["user_id"]),
        )


@app.route("/admin/users/<int:user_id>/bonus", methods=["POST"])
@admin_required
def admin_user_bonus(user_id):
    try:
        amt = int(request.form.get("amount", "0"))
    except ValueError:
        amt = 0
    with SessionLocal() as db:
        u = db.get(User, user_id)
        if u and amt > 0:
            grant_bonus_credits(db, u, amt)
            log_audit(session["user_id"], "bonus_credits", f"user:{u.id}", f"+{amt} today")
            flash(f"Added +{amt} credits today to {u.email}", "success")
    return redirect(url_for("admin_dashboard", tab=request.form.get("tab", "daily")))


@app.route("/admin/settings", methods=["POST"])
@admin_required
def admin_settings():
    tab = request.form.get("tab", "settings")
    values = {}
    for k in INT_SETTINGS:
        if k in request.form:
            try:
                v = int(request.form.get(k, ""))
                if v < 0:
                    raise ValueError
            except ValueError:
                flash(f"Invalid value for {k}", "danger")
                return redirect(url_for("admin_dashboard", tab=tab))
            values[k] = v
    for k in BOOL_SETTINGS:
        if f"has_{k}" in request.form:
            values[k] = request.form.get(k) == "on"
    for k in STR_SETTINGS:
        if k in request.form:
            values[k] = (request.form.get(k) or "").strip()

    qr_file = _save_upload(request.files.get("payment_qr_file"), "_branding", "qr")
    if qr_file:
        values["payment_qr_url"] = url_for("serve_branding", filename=qr_file)
    elif request.form.get("remove_qr") == "1":
        values["payment_qr_url"] = ""

    save_settings(values)
    log_audit(session["user_id"], "settings_saved", f"tab:{tab}", ", ".join(sorted(values.keys())))
    flash("Settings saved", "success")
    return redirect(url_for("admin_dashboard", tab=tab))


@app.route("/admin/payments/<int:payment_id>/approve", methods=["POST"])
@admin_required
def admin_approve_payment(payment_id):
    note = (request.form.get("admin_note") or "").strip()[:200] or None
    with SessionLocal() as db:
        pay = db.get(Payment, payment_id)
        if not pay:
            flash("Payment not found", "danger")
        elif approve_payment(db, pay, session["user_id"], note):
            flash(f"Approved payment #{pay.id} and activated subscription!", "success")
        else:
            flash("Payment was already approved", "danger")
    return redirect(url_for("admin_dashboard", tab="payments"))


@app.route("/admin/payments/<int:payment_id>/reject", methods=["POST"])
@admin_required
def admin_reject_payment(payment_id):
    note = (request.form.get("admin_note") or "").strip()[:200] or "Payment could not be verified."
    with SessionLocal() as db:
        pay = db.get(Payment, payment_id)
        if pay and reject_payment(db, pay, session["user_id"], note):
            flash(f"Rejected payment #{pay.id}", "success")
    return redirect(url_for("admin_dashboard", tab="payments"))


@app.route("/admin/payments/manual", methods=["POST"])
@admin_required
def admin_manual_payment():
    try:
        user_id = int(request.form.get("user_id", ""))
        plan_id = int(request.form.get("plan_id", ""))
        amount = float(request.form.get("amount_usd", "0"))
    except ValueError:
        flash("Invalid payment details", "danger")
        return redirect(url_for("admin_dashboard", tab="payments"))
    method = (request.form.get("method") or "manual").strip()[:30]
    reference = (request.form.get("reference") or "").strip()[:120]
    with SessionLocal() as db:
        u = db.get(User, user_id)
        p = db.get(Plan, plan_id)
        if not u or not p:
            flash("User or Plan not found", "danger")
            return redirect(url_for("admin_dashboard", tab="payments"))
        pay = Payment(
            user_id=u.id, plan_id=p.id, amount_usd=amount, method=method,
            reference=reference or "Manual grant", status="approved",
            approved_by=session["user_id"], processed_at=datetime.utcnow(),
        )
        db.add(pay)
        db.commit()
        activate_subscription(db, u, p, notify=True)
        log_audit(session["user_id"], "manual_payment", f"user:{u.id}", f"{p.name} ${amount:.2f}")
    flash(f"Recorded payment and activated {p.name} for {u.email}", "success")
    return redirect(url_for("admin_dashboard", tab="payments"))


@app.route("/admin/plans/save", methods=["POST"])
@admin_required
def admin_save_plan():
    plan_id = request.form.get("plan_id", "").strip()
    slug = (request.form.get("slug") or "").strip().lower().replace(" ", "-")
    name = (request.form.get("name") or "").strip()
    if not slug or not name:
        flash("Plan slug and name are required", "danger")
        return redirect(url_for("admin_dashboard", tab="plans"))
    try:
        price = max(0.0, float(request.form.get("price_usd", "0")))
        days = max(1, int(request.form.get("duration_days", "30")))
        limit = max(0, int(request.form.get("daily_limit", "10")))
        max_res = int(request.form.get("max_resolution", "1080"))
        order = int(request.form.get("sort_order", "0"))
    except ValueError:
        flash("Invalid numeric value in plan", "danger")
        return redirect(url_for("admin_dashboard", tab="plans"))

    with SessionLocal() as db:
        plan = db.get(Plan, int(plan_id)) if plan_id else Plan(slug=slug)
        if not plan:
            flash("Plan not found", "danger")
            return redirect(url_for("admin_dashboard", tab="plans"))
        plan.slug = slug
        plan.name = name
        plan.description = (request.form.get("description") or "").strip()
        plan.price_usd = price
        plan.duration_days = days
        plan.daily_limit = limit
        plan.max_resolution = max_res
        plan.allow_social_presets = request.form.get("allow_social_presets") == "on"
        plan.allow_audio_presets = request.form.get("allow_audio_presets") == "on"
        plan.allow_telegram = request.form.get("allow_telegram") == "on"
        plan.badge = (request.form.get("badge") or "").strip()
        plan.features = (request.form.get("features") or "").strip()
        plan.is_active = request.form.get("is_active") == "on"
        plan.sort_order = order
        if not plan_id:
            db.add(plan)
        db.commit()
        log_audit(session["user_id"], "plan_saved", f"plan:{plan.slug}", f"${price:.2f} / {limit} daily")
    flash(f"Saved plan {name}", "success")
    return redirect(url_for("admin_dashboard", tab="plans"))


@app.route("/admin/promos/create", methods=["POST"])
@admin_required
def admin_create_promo():
    code = (request.form.get("code") or "").strip().upper()
    kind = request.form.get("kind", "credits")
    if not code or kind not in ("credits", "days", "discount"):
        flash("Invalid promo code or type", "danger")
        return redirect(url_for("admin_dashboard", tab="promos"))
    try:
        value = max(1, int(request.form.get("value", "10")))
        max_uses = max(1, int(request.form.get("max_uses", "100")))
        exp_days = int(request.form.get("expires_days", "30"))
    except ValueError:
        flash("Invalid numeric field", "danger")
        return redirect(url_for("admin_dashboard", tab="promos"))
    plan_id = request.form.get("plan_id", "").strip()
    with SessionLocal() as db:
        if db.query(PromoCode).filter_by(code=code).first():
            flash("Promo code already exists", "danger")
            return redirect(url_for("admin_dashboard", tab="promos"))
        db.add(PromoCode(
            code=code, kind=kind, value=value,
            plan_id=int(plan_id) if plan_id else None,
            max_uses=max_uses,
            expires_at=datetime.utcnow() + timedelta(days=exp_days) if exp_days > 0 else None,
            is_active=True,
        ))
        db.commit()
        log_audit(session["user_id"], "promo_created", f"promo:{code}", f"{kind}={value}")
    flash(f"Created promo code {code}", "success")
    return redirect(url_for("admin_dashboard", tab="promos"))


@app.route("/admin/promos/<int:promo_id>/toggle", methods=["POST"])
@admin_required
def admin_toggle_promo(promo_id):
    with SessionLocal() as db:
        p = db.get(PromoCode, promo_id)
        if p:
            p.is_active = not p.is_active
            db.commit()
            log_audit(session["user_id"], "promo_toggled", f"promo:{p.code}", f"active={p.is_active}")
    return redirect(url_for("admin_dashboard", tab="promos"))


@app.route("/admin/jobs/<int:job_id>/retry", methods=["POST"])
@admin_required
def admin_retry_job(job_id):
    with SessionLocal() as db:
        j = db.get(DownloadJob, job_id)
        if j:
            j.status = "queued"
            j.progress = 0
            j.error_message = None
            j.detail = "Retried by admin"
            j.notified = False
            db.commit()
            try:
                publish_job({
                    "job_id": j.id, "url": j.youtube_url,
                    "quality": j.quality, "audio_only": j.audio_only, "user_id": j.user_id,
                })
                flash(f"Re-queued job #{j.id}", "success")
            except Exception as e:
                j.status = "failed"
                j.error_message = str(e)
                db.commit()
                flash(f"Failed to publish job: {e}", "danger")
    return redirect(url_for("admin_dashboard", tab="jobs"))


@app.route("/admin/jobs/<int:job_id>/cancel", methods=["POST"])
@admin_required
def admin_cancel_job(job_id):
    with SessionLocal() as db:
        j = db.get(DownloadJob, job_id)
        if j and j.status in ACTIVE_STATUSES:
            j.status = "failed"
            j.error_message = "Cancelled by admin"
            j.detail = None
            db.commit()
            log_audit(session["user_id"], "job_cancelled", f"job:{j.id}")
            flash(f"Cancelled job #{j.id}", "success")
    return redirect(url_for("admin_dashboard", tab="jobs"))


@app.route("/admin/storage/cleanup", methods=["POST"])
@admin_required
def admin_storage_cleanup():
    settings = get_settings()
    try:
        hours = int(request.form.get("hours", settings["auto_cleanup_hours"]))
    except ValueError:
        hours = settings["auto_cleanup_hours"]
    deleted, freed_mb = cleanup_old_downloads(hours)
    log_audit(session["user_id"], "storage_cleanup", f"older_than:{hours}h", f"deleted={deleted}, freed={freed_mb}MB")
    flash(f"Cleaned {deleted} file(s), freed {freed_mb} MB", "success")
    return redirect(url_for("admin_dashboard", tab="services"))


@app.route("/admin/export/<kind>.csv")
@admin_required
def admin_export_csv(kind):
    buf = io.StringIO()
    w = csv.writer(buf)
    with SessionLocal() as db:
        if kind == "users":
            w.writerow(["id", "email", "full_name", "phone", "plan_id", "subscription_status",
                        "subscription_end", "is_vip", "is_admin", "is_active", "daily_limit",
                        "telegram_username", "created_at"])
            for u in db.query(User).order_by(User.id).all():
                w.writerow([u.id, u.email, u.full_name, u.phone, u.plan_id, u.subscription_status,
                            u.subscription_end, u.is_vip, u.is_admin, u.is_active, u.daily_limit,
                            u.telegram_username, u.created_at])
        elif kind == "payments":
            w.writerow(["id", "user_id", "plan_id", "amount_usd", "method", "reference",
                        "status", "admin_note", "created_at", "processed_at"])
            for p in db.query(Payment).order_by(Payment.id.desc()).all():
                w.writerow([p.id, p.user_id, p.plan_id, p.amount_usd, p.method, p.reference,
                            p.status, p.admin_note, p.created_at, p.processed_at])
        elif kind == "jobs":
            w.writerow(["id", "user_id", "source", "title", "quality", "status", "progress",
                        "output_file", "error_message", "created_at"])
            for j in db.query(DownloadJob).order_by(DownloadJob.id.desc()).limit(2000).all():
                w.writerow([j.id, j.user_id, j.source, j.title, j.quality, j.status, j.progress,
                            j.output_file, j.error_message, j.created_at])
        else:
            return "Unknown export", 404
    return Response(
        buf.getvalue(),
        mimetype="text/csv",
        headers={"Content-Disposition": f"attachment; filename={kind}_{datetime.utcnow().strftime('%Y%m%d')}.csv"},
    )


@app.route("/admin/jobs")
@admin_required
def admin_jobs():
    with SessionLocal() as db:
        jobs = db.query(DownloadJob).order_by(DownloadJob.created_at.desc()).limit(100).all()
        return jsonify([{
            "id": j.id, "user_id": j.user_id, "url": j.youtube_url,
            "status": j.status, "progress": j.progress,
            "created_at": j.created_at.isoformat() if j.created_at else None,
        } for j in jobs])


# ============================================================
# TGCLOUD SERVERLESS WORKER BRIDGE API
# ============================================================

WORKER_API_SECRET = Config.WORKER_API_SECRET

import re as _re
import threading
import time as _time
from collections import deque as _deque

_ALLOWED_RES_RE = _re.compile(r"^(2160|1440|1080|720|480|360)p$")
_ALLOWED_ITAG_RE = _re.compile(r"^\d{1,4}$")
_AUTH_FAILS: dict[str, _deque] = {}
_AUTH_BAN_UNTIL: dict[str, float] = {}
_REQ_HITS: dict[str, _deque] = {}
_SEC_LOCK = threading.Lock()


def _client_ip() -> str:
    fwd = (request.headers.get("CF-Connecting-IP") or request.headers.get("X-Forwarded-For") or "").split(",")[0].strip()
    return fwd or request.remote_addr or "unknown"


def _is_valid_quality(q: str) -> bool:
    if not q or len(q) > 40:
        return False
    if q.startswith("preset:"):
        return q[7:] in PRESETS
    if q.startswith("apreset:"):
        return q[8:] in AUDIO_PRESETS
    return bool(_ALLOWED_RES_RE.match(q) or _ALLOWED_ITAG_RE.match(q))


def _check_worker_auth() -> tuple[bool, int]:
    """Fail-closed constant-time auth + per-IP brute-force ban + flood limit."""
    now = _time.time()
    ip = _client_ip()
    with _SEC_LOCK:
        if _AUTH_BAN_UNTIL.get(ip, 0) > now:
            return False, 429
        hits = _REQ_HITS.setdefault(ip, _deque())
        while hits and now - hits[0] > 60:
            hits.popleft()
        if len(hits) >= 180:
            return False, 429
        hits.append(now)

    if not WORKER_API_SECRET:
        return False, 401
    got = (request.headers.get("X-Worker-Secret") or "").strip()
    if got and hmac.compare_digest(got, WORKER_API_SECRET):
        return True, 200

    with _SEC_LOCK:
        fails = _AUTH_FAILS.setdefault(ip, _deque())
        while fails and now - fails[0] > 300:
            fails.popleft()
        fails.append(now)
        if len(fails) >= 10:
            _AUTH_BAN_UNTIL[ip] = now + 900  # 15-minute lockout
            return False, 429
    return False, 401


_WORKER_INFO_CACHE: dict[str, tuple[float, dict]] = {}
_WORKER_INFO_INFLIGHT: set[str] = set()
_WORKER_INFO_LOCK = threading.Lock()


def _extract_worker_info_sync(url: str, cache_key: str):
    try:
        opts = {
            "quiet": True, "no_warnings": True, "skip_download": True,
            "noplaylist": True, "socket_timeout": 15,
            "remote_components": ["ejs:github"],
        }
        cookies = getattr(Config, "COOKIES_PATH", None)
        if cookies and os.path.exists(cookies):
            opts["cookiefile"] = cookies
        if getattr(Config, "YTDLP_PROXY", None):
            opts["proxy"] = Config.YTDLP_PROXY
        with yt_dlp.YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=False)

        formats_out = []
        for f in info.get("formats", []):
            vcodec = f.get("vcodec")
            acodec = f.get("acodec")
            if vcodec and vcodec != "none":
                if vcodec.startswith(("avc1", "vp09", "av01")):
                    formats_out.append({
                        "itag": f.get("format_id"),
                        "resolution": f.get("resolution") or f"{f.get('width','')}x{f.get('height','')}",
                        "height": f.get("height") or 0,
                        "quality": f.get("format_note"),
                        "codec": vcodec,
                        "size": f.get("filesize") or f.get("filesize_approx"),
                        "fps": f.get("fps"),
                        "best_for": "video",
                    })
            elif vcodec == "none" and acodec and acodec.startswith(("mp4a", "opus")):
                formats_out.append({
                    "itag": f.get("format_id"),
                    "quality": f.get("format_note"),
                    "codec": acodec,
                    "size": f.get("filesize") or f.get("filesize_approx"),
                    "abr": f.get("abr"),
                    "best_for": "audio",
                })

        formats_out.sort(
            key=lambda x: (1, x.get("height") or 0, x.get("fps") or 0)
            if x["best_for"] == "video"
            else (0, x.get("abr") or 0, 0),
            reverse=True,
        )

        payload = {
            "id": info.get("id"),
            "title": info.get("title") or "Untitled",
            "thumbnail": info.get("thumbnail"),
            "duration": info.get("duration"),
            "uploader": info.get("uploader"),
            "live": bool(info.get("is_live")),
            "formats": formats_out,
        }
        with _WORKER_INFO_LOCK:
            _WORKER_INFO_CACHE[cache_key] = (_time.time(), payload)
            if len(_WORKER_INFO_CACHE) > 200:
                oldest = min(_WORKER_INFO_CACHE, key=lambda k: _WORKER_INFO_CACHE[k][0])
                _WORKER_INFO_CACHE.pop(oldest, None)
    except Exception:
        app.logger.exception("background worker info extract failed")
    finally:
        with _WORKER_INFO_LOCK:
            _WORKER_INFO_INFLIGHT.discard(cache_key)


@app.route("/api/worker/info", methods=["POST"])
def api_worker_info():
    ok, code = _check_worker_auth()
    if not ok:
        return jsonify({"error": "rate_limited" if code == 429 else "unauthorized"}), code
    data = request.get_json(silent=True) or {}
    parsed = parse_media_url(data.get("url") or "")
    if not parsed:
        return jsonify({"error": "valid YouTube, Facebook, Instagram, or TikTok URL required"}), 400
    # Always use strictly validated canonical URL (blocks SSRF & yt-dlp argument injection)
    _platform, vid, url = parsed
    fast = bool(data.get("fast", False))
    cache_key = vid

    with _WORKER_INFO_LOCK:
        cached = _WORKER_INFO_CACHE.get(cache_key)
        if cached and (_time.time() - cached[0]) < 1800:
            return jsonify(cached[1])
        if fast:
            if cache_key not in _WORKER_INFO_INFLIGHT:
                _WORKER_INFO_INFLIGHT.add(cache_key)
                threading.Thread(
                    target=_extract_worker_info_sync, args=(url, cache_key), daemon=True
                ).start()
            return jsonify({"pending": True})

    _extract_worker_info_sync(url, cache_key)
    with _WORKER_INFO_LOCK:
        cached = _WORKER_INFO_CACHE.get(cache_key)
    if cached:
        return jsonify(cached[1])
    return jsonify({"error": "extract failed"}), 500


@app.route("/api/worker/jobs", methods=["POST"])
def api_worker_create_job():
    ok, code = _check_worker_auth()
    if not ok:
        return jsonify({"error": "rate_limited" if code == 429 else "unauthorized"}), code
    data = request.get_json(silent=True) or {}
    parsed = parse_media_url(data.get("url") or "")
    if not parsed:
        return jsonify({"error": "valid YouTube, Facebook, Instagram, or TikTok URL required"}), 400
    _platform, vid, url = parsed
    quality = normalize_quality(data.get("quality"))
    if not _is_valid_quality(quality):
        return jsonify({"error": "invalid quality preset"}), 400
    audio_only = bool(data.get("audio_only", False))
    ext_id = str(data.get("external_job_id") or "").strip()[:32]
    src_tag = f"tgcloud:{ext_id}" if ext_id and ext_id.isalnum() else "tgcloud"

    with SessionLocal() as db:
        # Idempotency guard: if serverless retried after a dropped HTTP response,
        # return the existing worker job instead of creating a duplicate.
        if src_tag != "tgcloud":
            existing = (
                db.query(DownloadJob)
                .filter(DownloadJob.source == src_tag)
                .order_by(DownloadJob.id.desc())
                .first()
            )
            if existing:
                return jsonify({"worker_job_id": str(existing.id), "status": existing.status})

        job = DownloadJob(
            user_id=None,
            youtube_url=url,
            status="queued",
            quality=quality,
            audio_only=audio_only,
            video_id=extract_video_id(url),
            source=src_tag,
            notified=True,  # handled by tgcloud, not the old bot.py monitor
        )
        db.add(job)
        db.commit()
        db.refresh(job)
        publish_job({
            "job_id": job.id,
            "url": url,
            "quality": quality,
            "audio_only": audio_only,
            "user_id": None,
            "retry_count": 0,
        })
        return jsonify({"worker_job_id": str(job.id), "status": "queued"})


@app.route("/api/worker/jobs/<int:job_id>", methods=["GET"])
def api_worker_get_job(job_id):
    ok, code = _check_worker_auth()
    if not ok:
        return jsonify({"error": "rate_limited" if code == 429 else "unauthorized"}), code
    with SessionLocal() as db:
        job = db.get(DownloadJob, job_id)
        if not job:
            return jsonify({"error": "not found"}), 404
        download_url = None
        file_size = None
        if job.status == "done" and job.output_file:
            path = os.path.join(Config.DOWNLOAD_DIR, job.output_file)
            if os.path.exists(path):
                file_size = os.path.getsize(path)
                download_url = make_download_url(job.output_file)
        return jsonify({
            "status": job.status,
            "progress": job.progress or 0,
            "detail": job.detail,
            "title": job.title,
            "output_file": job.output_file,
            "file_size": file_size,
            "download_url": download_url,
            "error_message": job.error_message,
        })


@app.route("/api/worker/jobs/<int:job_id>/retry", methods=["POST"])
def api_worker_retry_job(job_id):
    ok, code = _check_worker_auth()
    if not ok:
        return jsonify({"error": "rate_limited" if code == 429 else "unauthorized"}), code
    with SessionLocal() as db:
        job = db.get(DownloadJob, job_id)
        if not job:
            return jsonify({"error": "not found"}), 404
        if job.status == "done" and job.output_file:
            return jsonify({"worker_job_id": str(job.id), "status": "done"})
        job.status = "queued"
        job.progress = 0
        job.error_message = None
        job.detail = "Re-queued automatically…"
        db.commit()
        publish_job({
            "job_id": job.id,
            "url": job.youtube_url,
            "quality": job.quality,
            "audio_only": bool(job.audio_only),
            "user_id": job.user_id,
            "retry_count": 0,
        })
        return jsonify({"worker_job_id": str(job.id), "status": "queued"})


_TG_TOKEN_VALID: bool | None = None


def _has_valid_tg_token() -> bool:
    global _TG_TOKEN_VALID
    if _TG_TOKEN_VALID is not None:
        return _TG_TOKEN_VALID
    tok = (Config.TELEGRAM_BOT_TOKEN or "").strip()
    if not tok:
        _TG_TOKEN_VALID = False
        return False
    try:
        import httpx
        r = httpx.get(f"https://api.telegram.org/bot{tok}/getMe", timeout=5.0)
        _TG_TOKEN_VALID = bool(r.status_code == 200 and r.json().get("ok"))
    except Exception:
        _TG_TOKEN_VALID = False
    return _TG_TOKEN_VALID


def _upload_file_to_telegram_bg(file_path: str, filename: str, chat_id: int, title: str):
    """Upload a local file (up to 50 MB) directly to Telegram with no 3-second timeout."""
    import html as _html
    import httpx

    tok = (Config.TELEGRAM_BOT_TOKEN or "").strip()
    lower = filename.lower()
    caption = f"✅ <b>{_html.escape(title or filename)}</b>"
    if lower.endswith(".mp4"):
        method, field, mime = "sendVideo", "video", "video/mp4"
        data = {"chat_id": str(chat_id), "caption": caption, "parse_mode": "HTML", "supports_streaming": "true"}
    elif lower.endswith(".mp3"):
        method, field, mime = "sendAudio", "audio", "audio/mpeg"
        data = {"chat_id": str(chat_id), "caption": caption, "parse_mode": "HTML", "title": (title or filename)[:64]}
    elif lower.endswith(".m4a"):
        method, field, mime = "sendAudio", "audio", "audio/mp4"
        data = {"chat_id": str(chat_id), "caption": caption, "parse_mode": "HTML", "title": (title or filename)[:64]}
    else:
        method, field, mime = "sendDocument", "document", "application/octet-stream"
        data = {"chat_id": str(chat_id), "caption": caption, "parse_mode": "HTML"}

    try:
        with open(file_path, "rb") as fp:
            r = httpx.post(
                f"https://api.telegram.org/bot{tok}/{method}",
                data=data,
                files={field: (filename, fp, mime)},
                timeout=180.0,
            )
        if r.status_code != 200 or not r.json().get("ok"):
            app.logger.error("Direct Telegram upload failed (%s): %s", r.status_code, r.text[:300])
    except Exception:
        app.logger.exception("Direct Telegram upload exception for chat %s", chat_id)


@app.route("/api/worker/jobs/<int:job_id>/deliver", methods=["POST"])
def api_worker_deliver_job(job_id):
    """Upload a finished file (<= 50 MB) directly from worker disk to Telegram in background."""
    ok, code = _check_worker_auth()
    if not ok:
        return jsonify({"error": "rate_limited" if code == 429 else "unauthorized"}), code
    if not _has_valid_tg_token():
        return jsonify({"accepted": False, "reason": "bot_token_unavailable"})

    data = request.get_json(silent=True) or {}
    try:
        chat_id = int(data.get("chat_id"))
    except (TypeError, ValueError):
        return jsonify({"error": "valid chat_id required"}), 400
    title = str(data.get("title") or "").strip()[:200]

    with SessionLocal() as db:
        job = db.get(DownloadJob, job_id)
        if not job or job.status != "done" or not job.output_file:
            return jsonify({"accepted": False, "reason": "not_ready"}), 404
        base = os.path.basename(job.output_file)
        path = os.path.realpath(os.path.join(Config.DOWNLOAD_DIR, base))
        root = os.path.realpath(Config.DOWNLOAD_DIR)
        if not path.startswith(root + os.sep) or not os.path.isfile(path):
            return jsonify({"accepted": False, "reason": "file_missing"}), 404
        size = os.path.getsize(path)
        max_bytes = min(int(getattr(Config, "TELEGRAM_MAX_UPLOAD_MB", 49) or 49), 50) * 1024 * 1024
        if size > max_bytes:
            return jsonify({"accepted": False, "reason": "over_50mb", "file_size": size})
        chosen_title = title or job.title or base

    threading.Thread(
        target=_upload_file_to_telegram_bg,
        args=(path, base, chat_id, chosen_title),
        daemon=True,
    ).start()
    return jsonify({"accepted": True, "file_size": size})


@app.route("/api/worker/health", methods=["GET"])
def api_worker_health():
    ok, code = _check_worker_auth()
    if not ok:
        return jsonify({"error": "rate_limited" if code == 429 else "unauthorized"}), code
    return jsonify(get_services_health())


@app.route("/api/worker/cleanup", methods=["POST"])
def api_worker_cleanup():
    ok, code = _check_worker_auth()
    if not ok:
        return jsonify({"error": "rate_limited" if code == 429 else "unauthorized"}), code
    data = request.get_json(silent=True) or {}
    hours = int(data.get("hours", 48))
    deleted, freed_mb = cleanup_old_downloads(hours)
    return jsonify({"deleted": deleted, "freed_mb": freed_mb})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5000)
