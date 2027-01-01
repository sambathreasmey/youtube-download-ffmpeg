import hashlib
from sqlalchemy import (
    Column, Integer, BigInteger, Float, String, Text, DateTime, Boolean, ForeignKey, func, text
)
from sqlalchemy.orm import relationship
from db import Base

AVATAR_PALETTES = [
    ("#6366f1", "#14b8a6"),
    ("#8b5cf6", "#ec4899"),
    ("#0ea5e9", "#6366f1"),
    ("#10b981", "#06b6d4"),
    ("#f59e0b", "#ef4444"),
    ("#ec4899", "#f97316"),
    ("#3b82f6", "#22d3ee"),
    ("#a855f7", "#3b82f6"),
]


class Plan(Base):
    __tablename__ = "plans"
    id = Column(Integer, primary_key=True)
    slug = Column(String, unique=True, index=True, nullable=False)
    name = Column(String, nullable=False)
    description = Column(String, nullable=True)
    price_usd = Column(Float, default=0.0, nullable=False)
    duration_days = Column(Integer, default=30, nullable=False)
    daily_limit = Column(Integer, default=10, nullable=False)
    max_resolution = Column(Integer, default=1080, nullable=False)  # 720, 1080, 2160
    allow_social_presets = Column(Boolean, default=True, nullable=False, server_default=text("true"))
    allow_audio_presets = Column(Boolean, default=True, nullable=False, server_default=text("true"))
    allow_telegram = Column(Boolean, default=True, nullable=False, server_default=text("true"))
    badge = Column(String, nullable=True)
    features = Column(Text, nullable=True)  # newline-separated features
    is_active = Column(Boolean, default=True, nullable=False, server_default=text("true"))
    sort_order = Column(Integer, default=0, nullable=False, server_default=text("0"))

    users = relationship("User", back_populates="plan")

    @property
    def feature_list(self) -> list[str]:
        if not self.features:
            return []
        return [line.strip() for line in self.features.splitlines() if line.strip()]


class User(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True)
    email = Column(String, unique=True, index=True, nullable=False)
    password_hash = Column(String, nullable=True)

    # Profile
    full_name = Column(String, nullable=True)
    avatar_url = Column(String, nullable=True)
    phone = Column(String, nullable=True)
    notes = Column(Text, nullable=True)
    created_at = Column(DateTime, server_default=func.now())
    last_login_at = Column(DateTime, nullable=True)

    # Roles & status
    is_vip = Column(Boolean, default=False)
    is_admin = Column(Boolean, default=False, nullable=False, server_default=text("false"))
    is_active = Column(Boolean, default=True, nullable=False, server_default=text("true"))
    daily_limit = Column(Integer, nullable=True)  # per-user override; NULL = use plan/global
    trial_start = Column(DateTime, server_default=func.now())

    # Subscription & daily bonus
    plan_id = Column(Integer, ForeignKey("plans.id"), nullable=True)
    subscription_status = Column(String, default="trial", server_default="trial")  # trial|active|expired|cancelled
    subscription_start = Column(DateTime, nullable=True)
    subscription_end = Column(DateTime, nullable=True)
    bonus_credits = Column(Integer, default=0, nullable=False, server_default=text("0"))
    bonus_credits_date = Column(String, nullable=True)  # YYYY-MM-DD (UTC)

    # Telegram link: one Telegram chat <-> one account (UNIQUE guarantees no conflicts)
    telegram_chat_id = Column(BigInteger, unique=True, index=True, nullable=True)
    telegram_username = Column(String, nullable=True)
    telegram_notify = Column(Boolean, default=True, nullable=False, server_default=text("true"))
    telegram_linked_at = Column(DateTime, nullable=True)

    plan = relationship("Plan", back_populates="users")
    downloads = relationship("DownloadJob", back_populates="user")
    payments = relationship("Payment", back_populates="user")

    @property
    def display_name(self) -> str:
        if self.full_name and self.full_name.strip():
            return self.full_name.strip()
        return self.email.split("@")[0]

    @property
    def initials(self) -> str:
        name = self.display_name
        parts = [p for p in name.replace(".", " ").replace("_", " ").replace("-", " ").split() if p]
        if len(parts) >= 2:
            return (parts[0][0] + parts[1][0]).upper()
        return (name[:2] or "U").upper()

    @property
    def avatar_gradient(self) -> str:
        h = int(hashlib.md5((self.email or str(self.id)).encode()).hexdigest(), 16)
        c1, c2 = AVATAR_PALETTES[h % len(AVATAR_PALETTES)]
        return f"linear-gradient(135deg, {c1}, {c2})"


class DownloadJob(Base):
    __tablename__ = "download_jobs"
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"))
    youtube_url = Column(String)
    itag = Column(String)
    status = Column(String, default="queued")
    progress = Column(Integer, default=0)
    output_file = Column(String)
    created_at = Column(DateTime, server_default=func.now())
    error_message = Column(String, nullable=True)
    detail = Column(String, nullable=True)  # live progress text (speed, ETA...)

    # duplicate detection + Telegram integration
    quality = Column(String, nullable=True)
    audio_only = Column(Boolean, default=False, nullable=False, server_default=text("false"))
    video_id = Column(String, index=True, nullable=True)
    title = Column(String, nullable=True)
    source = Column(String, default="web", server_default="web")  # web | telegram
    tg_chat_id = Column(BigInteger, nullable=True)
    tg_message_id = Column(BigInteger, nullable=True)
    notified = Column(Boolean, default=False, nullable=False, server_default=text("false"))

    user = relationship("User", back_populates="downloads")


class Payment(Base):
    __tablename__ = "payments"
    id = Column(Integer, primary_key=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    plan_id = Column(Integer, ForeignKey("plans.id"), nullable=True)
    amount_usd = Column(Float, default=0.0, nullable=False)
    currency = Column(String, default="USD", nullable=False)
    method = Column(String, default="manual", nullable=False)  # khqr|bank|paypal|crypto|stripe|promo|admin|manual
    reference = Column(String, nullable=True)
    proof_file = Column(String, nullable=True)
    proof_note = Column(Text, nullable=True)
    status = Column(String, default="pending", nullable=False, index=True)  # pending|approved|rejected|refunded
    admin_note = Column(String, nullable=True)
    approved_by = Column(Integer, nullable=True)
    created_at = Column(DateTime, server_default=func.now())
    processed_at = Column(DateTime, nullable=True)

    user = relationship("User", back_populates="payments")
    plan = relationship("Plan")


class PromoCode(Base):
    __tablename__ = "promo_codes"
    id = Column(Integer, primary_key=True)
    code = Column(String, unique=True, index=True, nullable=False)
    kind = Column(String, default="credits", nullable=False)  # credits | days | discount
    value = Column(Integer, default=10, nullable=False)
    plan_id = Column(Integer, ForeignKey("plans.id"), nullable=True)
    max_uses = Column(Integer, default=100, nullable=False)
    used_count = Column(Integer, default=0, nullable=False, server_default=text("0"))
    expires_at = Column(DateTime, nullable=True)
    is_active = Column(Boolean, default=True, nullable=False, server_default=text("true"))
    created_at = Column(DateTime, server_default=func.now())

    plan = relationship("Plan")


class PromoRedemption(Base):
    __tablename__ = "promo_redemptions"
    id = Column(Integer, primary_key=True)
    promo_id = Column(Integer, ForeignKey("promo_codes.id"), nullable=False, index=True)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False, index=True)
    redeemed_at = Column(DateTime, server_default=func.now())


class AuditLog(Base):
    __tablename__ = "audit_logs"
    id = Column(Integer, primary_key=True)
    actor_id = Column(Integer, ForeignKey("users.id"), nullable=True)
    action = Column(String, nullable=False)
    target = Column(String, nullable=True)
    detail = Column(Text, nullable=True)
    created_at = Column(DateTime, server_default=func.now())


class Setting(Base):
    __tablename__ = "settings"
    key = Column(String, primary_key=True)
    value = Column(String, nullable=False)


class TelegramLinkToken(Base):
    """One-time, short-lived token used to link a Telegram chat to a website account."""
    __tablename__ = "telegram_link_tokens"
    id = Column(Integer, primary_key=True)
    token = Column(String, unique=True, index=True, nullable=False)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    created_at = Column(DateTime, server_default=func.now())
    expires_at = Column(DateTime, nullable=False)
    used_at = Column(DateTime, nullable=True)


class TelegramPending(Base):
    """
    Conversation state inside Telegram.
    state: choosing | processing | confirm_dup | awaiting_pay_ref | queued | cancelled | expired
    Stored in DB so it survives restarts and is validated per chat.
    """
    __tablename__ = "telegram_pending"
    id = Column(Integer, primary_key=True)
    chat_id = Column(BigInteger, index=True, nullable=False)
    user_id = Column(Integer, ForeignKey("users.id"), nullable=False)
    url = Column(String, nullable=False)
    video_id = Column(String, nullable=True)
    title = Column(String, nullable=True)
    quality = Column(String, nullable=True)
    audio_only = Column(Boolean, default=False, nullable=False, server_default=text("false"))
    state = Column(String, default="choosing", nullable=False)
    created_at = Column(DateTime, server_default=func.now())
    expires_at = Column(DateTime, nullable=False)
