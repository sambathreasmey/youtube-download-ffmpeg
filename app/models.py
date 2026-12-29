from sqlalchemy import Column, Integer, String, DateTime, Boolean, ForeignKey, func
from sqlalchemy.orm import relationship
from db import Base

class User(Base):
    __tablename__ = "users"
    id = Column(Integer, primary_key=True)
    email = Column(String, unique=True, index=True, nullable=False)
    password_hash = Column(String, nullable=True)   # 🔴 added
    is_vip = Column(Boolean, default=False)
    is_admin = Column(Boolean, default=False, nullable=False, server_default="false")
    is_active = Column(Boolean, default=True, nullable=False, server_default="true")
    daily_limit = Column(Integer, nullable=True)  # per-user override; NULL = use global setting
    trial_start = Column(DateTime, server_default=func.now())

    downloads = relationship("DownloadJob", back_populates="user")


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

    user = relationship("User", back_populates="downloads")


class Setting(Base):
    __tablename__ = "settings"
    key = Column(String, primary_key=True)
    value = Column(String, nullable=False)
