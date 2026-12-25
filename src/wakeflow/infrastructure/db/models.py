import uuid
from datetime import datetime
from typing import Any

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    MetaData,
    String,
    Text,
    UniqueConstraint,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

APP_SCHEMA = "app"


def new_id(prefix: str) -> str:
    return f"{prefix}_{uuid.uuid4().hex}"


class Base(DeclarativeBase):
    metadata = MetaData(
        schema=APP_SCHEMA,
        naming_convention={
            "ix": "ix_%(column_0_label)s",
            "uq": "uq_%(table_name)s_%(column_0_name)s",
            "ck": "ck_%(table_name)s_%(constraint_name)s",
            "fk": "fk_%(table_name)s_%(column_0_name)s_%(referred_table_name)s",
            "pk": "pk_%(table_name)s",
        },
    )


class TimestampMixin:
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class Inbox(TimestampMixin, Base):
    __tablename__ = "inboxes"

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    conversation_id: Mapped[str] = mapped_column(String(255), unique=True)
    langgraph_thread_id: Mapped[str] = mapped_column(String(255), unique=True)
    lease_owner: Mapped[str | None] = mapped_column(String(64))
    lease_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class InboxEvent(TimestampMixin, Base):
    __tablename__ = "inbox_events"
    __table_args__ = (
        UniqueConstraint("source", "source_event_id", name="uq_inbox_event_source"),
        CheckConstraint(
            "status IN ('pending', 'processing', 'retry_scheduled', 'done', 'dead_letter')",
            name="valid_status",
        ),
        Index("ix_inbox_events_claim", "inbox_id", "status", "available_at", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    inbox_id: Mapped[str] = mapped_column(ForeignKey("app.inboxes.id"))
    run_id: Mapped[str | None] = mapped_column(String(64))
    event_type: Mapped[str] = mapped_column(String(32))
    source: Mapped[str] = mapped_column(String(64))
    source_event_id: Mapped[str] = mapped_column(String(255))
    payload: Mapped[dict[str, Any]] = mapped_column(JSONB)
    status: Mapped[str] = mapped_column(String(32), default="pending")
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )
    attempts: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[str | None] = mapped_column(Text)
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Run(Base):
    __tablename__ = "runs"
    __table_args__ = (
        CheckConstraint(
            "status IN ('claimed', 'running', 'completed', 'retry_scheduled', 'failed')",
            name="valid_status",
        ),
        Index("ix_runs_inbox_created", "inbox_id", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    inbox_id: Mapped[str] = mapped_column(ForeignKey("app.inboxes.id"))
    langgraph_thread_id: Mapped[str] = mapped_column(String(255))
    status: Mapped[str] = mapped_column(String(32), default="claimed")
    outcome: Mapped[str | None] = mapped_column(String(32))
    started_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    finished_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    error: Mapped[str | None] = mapped_column(Text)
    trace_id: Mapped[str] = mapped_column(String(64), default=lambda: new_id("trace"))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now(), nullable=False
    )


class OutboxMessage(TimestampMixin, Base):
    __tablename__ = "outbox_messages"
    __table_args__ = (
        UniqueConstraint("inbox_id", "dedupe_key", name="uq_outbox_inbox_dedupe"),
        CheckConstraint("status IN ('unread', 'read')", name="valid_status"),
        Index("ix_outbox_inbox_created", "inbox_id", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(64), primary_key=True)
    inbox_id: Mapped[str] = mapped_column(ForeignKey("app.inboxes.id"))
    run_id: Mapped[str | None] = mapped_column(ForeignKey("app.runs.id"))
    kind: Mapped[str] = mapped_column(String(32), default="response")
    content: Mapped[str] = mapped_column(Text)
    dedupe_key: Mapped[str] = mapped_column(String(255))
    status: Mapped[str] = mapped_column(String(16), default="unread")
    read_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
