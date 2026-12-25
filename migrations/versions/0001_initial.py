"""Create the M1 control-plane tables.

Revision ID: 0001_initial
Revises:
Create Date: 2026-12-18
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001_initial"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute("CREATE SCHEMA IF NOT EXISTS app")
    op.execute("CREATE SCHEMA IF NOT EXISTS langgraph")

    op.create_table(
        "inboxes",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("conversation_id", sa.String(255), nullable=False, unique=True),
        sa.Column("langgraph_thread_id", sa.String(255), nullable=False, unique=True),
        sa.Column("lease_owner", sa.String(64)),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True)),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        schema="app",
    )
    op.create_table(
        "runs",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("inbox_id", sa.String(64), sa.ForeignKey("app.inboxes.id"), nullable=False),
        sa.Column("langgraph_thread_id", sa.String(255), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column("outcome", sa.String(32)),
        sa.Column("started_at", sa.DateTime(timezone=True)),
        sa.Column("finished_at", sa.DateTime(timezone=True)),
        sa.Column("error", sa.Text()),
        sa.Column("trace_id", sa.String(64), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.CheckConstraint(
            "status IN ('claimed', 'running', 'completed', 'retry_scheduled', 'failed')",
            name="ck_runs_valid_status",
        ),
        schema="app",
    )
    op.create_index("ix_runs_inbox_created", "runs", ["inbox_id", "created_at"], schema="app")

    op.create_table(
        "inbox_events",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("inbox_id", sa.String(64), sa.ForeignKey("app.inboxes.id"), nullable=False),
        sa.Column("run_id", sa.String(64)),
        sa.Column("event_type", sa.String(32), nullable=False),
        sa.Column("source", sa.String(64), nullable=False),
        sa.Column("source_event_id", sa.String(255), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("status", sa.String(32), nullable=False),
        sa.Column(
            "available_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.Column("attempts", sa.Integer(), nullable=False),
        sa.Column("last_error", sa.Text()),
        sa.Column("processed_at", sa.DateTime(timezone=True)),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.UniqueConstraint("source", "source_event_id", name="uq_inbox_event_source"),
        sa.CheckConstraint(
            "status IN ('pending', 'processing', 'retry_scheduled', 'done', 'dead_letter')",
            name="ck_inbox_events_valid_status",
        ),
        schema="app",
    )
    op.create_index(
        "ix_inbox_events_claim",
        "inbox_events",
        ["inbox_id", "status", "available_at", "created_at"],
        schema="app",
    )

    op.create_table(
        "outbox_messages",
        sa.Column("id", sa.String(64), primary_key=True),
        sa.Column("inbox_id", sa.String(64), sa.ForeignKey("app.inboxes.id"), nullable=False),
        sa.Column("run_id", sa.String(64), sa.ForeignKey("app.runs.id")),
        sa.Column("kind", sa.String(32), nullable=False),
        sa.Column("content", sa.Text(), nullable=False),
        sa.Column("dedupe_key", sa.String(255), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("read_at", sa.DateTime(timezone=True)),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False
        ),
        sa.UniqueConstraint("inbox_id", "dedupe_key", name="uq_outbox_inbox_dedupe"),
        sa.CheckConstraint("status IN ('unread', 'read')", name="ck_outbox_messages_valid_status"),
        schema="app",
    )
    op.create_index(
        "ix_outbox_inbox_created",
        "outbox_messages",
        ["inbox_id", "created_at"],
        schema="app",
    )


def downgrade() -> None:
    op.drop_index("ix_outbox_inbox_created", table_name="outbox_messages", schema="app")
    op.drop_table("outbox_messages", schema="app")
    op.drop_index("ix_inbox_events_claim", table_name="inbox_events", schema="app")
    op.drop_table("inbox_events", schema="app")
    op.drop_index("ix_runs_inbox_created", table_name="runs", schema="app")
    op.drop_table("runs", schema="app")
    op.drop_table("inboxes", schema="app")
    op.execute("DROP SCHEMA IF EXISTS langgraph CASCADE")
    op.execute("DROP SCHEMA IF EXISTS app CASCADE")
