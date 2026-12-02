"""Add durable native pending inputs.

Revision ID: e5c1a7d3b9f2
Revises: d0a1f879a01d

``native_pending_inputs`` keeps one row per web message sent to a
native-terminal session under its client ``stable_id``, so a queued message
survives a server restart and its delivery outcome can be read back.
``conversation_id`` relates to ``conversations.id`` with no database foreign
key. ``ix_native_pending_inputs_due`` serves the cross-workspace expiry and
retention sweeps. Downgrade drops the table; queued messages then live only in
memory again.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

from omnigent.db.compression import CompressedText
from omnigent.db.db_models import Uuid16

revision: str = "e5c1a7d3b9f2"
down_revision: str | None = "d0a1f879a01d"
branch_labels: tuple[str, ...] | None = None
depends_on: tuple[str, ...] | None = None


def upgrade() -> None:
    """Create the durable native pending-input table."""
    op.create_table(
        "native_pending_inputs",
        sa.Column("workspace_id", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("conversation_id", Uuid16(), nullable=False),
        sa.Column("stable_id", Uuid16(), nullable=False),
        sa.Column("status", sa.SmallInteger(), nullable=False, server_default="1"),
        sa.Column("content", CompressedText(), nullable=False),
        sa.Column("created_by", sa.String(length=128), nullable=True),
        sa.Column(
            "background_titles_enabled", sa.Boolean(), nullable=False, server_default=sa.true()
        ),
        sa.Column("reason", sa.String(length=512), nullable=True),
        sa.Column("created_at", sa.BigInteger(), nullable=False),
        sa.Column("updated_at", sa.BigInteger(), nullable=False),
        sa.Column("corrected_at", sa.BigInteger(), nullable=True),
        sa.Column("uncertain", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.CheckConstraint("status IN (1, 2, 3, 4)", name="ck_native_pending_inputs_status"),
        sa.PrimaryKeyConstraint("workspace_id", "conversation_id", "stable_id"),
    )
    op.create_index(
        "ix_native_pending_inputs_due",
        "native_pending_inputs",
        ["status", "updated_at", "workspace_id", "conversation_id", "stable_id"],
    )


def downgrade() -> None:
    """Drop the durable native pending-input table."""
    op.drop_index("ix_native_pending_inputs_due", table_name="native_pending_inputs")
    op.drop_table("native_pending_inputs")
