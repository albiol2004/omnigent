"""Add session_hooks to conversation metadata.

Revision ID: zc2d3e4f5a6b
Revises: zb1c2d3e4f5a
Create Date: 2026-12-07 00:00:00.000000

Adds a nullable, compressed ``session_hooks`` column to
``omnigent_conversation_metadata``: the agent hooks a session's harness is
launched with. Additive; no backfill.
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "zc2d3e4f5a6b"
down_revision: str | None = "zb1c2d3e4f5a"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "omnigent_conversation_metadata"


def upgrade() -> None:
    """Add ``session_hooks`` to ``omnigent_conversation_metadata``."""
    existing = {c["name"] for c in sa.inspect(op.get_bind()).get_columns(_TABLE)}
    if "session_hooks" not in existing:
        op.add_column(_TABLE, sa.Column("session_hooks", sa.LargeBinary(), nullable=True))


def downgrade() -> None:
    """Remove ``session_hooks`` from ``omnigent_conversation_metadata``."""
    with op.batch_alter_table(_TABLE) as batch_op:
        batch_op.drop_column("session_hooks")
