"""Add session_env to conversation metadata.

Revision ID: zb1c2d3e4f5a
Revises: e5c1a7d3b9f2
Create Date: 2026-12-04 00:00:00.000000

Adds a nullable, compressed ``session_env`` column to
``omnigent_conversation_metadata``: the extra environment variables a session's
runner is launched with. Additive; no backfill.
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "zb1c2d3e4f5a"
down_revision: str | None = "e5c1a7d3b9f2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "omnigent_conversation_metadata"


def upgrade() -> None:
    """Add ``session_env`` to ``omnigent_conversation_metadata``."""
    existing = {c["name"] for c in sa.inspect(op.get_bind()).get_columns(_TABLE)}
    if "session_env" not in existing:
        op.add_column(_TABLE, sa.Column("session_env", sa.LargeBinary(), nullable=True))


def downgrade() -> None:
    """Remove ``session_env`` from ``omnigent_conversation_metadata``."""
    with op.batch_alter_table(_TABLE) as batch_op:
        batch_op.drop_column("session_env")
