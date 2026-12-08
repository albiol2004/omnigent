"""Add the worktree_config_proposals table.

Revision ID: zd3e4f5a6b7c
Revises: zc2d3e4f5a6b
Create Date: 2026-12-08 00:00:00.000000

Changes to a repo's worktree config that agents propose and the session owner
resolves. New table; no backfill.
"""

from __future__ import annotations

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

from omnigent.db.db_models import Uuid16

revision: str = "zd3e4f5a6b7c"
down_revision: str | None = "zc2d3e4f5a6b"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_TABLE = "worktree_config_proposals"


def upgrade() -> None:
    """Create ``worktree_config_proposals`` and its indexes."""
    if sa.inspect(op.get_bind()).has_table(_TABLE):
        return
    op.create_table(
        _TABLE,
        sa.Column("workspace_id", sa.BigInteger(), nullable=False, server_default="0"),
        sa.Column("id", Uuid16(), nullable=False),
        sa.Column("session_id", Uuid16(), nullable=False),
        sa.Column("owner_id", sa.String(128), nullable=False),
        sa.Column("host_id", sa.String(64), nullable=False),
        sa.Column("repo_root", sa.String(2048), nullable=False),
        sa.Column("repo_key", sa.String(2304), nullable=False),
        # worktree_config_proposal_store codes: scope shared=1, personal=2.
        sa.Column("scope", sa.SmallInteger(), nullable=False),
        sa.Column("branch", sa.String(255), nullable=True),
        # JSON list, stored compressed (CompressedText).
        sa.Column("ops", sa.LargeBinary(), nullable=False),
        sa.Column("base_sha256", sa.String(64), nullable=True),
        # pending=1, confirmed=2, dismissed=3, stale=4.
        sa.Column("status", sa.SmallInteger(), nullable=False),
        sa.Column("result_sha", sa.String(64), nullable=True),
        sa.Column("created_by", sa.String(256), nullable=False),
        sa.Column("requested_by_message", sa.String(64), nullable=True),
        sa.Column("via_agent", sa.Boolean(), nullable=False),
        sa.Column("created_at", sa.Integer(), nullable=False),
        sa.Column("resolved_at", sa.Integer(), nullable=True),
        sa.PrimaryKeyConstraint("workspace_id", "id"),
    )
    op.create_index(
        "ix_worktree_config_proposals_owner_status",
        _TABLE,
        ["workspace_id", "owner_id", "status", "created_at", "id"],
    )
    op.create_index(
        "ix_worktree_config_proposals_session",
        _TABLE,
        ["workspace_id", "session_id", "status", "created_at", "id"],
    )


def downgrade() -> None:
    """Drop ``worktree_config_proposals``."""
    op.drop_table(_TABLE)
