"""Merge the fork's migrations with the v0.25.0 head.

Revision ID: ze4f5a6b7c8d
Revises: 6f11a0d98172, zd3e4f5a6b7c
"""

from __future__ import annotations

revision: str = "ze4f5a6b7c8d"
down_revision: tuple[str, str] = ("6f11a0d98172", "zd3e4f5a6b7c")
branch_labels: str | None = None
depends_on: str | None = None


def upgrade() -> None:
    """No schema changes: joins the two heads."""


def downgrade() -> None:
    """No schema changes."""
