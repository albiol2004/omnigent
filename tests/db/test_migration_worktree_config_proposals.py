"""The worktree-config proposal table migrates up, down and up again."""

from __future__ import annotations

from pathlib import Path

import sqlalchemy as sa
from alembic import command

from omnigent.db.db_models import SqlWorktreeConfigProposal
from omnigent.db.utils import _build_alembic_config, clear_engine_cache

_TABLE = "worktree_config_proposals"


def test_proposal_table_round_trips(tmp_path: Path) -> None:
    """Catches a downgrade that fails or a migration that disagrees with the model."""
    uri = f"sqlite:///{tmp_path / 'proposals.db'}"
    engine = sa.create_engine(uri)

    def migrate(step: object, revision: str) -> None:
        config = _build_alembic_config(uri)
        with engine.begin() as connection:
            config.attributes["connection"] = connection
            step(config, revision)

    model = SqlWorktreeConfigProposal.__table__
    for _ in range(2):
        migrate(command.upgrade, "zd3e4f5a6b7c")
        inspector = sa.inspect(engine)
        assert {c["name"] for c in inspector.get_columns(_TABLE)} == set(model.columns.keys())
        assert {i["name"] for i in inspector.get_indexes(_TABLE)} == {
            i.name for i in model.indexes
        }
        migrate(command.downgrade, "zc2d3e4f5a6b")
        assert not sa.inspect(engine).has_table(_TABLE)

    engine.dispose()
    clear_engine_cache()
