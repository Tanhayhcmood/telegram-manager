"""Add the canonical key used to deduplicate discovered links.

Revision ID: 0009
Revises: 0008
Create Date: 2026-11-29
"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

from app.utils.validators import LinkValidator

revision: str = "0009"
down_revision: Union[str, None] = "0008"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

_TABLE_NAME = "discovered_links"
_COLUMN_NAME = "canonical_key"
_INDEX_NAME = "ix_discovered_links_canonical_key"


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if _TABLE_NAME not in inspector.get_table_names():
        raise RuntimeError(f"Required table {_TABLE_NAME!r} does not exist")

    columns = {column["name"]: column for column in inspector.get_columns(_TABLE_NAME)}
    if _COLUMN_NAME not in columns:
        op.add_column(
            _TABLE_NAME,
            sa.Column(_COLUMN_NAME, sa.String(length=1024), nullable=True),
        )
        columns = {
            column["name"]: column
            for column in sa.inspect(bind).get_columns(_TABLE_NAME)
        }

    column = columns[_COLUMN_NAME]
    column_type = column["type"]
    if not isinstance(column_type, sa.String) or column_type.length != 1024:
        op.alter_column(
            _TABLE_NAME,
            _COLUMN_NAME,
            existing_type=column_type,
            type_=sa.String(length=1024),
        )
        column_type = sa.String(length=1024)

    if column.get("default") is not None:
        op.alter_column(
            _TABLE_NAME,
            _COLUMN_NAME,
            existing_type=column_type,
            existing_server_default=column["default"],
            server_default=None,
        )

    # Populate only missing values, preserving any canonical keys already set.
    rows = bind.execute(
        sa.text(
            "SELECT id, link FROM discovered_links "
            "WHERE canonical_key IS NULL"
        )
    ).mappings()
    updates = []
    for row in rows:
        link = row["link"]
        if link is None:
            raise ValueError("Cannot backfill canonical_key for a NULL link")
        updates.append(
            {
                "id": row["id"],
                "canonical_key": LinkValidator.normalize(link) or link,
            }
        )
    if updates:
        bind.execute(
            sa.text(
                "UPDATE discovered_links SET canonical_key = :canonical_key "
                "WHERE id = :id AND canonical_key IS NULL"
            ),
            updates,
        )

    column = next(
        column
        for column in sa.inspect(bind).get_columns(_TABLE_NAME)
        if column["name"] == _COLUMN_NAME
    )
    if column["nullable"]:
        op.alter_column(
            _TABLE_NAME,
            _COLUMN_NAME,
            existing_type=sa.String(length=1024),
            nullable=False,
        )

    indexes = sa.inspect(bind).get_indexes(_TABLE_NAME)
    has_key_index = any(
        index.get("column_names") == [_COLUMN_NAME] for index in indexes
    )
    if not has_key_index:
        op.create_index(
            _INDEX_NAME,
            _TABLE_NAME,
            [_COLUMN_NAME],
            unique=False,
        )


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if _TABLE_NAME not in inspector.get_table_names():
        return

    columns = {
        column["name"] for column in inspector.get_columns(_TABLE_NAME)
    }
    if _COLUMN_NAME not in columns:
        return

    indexes = inspector.get_indexes(_TABLE_NAME)
    if any(index.get("name") == _INDEX_NAME for index in indexes):
        op.drop_index(_INDEX_NAME, table_name=_TABLE_NAME)
    op.drop_column(_TABLE_NAME, _COLUMN_NAME)
