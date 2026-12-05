"""checkpoints, run log, derived event status, one active run per event

Revision ID: 0002
Revises: 0001
Create Date: 2026-11-11

"""
from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op

revision: str = "0002"
down_revision: Union[str, Sequence[str], None] = "0001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None

BigIntegerPK = sa.BigInteger().with_variant(sa.Integer(), "sqlite")

ACTIVE_RUN = "status NOT IN ('CANCELLED', 'COMPLETED', 'FAILED', 'LOST')"


def upgrade() -> None:
    op.create_table(
        "event_checkpoint",
        sa.Column("event_id", BigIntegerPK, nullable=False),
        sa.Column("watermark", sa.DateTime(timezone=True), nullable=True),
        sa.Column("complete", sa.Boolean(), server_default="false", nullable=False),
        sa.Column("state", sa.JSON(), nullable=True),
        sa.Column("owner", sa.String(length=64), nullable=True),
        sa.Column("owner_seen_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("worker_run_id", sa.Uuid(), nullable=True),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.text("now()"), nullable=False),
        sa.ForeignKeyConstraint(["event_id"], ["event.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("event_id"),
    )
    op.create_table(
        "run_log",
        sa.Column("id", BigIntegerPK, autoincrement=True, nullable=False),
        sa.Column("event_id", BigIntegerPK, nullable=False),
        sa.Column("worker_run_id", sa.Uuid(), nullable=True),
        sa.Column("logged_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("data_ts", sa.DateTime(timezone=True), nullable=True),
        sa.Column("level", sa.String(length=16), nullable=False),
        sa.Column("source", sa.String(length=255), nullable=False),
        sa.Column("message", sa.Text(), nullable=False),
        sa.ForeignKeyConstraint(["event_id"], ["event.id"], ondelete="CASCADE"),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("run_log_worker_run_idx", "run_log", ["worker_run_id", "id"])
    op.create_index("run_log_event_idx", "run_log", ["event_id", "id"])

    op.add_column("worker_run", sa.Column("log_tail", sa.Text(), nullable=True))

    # Events processed before checkpoints existed: complete, but with no state to resume from (nor any need)
    op.execute(
        "INSERT INTO event_checkpoint (event_id, watermark, complete) "
        "SELECT id, COALESCE(ends_at, now()), ends_at IS NOT NULL FROM event WHERE status = 'PROCESSED'"
    )
    op.drop_column("event", "status")
    op.execute("DROP TYPE eventstatus")

    # Should two active runs of an event exist, only the newest can stay active
    op.execute(
        f"UPDATE worker_run SET status = 'LOST', failure_reason = 'Superseded by a newer run of the event.', "
        f"stopped_at = now() WHERE {ACTIVE_RUN} AND id NOT IN ("
        f"SELECT DISTINCT ON (event_id) id FROM worker_run WHERE {ACTIVE_RUN} ORDER BY event_id, created_at DESC)"
    )
    op.create_index(
        "uq_worker_run_active_event", "worker_run", ["event_id"], unique=True,
        postgresql_where=sa.text(ACTIVE_RUN), sqlite_where=sa.text(ACTIVE_RUN),
    )


def downgrade() -> None:
    op.drop_index("uq_worker_run_active_event", table_name="worker_run")

    eventstatus = sa.Enum("UNPROCESSED", "ONGOING", "PROCESSED", name="eventstatus")
    eventstatus.create(op.get_bind())
    op.add_column("event", sa.Column("status", eventstatus, server_default="UNPROCESSED", nullable=False))
    op.execute(
        "UPDATE event SET status = 'PROCESSED' WHERE id IN (SELECT event_id FROM event_checkpoint WHERE complete)"
    )
    op.alter_column("event", "status", server_default=None)

    op.drop_column("worker_run", "log_tail")
    op.drop_table("run_log")
    op.drop_table("event_checkpoint")
