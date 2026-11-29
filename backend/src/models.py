from sqlalchemy import (
    JSON, BigInteger, Boolean, Column, ForeignKey, Index, Integer, MetaData,
    String, Table, Text, UniqueConstraint,
)


metadata = MetaData()
users = Table(
    "users", metadata,
    Column("email", String(160), primary_key=True),
    Column("role", String(16), nullable=False),
    Column("password_hash", String(256), nullable=False),
)
inputs = Table(
    "input_batches", metadata,
    Column("id", String(36), primary_key=True),
    Column("label", String(100), nullable=False),
    Column("owner", String(160), ForeignKey("users.email"), nullable=False),
    Column("checksum", String(64), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("is_demo", Boolean, nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
)
# A wrong batch is never edited in place: a correction appends a revision.
# `revision_no` is the per-batch acceptance order, assigned while holding a row
# lock on the batch, so two corrections accepted concurrently still have an
# unambiguous "accepted later" winner regardless of which computes first.
# `is_head` marks the newest accepted revision; only the head may publish.
# `run_id` links the revision to the single task that evaluates it.
revisions = Table(
    "input_revisions", metadata,
    Column("id", String(36), primary_key=True),
    Column("input_id", String(36), ForeignKey("input_batches.id"), nullable=False),
    Column("owner", String(160), ForeignKey("users.email"), nullable=False),
    Column("supersedes_revision_id", String(36), ForeignKey("input_revisions.id")),
    Column("run_id", String(36), nullable=False),
    Column("idempotency_key", String(96), nullable=False),
    Column("checksum", String(64), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
    Column("revision_no", Integer, nullable=False),
    Column("is_head", Boolean, nullable=False),
    Column("published_at_ms", BigInteger),
    UniqueConstraint("input_id", "revision_no", name="revisions_per_batch"),
    UniqueConstraint("input_id", "idempotency_key", name="revisions_idempotent"),
    UniqueConstraint("run_id", name="revisions_one_run"),
    Index("revisions_head", "input_id", "is_head"),
)
runs = Table(
    "runs", metadata,
    Column("id", String(36), primary_key=True),
    Column("input_id", String(36), ForeignKey("input_batches.id"), nullable=False),
    Column("actor", String(160), ForeignKey("users.email"), nullable=False),
    Column("status", String(16), nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
    Column("finished_at_ms", BigInteger),
    Column("attempts", Integer, nullable=False),
    Column("claim", String(36)),
    Column("lease_at_ms", BigInteger),
    Column("error", Text),
    Index("runs_claim_order", "status", "created_at_ms"),
)
results = Table(
    "run_evidence", metadata,
    Column("run_id", String(36), ForeignKey("runs.id"), primary_key=True),
    Column("checksum", String(64), nullable=False),
    Column("evidence", JSON, nullable=False),
)
# The read-side head for a batch. A row switches `revision_id`, `revision_no`,
# `checksum` and `evidence` together with the winning run, in one transaction,
# so a query never sees a result from one version labelled as another. Absence
# of a row means nothing has ever been published for the batch (revision_no 0
# stands for the original batch, before any correction).
published = Table(
    "batch_publications", metadata,
    Column("input_id", String(36), ForeignKey("input_batches.id"), primary_key=True),
    Column("revision_id", String(36), ForeignKey("input_revisions.id")),
    Column("run_id", String(36), ForeignKey("runs.id"), nullable=False),
    Column("revision_no", Integer, nullable=False),
    Column("checksum", String(64), nullable=False),
    Column("evidence", JSON, nullable=False),
    Column("published_at_ms", BigInteger, nullable=False),
)
audits = Table(
    "audit_events", metadata,
    Column("id", String(36), primary_key=True),
    Column("actor", String(160), ForeignKey("users.email"), nullable=False),
    Column("action", String(24), nullable=False),
    Column("subject", String(36), nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
    Index("audit_created", "created_at_ms"),
)
