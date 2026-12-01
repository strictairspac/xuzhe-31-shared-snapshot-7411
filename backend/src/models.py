from sqlalchemy import (
    JSON, BigInteger, Boolean, Column, CheckConstraint, ForeignKey, Index, Integer, MetaData,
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
audits = Table(
    "audit_events", metadata,
    Column("id", String(36), primary_key=True),
    Column("actor", String(160), ForeignKey("users.email"), nullable=False),
    Column("action", String(24), nullable=False),
    Column("subject", String(36), nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
    Index("audit_created", "created_at_ms"),
)
# 现场补测批次：批号全局唯一，重试用同批号；整批要么 accepted 要么 rejected
ingest_batches = Table(
    "ingest_batches", metadata,
    Column("batch_no", String(32), primary_key=True),
    Column("status", String(16), nullable=False),
    Column("checksum", String(64), nullable=False),
    Column("payload", JSON, nullable=False),
    Column("reject_reason", Text),
    Column("inserted_events", Integer, nullable=False, server_default="0"),
    Column("skipped_duplicates", Integer, nullable=False, server_default="0"),
    Column("owner", String(160), ForeignKey("users.email"), nullable=False),
    Column("created_at_ms", BigInteger, nullable=False),
    CheckConstraint("status IN ('accepted', 'rejected')", name="ingest_status_known"),
    CheckConstraint(
        "(status = 'accepted') OR (reject_reason IS NOT NULL)", name="ingest_rejection_explained",
    ),
)
# 同一点同一序号的事件唯一：读数与撤点共用序号空间，先入库者占位
point_events = Table(
    "point_events", metadata,
    Column("id", String(36), primary_key=True),
    Column("point", String(20), nullable=False),
    Column("seq", Integer, nullable=False),
    Column("kind", String(8), nullable=False),
    Column("batch_no", String(32), ForeignKey("ingest_batches.batch_no"), nullable=False),
    Column("load_kg", Integer),
    Column("limit_kg", Integer),
    Column("created_at_ms", BigInteger, nullable=False),
    UniqueConstraint("point", "seq", name="point_events_point_seq_uk"),
    CheckConstraint("kind IN ('reading', 'withdraw')", name="point_event_kind_known"),
    CheckConstraint(
        "(kind = 'withdraw') OR (load_kg IS NOT NULL AND limit_kg IS NOT NULL)",
        name="reading_keeps_payload",
    ),
    Index("point_events_point_seq_idx", "point", "seq"),
)
# 在册测点目录：基准点建册，撤点保留在册记录但标记 withdrawn；非在册补测点不进册
point_catalog = Table(
    "point_catalog", metadata,
    Column("point", String(20), primary_key=True),
    Column("registered", Boolean, nullable=False),
    Column("is_withdrawn", Boolean, nullable=False, server_default="false"),
    Column("baseline_load_kg", Integer),
    Column("baseline_limit_kg", Integer),
)
