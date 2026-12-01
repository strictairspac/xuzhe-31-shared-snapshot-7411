from enum import StrEnum


class Role(StrEnum):
    ADMIN = "admin"
    OPERATOR = "operator"
    VIEWER = "viewer"


class Status(StrEnum):
    QUEUED = "queued"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"


class Action(StrEnum):
    NEW_INPUT = "input.created"
    QUEUE = "run.queued"
    COMPLETE = "run.finished"
    BASELINE = "catalog.baseline"
    BATCH_ACCEPTED = "ingest.accepted"
    BATCH_DUPLICATE = "ingest.duplicate"
    BATCH_REJECTED = "ingest.rejected"
    HANDOFF = "handoff.exported"


WRITERS = frozenset({Role.ADMIN, Role.OPERATOR})
LEASE_MS = 60_000
MAX_ATTEMPTS = 3

# 基准点初始化批次：占用保留批号，现场补测不得再提交该批号
BASELINE_BATCH = "BASELINE"
# 基准事件统一占用序号 0，现场序号从 1 开始
BASELINE_SEQ = 0
