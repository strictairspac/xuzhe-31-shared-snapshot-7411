from hashlib import sha256

from sqlalchemy import select, text
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.exc import IntegrityError

from src.constants import Action, BASELINE_BATCH, BASELINE_SEQ
from src.database import engine
from src.domain.ingest import IngestPayload
from src.encoding import checksum, new_id, now_ms
from src.models import ingest_batches, point_catalog, point_events
from src.repositories.audit import record


# 并发兜底时区分约束来源
BATCH_PK_CONSTRAINT = "ingest_batches_pkey"
POINT_SEQ_CONSTRAINT = "point_events_point_seq_uk"


class BatchRejected(Exception):
    """批次整批退回：主事务已回滚，未写入任何事件。"""

    def __init__(self, reason: str):
        super().__init__(reason)
        self.reason = reason


class BatchIdentityConflict(BatchRejected):
    """原批号已入库但校验和不同，整批退回，先入库内容保持不变。"""

    def __init__(self, reason: str, existing: dict):
        super().__init__(reason)
        self.existing = existing


class _RaceLost(Exception):
    """主事务内复查批号失败，需在回滚后按退回留痕。"""

    def __init__(self, reason: str):
        self.reason = reason


def _advisory_key(point: str) -> int:
    # 64 位有符号整数空间内的稳定哈希，仅用于串行化同点并发提交
    digest = sha256(point.encode()).digest()
    value = int.from_bytes(digest[:8], "big", signed=False)
    return value - (1 << 63) if value >= (1 << 63) else value


def _payload_dict(payload: IngestPayload) -> dict:
    return payload.model_dump(mode="json")


def _persist_rejection(payload: IngestPayload, reason: str, actor: str) -> None:
    """独立短事务留痕：绝不覆盖已 accepted 的批号；每次退回都写审计。"""
    data = _payload_dict(payload)
    with engine.begin() as connection:
        connection.execute(pg_insert(ingest_batches).values(
            batch_no=payload.batch_no,
            status="rejected",
            checksum=checksum(data),
            payload=data,
            reject_reason=reason,
            inserted_events=0,
            skipped_duplicates=0,
            owner=actor,
            created_at_ms=now_ms(),
        ).on_conflict_do_nothing())
        record(connection, actor, Action.BATCH_REJECTED, payload.batch_no)


def _existing_event(connection, point: str, seq: int):
    return connection.execute(
        select(point_events).where(point_events.c.point == point, point_events.c.seq == seq)
    ).mappings().first()


def _latest_seq(connection, point: str) -> int:
    value = connection.execute(
        select(point_events.c.seq).where(point_events.c.point == point).order_by(
            point_events.c.seq.desc()
        ).limit(1)
    ).scalar_one_or_none()
    return BASELINE_SEQ if value is None else value


def _is_registered(connection, point: str) -> bool:
    return connection.execute(
        select(point_catalog.c.point).where(point_catalog.c.point == point)
    ).first() is not None


def ingest_batch(payload: IngestPayload, actor: str) -> dict:
    data = _payload_dict(payload)
    digest = checksum(data)

    # 第一步：批号身份判定（独立短事务）
    with engine.begin() as connection:
        known = connection.execute(
            select(ingest_batches).where(ingest_batches.c.batch_no == payload.batch_no)
        ).mappings().first()
    if known is not None:
        if known["checksum"] == digest and known["status"] == "accepted":
            # 同一批重试：幂等返回，不重复入库
            with engine.begin() as connection:
                record(connection, actor, Action.BATCH_DUPLICATE, payload.batch_no)
            return {"idempotent": True, "batch": dict(known)}
        if known["checksum"] != digest:
            reason = "同批号已入库但内容不一致，整批退回"
            _persist_rejection(payload, reason, actor)
            raise BatchIdentityConflict(reason, dict(known))
        # 此前已被退回且内容相同：维持退回结论
        _persist_rejection(payload, known["reject_reason"] or "批次此前已被退回", actor)
        raise BatchRejected(known["reject_reason"] or "批次此前已被退回")

    # 第二步：按点加咨询锁，单事务内完成复查、校验与写入；失败整体回滚
    touched = sorted({event.point for event in [*payload.readings, *payload.withdraw]})
    try:
        with engine.begin() as connection:
            for point in touched:
                connection.execute(
                    text("SELECT pg_advisory_xact_lock(:k)"), {"k": _advisory_key(point)}
                )

            # 锁内复查批号，挡住并发首提同一批号
            raced = connection.execute(
                select(ingest_batches).where(ingest_batches.c.batch_no == payload.batch_no)
            ).mappings().first()
            if raced is not None:
                if raced["checksum"] == digest and raced["status"] == "accepted":
                    record(connection, actor, Action.BATCH_DUPLICATE, payload.batch_no)
                    return {"idempotent": True, "batch": dict(raced)}
                raise _RaceLost("同批号并发提交且内容不一致，整批退回")

            inserted = 0
            skipped = 0

            # 批次行先落库以满足外键立即校验；事务回滚时与事件一并消失
            row = {
                "batch_no": payload.batch_no,
                "status": "accepted",
                "checksum": digest,
                "payload": data,
                "reject_reason": None,
                "inserted_events": inserted,
                "skipped_duplicates": skipped,
                "owner": actor,
                "created_at_ms": now_ms(),
            }
            connection.execute(ingest_batches.insert().values(**row))

            for reading in payload.readings:
                # 撤点优先判定：后来补到的旧读数不能把已撤点加回来
                latest = _latest_seq(connection, reading.point)
                last = _existing_event(connection, reading.point, latest)
                if last is not None and last["kind"] == "withdraw" and reading.seq <= latest:
                    raise _RaceLost(
                        f"测点 {reading.point} 已在序号 {latest} 撤点，"
                        f"序号 {reading.seq} 的旧读数不得重新加入"
                    )
                existing = _existing_event(connection, reading.point, reading.seq)
                if existing is not None:
                    same = (
                        existing["kind"] == "reading"
                        and existing["load_kg"] == reading.load_kg
                        and existing["limit_kg"] == reading.limit_kg
                    )
                    if not same:
                        # 同一点同一序号报出不同内容：只认先入库的批次
                        raise _RaceLost(
                            f"测点 {reading.point} 序号 {reading.seq} 已被批次 "
                            f"{existing['batch_no']} 占用且内容不同"
                        )
                    skipped += 1
                    continue
                connection.execute(point_events.insert().values(
                    id=new_id(), point=reading.point, seq=reading.seq, kind="reading",
                    batch_no=payload.batch_no, load_kg=reading.load_kg, limit_kg=reading.limit_kg,
                    created_at_ms=now_ms(),
                ))
                inserted += 1

            for withdrawal in payload.withdraw:
                existing = _existing_event(connection, withdrawal.point, withdrawal.seq)
                if existing is not None:
                    if existing["kind"] == "withdraw":
                        skipped += 1
                        continue
                    raise _RaceLost(
                        f"测点 {withdrawal.point} 序号 {withdrawal.seq} 已被批次 "
                        f"{existing['batch_no']} 的读数占用"
                    )
                latest = _latest_seq(connection, withdrawal.point)
                if withdrawal.seq <= latest:
                    raise _RaceLost(
                        f"测点 {withdrawal.point} 已有序号 {latest} 的更新事件，"
                        f"序号 {withdrawal.seq} 的撤点为陈旧事件"
                    )
                connection.execute(point_events.insert().values(
                    id=new_id(), point=withdrawal.point, seq=withdrawal.seq, kind="withdraw",
                    batch_no=payload.batch_no, load_kg=None, limit_kg=None,
                    created_at_ms=now_ms(),
                ))
                inserted += 1

            # 撤点同步在册状态：在册点标记 withdrawn，非在册补测点不进册
            for point in {event.point for event in payload.withdraw}:
                if _is_registered(connection, point):
                    connection.execute(point_catalog.update().where(
                        point_catalog.c.point == point
                    ).values(is_withdrawn=True))

            # 回写实际计数（批次行已在事务前面插入）
            connection.execute(ingest_batches.update().where(
                ingest_batches.c.batch_no == payload.batch_no
            ).values(inserted_events=inserted, skipped_duplicates=skipped))
            row["inserted_events"] = inserted
            row["skipped_duplicates"] = skipped
            record(connection, actor, Action.BATCH_ACCEPTED, payload.batch_no)
            return {"idempotent": False, "batch": row}
    except _RaceLost as error:
        _persist_rejection(payload, error.reason, actor)
        raise BatchRejected(error.reason) from error
    except IntegrityError as error:
        # 唯一约束兜底：并发竞争下复查窗口之外的撞车，按整批退回处理
        constraint = getattr(error.orig, "constraint_name", None)
        if constraint == BATCH_PK_CONSTRAINT:
            reason = "同批号并发提交竞争失败，整批退回"
        elif constraint == POINT_SEQ_CONSTRAINT:
            reason = "并发提交冲突，同点同序号已被先入库批次占用，整批退回"
        else:
            reason = "并发提交冲突，资源已被先入库批次占用，整批退回"
        _persist_rejection(payload, reason, actor)
        raise BatchRejected(reason) from error


def seed_baseline(points: list[dict], actor: str) -> int:
    """基准测点建册：序号 0 的初始读数，幂等，仅在空目录时执行。"""
    with engine.begin() as connection:
        if connection.execute(select(point_catalog.c.point).limit(1)).first() is not None:
            return 0
        batch = {
            "batch_no": BASELINE_BATCH, "status": "accepted",
            "checksum": checksum(points), "payload": {"baseline": points}, "reject_reason": None,
            "inserted_events": len(points), "skipped_duplicates": 0,
            "owner": actor, "created_at_ms": now_ms(),
        }
        connection.execute(pg_insert(ingest_batches).values(**batch).on_conflict_do_nothing())
        for point in points:
            connection.execute(point_catalog.insert().values(
                point=point["point"], registered=True, is_withdrawn=False,
                baseline_load_kg=point["load_kg"], baseline_limit_kg=point["limit_kg"],
            ))
            connection.execute(point_events.insert().values(
                id=new_id(), point=point["point"], seq=BASELINE_SEQ, kind="reading",
                batch_no=BASELINE_BATCH, load_kg=point["load_kg"], limit_kg=point["limit_kg"],
                created_at_ms=now_ms(),
            ))
        record(connection, actor, Action.BASELINE, BASELINE_BATCH)
        return len(points)


def get_batch(batch_no: str):
    with engine.connect() as connection:
        row = connection.execute(
            select(ingest_batches).where(ingest_batches.c.batch_no == batch_no)
        ).mappings().first()
        return dict(row) if row else None


def list_batches_overview(limit: int, offset: int):
    with engine.connect() as connection:
        rows = connection.execute(
            select(ingest_batches).order_by(
                ingest_batches.c.created_at_ms.desc(), ingest_batches.c.batch_no
            ).limit(limit).offset(offset)
        ).mappings()
        return [dict(row) for row in rows]
