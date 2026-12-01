from sqlalchemy import select

from src.database import engine
from src.domain.handoff import _build_handoff
from src.domain.ingest import IngestPayload
from src.repositories.ingest import ingest_batch, seed_baseline
from src.models import point_events


def test_handoff_snapshot_is_stable_while_ingest_continues(reset_tables):
    # 交班开始：导出快照事务保持打开
    publisher = engine.connect().execution_options(isolation_level="REPEATABLE READ")
    publisher.begin()
    try:
        snapshot_id = publisher.exec_driver_sql("SELECT pg_export_snapshot()").scalar_one()
        before = _build_handoff(publisher, snapshot_id)
        s1_before = next(item for item in before["points"] if item["point"] == "S1")
        assert s1_before["latest_seq"] == 0

        # 交班期间照常收补测（独立连接提交）
        ingest_batch(
            IngestPayload.model_validate({
                "batch_no": "DURING-HANDOFF",
                "readings": [{"point": "S1", "seq": 5, "load_kg": 999, "limit_kg": 950}],
                "withdraw": [],
            }),
            "op",
        )

        # 发布者仍看开始时刻的边界
        during = _build_handoff(publisher, snapshot_id)
        s1_during = next(item for item in during["points"] if item["point"] == "S1")
        assert s1_during["latest_seq"] == 0

        # 第二个独立连接导入同一快照，看到完全一致的分册
        reader = engine.connect().execution_options(isolation_level="REPEATABLE READ")
        reader.begin()
        try:
            reader.exec_driver_sql(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
            assert _build_handoff(reader, snapshot_id)["points"] == before["points"]
        finally:
            reader.rollback()
            reader.close()
    finally:
        publisher.rollback()
        publisher.close()

    # 快照结束后的新导出包含补测后的最新序号
    after = _handoff_now()
    s1_after = next(item for item in after["points"] if item["point"] == "S1")
    assert s1_after["latest_seq"] == 5
    assert s1_after["source_batch"] == "DURING-HANDOFF"


def test_handoff_marks_registered_source_batches(reset_tables):
    ingest_batch(
        IngestPayload.model_validate({
            "batch_no": "SRC-MARK",
            "readings": [{"point": "S1", "seq": 2, "load_kg": 955, "limit_kg": 950}],
            "withdraw": [{"point": "S2", "seq": 1}],
        }),
        "op",
    )
    handoff = _handoff_now()
    indexed = {item["point"]: item for item in handoff["points"]}
    assert indexed["S1"]["source_batch"] == "SRC-MARK"
    assert indexed["S1"]["registered"] is True
    assert indexed["S1"]["active"] is True
    assert indexed["S2"]["source_batch"] == "SRC-MARK"
    assert indexed["S2"]["active"] is False
    # 在册撤点同时带目录撤点标记与基准载荷
    assert indexed["S2"]["is_withdrawn"] is True
    assert indexed["S2"]["baseline_load_kg"] == 1100
    # 基准未动的在册点来源批号是 BASELINE
    assert indexed["G1"]["source_batch"] == "BASELINE"
    assert indexed["G1"]["is_withdrawn"] is False
    assert set(handoff["registered_points"]) == {"S1", "S2", "G1"}


def test_rejected_batches_never_appear_in_handoff(reset_tables):
    from src.repositories.ingest import BatchRejected
    # S2 已在序号 1 撤点，序号 1 的旧读数触发整批退回
    ingest_batch(
        IngestPayload.model_validate({
            "batch_no": "B-W",
            "readings": [],
            "withdraw": [{"point": "S2", "seq": 1}],
        }),
        "op",
    )
    try:
        ingest_batch(
            IngestPayload.model_validate({
                "batch_no": "GHOST",
                "readings": [{"point": "S2", "seq": 1, "load_kg": 1, "limit_kg": 2}],
            }),
            "op",
        )
    except BatchRejected:
        pass
    handoff = _handoff_now()
    sources = {item["source_batch"] for item in handoff["points"]}
    assert "GHOST" not in sources
    # 退回批次不产生任何事件
    with engine.connect() as conn:
        assert conn.execute(
            select(point_events).where(point_events.c.batch_no == "GHOST")
        ).first() is None


def _handoff_now():
    from src.domain.handoff import handoff_export
    return handoff_export("op")
