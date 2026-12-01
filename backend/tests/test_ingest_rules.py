import pytest

from src.domain.ingest import IngestPayload
from src.domain.handoff import current_points, handoff_export
from src.repositories.ingest import (
    BatchIdentityConflict, BatchRejected, get_batch, ingest_batch,
)


def payload(batch_no, readings=None, withdraw=None):
    return IngestPayload.model_validate({
        "batch_no": batch_no,
        "readings": readings or [],
        "withdraw": withdraw or [],
    })


def point_view(point):
    for row in current_points():
        if row["point"] == point:
            return row
    return None


def test_out_of_order_late_reading_kept_but_never_overrides_latest(reset_tables):
    # 先到序号 3 的新读数
    ingest_batch(payload("B-HIGH", [{"point": "S1", "seq": 3, "load_kg": 968, "limit_kg": 950}]), "op")
    # 乱序后到的序号 1 旧读数：允许入库，但 S1 的最新序号仍是 3
    ingest_batch(payload("B-LOW", [{"point": "S1", "seq": 1, "load_kg": 940, "limit_kg": 950}]), "op")
    view = point_view("S1")
    assert view["latest_seq"] == 3
    assert view["load_kg"] == 968
    assert view["source_batch"] == "B-HIGH"


def test_withdraw_keeps_point_registered_and_old_reading_cannot_revive(reset_tables):
    ingest_batch(payload("B-W", withdraw=[{"point": "S2", "seq": 1}]), "op")
    view = point_view("S2")
    assert view["kind"] == "withdraw"
    assert view["registered"] is True
    # 后来补到的旧读数（序号 0 之后但低于撤点序号）不得把点加回来
    with pytest.raises(BatchRejected) as info:
        ingest_batch(payload("B-STALE", [{"point": "S2", "seq": 1, "load_kg": 990, "limit_kg": 1000}]), "op")
    assert "旧读数" in info.value.reason
    # 整批退回：批次内其他点也不生效
    assert point_view("S2")["kind"] == "withdraw"
    rejected = get_batch("B-STALE")
    assert rejected["status"] == "rejected"


def test_rejected_batch_other_points_never_take_effect(reset_tables):
    # 批次含两个点：S1 合法、S2 在已撤点之后补旧读数触发退回，整批不生效
    ingest_batch(payload("B-W", withdraw=[{"point": "S2", "seq": 1}]), "op")
    with pytest.raises(BatchRejected):
        ingest_batch(payload(
            "B-MIX",
            readings=[
                {"point": "S1", "seq": 1, "load_kg": 930, "limit_kg": 950},
                {"point": "S2", "seq": 1, "load_kg": 990, "limit_kg": 1000},
            ],
        ), "op")
    assert get_batch("B-MIX")["status"] == "rejected"
    # S1 没有任何新事件，仍是基准序号 0
    assert point_view("S1")["latest_seq"] == 0


def test_same_batch_retry_is_idempotent(reset_tables):
    body = payload("B-RET", [{"point": "G1", "seq": 1, "load_kg": 795, "limit_kg": 800}])
    first = ingest_batch(body, "op")
    assert first["idempotent"] is False
    second = ingest_batch(body, "op")
    assert second["idempotent"] is True
    assert second["batch"]["inserted_events"] == 1
    batch = get_batch("B-RET")
    assert batch["status"] == "accepted"


def test_same_batch_no_changed_content_rejected_entirely(reset_tables):
    ingest_batch(payload("B-ID", [{"point": "G1", "seq": 1, "load_kg": 795, "limit_kg": 800}]), "op")
    # 原批号换内容：整批退回，先入库内容不动
    with pytest.raises(BatchIdentityConflict):
        ingest_batch(payload("B-ID", [{"point": "G1", "seq": 1, "load_kg": 700, "limit_kg": 800}]), "op")
    view = point_view("G1")
    assert view["load_kg"] == 795
    assert get_batch("B-ID")["status"] == "accepted"


def test_same_point_seq_conflict_first_writer_wins(reset_tables):
    ingest_batch(payload("B-FIRST", [{"point": "S1", "seq": 2, "load_kg": 955, "limit_kg": 950}]), "op")
    with pytest.raises(BatchRejected) as info:
        ingest_batch(payload("B-SECOND", [{"point": "S1", "seq": 2, "load_kg": 888, "limit_kg": 950}]), "op")
    assert "占用" in info.value.reason
    assert point_view("S1")["load_kg"] == 955
    assert get_batch("B-SECOND")["status"] == "rejected"


def test_identical_duplicate_event_is_skipped_not_rejected(reset_tables):
    body = [{"point": "S1", "seq": 2, "load_kg": 955, "limit_kg": 950}]
    ingest_batch(payload("B-A", body), "op")
    outcome = ingest_batch(payload("B-B", body), "op")
    assert outcome["batch"]["status"] == "accepted"
    assert outcome["batch"]["skipped_duplicates"] == 1
    assert outcome["batch"]["inserted_events"] == 0


def test_stale_withdraw_rejected(reset_tables):
    ingest_batch(payload("B-R", [{"point": "G1", "seq": 2, "load_kg": 799, "limit_kg": 800}]), "op")
    with pytest.raises(BatchRejected):
        ingest_batch(payload("B-OLDW", withdraw=[{"point": "G1", "seq": 1}]), "op")


def test_new_reading_after_withdraw_reactivates(reset_tables):
    # 序号语义：更新的读数可以恢复测点，但旧读数永远不行
    ingest_batch(payload("B-W", withdraw=[{"point": "S2", "seq": 1}]), "op")
    ingest_batch(payload("B-R", [{"point": "S2", "seq": 2, "load_kg": 980, "limit_kg": 1000}]), "op")
    view = point_view("S2")
    assert view["kind"] == "reading"
    assert view["latest_seq"] == 2


def test_unregistered_point_tracked_but_not_in_catalog(reset_tables):
    ingest_batch(payload("B-NEW", [{"point": "S9", "seq": 1, "load_kg": 500, "limit_kg": 600}]), "op")
    view = point_view("S9")
    assert view["registered"] is False
    handoff = handoff_export("op")
    s9 = next(item for item in handoff["points"] if item["point"] == "S9")
    assert s9["registered"] is False
    assert "S9" not in handoff["registered_points"]


def test_baseline_batch_number_reserved():
    with pytest.raises(ValueError):
        IngestPayload.model_validate({
            "batch_no": "BASELINE",
            "readings": [{"point": "S1", "seq": 1, "load_kg": 1, "limit_kg": 2}],
            "withdraw": [],
        })
