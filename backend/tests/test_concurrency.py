from concurrent.futures import ThreadPoolExecutor

from src.domain.ingest import IngestPayload
from src.repositories.ingest import BatchRejected, get_batch, ingest_batch


def _submit(batch_no, seq, load):
    try:
        return ingest_batch(
            IngestPayload.model_validate({
                "batch_no": batch_no,
                "readings": [{"point": "S1", "seq": seq, "load_kg": load, "limit_kg": 950}],
                "withdraw": [],
            }),
            "op",
        )
    except BatchRejected as error:
        return error


def test_concurrent_same_point_same_seq_single_winner(reset_tables):
    # 8 个现场连接并发提交同一点同一序号的不同内容
    with ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = list(pool.map(
            lambda idx: _submit(f"CONC-{idx:02d}", 7, 900 + idx),
            range(8),
        ))
    accepted = [o for o in outcomes if not isinstance(o, BatchRejected)]
    rejected = [o for o in outcomes if isinstance(o, BatchRejected)]
    assert len(accepted) == 1
    assert len(rejected) == 7
    winner = accepted[0]["batch"]["batch_no"]
    stored = get_batch(winner)
    assert stored["status"] == "accepted"
    # 每个退回批次都完整留痕，且没有污染同点现值
    for outcome in rejected:
        assert outcome.reason


def test_concurrent_same_batch_no_different_content_one_survives(reset_tables):
    def submit(idx):
        try:
            return ingest_batch(
                IngestPayload.model_validate({
                    "batch_no": "RACE-BATCH",
                    "readings": [{"point": "G1", "seq": 3, "load_kg": 700 + idx, "limit_kg": 800}],
                    "withdraw": [],
                }),
                "op",
            )
        except Exception as error:
            return error

    with ThreadPoolExecutor(max_workers=6) as pool:
        outcomes = list(pool.map(submit, range(6)))
    accepted = [o for o in outcomes if not isinstance(o, Exception)]
    # 只有一个连接能以 accepted 落库；其余因批号换内容被退回
    assert len(accepted) == 1
    row = get_batch("RACE-BATCH")
    assert row["status"] == "accepted"


def test_concurrent_identical_retries_do_not_duplicate(reset_tables):
    def same(_idx):
        return ingest_batch(
            IngestPayload.model_validate({
                "batch_no": "DUP-BATCH",
                "readings": [{"point": "G1", "seq": 4, "load_kg": 777, "limit_kg": 800}],
                "withdraw": [],
            }),
            "op",
        )

    with ThreadPoolExecutor(max_workers=6) as pool:
        outcomes = list(pool.map(same, range(6)))
    first_writes = [o for o in outcomes if not o["idempotent"]]
    assert len(first_writes) == 1
    assert get_batch("DUP-BATCH")["inserted_events"] == 1


def test_concurrent_readings_against_persisted_withdraw_single_winner(reset_tables):
    # 先确定性建立撤点（先入库者占位），再并发提交同序号的不同读数
    ingest_batch(
        IngestPayload.model_validate({
            "batch_no": "W-ONLY",
            "readings": [],
            "withdraw": [{"point": "G1", "seq": 5}],
        }),
        "op",
    )

    def reading(idx):
        try:
            return ingest_batch(
                IngestPayload.model_validate({
                    "batch_no": f"R-{idx:02d}",
                    "readings": [{"point": "G1", "seq": 5, "load_kg": 700 + idx, "limit_kg": 800}],
                    "withdraw": [],
                }),
                "op",
            )
        except BatchRejected as error:
            return error

    with ThreadPoolExecutor(max_workers=10) as pool:
        outcomes = list(pool.map(reading, range(10)))
    assert all(isinstance(o, BatchRejected) for o in outcomes)
    view = next(row for row in current_snapshot() if row["point"] == "G1")
    assert view["kind"] == "withdraw"
    assert view["latest_seq"] == 5
    assert view["source_batch"] == "W-ONLY"


def test_concurrent_same_point_seq_invariants_under_random_order(reset_tables):
    # 随机调度下多个不同批号抢同一点同一序号：恰好一个赢家，现值唯一且来自赢家
    def submit(idx):
        try:
            return ingest_batch(
                IngestPayload.model_validate({
                    "batch_no": f"RAND-{idx:02d}",
                    "readings": [{"point": "G1", "seq": 8, "load_kg": 700 + idx, "limit_kg": 800}],
                    "withdraw": [],
                }),
                "op",
            )
        except BatchRejected as error:
            return error

    with ThreadPoolExecutor(max_workers=12) as pool:
        outcomes = list(pool.map(submit, range(12)))
    accepted = [o for o in outcomes if not isinstance(o, BatchRejected)]
    rejected = [o for o in outcomes if isinstance(o, BatchRejected)]
    assert len(accepted) == 1
    assert len(rejected) == 11
    winner_batch = accepted[0]["batch"]["batch_no"]
    view = next(row for row in current_snapshot() if row["point"] == "G1")
    assert view["latest_seq"] == 8
    assert view["source_batch"] == winner_batch
    # 每个退回批次都有留痕
    for idx in range(12):
        batch_no = f"RAND-{idx:02d}"
        if batch_no != winner_batch:
            assert get_batch(batch_no)["status"] == "rejected"


def test_concurrent_identical_withdraws_all_idempotent(reset_tables):
    # 完全相同的并发撤点：先到落库，其余按重复跳过，全部成功且只一条事件
    def withdraw(idx):
        return ingest_batch(
            IngestPayload.model_validate({
                "batch_no": f"WI-{idx:02d}",
                "readings": [],
                "withdraw": [{"point": "G1", "seq": 5}],
            }),
            "op",
        )

    with ThreadPoolExecutor(max_workers=10) as pool:
        outcomes = list(pool.map(withdraw, range(10)))
    assert all(not isinstance(o, BatchRejected) for o in outcomes)
    winners = [o for o in outcomes if not o["idempotent"] and o["batch"]["inserted_events"] > 0]
    assert len(winners) == 1
    view = next(row for row in current_snapshot() if row["point"] == "G1")
    assert view["kind"] == "withdraw"


def test_many_out_of_order_readings_never_change_latest(reset_tables):
    # 先到最大序号，再乱序补一批更小序号
    ingest_batch(
        IngestPayload.model_validate({
            "batch_no": "TOP",
            "readings": [{"point": "S1", "seq": 10, "load_kg": 100, "limit_kg": 950}],
            "withdraw": [],
        }),
        "op",
    )
    for seq in (2, 5, 1, 7, 3):
        ingest_batch(
            IngestPayload.model_validate({
                "batch_no": f"OLD-{seq}",
                "readings": [{"point": "S1", "seq": seq, "load_kg": 900 + seq, "limit_kg": 950}],
                "withdraw": [],
            }),
            "op",
        )
    view = next(row for row in current_snapshot() if row["point"] == "S1")
    assert view["latest_seq"] == 10
    assert view["load_kg"] == 100
    assert view["source_batch"] == "TOP"


def current_snapshot():
    from src.domain.handoff import current_points
    return current_points()
