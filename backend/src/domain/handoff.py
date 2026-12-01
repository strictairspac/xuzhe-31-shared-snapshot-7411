from sqlalchemy import func, select

from src.constants import Action
from src.database import engine
from src.encoding import now_ms
from src.models import point_catalog, point_events
from src.repositories.audit import record


def _latest_events(connection):
    # 每个测点只取最大序号事件；只可能来自已 accepted 批次（退回批次不写事件）
    latest_seq = (
        select(point_events.c.point, func.max(point_events.c.seq).label("max_seq"))
        .group_by(point_events.c.point)
        .subquery()
    )
    query = select(point_events).join(
        latest_seq,
        (point_events.c.point == latest_seq.c.point)
        & (point_events.c.seq == latest_seq.c.max_seq),
    ).order_by(point_events.c.point)
    return [dict(row) for row in connection.execute(query).mappings()]


def _catalog_map(connection):
    return {
        row["point"]: dict(row)
        for row in connection.execute(select(point_catalog).order_by(point_catalog.c.point)).mappings()
    }


def _build_handoff(connection, snapshot_id: str):
    events = {event["point"]: event for event in _latest_events(connection)}
    catalog = _catalog_map(connection)
    # 以在册目录与实际事件的并集遍历，保证在册测点即使缺事件也不被漏列
    ordered = sorted(set(events) | set(catalog))
    points = []
    for code in ordered:
        event = events.get(code)
        base = catalog.get(code)
        registered = base is not None
        if event is None:
            # 防御分支：在册点暂无事件，回退基准册信息
            points.append({
                "point": code, "active": True, "latest_seq": None,
                "source_batch": None, "registered": True,
                "baseline_load_kg": base["baseline_load_kg"],
                "baseline_limit_kg": base["baseline_limit_kg"],
                "is_withdrawn": base["is_withdrawn"],
            })
            continue
        entry = {
            "point": code,
            "active": event["kind"] == "reading",
            "latest_seq": event["seq"],
            "source_batch": event["batch_no"],
            "registered": registered,
        }
        if event["kind"] == "reading":
            entry["load_kg"] = event["load_kg"]
            entry["limit_kg"] = event["limit_kg"]
        if registered:
            entry["baseline_load_kg"] = base["baseline_load_kg"]
            entry["baseline_limit_kg"] = base["baseline_limit_kg"]
            entry["is_withdrawn"] = base["is_withdrawn"]
        points.append(entry)
    return {
        "snapshot_id": snapshot_id,
        "generated_at_ms": now_ms(),
        "points": points,
        "registered_points": sorted(catalog),
    }


def handoff_export(actor: str) -> dict:
    """按开始时刻已入库的完整批次取各点最新序号；期间补测照常接收但不影响本快照。"""
    with (
        engine.connect().execution_options(isolation_level="REPEATABLE READ") as publisher,
        publisher.begin(),
        engine.connect().execution_options(isolation_level="REPEATABLE READ") as reader,
        reader.begin(),
    ):
        snapshot_id = publisher.exec_driver_sql("SELECT pg_export_snapshot()").scalar_one()
        handoff = _build_handoff(publisher, snapshot_id)
        # 独立连接导入同一快照，复核两个会话看到完全相同的事务边界
        reader.exec_driver_sql(f"SET TRANSACTION SNAPSHOT '{snapshot_id}'")
        verified = _build_handoff(reader, snapshot_id)
        if verified["points"] != handoff["points"]:
            raise RuntimeError("交班快照跨连接复核不一致")
        record(publisher, actor, Action.HANDOFF, snapshot_id)
        return handoff


def current_points():
    with engine.connect() as connection:
        return _live_view(connection)


def _live_view(connection):
    events = _latest_events(connection)
    catalog = _catalog_map(connection)
    view = []
    for event in events:
        row = {
            "point": event["point"],
            "latest_seq": event["seq"],
            "kind": event["kind"],
            "source_batch": event["batch_no"],
            "registered": event["point"] in catalog,
        }
        if event["kind"] == "reading":
            row["load_kg"] = event["load_kg"]
            row["limit_kg"] = event["limit_kg"]
        view.append(row)
    return view
