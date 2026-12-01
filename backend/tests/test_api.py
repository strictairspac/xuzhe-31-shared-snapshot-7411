import pytest
from fastapi.testclient import TestClient

from src.main import app
from src.models import users
from src.database import engine
from src.security.passwords import hash_password
from src.security.tokens import issue
from src.repositories.ingest import seed_baseline


client = TestClient(app)

BASELINE = [
    {"point": "S1", "load_kg": 920, "limit_kg": 950},
    {"point": "S2", "load_kg": 1100, "limit_kg": 1000},
]


@pytest.fixture(autouse=True)
def api_schema():
    with engine.begin() as conn:
        conn.execute(users.insert().values(
            email="operator@demo.local", role="operator", password_hash=hash_password("pw-2026"),
        ))
        conn.execute(users.insert().values(
            email="viewer@demo.local", role="viewer", password_hash=hash_password("pw-2026"),
        ))
    seed_baseline(BASELINE, "operator@demo.local")
    yield
    with engine.begin() as conn:
        from sqlalchemy import text
        conn.execute(text(
            "TRUNCATE point_events, point_catalog, ingest_batches, audit_events, "
            "run_evidence, runs, input_batches, users RESTART IDENTITY CASCADE"
        ))


def auth(email):
    return {"Authorization": f"Bearer {issue(email)}"}


def test_full_ingest_lifecycle_over_http():
    headers = auth("operator@demo.local")

    # 首次提交：201
    body = {
        "batch_no": "HTTP-01",
        "readings": [{"point": "S1", "seq": 2, "load_kg": 960, "limit_kg": 950}],
        "withdraw": [],
    }
    first = client.post("/api/ingest/batches", json=body, headers=headers)
    assert first.status_code == 201
    assert first.json()["inserted_events"] == 1

    # 同批重试：200 幂等，不重复入库
    retry = client.post("/api/ingest/batches", json=body, headers=headers)
    assert retry.status_code == 200
    assert retry.json()["idempotent"] is True

    # 原批号换内容：409 整批退回
    changed = dict(body)
    changed["readings"] = [{"point": "S1", "seq": 2, "load_kg": 700, "limit_kg": 950}]
    conflict = client.post("/api/ingest/batches", json=changed, headers=headers)
    assert conflict.status_code == 409
    assert "整批退回" in conflict.json()["detail"]["reason"]

    # 同点同序号不同内容、新批号：422
    clash = client.post("/api/ingest/batches", json={
        "batch_no": "HTTP-02",
        "readings": [{"point": "S1", "seq": 2, "load_kg": 800, "limit_kg": 950}],
        "withdraw": [],
    }, headers=headers)
    assert clash.status_code == 422

    # 整批退回的批号可查询
    rejected = client.get("/api/ingest/batches/HTTP-02", headers=headers)
    assert rejected.status_code == 200
    assert rejected.json()["status"] == "rejected"

    # 撤点后旧读数退回
    client.post("/api/ingest/batches", json={
        "batch_no": "HTTP-03",
        "readings": [],
        "withdraw": [{"point": "S2", "seq": 1}],
    }, headers=headers)
    stale = client.post("/api/ingest/batches", json={
        "batch_no": "HTTP-04",
        "readings": [{"point": "S2", "seq": 1, "load_kg": 990, "limit_kg": 1000}],
        "withdraw": [],
    }, headers=headers)
    assert stale.status_code == 422


def test_handoff_and_points_endpoints():
    headers = auth("operator@demo.local")
    # 本测试自行准备数据，不依赖其他用例的残留
    client.post("/api/ingest/batches", json={
        "batch_no": "HANDOFF-SRC",
        "readings": [{"point": "S1", "seq": 2, "load_kg": 960, "limit_kg": 950}],
        "withdraw": [{"point": "S2", "seq": 1}],
    }, headers=headers)

    handoff = client.post("/api/ingest/handoff", headers=headers)
    assert handoff.status_code == 200
    payload = handoff.json()
    assert payload["snapshot_id"]
    indexed = {item["point"]: item for item in payload["points"]}
    assert indexed["S1"]["source_batch"] == "HANDOFF-SRC"
    assert indexed["S2"]["active"] is False
    assert set(payload["registered_points"]) == {"S1", "S2"}

    points = client.get("/api/ingest/points", headers=headers)
    assert points.status_code == 200
    assert {row["point"] for row in points.json()["items"]} >= {"S1", "S2"}


def test_viewer_cannot_ingest_but_can_read():
    view_headers = auth("viewer@demo.local")
    denied = client.post("/api/ingest/batches", json={
        "batch_no": "HTTP-V",
        "readings": [{"point": "S1", "seq": 9, "load_kg": 1, "limit_kg": 2}],
        "withdraw": [],
    }, headers=view_headers)
    assert denied.status_code == 403
    assert client.get("/api/ingest/batches", headers=view_headers).status_code == 200
    assert client.post("/api/ingest/handoff", headers=view_headers).status_code == 403


def test_unauthenticated_is_rejected():
    assert client.get("/api/ingest/points").status_code == 401


def test_invalid_payload_shape_rejected():
    headers = auth("operator@demo.local")
    # 空批次
    empty = client.post("/api/ingest/batches", json={"batch_no": "HTTP-E", "readings": [], "withdraw": []},
                        headers=headers)
    assert empty.status_code == 422
    # 保留批号
    reserved = client.post("/api/ingest/batches", json={
        "batch_no": "BASELINE",
        "readings": [{"point": "S1", "seq": 1, "load_kg": 1, "limit_kg": 2}],
        "withdraw": [],
    }, headers=headers)
    assert reserved.status_code == 422
