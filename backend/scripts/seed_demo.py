import json
import logging
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import func, select

from src.config import DEMO_PASSWORD, PROJECT
from src.constants import Role
from src.database import engine
from src.domain.fixtures import SAMPLE
from src.domain.ingest import IngestPayload
from src.domain.inputs import Payload
from src.encoding import checksum, now_ms
from src.models import inputs, point_catalog, users
from src.repositories.ingest import ingest_batch, seed_baseline
from src.repositories.seed import insert_if_missing
from src.security.passwords import hash_password


# 现场补测演示：先到高序号读数与撤点，后到低序号旧读数（乱序）与同批重试
DEMO_INGEST = [
    {
        "batch_no": "FIELD-B03",
        "readings": [
            {"point": "S1", "seq": 3, "load_kg": 968, "limit_kg": 950},
            {"point": "G1", "seq": 2, "load_kg": 790, "limit_kg": 800},
        ],
        "withdraw": [],
    },
    {
        "batch_no": "FIELD-B01",
        "readings": [
            {"point": "S1", "seq": 1, "load_kg": 940, "limit_kg": 950},
            {"point": "S3", "seq": 1, "load_kg": 600, "limit_kg": 650},
        ],
        "withdraw": [{"point": "S2", "seq": 1}],
    },
]


def seed() -> dict:
    parsed = Payload.model_validate(SAMPLE).model_dump(mode="json")
    baseline = [dict(point=row["point"], load_kg=row["load_kg"], limit_kg=row["limit_kg"])
                for row in SAMPLE["baseline"]]
    with engine.begin() as connection:
        for role in Role:
            email = f"{role}@demo.local"
            if connection.execute(select(users.c.email).where(users.c.email == email)).first() is None:
                insert_if_missing(connection, users, {
                    "email": email, "role": role, "password_hash": hash_password(DEMO_PASSWORD),
                }, "email")
        demo_id = str(uuid5(NAMESPACE_URL, f"{PROJECT}/demo"))
        insert_if_missing(connection, inputs, {
            "id": demo_id, "label": "交班样本", "owner": "admin@demo.local",
            "checksum": checksum(parsed), "payload": parsed, "is_demo": True, "created_at_ms": now_ms(),
        }, "id")
        counts = {
            "users": connection.scalar(select(func.count()).select_from(users)),
            "batches": connection.scalar(select(func.count()).select_from(inputs)),
            "sample_id": demo_id,
        }
    # 基准建册与现场补测在表级幂等，可在种子重复执行时安全跳过
    counts["baseline_points"] = seed_baseline(baseline, "admin@demo.local")
    catalog_empty = counts["baseline_points"] > 0
    if catalog_empty:
        for raw in DEMO_INGEST:
            try:
                ingest_batch(IngestPayload.model_validate(raw), "operator@demo.local")
            except Exception:
                logging.getLogger(__name__).exception("Demo ingest batch failed: %s", raw["batch_no"])
    counts["registered_points"] = len(baseline)
    return counts


if __name__ == "__main__":
    print(json.dumps(seed(), ensure_ascii=False))
