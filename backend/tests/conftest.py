import os
import sys
from pathlib import Path

import pytest
from sqlalchemy import text

BACKEND = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(BACKEND))

# 必须在导入 src.* 之前设置环境变量；config 在导入时读取
os.environ.setdefault("COMPOSE_PROJECT_NAME", "ingest-test")
os.environ.setdefault("JWT_SECRET", "ingest-test-local-signing-secret-0123456789abcdef")
os.environ.setdefault("REDIS_URL", "redis://127.0.0.1:17991/0")
os.environ.setdefault("DEMO_PASSWORD", "Xuzhe-lab-2026")
os.environ.setdefault("DB_DRIVER", "postgresql+psycopg")
os.environ.setdefault("DB_USER", "scenario")
os.environ.setdefault("DB_PASSWORD", "scenario")
os.environ.setdefault("DB_HOST", "127.0.0.1")
os.environ.setdefault("DB_PORT", "17990")
os.environ.setdefault("DB_NAME", "scenario")

from src.database import engine  # noqa: E402
from src.models import metadata, users  # noqa: E402
from src.repositories.ingest import seed_baseline  # noqa: E402


BASELINE = [
    {"point": "S1", "load_kg": 920, "limit_kg": 950},
    {"point": "S2", "load_kg": 1100, "limit_kg": 1000},
    {"point": "G1", "load_kg": 780, "limit_kg": 800},
]
TEST_USERS = ["op", "tester@demo.local", "admin@demo.local", "operator@demo.local", "viewer@demo.local"]


@pytest.fixture(scope="session", autouse=True)
def clean_schema(request):
    metadata.drop_all(engine)
    metadata.create_all(engine)
    yield
    metadata.drop_all(engine)


def _ensure_users():
    from sqlalchemy.dialects.postgresql import insert as pg_insert
    with engine.begin() as conn:
        for email in TEST_USERS:
            conn.execute(pg_insert(users).values(
                email=email, role="operator", password_hash="x"
            ).on_conflict_do_nothing())


@pytest.fixture()
def reset_tables():
    # 用例级隔离：清空业务表并重建基准建册
    with engine.begin() as conn:
        conn.execute(text(
            "TRUNCATE point_events, point_catalog, ingest_batches, audit_events "
            "RESTART IDENTITY CASCADE"
        ))
    _ensure_users()
    seed_baseline(BASELINE, "tester@demo.local")
    yield
