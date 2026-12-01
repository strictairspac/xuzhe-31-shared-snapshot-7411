from contextlib import contextmanager
from uuid import uuid4

from sqlalchemy import text


@contextmanager
def bridge_table(db, initial):
    table = "bridge_load_" + uuid4().hex
    with db.begin() as conn:
        conn.exec_driver_sql(
            f"CREATE TABLE {table} (point text PRIMARY KEY, load_kg integer NOT NULL, limit_kg integer NOT NULL)"
        )
        write_points(conn, table, initial)
    try:
        yield table
    finally:
        with db.begin() as conn:
            conn.exec_driver_sql(f"DROP TABLE {table}")


def write_points(conn, table, rows):
    statement = text(
        f"INSERT INTO {table} VALUES (:point, :load_kg, :limit_kg) "
        "ON CONFLICT (point) DO UPDATE SET load_kg=EXCLUDED.load_kg, limit_kg=EXCLUDED.limit_kg"
    )
    conn.execute(statement, [item.model_dump() for item in rows])


def apply_corrections(db, table, changes, removed):
    with db.begin() as conn:
        write_points(conn, table, changes)
        conn.execute(text(f"DELETE FROM {table} WHERE point=ANY(:codes)"), {"codes": removed})


def read_book(conn, table, points=None):
    sql = f"SELECT point, load_kg, limit_kg FROM {table}"
    params = {}
    if points is not None:
        sql += " WHERE point=ANY(:points)"
        params["points"] = points
    return [dict(row) for row in conn.execute(text(sql + " ORDER BY point"), params).mappings()]
