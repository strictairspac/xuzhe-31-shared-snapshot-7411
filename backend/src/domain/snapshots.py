import re

from .catalog import read_book


def export_snapshot(conn):
    snapshot = conn.exec_driver_sql("SELECT pg_export_snapshot()").scalar_one()
    if re.fullmatch(r"[0-9A-Fa-f-]+", snapshot) is None:
        raise ValueError("Unexpected PostgreSQL snapshot identifier")
    return snapshot


def imported_books(db, table, snapshot, first, second):
    with (
        db.connect().execution_options(isolation_level="REPEATABLE READ") as reader_a,
        db.connect().execution_options(isolation_level="REPEATABLE READ") as reader_b,
        reader_a.begin(), reader_b.begin(),
    ):
        for reader in (reader_a, reader_b):
            reader.exec_driver_sql(f"SET TRANSACTION SNAPSHOT '{snapshot}'")
        pids = [reader.exec_driver_sql("SELECT pg_backend_pid()").scalar_one() for reader in (reader_a, reader_b)]
        assert pids[0] != pids[1]
        return read_book(reader_a, table, first), read_book(reader_b, table, second)
