"""Persist a legacy unlimited claim policy in its immutable adoption receipt."""

from contextlib import contextmanager
import sqlite3


def unlimited_adoption(run_id_column: str) -> str:
    return ("EXISTS (SELECT 1 FROM kernel_legacy_imports AS legacy_adoption "
            f"WHERE legacy_adoption.run_id={run_id_column} "
            "AND json_type(legacy_adoption.receipt_json,'$.adoption.max_claims')='null')")


def run_control_row(connection, run_id: str):
    return connection.execute(
        "SELECT c.run_id,c.control_epoch,c.generation,c.state,"
        f"CASE WHEN {unlimited_adoption('c.run_id')} THEN NULL ELSE c.max_claims END,"
        "c.claims_used,c.deadline_at FROM kernel_run_controls AS c WHERE c.run_id=?",
        (run_id,),
    ).fetchone()


@contextmanager
def claim_counter_mirror_access(connection, authorizer):
    # Schema 19 requires claims_used <= max_claims. For an unlimited adoption
    # the SDK alone may advance the physical mirror alongside its claim count.
    def authorize(action, first, second, database, source):
        if (action == sqlite3.SQLITE_UPDATE and first == "kernel_run_controls"
                and second == "max_claims" and database == "main" and source is None):
            return sqlite3.SQLITE_OK
        return authorizer(action, first, second, database, source)

    connection.set_authorizer(authorize)
    try:
        yield
    finally:
        connection.set_authorizer(authorizer)
