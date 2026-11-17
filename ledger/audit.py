"""Checks that do not trust the pipeline.

``verify``    rebuilds the settlement from the stored events and checks every rule again,
              using only what is in the database.
``reconcile`` compares the settlement with the independent "bank file" from the generator.
``digest``    a fingerprint of the whole ledger, so two runs can be compared exactly.
"""
from __future__ import annotations

from pathlib import Path

import duckdb

ROW = "event_id, txn_id, kind, merchant_id, amount_paise, event_ms, settle_date, file_id"
SETTLE_COLS = "settle_date, merchant_id, payments_count, payments_paise, refunds_count, refunds_paise"


TABLES = {"files", "rejected_files", "events", "pending_refunds", "rejected_events", "quarantine", "conflicts", "settlement"}


def _open(db: Path, memory_limit: str = "1GB") -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(str(db), read_only=True)
    con.execute("SET TimeZone='UTC'")
    con.execute("SET enable_progress_bar=false")
    # the checks scan the whole ledger; cap memory and spill to disk instead of swapping
    tmp = db.parent / "audit_tmp"
    tmp.mkdir(exist_ok=True)
    con.execute(f"SET memory_limit='{memory_limit}'")
    con.execute(f"SET temp_directory='{tmp.as_posix()}'")
    return con


def _schema(con) -> str:
    """'empty' (a killed first run left only the file), 'partial' (must never happen) or 'ok'."""
    have = {r[0] for r in con.execute("SELECT table_name FROM duckdb_tables()").fetchall()} & TABLES
    return "empty" if not have else ("ok" if have == TABLES else "partial")


def verify(db: Path) -> dict[str, int]:
    """Every value is a count of violations. All zeros means the ledger is consistent."""
    con = _open(db)
    try:
        q = lambda sql: con.execute(sql).fetchone()[0]  # noqa: E731
        out: dict[str, int] = {"schema_incomplete": 0}
        state = _schema(con)
        if state != "ok":  # an empty ledger is consistent; a partial schema is not
            out["schema_incomplete"] = int(state == "partial")
            return out
        rebuilt = f"""SELECT settle_date, merchant_id,
                count(*) FILTER (kind = 0) AS payments_count,
                coalesce(sum(amount_paise) FILTER (kind = 0), 0)::HUGEINT AS payments_paise,
                count(*) FILTER (kind = 1) AS refunds_count,
                coalesce(sum(amount_paise) FILTER (kind = 1), 0)::HUGEINT AS refunds_paise
            FROM events GROUP BY ALL"""
        out["settlement_rows_not_rebuildable"] = q(
            f"SELECT count(*) FROM (SELECT {SETTLE_COLS} FROM settlement EXCEPT ALL ({rebuilt}))")
        out["rebuilt_rows_missing_from_settlement"] = q(
            f"SELECT count(*) FROM (({rebuilt}) EXCEPT ALL SELECT {SETTLE_COLS} FROM settlement)")
        out["event_id_stored_twice"] = q("""
            SELECT count(*) FROM (SELECT event_id FROM (
                SELECT event_id FROM events UNION ALL SELECT event_id FROM pending_refunds
                UNION ALL SELECT event_id FROM rejected_events) GROUP BY 1 HAVING count(*) > 1)""")
        out["payment_txn_id_used_twice"] = q(
            "SELECT count(*) FROM (SELECT txn_id FROM events WHERE kind = 0 GROUP BY 1 HAVING count(*) > 1)")
        out["refund_without_valid_payment"] = q("""
            SELECT count(*) FROM events r LEFT JOIN events p ON p.kind = 0 AND p.txn_id = r.txn_id
            WHERE r.kind = 1 AND (p.event_id IS NULL OR p.merchant_id <> r.merchant_id
                                  OR r.amount_paise > p.amount_paise)""")
        out["refunds_exceed_payment_total"] = q("""
            SELECT count(*) FROM (SELECT txn_id, sum(amount_paise) AS refunded FROM events
                                  WHERE kind = 1 GROUP BY txn_id) r
            JOIN events p ON p.kind = 0 AND p.txn_id = r.txn_id WHERE r.refunded > p.amount_paise""")
        out["pending_refund_whose_payment_exists"] = q("""
            SELECT count(*) FROM pending_refunds r
            WHERE EXISTS (SELECT 1 FROM events p WHERE p.kind = 0 AND p.txn_id = r.txn_id)""")
        out["non_positive_amount"] = q("SELECT count(*) FROM events WHERE amount_paise <= 0")
        out["quarantine_count_mismatch"] = abs(
            q("SELECT count(*) FROM quarantine") - q("SELECT coalesce(sum(bad), 0) FROM files"))
        out["conflict_count_mismatch"] = abs(
            q("SELECT count(*) FROM conflicts") - q("SELECT coalesce(sum(conflicts), 0) FROM files"))
        stored = q("""SELECT (SELECT count(*) FROM quarantine) + (SELECT count(*) FROM conflicts)
                    + (SELECT count(*) FROM events) + (SELECT count(*) FROM pending_refunds)
                    + (SELECT count(*) FROM rejected_events)
                    + (SELECT coalesce(sum(duplicates), 0) FROM files)""")
        out["lines_not_accounted_for"] = abs(q("SELECT coalesce(sum(lines), 0) FROM files") - stored)
        return out
    finally:
        con.close()


def reconcile(db: Path, truth_csv: Path) -> dict[str, int]:
    """Compare the ledger's settlement with the bank file, row by row, to the paisa."""
    con = _open(db)
    try:
        con.execute(f"""CREATE TEMP TABLE bank AS SELECT * FROM read_csv('{truth_csv.as_posix()}',
            columns={{'settle_date':'DATE','merchant_id':'INTEGER','payments_count':'BIGINT',
                      'payments_paise':'HUGEINT','refunds_count':'BIGINT','refunds_paise':'HUGEINT',
                      'net_paise':'HUGEINT'}}, header=true)""")
        row = con.execute(f"""
            SELECT count(*) FILTER (b.merchant_id IS NULL),
                   count(*) FILTER (l.merchant_id IS NULL),
                   count(*) FILTER (b.merchant_id IS NOT NULL AND l.merchant_id IS NOT NULL AND (
                       b.payments_count <> l.payments_count OR b.payments_paise <> l.payments_paise OR
                       b.refunds_count <> l.refunds_count OR b.refunds_paise <> l.refunds_paise)),
                   count(*),
                   coalesce(sum(b.payments_paise - b.refunds_paise), 0),
                   coalesce(sum(l.payments_paise - l.refunds_paise), 0)
            FROM settlement l FULL OUTER JOIN bank b USING (settle_date, merchant_id)""").fetchone()
        return {"rows_only_in_ledger": row[0], "rows_only_in_bank_file": row[1],
                "rows_with_different_amounts": row[2], "rows_compared": row[3],
                "bank_net_paise": int(row[4]), "ledger_net_paise": int(row[5])}
    finally:
        con.close()


def digest(db: Path) -> dict[str, tuple[int, int]]:
    """(row count, order-free hash sum) per table. Equal digests mean equal contents.

    Timings are left out on purpose: two correct runs differ only in how long they took.
    """
    con = _open(db)
    try:
        parts = {
            "files": "name, sha256, bytes, lines, bad, duplicates, conflicts, payments, refunds, pending, rejected, resolved",
            "events": ROW,
            "pending_refunds": ROW,
            "rejected_events": ROW + ", reason",
            "quarantine": "file_id, line_no, reason, raw",
            "conflicts": "file_id, line_no, event_id, txn_id, kind, merchant_id, amount_paise, event_ms",
            "settlement": SETTLE_COLS,
            "rejected_files": "name, sha256, bytes, reason, detail",
        }
        out = {}
        for table, cols in parts.items():
            n, h = con.execute(
                f"SELECT count(*), coalesce(sum(hash({cols})::HUGEINT), 0) FROM {table}").fetchone()
            out[table] = (int(n), int(h))
        return out
    finally:
        con.close()


def report(db: Path) -> dict:
    con = _open(db)
    try:
        q = lambda sql: con.execute(sql).fetchone()  # noqa: E731
        if _schema(con) != "ok":
            return {"files": 0, "lines": 0, "ingest_seconds": 0.0, "payments": 0, "refunds": 0,
                    "pending_refunds": 0, "rejected": {}, "quarantined": {}, "duplicates": 0, "conflicts": 0,
                    "rejected_files": {}}
        files, lines, secs = q("SELECT count(*), coalesce(sum(lines), 0), coalesce(sum(seconds), 0) FROM files")
        pay, ref = q("SELECT count(*) FILTER (kind = 0), count(*) FILTER (kind = 1) FROM events")
        return {
            "files": files, "lines": int(lines), "ingest_seconds": round(float(secs), 1),
            "payments": pay, "refunds": ref,
            "pending_refunds": q("SELECT count(*) FROM pending_refunds")[0],
            "rejected": dict(con.execute("SELECT reason, count(*) FROM rejected_events GROUP BY 1 ORDER BY 1").fetchall()),
            "quarantined": dict(con.execute("SELECT reason, count(*) FROM quarantine GROUP BY 1 ORDER BY 1").fetchall()),
            "duplicates": int(q("SELECT coalesce(sum(duplicates), 0) FROM files")[0]),
            "conflicts": q("SELECT count(*) FROM conflicts")[0],
            "rejected_files": dict(con.execute(
                "SELECT reason, count(*) FROM rejected_files GROUP BY 1 ORDER BY 1").fetchall()),
        }
    finally:
        con.close()
