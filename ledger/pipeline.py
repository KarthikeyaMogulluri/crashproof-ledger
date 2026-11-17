"""Ingest landing files into the ledger. One file = one database transaction.

The rule that makes this crash-proof is short: everything a file changes (new events,
quarantined rows, pending refunds, settlement totals, and the line in ``files`` saying
"this file is done") is written inside ONE transaction. If the process dies at any
instant, the database is either exactly as it was before the file, or exactly as it is
after it. There is no in-between state to repair, so a restart simply runs again.

A file that cannot be read at all is recorded in ``rejected_files`` and skipped, so one
bad file never stops the files behind it.
"""
from __future__ import annotations

import hashlib
import os
import time
from dataclasses import dataclass
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa

from .stage import Unreadable, file_format, stage

MIN_MS = 1_577_836_800_000  # 2020-01-01 UTC
MAX_MS = 2_051_222_400_000  # 2035-01-01 UTC
IST_MS = 19_800_000         # +05:30, the settlement day is the Indian calendar day

PAYLOAD = "txn_id, kind, merchant_id, amount_paise, event_ms"

DDL = """
CREATE TABLE IF NOT EXISTS files(
    file_id INTEGER PRIMARY KEY, name VARCHAR UNIQUE, sha256 VARCHAR, bytes BIGINT,
    lines BIGINT, bad BIGINT, duplicates BIGINT, conflicts BIGINT,
    payments BIGINT, refunds BIGINT, pending BIGINT, rejected BIGINT, resolved BIGINT,
    seconds DOUBLE);
CREATE TABLE IF NOT EXISTS rejected_files(
    name VARCHAR, sha256 VARCHAR, bytes BIGINT, reason VARCHAR, detail VARCHAR);
CREATE TABLE IF NOT EXISTS events(
    event_id BIGINT, txn_id BIGINT, kind UTINYINT, merchant_id INTEGER,
    amount_paise BIGINT, event_ms BIGINT, settle_date DATE, file_id INTEGER);
CREATE TABLE IF NOT EXISTS pending_refunds(
    event_id BIGINT, txn_id BIGINT, kind UTINYINT, merchant_id INTEGER,
    amount_paise BIGINT, event_ms BIGINT, settle_date DATE, file_id INTEGER);
CREATE TABLE IF NOT EXISTS rejected_events(
    event_id BIGINT, txn_id BIGINT, kind UTINYINT, merchant_id INTEGER,
    amount_paise BIGINT, event_ms BIGINT, settle_date DATE, file_id INTEGER, reason VARCHAR);
CREATE TABLE IF NOT EXISTS quarantine(
    file_id INTEGER, line_no BIGINT, reason VARCHAR, raw VARCHAR);
CREATE TABLE IF NOT EXISTS conflicts(
    file_id INTEGER, line_no BIGINT, event_id BIGINT, txn_id BIGINT, kind UTINYINT,
    merchant_id INTEGER, amount_paise BIGINT, event_ms BIGINT);
CREATE TABLE IF NOT EXISTS settlement(
    settle_date DATE, merchant_id INTEGER,
    payments_count BIGINT, payments_paise HUGEINT, refunds_count BIGINT, refunds_paise HUGEINT,
    PRIMARY KEY (settle_date, merchant_id));
"""

# Casts after a pattern check are still TRY_CAST: DuckDB may evaluate a CASE branch for
# rows the WHEN rejected, and a plain cast of 'true' would then abort the whole file.
ID_RE = "'[0-9]{1,18}'"      # fits a signed 64-bit integer
AMOUNT_RE = "'[0-9]{1,15}'"  # up to 999,999,999,999,999 paise per event
MS_RE = "'[0-9]{1,15}'"
# date, time, at most 6 fraction digits (finer than a microsecond is refused, not rounded),
# and a real offset: Z or +/-00:00 to +/-14:59
ISO_RE = ("'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]{1,6})?"
          "(Z|[+-](0[0-9]|1[0-4]):[0-5][0-9])'")

STG = f"""
    SELECT line_no, raw, reason0,
        CASE WHEN regexp_full_match(event_id, {ID_RE}) THEN TRY_CAST(event_id AS BIGINT) END AS event_id,
        CASE WHEN regexp_full_match(txn_id, {ID_RE}) THEN TRY_CAST(txn_id AS BIGINT) END AS txn_id,
        CASE upper(kind) WHEN 'PAYMENT' THEN 0 WHEN 'REFUND' THEN 1 END::UTINYINT AS kind,
        CASE WHEN regexp_full_match(merchant_id, 'M[0-9]{{6}}')
             THEN TRY_CAST(substr(merchant_id, 2) AS INTEGER) END AS merchant_id,
        CASE WHEN amt IS NOT NULL AND amount_paise IS NOT NULL AND amt <> amount_paise THEN NULL
             WHEN regexp_full_match(coalesce(amount_paise, amt), {AMOUNT_RE})
             THEN TRY_CAST(coalesce(amount_paise, amt) AS BIGINT) END AS amount_paise,
        CASE WHEN event_us IS NOT NULL THEN floor(event_us / 1000)::BIGINT
             WHEN event_time IS NOT NULL THEN
                  CASE WHEN regexp_full_match(event_time, {ISO_RE})
                       THEN floor(epoch_us(TRY_CAST(event_time AS TIMESTAMPTZ)) / 1000)::BIGINT END
             WHEN regexp_full_match(ts, {MS_RE}) THEN TRY_CAST(ts AS BIGINT) END AS event_ms
    FROM stg_fields"""

REASON = f"""CASE
    WHEN reason0 IS NOT NULL THEN reason0
    WHEN event_id IS NULL THEN 'bad_event_id'
    WHEN txn_id IS NULL THEN 'bad_txn_id'
    WHEN kind IS NULL THEN 'bad_kind'
    WHEN merchant_id IS NULL THEN 'bad_merchant'
    WHEN amount_paise IS NULL OR amount_paise <= 0 THEN 'bad_amount'
    WHEN event_ms IS NULL OR event_ms < {MIN_MS} OR event_ms >= {MAX_MS} THEN 'bad_time'
    END"""

ROW = "event_id, txn_id, kind, merchant_id, amount_paise, event_ms"
SAME = ("a.txn_id = b.txn_id AND a.kind = b.kind AND a.merchant_id = b.merchant_id "
        "AND a.amount_paise = b.amount_paise AND a.event_ms = b.event_ms")
SETTLE = f"CAST(make_timestamp((event_ms + {IST_MS}) * 1000) AS DATE)"

# test hook: called with the open connection just before the accounting check
_tamper = None


def within_payment(txn: np.ndarray, amount: np.ndarray, cap: np.ndarray, booked: np.ndarray) -> np.ndarray:
    """Rows arrive sorted by (txn, arrival file, time, id). Accept a refund only if what is
    already booked on its payment, plus refunds accepted earlier here, plus this one, fits."""
    n = len(txn)
    ok = np.zeros(n, dtype=bool)
    if n == 0:
        return ok
    starts = np.flatnonzero(np.r_[True, txn[1:] != txn[:-1]])
    sizes = np.diff(np.r_[starts, n])
    single = starts[sizes == 1]
    ok[single] = booked[single] + amount[single] <= cap[single]
    for i0, k in zip(starts[sizes > 1].tolist(), sizes[sizes > 1].tolist()):
        used = int(booked[i0])
        for j in range(i0, i0 + k):
            if used + int(amount[j]) <= int(cap[j]):
                ok[j] = True
                used += int(amount[j])
    return ok


class InvariantBroken(RuntimeError):
    """The per-file row accounting did not add up; the transaction was rolled back."""


@dataclass
class Config:
    db: Path
    landing: Path
    memory_limit: str = "1GB"
    threads: int = 4
    temp_dir: Path | None = None
    crash_at: str | None = None        # test hook: name of a crash point
    crash_file: int | None = None      # test hook: only crash on this file index
    verify_hashes: bool = False
    quiet: bool = False


def _q(text: str) -> str:
    return text.replace("'", "''")


def connect(cfg: Config) -> duckdb.DuckDBPyConnection:
    cfg.db.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(cfg.db))
    tmp = cfg.temp_dir or cfg.db.parent / "duck_tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    con.execute(f"SET memory_limit='{_q(cfg.memory_limit)}'")
    con.execute(f"SET threads={int(cfg.threads)}")
    con.execute(f"SET temp_directory='{_q(tmp.as_posix())}'")
    con.execute("SET TimeZone='UTC'")
    con.execute("SET enable_progress_bar=false")
    _crash(cfg, "before_schema", -1)
    # all tables appear together or not at all, so a kill here never leaves half a schema
    con.execute("BEGIN")
    con.execute(DDL)
    con.execute("COMMIT")
    return con


def sha256_of(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        while chunk := f.read(1 << 20):
            h.update(chunk)
    return h.hexdigest()


def _crash(cfg: Config, point: str, index: int) -> None:
    want = cfg.crash_at or os.environ.get("LEDGER_CRASH_AT")
    if want != point:
        return
    only = cfg.crash_file
    if only is None and os.environ.get("LEDGER_CRASH_FILE"):
        only = int(os.environ["LEDGER_CRASH_FILE"])
    if only is None or only == index:
        os._exit(137)  # die without cleanup, exactly like a kill


def _reject_file(con, name: str, sha: str | None, size: int | None, reason: str, detail: str = "") -> bool:
    """Record a file that will not be booked. Once per (name, content, reason)."""
    seen = con.execute(
        "SELECT count(*) FROM rejected_files WHERE name = ? AND sha256 IS NOT DISTINCT FROM ? AND reason = ?",
        [name, sha, reason]).fetchone()[0]
    if seen:
        return False
    con.execute("BEGIN")
    con.execute("INSERT INTO rejected_files VALUES (?, ?, ?, ?, ?)", [name, sha, size, reason, detail[:500]])
    con.execute("COMMIT")
    return True


def _counts(con) -> dict[str, int]:
    row = con.execute("""SELECT
        (SELECT count(*) FROM quarantine), (SELECT count(*) FROM conflicts),
        (SELECT count(*) FROM events WHERE kind = 0), (SELECT count(*) FROM events WHERE kind = 1),
        (SELECT count(*) FROM pending_refunds), (SELECT count(*) FROM rejected_events),
        (SELECT coalesce(sum(payments_count), 0) FROM settlement),
        (SELECT coalesce(sum(refunds_count), 0) FROM settlement),
        (SELECT coalesce(sum(payments_paise), 0) FROM settlement),
        (SELECT coalesce(sum(refunds_paise), 0) FROM settlement)""").fetchone()
    keys = ["quarantine", "conflicts", "payments", "refunds", "pending", "rejected",
            "s_pay_n", "s_ref_n", "s_pay_paise", "s_ref_paise"]
    return {k: int(v) for k, v in zip(keys, row)}


def ingest_file(con, cfg: Config, path: Path, index: int, digest: str) -> dict:
    t0 = time.time()
    steps: dict[str, float] = {}
    last = [time.perf_counter()]

    def mark(name: str) -> None:
        now = time.perf_counter()
        steps[name] = round(now - last[0], 3)
        last[0] = now

    size = path.stat().st_size
    try:
        stage(con, path)
        con.execute(f"CREATE OR REPLACE TEMP TABLE stg AS {STG}")
        con.execute("DROP TABLE stg_fields")
    except Unreadable:
        raise
    except (UnicodeError, pa.ArrowException, duckdb.Error) as e:
        # reading or staging failed before the transaction began: nothing was booked
        raise Unreadable(f"{type(e).__name__}: {e}") from e
    mark("stage")
    _crash(cfg, "after_stage", index)

    lines = con.execute("SELECT count(*) FROM stg").fetchone()[0]
    file_id = con.execute("SELECT coalesce(max(file_id), 0) + 1 FROM files").fetchone()[0]

    con.execute("BEGIN")
    try:
        before = _counts(con)
        # 1. rows that are broken on their face
        con.execute(f"""CREATE OR REPLACE TEMP TABLE stg_bad AS
            SELECT line_no, {REASON} AS reason, raw FROM stg WHERE ({REASON}) IS NOT NULL""")
        con.execute(f"INSERT INTO quarantine SELECT {file_id}, line_no, reason, raw FROM stg_bad")
        bad = con.execute("SELECT count(*) FROM stg_bad").fetchone()[0]
        mark("quarantine")

        # 2. within this file: keep one row per event_id; the rest are repeats or clashes
        con.execute(f"""CREATE OR REPLACE TEMP TABLE ranked AS
            SELECT line_no, {ROW},
                   row_number() OVER (PARTITION BY event_id ORDER BY {PAYLOAD}, line_no) AS rn,
                   first_value(struct_pack({PAYLOAD})) OVER (
                       PARTITION BY event_id ORDER BY {PAYLOAD}, line_no) AS win
            FROM stg WHERE ({REASON}) IS NULL""")
        con.execute(f"""CREATE OR REPLACE TEMP TABLE batch_extra AS
            SELECT line_no, {ROW}, struct_pack({PAYLOAD}) = win AS same FROM ranked WHERE rn > 1""")
        mark("dedupe_in_file")

        # 3. against everything already known
        con.execute(f"""CREATE OR REPLACE TEMP TABLE looked AS
            SELECT a.line_no, a.event_id, a.txn_id, a.kind, a.merchant_id, a.amount_paise, a.event_ms,
                   b.event_id IS NOT NULL AS known, ({SAME}) AS same
            FROM (SELECT line_no, {ROW} FROM ranked WHERE rn = 1) a
            LEFT JOIN (SELECT {ROW} FROM events
                       UNION ALL SELECT {ROW} FROM pending_refunds
                       UNION ALL SELECT {ROW} FROM rejected_events) b
              ON a.event_id = b.event_id""")
        con.execute(f"""INSERT INTO conflicts
            SELECT {file_id}, line_no, {ROW} FROM batch_extra WHERE NOT same
            UNION ALL
            SELECT {file_id}, line_no, {ROW} FROM looked WHERE known AND NOT same""")
        dups, clashes = con.execute("""
            SELECT (SELECT count(*) FROM batch_extra WHERE same) + (SELECT count(*) FROM looked WHERE known AND same),
                   (SELECT count(*) FROM batch_extra WHERE NOT same) + (SELECT count(*) FROM looked WHERE known AND NOT same)
            """).fetchone()
        con.execute(f"""CREATE OR REPLACE TEMP TABLE fresh AS
            SELECT {ROW}, {SETTLE} AS settle_date FROM looked WHERE NOT known""")
        mark("lookup_known")

        # 4. new payments; a transaction id may belong to only one payment
        con.execute("""CREATE OR REPLACE TEMP TABLE pay AS
            SELECT f.*, row_number() OVER (PARTITION BY f.txn_id ORDER BY f.event_id) AS rn,
                   EXISTS (SELECT 1 FROM events e WHERE e.kind = 0 AND e.txn_id = f.txn_id) AS taken
            FROM fresh f WHERE f.kind = 0""")
        con.execute(f"""INSERT INTO rejected_events
            SELECT {ROW}, settle_date, {file_id}, 'duplicate_txn_id' FROM pay WHERE rn > 1 OR taken""")
        con.execute(f"""CREATE OR REPLACE TEMP TABLE new_pay AS
            SELECT {ROW}, settle_date FROM pay WHERE rn = 1 AND NOT taken""")
        con.execute(f"INSERT INTO events SELECT {ROW}, settle_date, {file_id} FROM new_pay")
        mark("payments")
        _crash(cfg, "in_txn_after_events", index)

        # 5. refunds: the new ones, plus waiting ones whose payment has just arrived.
        #    'arrival' is the file a refund first came in, so a refund that waited keeps its place.
        con.execute(f"""CREATE OR REPLACE TEMP TABLE ref AS
            SELECT r.event_id, r.txn_id, r.kind, r.merchant_id, r.amount_paise, r.event_ms, r.settle_date,
                   r.was_pending, r.arrival, p.event_id IS NOT NULL AS has_parent,
                   p.merchant_id AS p_merchant, p.amount_paise AS p_amount
            FROM (SELECT {ROW}, settle_date, false AS was_pending, {file_id} AS arrival FROM fresh WHERE kind = 1
                  UNION ALL
                  SELECT {ROW}, settle_date, true, file_id FROM pending_refunds
                  WHERE txn_id IN (SELECT txn_id FROM new_pay)) r
            LEFT JOIN (SELECT event_id, txn_id, merchant_id, amount_paise FROM events WHERE kind = 0) p
              ON p.txn_id = r.txn_id""")
        # A refund is booked only while all booked refunds on its payment stay within the
        # payment amount. Order: the file it arrived in, then event time, then event id.
        cand = con.execute("""
            SELECT r.event_id, r.amount_paise, r.p_amount, coalesce(a.booked, 0) AS booked, r.txn_id
            FROM ref r LEFT JOIN (
                SELECT txn_id, sum(amount_paise)::BIGINT AS booked FROM events
                WHERE kind = 1 AND txn_id IN (SELECT txn_id FROM ref) GROUP BY txn_id) a USING (txn_id)
            WHERE r.has_parent AND r.merchant_id = r.p_merchant
            ORDER BY r.txn_id, r.arrival, r.event_ms, r.event_id""").fetchnumpy()
        ok = within_payment(cand["txn_id"], cand["amount_paise"], cand["p_amount"], cand["booked"])
        con.register("ref_ok_arrow", pa.table({"event_id": cand["event_id"], "ok": ok}))
        con.execute("CREATE OR REPLACE TEMP TABLE ref_ok AS SELECT * FROM ref_ok_arrow")
        con.unregister("ref_ok_arrow")
        con.execute("""CREATE OR REPLACE TEMP TABLE ref_s AS
            SELECT r.*, CASE WHEN NOT r.has_parent THEN 'pending'
                             WHEN r.merchant_id <> r.p_merchant THEN 'refund_merchant_mismatch'
                             WHEN o.ok THEN 'accepted'
                             ELSE 'refund_exceeds_payment' END AS status
            FROM ref r LEFT JOIN ref_ok o USING (event_id)""")
        con.execute(f"""INSERT INTO pending_refunds
            SELECT {ROW}, settle_date, {file_id} FROM ref_s WHERE status = 'pending' AND NOT was_pending""")
        con.execute(f"""INSERT INTO rejected_events
            SELECT {ROW}, settle_date, {file_id}, status FROM ref_s
            WHERE status IN ('refund_merchant_mismatch', 'refund_exceeds_payment')""")
        con.execute(f"""CREATE OR REPLACE TEMP TABLE new_ref AS
            SELECT {ROW}, settle_date FROM ref_s WHERE status = 'accepted'""")
        con.execute(f"INSERT INTO events SELECT {ROW}, settle_date, {file_id} FROM new_ref")
        con.execute("""DELETE FROM pending_refunds
            WHERE event_id IN (SELECT event_id FROM ref_s WHERE was_pending AND has_parent)""")
        mark("refunds")

        # 6. settlement totals move by exactly what this file added (HUGEINT: no overflow)
        con.execute("""INSERT INTO settlement
            SELECT settle_date, merchant_id,
                   count(*) FILTER (kind = 0), coalesce(sum(amount_paise) FILTER (kind = 0), 0)::HUGEINT,
                   count(*) FILTER (kind = 1), coalesce(sum(amount_paise) FILTER (kind = 1), 0)::HUGEINT
            FROM (SELECT settle_date, merchant_id, kind, amount_paise FROM new_pay
                  UNION ALL SELECT settle_date, merchant_id, kind, amount_paise FROM new_ref)
            GROUP BY settle_date, merchant_id
            ON CONFLICT (settle_date, merchant_id) DO UPDATE SET
                payments_count = payments_count + excluded.payments_count,
                payments_paise = payments_paise + excluded.payments_paise,
                refunds_count = refunds_count + excluded.refunds_count,
                refunds_paise = refunds_paise + excluded.refunds_paise""")
        mark("settlement")

        # 7. Every line must be accounted for, and every table must have moved by exactly
        #    what the classification says. Both are checked against the REAL tables, so a
        #    row that was dropped or written twice stops the commit.
        if _tamper is not None:
            _tamper(con)
        n_pay, rej_pay = con.execute(
            "SELECT count(*) FILTER (rn = 1 AND NOT taken), count(*) FILTER (rn > 1 OR taken) FROM pay").fetchone()
        r = dict(zip(["new_ok", "new_pend", "new_rej", "res_ok", "res_rej"], con.execute("""
            SELECT count(*) FILTER (NOT was_pending AND status = 'accepted'),
                   count(*) FILTER (NOT was_pending AND status = 'pending'),
                   count(*) FILTER (NOT was_pending AND status NOT IN ('accepted', 'pending')),
                   count(*) FILTER (was_pending AND status = 'accepted'),
                   count(*) FILTER (was_pending AND status NOT IN ('accepted', 'pending'))
            FROM ref_s""").fetchone()))
        pay_paise, ref_paise = con.execute("""SELECT
            (SELECT coalesce(sum(amount_paise), 0) FROM new_pay),
            (SELECT coalesce(sum(amount_paise), 0) FROM new_ref)""").fetchone()
        after = _counts(con)
        moved = {k: after[k] - before[k] for k in after}
        expected = {
            "quarantine": bad, "conflicts": clashes, "payments": n_pay,
            "refunds": r["new_ok"] + r["res_ok"],
            "pending": r["new_pend"] - (r["res_ok"] + r["res_rej"]),
            "rejected": rej_pay + r["new_rej"] + r["res_rej"],
            "s_pay_n": n_pay, "s_ref_n": r["new_ok"] + r["res_ok"],
            "s_pay_paise": int(pay_paise), "s_ref_paise": int(ref_paise),
        }
        classified = bad + dups + clashes + n_pay + rej_pay + r["new_ok"] + r["new_pend"] + r["new_rej"]
        if classified != lines or moved != expected:
            wrong = {k: (moved[k], expected[k]) for k in expected if moved[k] != expected[k]}
            raise InvariantBroken(f"{path.name}: {lines} lines, {classified} classified; "
                                  f"tables moved differently from the plan (moved, expected): {wrong}")
        mark("accounting")

        stat = {"file": path.name, "lines": lines, "bad": bad, "duplicates": dups, "conflicts": clashes,
                "payments": n_pay, "refunds": r["new_ok"] + r["res_ok"], "pending": r["new_pend"],
                "rejected": rej_pay + r["new_rej"] + r["res_rej"], "resolved": r["res_ok"] + r["res_rej"]}
        _crash(cfg, "in_txn_before_commit", index)
        stat["seconds"] = round(time.time() - t0, 3)
        con.execute("INSERT INTO files VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    [file_id, path.name, digest, size, lines, bad, dups, clashes, stat["payments"],
                     stat["refunds"], stat["pending"], stat["rejected"], stat["resolved"], stat["seconds"]])
        con.execute("COMMIT")
        mark("commit")
    except BaseException:
        try:
            con.execute("ROLLBACK")
        except Exception:
            pass
        raise
    _crash(cfg, "after_commit", index)
    stat["steps"] = steps
    if os.environ.get("LEDGER_PROFILE"):
        print(f"  {path.name} " + " ".join(f"{k}={v}" for k, v in steps.items()), flush=True)
    return stat


def run(cfg: Config) -> list[dict]:
    """Ingest every landing file that is not already in the ledger.

    Files are taken in name order. A file is skipped (and recorded once in
    ``rejected_files``) when its name is not a landing-file name, when it cannot be read,
    when its content is identical to a file already booked, or when a file already booked
    under that name has changed. None of these stops the run.
    """
    con = connect(cfg)
    try:
        done = {n: (s, b) for n, s, b in con.execute("SELECT name, sha256, bytes FROM files").fetchall()}
        done_sha = {s: n for n, (s, _) in done.items()}
        failed = {(n, s) for n, s in con.execute(
            "SELECT name, sha256 FROM rejected_files WHERE reason = 'unreadable'").fetchall()}
        out: list[dict] = []
        index = -1
        for path in sorted(cfg.landing.iterdir(), key=lambda p: p.name):
            if path.name.lower().endswith(".tmp"):
                continue  # still being written by upstream
            if not path.is_file() or file_format(path) is None:
                kind = "folder" if path.is_dir() else "unknown extension"
                if _reject_file(con, path.name, None, None, "unsupported_name", kind) and not cfg.quiet:
                    print(f"  skipped {path.name}: {kind}", flush=True)
                continue
            index += 1
            size = path.stat().st_size
            if path.name in done:
                sha, booked_size = done[path.name]
                if size != booked_size or (cfg.verify_hashes and sha256_of(path) != sha):
                    new_sha = sha256_of(path)
                    if _reject_file(con, path.name, new_sha, size, "changed_after_ingest",
                                    f"booked content sha256 {sha}") and not cfg.quiet:
                        print(f"  WARNING {path.name} changed after it was booked; not booked again", flush=True)
                continue
            sha = sha256_of(path)
            if (path.name, sha) in failed:
                continue
            if sha in done_sha:
                _reject_file(con, path.name, sha, size, "same_content_as", done_sha[sha])
                continue
            try:
                stat = ingest_file(con, cfg, path, index, sha)
            except Unreadable as e:  # only reading/staging errors; anything else is a bug and stops the run
                _reject_file(con, path.name, sha, size, "unreadable", f"{type(e).__name__}: {e}")
                failed.add((path.name, sha))
                if not cfg.quiet:
                    print(f"  REJECTED {path.name}: {type(e).__name__}: {str(e)[:200]}", flush=True)
                continue
            done[path.name] = (sha, size)
            done_sha[sha] = path.name
            out.append(stat)
            if not cfg.quiet:
                print(f"  {stat['file']}: {stat['lines']:,} lines, +{stat['payments']:,} pay, "
                      f"+{stat['refunds']:,} ref, {stat['duplicates']:,} dup, {stat['bad']:,} bad, "
                      f"{stat['seconds']}s", flush=True)
        return out
    finally:
        con.close()
