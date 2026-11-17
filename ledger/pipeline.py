"""Ingest landing files into the ledger. One file = one database transaction.

The rule that makes this crash-proof is short: everything a file changes (new events,
quarantined rows, pending refunds, settlement totals, and the line in ``files`` saying
"this file is done") is written inside ONE transaction. If the process dies at any
instant, the database is either exactly as it was before the file, or exactly as it is
after it. There is no in-between state to repair, so a restart simply runs again.
"""
from __future__ import annotations

import hashlib
import os
import time
from dataclasses import dataclass, field
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa

MIN_MS = 1_577_836_800_000  # 2020-01-01 UTC
MAX_MS = 2_051_222_400_000  # 2035-01-01 UTC
IST_MS = 19_800_000         # +05:30, the settlement day is the Indian calendar day

PAYLOAD = "txn_id, kind, merchant_id, amount_paise, event_ms"

DDL = f"""
CREATE TABLE IF NOT EXISTS files(
    file_id INTEGER PRIMARY KEY, name VARCHAR UNIQUE, sha256 VARCHAR, bytes BIGINT,
    lines BIGINT, bad BIGINT, duplicates BIGINT, conflicts BIGINT,
    payments BIGINT, refunds BIGINT, pending BIGINT, rejected BIGINT, resolved BIGINT,
    seconds DOUBLE);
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
    payments_count BIGINT, payments_paise BIGINT, refunds_count BIGINT, refunds_paise BIGINT,
    PRIMARY KEY (settle_date, merchant_id));
"""

JSON_SHAPE = ('{"event_id":"VARCHAR","txn_id":"VARCHAR","kind":"VARCHAR","merchant_id":"VARCHAR",'
              '"amt":"VARCHAR","amount_paise":"VARCHAR","ts":"VARCHAR","event_time":"VARCHAR"}')
# Casts after a pattern check are still TRY_CAST: DuckDB may evaluate a CASE branch for
# rows the WHEN rejected, and a plain cast of 'true' would then abort the whole file.
INT_RE = "'[0-9]{1,15}'"
ISO_RE = "'[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})'"



def within_payment(txn: np.ndarray, amount: np.ndarray, cap: np.ndarray, booked: np.ndarray) -> np.ndarray:
    """Rows arrive sorted by (txn, time, id). Accept a refund only if what is already booked
    on its payment, plus refunds accepted earlier in this batch, plus this one, fits."""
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


class FileChanged(RuntimeError):
    """A file with an already-ingested name now has different content."""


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
    stats: list = field(default_factory=list)


def connect(cfg: Config) -> duckdb.DuckDBPyConnection:
    cfg.db.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(cfg.db))
    tmp = cfg.temp_dir or cfg.db.parent / "duck_tmp"
    tmp.mkdir(parents=True, exist_ok=True)
    con.execute(f"SET memory_limit='{cfg.memory_limit}'")
    con.execute(f"SET threads={int(cfg.threads)}")
    con.execute(f"SET temp_directory='{tmp.as_posix()}'")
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


def landing_files(landing: Path) -> list[Path]:
    """Finished landing files in name order. Half-written ``.tmp`` files are ignored."""
    names = [p for p in landing.iterdir()
             if p.is_file() and (p.name.endswith(".ndjson.gz") or p.name.endswith(".ndjson")
                                 or p.name.endswith(".parquet"))]
    return sorted(names, key=lambda p: p.name)


def _crash(cfg: Config, point: str, index: int) -> None:
    want = cfg.crash_at or os.environ.get("LEDGER_CRASH_AT")
    if want != point:
        return
    only = cfg.crash_file
    if only is None and os.environ.get("LEDGER_CRASH_FILE"):
        only = int(os.environ["LEDGER_CRASH_FILE"])
    if only is None or only == index:
        os._exit(137)  # die without cleanup, exactly like a kill


# --------------------------------------------------------------------------- staging
def _stage_ndjson(con, path: Path) -> None:
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE stg_raw AS
        SELECT row_number() OVER () AS line_no, line AS raw,
               CASE WHEN line IS NOT NULL AND json_valid(line) AND json_type(line) = 'OBJECT'
                    THEN json_transform(line, '{JSON_SHAPE}') END AS j
        FROM read_csv('{path.as_posix()}', columns={{'line':'VARCHAR'}}, delim='\x1f', quote='',
                      escape='', header=false, auto_detect=false, max_line_size=1048576,
                      null_padding=false)""")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE stg AS
        SELECT line_no, raw, j IS NULL AS bad_json,
            CASE WHEN regexp_full_match(j.event_id, {INT_RE}) THEN TRY_CAST(j.event_id AS BIGINT) END AS event_id,
            CASE WHEN regexp_full_match(j.txn_id, {INT_RE}) THEN TRY_CAST(j.txn_id AS BIGINT) END AS txn_id,
            CASE upper(j.kind) WHEN 'PAYMENT' THEN 0 WHEN 'REFUND' THEN 1 END::UTINYINT AS kind,
            CASE WHEN regexp_full_match(j.merchant_id, 'M[0-9]{{6}}')
                 THEN TRY_CAST(substr(j.merchant_id, 2) AS INTEGER) END AS merchant_id,
            CASE WHEN j.amt IS NOT NULL AND j.amount_paise IS NOT NULL AND j.amt <> j.amount_paise THEN NULL
                 WHEN regexp_full_match(coalesce(j.amount_paise, j.amt), {INT_RE})
                 THEN TRY_CAST(coalesce(j.amount_paise, j.amt) AS BIGINT) END AS amount_paise,
            CASE WHEN j.event_time IS NOT NULL THEN
                      CASE WHEN regexp_full_match(j.event_time, {ISO_RE})
                           THEN epoch_ms(TRY_CAST(j.event_time AS TIMESTAMPTZ)) END
                 WHEN regexp_full_match(j.ts, {INT_RE}) THEN TRY_CAST(j.ts AS BIGINT) END AS event_ms
        FROM stg_raw""")
    con.execute("DROP TABLE stg_raw")


def _stage_parquet(con, path: Path) -> None:
    cols = {r[0] for r in con.execute(
        f"DESCRIBE SELECT * FROM read_parquet('{path.as_posix()}')").fetchall()}

    def col(name: str, typ: str) -> str:
        return f"TRY_CAST(t.{name} AS {typ})" if name in cols else f"NULL::{typ}"

    a1, a2 = col("amt", "DOUBLE"), col("amount_paise", "DOUBLE")
    amount = f"coalesce({a2}, {a1})"
    et = col("event_time", "VARCHAR")
    con.execute(f"""
        CREATE OR REPLACE TEMP TABLE stg AS
        SELECT t.file_row_number + 1 AS line_no, to_json(t)::VARCHAR AS raw, false AS bad_json,
            {col('event_id', 'BIGINT')} AS event_id,
            {col('txn_id', 'BIGINT')} AS txn_id,
            CASE upper({col('kind', 'VARCHAR')}) WHEN 'PAYMENT' THEN 0 WHEN 'REFUND' THEN 1 END::UTINYINT AS kind,
            CASE WHEN regexp_full_match({col('merchant_id', 'VARCHAR')}, 'M[0-9]{{6}}')
                 THEN TRY_CAST(substr({col('merchant_id', 'VARCHAR')}, 2) AS INTEGER) END AS merchant_id,
            CASE WHEN {a1} IS NOT NULL AND {a2} IS NOT NULL AND {a1} <> {a2} THEN NULL
                 WHEN {amount} = floor({amount}) AND {amount} < 1e15 AND {amount} > -1e15
                 THEN TRY_CAST({amount} AS BIGINT) END AS amount_paise,
            CASE WHEN {et} IS NOT NULL THEN
                      CASE WHEN regexp_full_match({et}, {ISO_RE})
                           THEN epoch_ms(TRY_CAST({et} AS TIMESTAMPTZ)) END
                 ELSE {col('ts', 'BIGINT')} END AS event_ms
        FROM read_parquet('{path.as_posix()}', file_row_number=true) t""")


REASON = f"""CASE
    WHEN bad_json THEN 'bad_json'
    WHEN event_id IS NULL THEN 'missing_event_id'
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


def ingest_file(con, cfg: Config, path: Path, index: int) -> dict:
    t0 = time.time()
    steps: dict[str, float] = {}
    last = [time.perf_counter()]

    def mark(name: str) -> None:
        now = time.perf_counter()
        steps[name] = round(now - last[0], 3)
        last[0] = now

    size = path.stat().st_size
    digest = sha256_of(path)
    if path.name.endswith(".parquet"):
        _stage_parquet(con, path)
    else:
        _stage_ndjson(con, path)
    mark("hash_and_stage")
    _crash(cfg, "after_stage", index)

    lines = con.execute("SELECT count(*) FROM stg").fetchone()[0]
    file_id = con.execute("SELECT coalesce(max(file_id), 0) + 1 FROM files").fetchone()[0]

    con.execute("BEGIN")
    try:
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
        con.execute(f"""CREATE OR REPLACE TEMP TABLE pay AS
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

        # 5. refunds: the new ones, plus waiting ones whose payment has just arrived
        con.execute(f"""CREATE OR REPLACE TEMP TABLE ref AS
            SELECT r.event_id, r.txn_id, r.kind, r.merchant_id, r.amount_paise, r.event_ms, r.settle_date,
                   r.was_pending, p.event_id IS NOT NULL AS has_parent,
                   p.merchant_id AS p_merchant, p.amount_paise AS p_amount
            FROM (SELECT {ROW}, settle_date, false AS was_pending FROM fresh WHERE kind = 1
                  UNION ALL
                  SELECT {ROW}, settle_date, true FROM pending_refunds
                  WHERE txn_id IN (SELECT txn_id FROM new_pay)) r
            LEFT JOIN (SELECT event_id, txn_id, merchant_id, amount_paise FROM events WHERE kind = 0) p
              ON p.txn_id = r.txn_id""")
        # A refund is booked only while all booked refunds on its payment stay within the
        # payment amount. Order: files in name order; inside one file, by time then id.
        cand = con.execute("""
            SELECT r.event_id, r.amount_paise, r.p_amount, coalesce(a.booked, 0) AS booked,
                   r.txn_id
            FROM ref r LEFT JOIN (
                SELECT txn_id, sum(amount_paise) AS booked FROM events
                WHERE kind = 1 AND txn_id IN (SELECT txn_id FROM ref) GROUP BY txn_id) a USING (txn_id)
            WHERE r.has_parent AND r.merchant_id = r.p_merchant
            ORDER BY r.txn_id, r.event_ms, r.event_id""").fetchnumpy()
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
        # 6. settlement totals move by exactly what this file added
        con.execute("""INSERT INTO settlement
            SELECT settle_date, merchant_id,
                   count(*) FILTER (kind = 0), coalesce(sum(amount_paise) FILTER (kind = 0), 0)::BIGINT,
                   count(*) FILTER (kind = 1), coalesce(sum(amount_paise) FILTER (kind = 1), 0)::BIGINT
            FROM (SELECT settle_date, merchant_id, kind, amount_paise FROM new_pay
                  UNION ALL SELECT settle_date, merchant_id, kind, amount_paise FROM new_ref)
            GROUP BY settle_date, merchant_id
            ON CONFLICT (settle_date, merchant_id) DO UPDATE SET
                payments_count = payments_count + excluded.payments_count,
                payments_paise = payments_paise + excluded.payments_paise,
                refunds_count = refunds_count + excluded.refunds_count,
                refunds_paise = refunds_paise + excluded.refunds_paise""")

        mark("settlement")
        # 7. every line of the file must be accounted for, or nothing is saved
        n_pay, rej_pay = con.execute(
            "SELECT count(*) FILTER (rn = 1 AND NOT taken), count(*) FILTER (rn > 1 OR taken) FROM pay").fetchone()
        r_new_ok, r_new_pend, r_new_rej, r_res_ok, r_res_rej = con.execute("""
            SELECT count(*) FILTER (NOT was_pending AND status = 'accepted'),
                   count(*) FILTER (NOT was_pending AND status = 'pending'),
                   count(*) FILTER (NOT was_pending AND status NOT IN ('accepted', 'pending')),
                   count(*) FILTER (was_pending AND status = 'accepted'),
                   count(*) FILTER (was_pending AND status NOT IN ('accepted', 'pending'))
            FROM ref_s""").fetchone()
        accounted = bad + dups + clashes + n_pay + rej_pay + r_new_ok + r_new_pend + r_new_rej
        if accounted != lines:
            raise InvariantBroken(f"{path.name}: {lines} lines but {accounted} accounted for")

        stat = {"file": path.name, "lines": lines, "bad": bad, "duplicates": dups, "conflicts": clashes,
                "payments": n_pay, "refunds": r_new_ok + r_res_ok, "pending": r_new_pend,
                "rejected": rej_pay + r_new_rej + r_res_rej, "resolved": r_res_ok + r_res_rej}
        mark("accounting")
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
    """Ingest every landing file that is not already in the ledger."""
    con = connect(cfg)
    try:
        done = {n: (s, b) for n, s, b in con.execute("SELECT name, sha256, bytes FROM files").fetchall()}
        out = []
        for index, path in enumerate(landing_files(cfg.landing)):
            if path.name in done:
                sha, size = done[path.name]
                if path.stat().st_size != size or (cfg.verify_hashes and sha256_of(path) != sha):
                    raise FileChanged(f"{path.name} was already ingested but its content has changed")
                continue
            stat = ingest_file(con, cfg, path, index)
            out.append(stat)
            if not cfg.quiet:
                print(f"  {stat['file']}: {stat['lines']:,} lines, +{stat['payments']:,} pay, "
                      f"+{stat['refunds']:,} ref, {stat['duplicates']:,} dup, {stat['bad']:,} bad, "
                      f"{stat['seconds']}s", flush=True)
        return out
    finally:
        con.close()
