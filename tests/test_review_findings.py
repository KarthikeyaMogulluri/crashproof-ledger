"""One test per problem found by the outside review.

Run against the code before the fixes (commit 5e29ae2), 29 of these 32 cases failed. The 3
that passed are deliberate boundary checks (+14:00 and -12:00 are real offsets and must keep
working; a Parquet DOUBLE time was already refused).
"""
from __future__ import annotations

import gzip
import json
import shutil

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import ledger.pipeline as pipeline
from conftest import ingest, write_ndjson
from ledger import audit
from ledger.pipeline import InvariantBroken

BASE = 1_000_000_000_000
T = "2026-01-10T10:00:00.000+05:30"


def pay(i, amt=1000, t=T, **kw):
    return {"event_id": BASE + i, "txn_id": BASE + i, "kind": "PAYMENT", "merchant_id": "M000001",
            "amount_paise": amt, "event_time": t, **kw}


def ref(i, parent, amt, t=T):
    return {"event_id": BASE + i, "txn_id": BASE + parent, "kind": "REFUND", "merchant_id": "M000001",
            "amount_paise": amt, "event_time": t}


def raw_file(path, data: bytes):
    path.write_bytes(data)


def line(d) -> bytes:
    return json.dumps(d).encode()


def q(db, sql):
    con = duckdb.connect(str(db), read_only=True)
    try:
        return con.execute(sql).fetchall()
    finally:
        con.close()


def reasons(db):
    return dict(q(db, "SELECT reason, count(*) FROM quarantine GROUP BY 1"))


@pytest.fixture
def landing(tmp_path):
    (tmp_path / "landing").mkdir()
    return tmp_path


# 1 ---------------------------------------------------------------- file names are data
def test_a_file_name_is_never_run_as_sql(landing):
    write_ndjson(landing / "landing" / "a.ndjson.gz", [pay(1, amt=5000)])
    ingest(landing)
    evil = "b'); DELETE FROM events; DELETE FROM settlement; SELECT ('.ndjson"
    raw_file(landing / "landing" / evil, line(pay(2, amt=700)))
    raw_file(landing / "landing" / "o'brien.ndjson", line(pay(3, amt=300)))
    ingest(landing)
    db = landing / "ledger.duckdb"
    assert q(db, "SELECT count(*), sum(amount_paise) FROM events") == [(3, 6000)]
    assert not any(audit.verify(db).values())


# 2 ---------------------------------------------------- one bad file never blocks the rest
@pytest.mark.parametrize("name,data,where", [
    ("b.ndjson", line(pay(2)) + b"\n" + b'{"x":"' + b"y" * 1_100_000 + b'"}', "line_too_long"),
    ("b.ndjson", line(pay(2)) + b'\n{"event_id":"1\x1f2"}', "bad_json"),
    ("b.ndjson", line(pay(2)) + b'\n{"merchant_id":"caf\xe9"}', "bad_encoding"),
    ("b.ndjson", bytes(range(256)) * 50, "bad_encoding"),
    ("b.ndjson.gz", b"this is not gzip", "file"),
])
def test_a_bad_file_or_line_is_set_aside_and_later_files_still_book(landing, name, data, where):
    write_ndjson(landing / "landing" / "a.ndjson.gz", [pay(1)])
    raw_file(landing / "landing" / name, data)
    write_ndjson(landing / "landing" / "c.ndjson.gz", [pay(3)])
    ingest(landing)
    ingest(landing)  # and again: still no error, nothing booked twice
    db = landing / "ledger.duckdb"
    booked = {e for (e,) in q(db, "SELECT event_id - 1000000000000 FROM events")}
    assert {1, 3} <= booked
    if where == "file":
        assert audit.report(db)["rejected_files"] == {"unreadable": 1}
    else:
        assert where in reasons(db)
    assert not any(audit.verify(db).values())


def test_a_parquet_column_named_like_a_duckdb_option_is_harmless(landing):
    t = pa.table({"event_id": [str(BASE + 1)], "txn_id": [str(BASE + 1)], "kind": ["PAYMENT"],
                  "merchant_id": ["M000001"], "amount_paise": [1000], "event_time": [T],
                  "file_row_number": [99]})
    pq.write_table(t, landing / "landing" / "a.parquet")
    ingest(landing)
    assert audit.report(landing / "ledger.duckdb")["payments"] == 1


def test_settlement_totals_cannot_overflow(landing):
    big = 999_999_999_999_999  # the largest amount the rules allow
    write_ndjson(landing / "landing" / "a.ndjson.gz", [pay(i, amt=big) for i in range(1, 6001)])
    write_ndjson(landing / "landing" / "b.ndjson.gz", [pay(i, amt=big) for i in range(6001, 12001)])
    ingest(landing)
    db = landing / "ledger.duckdb"
    assert q(db, "SELECT sum(payments_paise) FROM settlement") == [(12000 * big,)]
    assert 12000 * big > 2**63  # more than a 64-bit total could hold
    assert not any(audit.verify(db).values())


# 3 ------------------------------------------------- Parquet obeys the same money rules
def write_pq(path, **cols):
    n = len(next(iter(cols.values())))
    base = {"event_id": [str(BASE + i) for i in range(1, n + 1)],
            "txn_id": [str(BASE + i) for i in range(1, n + 1)],
            "kind": ["PAYMENT"] * n, "merchant_id": ["M000001"] * n,
            "amount_paise": [1000] * n, "event_time": [T] * n}
    base.update(cols)
    pq.write_table(pa.table(base), path)


def test_parquet_text_amounts_follow_the_digit_rule(landing):
    write_pq(landing / "landing" / "a.parquet", amount_paise=["1e3", " 7", "12.0", "1_000", "0012"])
    ingest(landing)
    assert reasons(landing / "ledger.duckdb") == {"bad_amount": 4}


@pytest.mark.parametrize("col,values,reason", [
    ("amount_paise", pa.array([True, False]), "bad_amount"),
    ("amount_paise", pa.array([1000.0, 12.5]), "bad_amount"),
    ("event_id", pa.array([1000000000001.4, 1000000000001.6]), "bad_event_id"),
    ("event_id", pa.array([" 1000000000001", "+1000000000002"]), "bad_event_id"),
    ("event_time", pa.array([1768069799999.7, 1.0]), "bad_time"),
])
def test_parquet_never_rounds_or_coerces(landing, col, values, reason):
    write_pq(landing / "landing" / "a.parquet", **{col: values})
    ingest(landing)
    db = landing / "ledger.duckdb"
    assert reasons(db) == {reason: 2}
    assert audit.report(db)["payments"] == 0


def test_native_parquet_timestamps_need_a_zone(landing):
    zoned = pa.array([1768069799999999], pa.timestamp("us", "UTC"))  # 23:59:59.999999 IST, 10 Jan
    naive = pa.array([1768069799999999], pa.timestamp("us"))
    write_pq(landing / "landing" / "a.parquet", event_time=zoned)
    write_pq(landing / "landing" / "b.parquet", event_time=naive,
             event_id=[str(BASE + 2)], txn_id=[str(BASE + 2)])
    ingest(landing)
    db = landing / "ledger.duckdb"
    assert q(db, "SELECT CAST(settle_date AS VARCHAR) FROM events") == [("2026-01-10",)]
    assert reasons(db) == {"bad_time": 1}


# 4 --------------------------------------------------------------------- time edges
@pytest.mark.parametrize("t,day", [
    ("2026-01-10T23:59:59.9999+05:30", "2026-01-10"),     # rounds DOWN, never to the next day
    ("2026-01-10T23:59:59.999999+05:30", "2026-01-10"),
    ("2026-01-10T10:00:00.9999999+05:30", None),           # finer than a microsecond: refused
    ("2026-01-10T10:00:00+99:99", None),
    ("2026-01-10T10:00:00+24:00", None),
    ("2026-01-10T10:00:00+15:00", None),
    ("2026-01-10T20:00:00+14:00", "2026-01-10"),
    ("2026-01-10T10:00:00-12:00", "2026-01-11"),
])
def test_time_edges(landing, t, day):
    write_ndjson(landing / "landing" / "a.ndjson.gz", [pay(1, t=t)])
    ingest(landing)
    db = landing / "ledger.duckdb"
    got = q(db, "SELECT CAST(settle_date AS VARCHAR) FROM events")
    assert got == ([(day,)] if day else [])
    if day is None:
        assert reasons(db) == {"bad_time": 1}


# 5 ------------------------------------------------- refunds in true arrival order
def test_a_refund_that_waited_keeps_its_place_in_line(landing):
    write_ndjson(landing / "landing" / "f0.ndjson.gz", [ref(30, 1, 700, t="2026-01-10T18:00:00+05:30")])
    write_ndjson(landing / "landing" / "f1.ndjson.gz", [pay(1, amt=1000), ref(31, 1, 700, t="2026-01-10T09:00:00+05:30")])
    ingest(landing)
    db = landing / "ledger.duckdb"
    assert q(db, "SELECT event_id - 1000000000000 FROM events WHERE kind = 1") == [(30,)]
    assert q(db, "SELECT event_id - 1000000000000, reason FROM rejected_events") == [(31, "refund_exceeds_payment")]


# 6 ------------------------------------- the commit check reads the real tables
@pytest.mark.parametrize("tamper", [
    "INSERT INTO events SELECT * FROM events LIMIT 1",                 # a row written twice
    "DELETE FROM quarantine WHERE rowid IN (SELECT max(rowid) FROM quarantine)",  # a row dropped
    "UPDATE settlement SET payments_paise = payments_paise + 1 WHERE rowid IN (SELECT min(rowid) FROM settlement)",
])
def test_a_dropped_or_doubled_row_stops_the_commit(landing, monkeypatch, tamper):
    write_ndjson(landing / "landing" / "a.ndjson.gz", [pay(1), pay(2), "not json"])
    write_ndjson(landing / "landing" / "b.ndjson.gz", [pay(3), "also not json"])
    monkeypatch.setattr(pipeline, "_tamper", None)
    ingest(landing)
    before = audit.digest(landing / "ledger.duckdb")
    write_ndjson(landing / "landing" / "c.ndjson.gz", [pay(4), "still not json"])
    monkeypatch.setattr(pipeline, "_tamper", lambda con: con.execute(tamper))
    with pytest.raises(InvariantBroken):
        ingest(landing)
    assert audit.digest(landing / "ledger.duckdb") == before  # rolled back, nothing kept


# 7 -------------------------------------------- the same id is valid in both formats
def test_a_long_id_means_the_same_thing_in_parquet_and_ndjson(landing):
    long_id = str(10**15 + 7)  # 16 digits
    write_pq(landing / "landing" / "a.parquet", event_id=[long_id], txn_id=[long_id])
    write_ndjson(landing / "landing" / "b.ndjson.gz",
                 [{**pay(0), "event_id": long_id, "txn_id": long_id},
                  {**ref(99, 0, 100), "txn_id": long_id}])
    ingest(landing)
    r = audit.report(landing / "ledger.duckdb")
    assert (r["payments"], r["refunds"], r["duplicates"], r["quarantined"]) == (1, 1, 1, {})


def test_an_id_too_big_for_64_bits_is_refused_cleanly(landing):
    write_ndjson(landing / "landing" / "a.ndjson.gz", [{**pay(1), "event_id": str(2**63)}, pay(2)])
    ingest(landing)
    assert reasons(landing / "ledger.duckdb") == {"bad_event_id": 1}


# 8 -------------------------------------------------- nothing is silently ignored
def test_unknown_names_are_recorded_and_known_ones_are_case_insensitive(landing):
    lnd = landing / "landing"
    raw_file(lnd / "a.NDJSON", line(pay(1)))
    with gzip.open(lnd / "b.ndjson.GZ", "wb") as f:
        f.write(line(pay(2)))
    raw_file(lnd / "c.jsonl", line(pay(3)))
    raw_file(lnd / "d.json", line(pay(4)))
    (lnd / "sub").mkdir()
    raw_file(lnd / "sub" / "e.ndjson", line(pay(5)))
    raw_file(lnd / "f.ndjson.tmp", line(pay(6)))
    ingest(landing)
    db = landing / "ledger.duckdb"
    assert audit.report(db)["payments"] == 3
    assert sorted(q(db, "SELECT name, detail FROM rejected_files")) == [
        ("d.json", "unknown extension"), ("sub", "folder")]


# 9 ---------------------------------------------------- duplicate keys in one object
def test_a_line_with_a_repeated_key_is_quarantined(landing):
    raw_file(landing / "landing" / "a.ndjson",
             b'{"event_id":"1000000000001","txn_id":"1000000000001","kind":"PAYMENT","merchant_id":"M000001",'
             b'"amount_paise":"100","amount_paise":"999999","event_time":"2026-01-10T10:00:00+05:30"}\n'
             + line(pay(2)))
    ingest(landing)
    db = landing / "ledger.duckdb"
    assert reasons(db) == {"duplicate_key": 1}
    assert audit.report(db)["payments"] == 1


# 10 ------------------------------------------- a renamed copy is not booked again
def test_a_renamed_copy_of_a_booked_file_is_skipped(landing):
    write_ndjson(landing / "landing" / "a.ndjson.gz", [pay(1), pay(1, amt=5), "junk"])
    ingest(landing)
    before = audit.digest(landing / "ledger.duckdb")
    shutil.copy(landing / "landing" / "a.ndjson.gz", landing / "landing" / "z_renamed.ndjson.gz")
    ingest(landing)
    after = audit.digest(landing / "ledger.duckdb")
    assert {k: v for k, v in after.items() if k != "rejected_files"} == \
           {k: v for k, v in before.items() if k != "rejected_files"}
    assert q(landing / "ledger.duckdb", "SELECT name, reason, detail FROM rejected_files") == [
        ("z_renamed.ndjson.gz", "same_content_as", "a.ndjson.gz")]
