"""Hand-made files that each contain one specific trap."""
from __future__ import annotations

import duckdb

from conftest import ingest, write_ndjson
from ledger import audit

BASE = 1_000_000_000_000
T = "2026-01-10T10:00:00.000+05:30"


def pay(i, amt=1000, merchant="M000001", t=T, **kw):
    return {"event_id": BASE + i, "txn_id": BASE + i, "kind": "PAYMENT", "merchant_id": merchant,
            "amount_paise": amt, "event_time": t, **kw}


def ref(i, parent, amt=100, merchant="M000001", t=T):
    return {"event_id": BASE + i, "txn_id": BASE + parent, "kind": "REFUND", "merchant_id": merchant,
            "amount_paise": amt, "event_time": t}


def land(tmp, *files):
    (tmp / "landing").mkdir()
    for n, lines in enumerate(files):
        write_ndjson(tmp / "landing" / f"f{n:03d}.ndjson.gz", lines)
    ingest(tmp)
    return tmp / "ledger.duckdb"


def reasons(db):
    con = duckdb.connect(str(db), read_only=True)
    out = dict(con.execute("SELECT reason, count(*) FROM quarantine GROUP BY 1").fetchall())
    con.close()
    return out


def test_text_amounts_are_never_rounded(tmp_path):
    # DuckDB would turn the text '12.5' into 13 if cast directly. A paisa must never appear or vanish.
    db = land(tmp_path, [pay(1, amt="12.5"), pay(2, amt="1e3"), pay(3, amt=" 7"), pay(4, amt=12.5),
                         pay(5, amt="0012"), pay(6, amt=-5), pay(7, amt=0), pay(8, amt=True)])
    assert reasons(db) == {"bad_amount": 7}
    assert audit.report(db)["payments"] == 1  # only "0012" (= 12 paise) is a valid whole number


def test_old_and_new_amount_fields_that_disagree_are_quarantined(tmp_path):
    db = land(tmp_path, [{**pay(1), "amt": 999}, {**pay(2), "amt": 1000}])
    assert reasons(db) == {"bad_amount": 1}
    assert audit.report(db)["payments"] == 1


def test_times_without_a_zone_or_impossible_times_are_quarantined(tmp_path):
    db = land(tmp_path, [pay(1, t="2026-01-10T10:00:00"), pay(2, t="2026-02-30T10:00:00+05:30"),
                         pay(3, t="10/01/2026"), pay(4, t="2026-01-10T10:00:00Z"), pay(5)])
    assert reasons(db) == {"bad_time": 3}


def test_settlement_day_is_the_indian_calendar_day(tmp_path):
    # 23:30 IST on 10 Jan is 18:00 UTC; 00:30 IST on 11 Jan is 19:00 UTC on 10 Jan
    db = land(tmp_path, [pay(1, t="2026-01-10T23:30:00+05:30"), pay(2, t="2026-01-11T00:30:00+05:30")])
    con = duckdb.connect(str(db), read_only=True)
    days = sorted(str(d) for (d,) in con.execute("SELECT settle_date FROM settlement").fetchall())
    con.close()
    assert days == ["2026-01-10", "2026-01-11"]


def test_refund_that_arrives_before_its_payment_waits_then_settles(tmp_path):
    db = land(tmp_path, [ref(2, parent=1, amt=300)], [pay(1, amt=1000)])
    r = audit.report(db)
    assert (r["payments"], r["refunds"], r["pending_refunds"]) == (1, 1, 0)
    con = duckdb.connect(str(db), read_only=True)
    assert con.execute("SELECT sum(payments_paise) - sum(refunds_paise) FROM settlement").fetchone()[0] == 700
    con.close()


def test_refund_rules(tmp_path):
    db = land(tmp_path, [pay(1, amt=1000), ref(2, 1, amt=1001), ref(3, 1, merchant="M000002"),
                         ref(4, 1, amt=1000), ref(5, parent=77)])
    r = audit.report(db)
    assert r["rejected"] == {"refund_exceeds_payment": 1, "refund_merchant_mismatch": 1}
    assert (r["refunds"], r["pending_refunds"]) == (1, 1)


def test_two_payments_cannot_share_a_transaction_id(tmp_path):
    second = {**pay(2), "txn_id": BASE + 1}
    db = land(tmp_path, [pay(1)], [second])
    assert audit.report(db)["rejected"] == {"duplicate_txn_id": 1}


def test_same_id_same_content_is_a_duplicate_but_different_content_is_a_conflict(tmp_path):
    db = land(tmp_path, [pay(1), pay(1), pay(2)], [pay(1), pay(2, amt=2000)])
    r = audit.report(db)
    assert (r["payments"], r["duplicates"], r["conflicts"]) == (2, 2, 1)
    con = duckdb.connect(str(db), read_only=True)
    # first writer wins: the 2000 paise version is kept aside, not booked
    assert con.execute("SELECT amount_paise FROM conflicts").fetchone()[0] == 2000
    assert con.execute("SELECT sum(payments_paise) FROM settlement").fetchone()[0] == 2000
    con.close()


def test_conflict_inside_one_file_is_decided_the_same_way_every_time(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    a = land(tmp_path / "a", [pay(1, amt=500), pay(1, amt=400)])
    b = land(tmp_path / "b", [pay(1, amt=400), pay(1, amt=500)])
    assert audit.digest(a)["settlement"] == audit.digest(b)["settlement"]


def test_garbage_lines_are_kept_verbatim(tmp_path):
    junk = ['{"event_id": 1, "kind":', "not json", "[1,2]", '"text"', "", "{} trailing"]
    db = land(tmp_path, [pay(1)] + junk)
    con = duckdb.connect(str(db), read_only=True)
    kept = [r for (r,) in con.execute("SELECT raw FROM quarantine ORDER BY line_no").fetchall()]
    con.close()
    assert kept[:4] == junk[:4] and kept[5] == junk[5]
    assert audit.verify(db)["lines_not_accounted_for"] == 0


def test_refunds_on_one_payment_can_never_add_up_to_more_than_it(tmp_path):
    t1, t2, t3 = "2026-01-10T10:00:00+05:30", "2026-01-10T11:00:00+05:30", "2026-01-10T12:00:00+05:30"
    db = land(tmp_path,
              [pay(1, amt=1000), ref(10, 1, amt=600, t=t1), ref(11, 1, amt=600, t=t2), ref(12, 1, amt=300, t=t3)],
              [ref(13, 1, amt=100, t=t1), ref(14, 1, amt=1, t=t1)])
    con = duckdb.connect(str(db), read_only=True)
    booked = [r for (r,) in con.execute(
        "SELECT event_id - 1000000000000 FROM events WHERE kind = 1 ORDER BY event_id").fetchall()]
    con.close()
    # 600 fits, the second 600 does not, 300 still fits (900), 100 fits (1000), 1 does not
    assert booked == [10, 12, 13]
    assert audit.report(db)["rejected"] == {"refund_exceeds_payment": 2}
    assert not any(audit.verify(db).values())


def test_inside_one_file_refunds_are_taken_in_time_order_not_line_order(tmp_path):
    early, late = "2026-01-10T09:00:00+05:30", "2026-01-10T18:00:00+05:30"
    db = land(tmp_path, [pay(1, amt=1000), ref(20, 1, amt=700, t=late), ref(21, 1, amt=700, t=early)])
    con = duckdb.connect(str(db), read_only=True)
    assert con.execute("SELECT event_id - 1000000000000 FROM events WHERE kind = 1").fetchall() == [(21,)]
    con.close()


def test_refund_waiting_for_its_payment_still_counts_toward_the_limit(tmp_path):
    db = land(tmp_path, [ref(30, 1, amt=800)], [pay(1, amt=1000), ref(31, 1, amt=800)])
    r = audit.report(db)
    assert (r["refunds"], r["rejected"]) == (1, {"refund_exceeds_payment": 1})
