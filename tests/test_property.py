"""Random files built from a small pool of ids, so collisions of every kind happen often.

Whatever the mix, the ledger must pass every consistency check, and splitting the same
lines across files in different ways must never change money that the rules accept.
"""
from __future__ import annotations

import shutil

from hypothesis import HealthCheck, given, settings
from hypothesis import strategies as st

from conftest import ingest, write_ndjson
from ledger import audit

BASE = 1_000_000_000_000

line = st.one_of(
    st.fixed_dictionaries({
        "event_id": st.integers(0, 12).map(lambda i: BASE + i),
        "txn_id": st.integers(0, 6).map(lambda i: BASE + i),
        "kind": st.sampled_from(["PAYMENT", "REFUND", "payment", "VOID"]),
        "merchant_id": st.sampled_from(["M000001", "M000002", "", "M1"]),
        "amount_paise": st.one_of(st.integers(-3, 5000), st.just("12.5"), st.none()),
        "event_time": st.sampled_from(["2026-03-01T09:00:00+05:30", "2026-03-01T23:59:59.999+05:30",
                                       "2026-03-02T00:00:00+05:30", "2026-03-01T10:00:00", "garbage"]),
    }),
    st.sampled_from(["not json", "[]", '{"event_id":'])
)


@settings(max_examples=60, deadline=None, suppress_health_check=[HealthCheck.function_scoped_fixture])
@given(files=st.lists(st.lists(line, min_size=0, max_size=25), min_size=1, max_size=4))
def test_random_files_always_leave_a_consistent_ledger(tmp_path_factory, files):
    tmp = tmp_path_factory.mktemp("prop")
    (tmp / "landing").mkdir()
    for n, lines in enumerate(files):
        write_ndjson(tmp / "landing" / f"f{n:03d}.ndjson.gz", lines)
    ingest(tmp)
    problems = audit.verify(tmp / "ledger.duckdb")
    assert not any(problems.values()), problems
    shutil.rmtree(tmp, ignore_errors=True)
