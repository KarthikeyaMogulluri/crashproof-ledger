"""The ledger must agree with the independent bank file, whatever happens to the run."""
from __future__ import annotations

import shutil

import pytest

from conftest import build, cli_run, counts_from_ledger, ingest, truth
from ledger import audit


def test_every_counter_matches_the_independent_truth(clean_world):
    want = truth(clean_world)["counts"]
    got = counts_from_ledger(clean_world / "ledger.duckdb")
    assert {k: got.get(k, 0) for k in want} == want


def test_settlement_matches_bank_file_to_the_paisa(clean_world):
    r = audit.reconcile(clean_world / "ledger.duckdb", clean_world / "truth" / "settlement.csv")
    assert r["rows_only_in_ledger"] == r["rows_only_in_bank_file"] == r["rows_with_different_amounts"] == 0
    assert r["rows_compared"] > 0
    assert r["bank_net_paise"] == r["ledger_net_paise"] == truth(clean_world)["totals"]["net_paise"]


def test_all_consistency_checks_are_zero(clean_world):
    problems = audit.verify(clean_world / "ledger.duckdb")
    assert len(problems) == 12 and not any(problems.values()), problems


def test_running_again_changes_nothing(tmp_path, clean_world):
    shutil.copytree(clean_world, tmp_path / "w")
    w = tmp_path / "w"
    before = audit.digest(w / "ledger.duckdb")
    assert ingest(w) == []
    assert audit.digest(w / "ledger.duckdb") == before


def test_parquet_landing_gives_the_same_answer(tmp_path):
    w = build(tmp_path, fmt="parquet")
    ingest(w)
    want = truth(w)["counts"]
    got = counts_from_ledger(w / "ledger.duckdb")
    assert {k: got.get(k, 0) for k in want} == want
    r = audit.reconcile(w / "ledger.duckdb", w / "truth" / "settlement.csv")
    assert r["rows_with_different_amounts"] == r["rows_only_in_bank_file"] == r["rows_only_in_ledger"] == 0


def test_whole_file_redelivered_under_new_name_adds_no_money(clean_world):
    # the clean world was generated with file 2 delivered twice; the truth counts its lines
    # as duplicates, and the reconciliation above already proves no money was added.
    files = audit.report(clean_world / "ledger.duckdb")["files"]
    assert files == 7  # 6 files + 1 redelivery


def test_a_changed_file_with_an_old_name_is_recorded_not_booked_and_does_not_stop_the_run(tmp_path, clean_world):
    shutil.copytree(clean_world, tmp_path / "w")
    w = tmp_path / "w"
    before = audit.digest(w / "ledger.duckdb")
    victim = sorted((w / "landing").iterdir())[0]
    with open(victim, "ab") as f:
        f.write(b"\x00extra")
    assert ingest(w) == []
    after = audit.digest(w / "ledger.duckdb")
    assert {k: v for k, v in after.items() if k != "rejected_files"} ==            {k: v for k, v in before.items() if k != "rejected_files"}
    assert audit.report(w / "ledger.duckdb")["rejected_files"] == {"changed_after_ingest": 1}
    ingest(w)  # recorded once, not on every run
    assert audit.report(w / "ledger.duckdb")["rejected_files"] == {"changed_after_ingest": 1}


def test_half_written_tmp_files_are_ignored(tmp_path, clean_world):
    shutil.copytree(clean_world, tmp_path / "w")
    w = tmp_path / "w"
    (w / "landing" / "events_99999.ndjson.gz.tmp").write_bytes(b"\x1f\x8b garbage")
    assert ingest(w) == []


CRASH_POINTS = ["after_stage", "in_txn_after_events", "in_txn_before_commit", "after_commit"]


@pytest.mark.parametrize("point", CRASH_POINTS)
def test_hard_kill_at_each_point_then_restart_gives_identical_ledger(tmp_path, clean_world, point):
    w = tmp_path / "w"
    shutil.copytree(clean_world / "landing", w / "landing")
    shutil.copytree(clean_world / "truth", w / "truth")
    code = cli_run(w, "crash.duckdb", {"LEDGER_CRASH_AT": point, "LEDGER_CRASH_FILE": "3"})
    assert code == 137, "the process should have been killed"
    assert cli_run(w, "crash.duckdb") == 0
    assert audit.digest(w / "crash.duckdb") == audit.digest(clean_world / "ledger.duckdb")


def test_an_error_inside_the_transaction_leaves_no_trace(tmp_path, clean_world, monkeypatch):
    w = tmp_path / "w"
    shutil.copytree(clean_world / "landing", w / "landing")
    import ledger.pipeline as p

    ingest_calls = {"n": 0}
    real = p._crash

    def boom(cfg, point, index):
        if point == "in_txn_before_commit" and index == 2:
            ingest_calls["n"] += 1
            raise RuntimeError("disk full (simulated)")
        return real(cfg, point, index)

    monkeypatch.setattr(p, "_crash", boom)
    with pytest.raises(RuntimeError):
        ingest(w)
    after_fail = audit.digest(w / "ledger.duckdb")
    assert after_fail["files"][0] == 2  # files 0 and 1 committed, file 2 left nothing behind

    monkeypatch.setattr(p, "_crash", real)
    ingest(w)
    assert audit.digest(w / "ledger.duckdb") == audit.digest(clean_world / "ledger.duckdb")


def test_kill_before_the_tables_exist_leaves_a_readable_empty_ledger(tmp_path, clean_world):
    w = tmp_path / "w"
    shutil.copytree(clean_world / "landing", w / "landing")
    assert cli_run(w, "early.duckdb", {"LEDGER_CRASH_AT": "before_schema"}) == 137
    assert (w / "early.duckdb").exists()
    assert not any(audit.verify(w / "early.duckdb").values())
    assert audit.report(w / "early.duckdb")["files"] == 0
    assert cli_run(w, "early.duckdb") == 0
    assert audit.digest(w / "early.duckdb") == audit.digest(clean_world / "ledger.duckdb")
