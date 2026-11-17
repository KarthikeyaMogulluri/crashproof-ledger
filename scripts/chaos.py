"""Kill the pipeline at random moments, again and again, and check what is left.

Each trial starts with an empty ledger and the same landing files. The pipeline is
started, and a timer hard-kills it (TerminateProcess on Windows, SIGKILL elsewhere) at a
random moment. After every kill the half-finished ledger is opened and must pass every
consistency check. Then the pipeline is started again, and killed again, until one run
finishes on its own. The final ledger must be identical to a run that was never killed.

    python scripts/chaos.py --trials 40 --rows 400000 --files 16
"""
from __future__ import annotations

import argparse
import json
import random
import shutil
import subprocess
import sys
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ledger import audit  # noqa: E402
from ledger.gen import generate  # noqa: E402


def after_kill(fn, db: Path, tries: int = 40):
    """Windows can keep a killed process's file locked for a moment (and virus scanners
    open new files). Wait for the lock to clear instead of mistaking it for a ledger fault."""
    import duckdb
    for i in range(tries):
        try:
            return fn(db)
        except duckdb.IOException:
            if i == tries - 1:
                raise
            time.sleep(0.25)


def start(db: Path, landing: Path) -> subprocess.Popen:
    return subprocess.Popen([sys.executable, "-m", "ledger", "run", "--db", str(db), "--landing",
                             str(landing), "--quiet", "--memory-limit", "512MB", "--threads", "4"],
                            cwd=ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--work", type=Path, default=ROOT / "data" / "chaos")
    ap.add_argument("--trials", type=int, default=40)
    ap.add_argument("--rows", type=int, default=400_000)
    ap.add_argument("--files", type=int, default=16)
    ap.add_argument("--seed", type=int, default=2026)
    a = ap.parse_args()

    rnd = random.Random(a.seed)
    shutil.rmtree(a.work, ignore_errors=True)
    world = a.work / "world"
    generate(world, a.rows, a.files, 10, 1000, a.seed, "ndjson", redeliver=3, quiet=True)

    t0 = time.time()
    ref = a.work / "reference.duckdb"
    p = start(ref, world / "landing")
    assert p.wait() == 0, p.stderr.read().decode()
    clean_seconds = time.time() - t0
    want = audit.digest(ref)
    bank = audit.reconcile(ref, world / "truth" / "settlement.csv")
    assert bank["rows_with_different_amounts"] == bank["rows_only_in_bank_file"] == bank["rows_only_in_ledger"] == 0

    log = {"clean_run_seconds": round(clean_seconds, 2), "trials": [], "kills": 0,
           "intermediate_states_checked": 0, "intermediate_states_inconsistent": 0,
           "final_states_identical": 0, "files_done_at_kill": []}
    for trial in range(a.trials):
        db = a.work / f"t{trial:03d}.duckdb"
        kills = 0
        while True:
            p = start(db, world / "landing")
            delay = rnd.uniform(0.05, clean_seconds * 1.1)
            try:
                code = p.wait(timeout=delay)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
                kills += 1
                if db.exists():
                    problems = after_kill(audit.verify, db)
                    log["intermediate_states_checked"] += 1
                    if any(problems.values()):
                        log["intermediate_states_inconsistent"] += 1
                        print(f"trial {trial}: INCONSISTENT after kill {kills}: {problems}", flush=True)
                    log["files_done_at_kill"].append(after_kill(audit.report, db)["files"])
                continue
            if code != 0:
                print(p.stderr.read().decode()[-2000:])
                raise SystemExit(f"trial {trial}: run failed with exit code {code}")
            break
        same = audit.digest(db) == want
        log["final_states_identical"] += same
        log["kills"] += kills
        log["trials"].append({"trial": trial, "kills": kills, "identical": same})
        print(f"trial {trial:3d}: {kills} kills, final ledger identical: {same}", flush=True)
        for f in a.work.glob(f"t{trial:03d}.duckdb*"):
            f.unlink()

    spread = sorted(set(log["files_done_at_kill"]))
    log["distinct_progress_points_killed_at"] = len(spread)
    summary = {k: v for k, v in log.items() if k not in ("trials", "files_done_at_kill")}
    print(json.dumps(summary, indent=2))
    (ROOT / "docs").mkdir(exist_ok=True)
    (ROOT / "docs" / "chaos-result.json").write_text(json.dumps(log, indent=2))
    ok = log["final_states_identical"] == a.trials and log["intermediate_states_inconsistent"] == 0
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
