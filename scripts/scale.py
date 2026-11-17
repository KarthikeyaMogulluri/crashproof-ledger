"""Measure the pipeline at growing sizes, on this machine, with a fixed memory budget.

For each size: generate the landing files, ingest them in a separate process while
sampling its memory, then run every consistency check and the bank-file reconciliation.
Results go to docs/scale-results.json and are printed as a table.

    python scripts/scale.py --sizes 1000000 10000000 --memory-limit 1GB
"""
from __future__ import annotations

import argparse
import json
import platform
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

import duckdb
import psutil

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ledger import audit  # noqa: E402
from ledger.gen import generate  # noqa: E402


def dir_bytes(p: Path) -> int:
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())


def run_measured(cmd: list[str]) -> tuple[int, float, int]:
    """Run a command; return (exit code, seconds, peak resident memory of the process tree)."""
    t0 = time.time()
    p = subprocess.Popen(cmd, cwd=ROOT)
    peak = 0
    done = threading.Event()

    def sample():
        nonlocal peak
        proc = psutil.Process(p.pid)
        while not done.is_set():
            try:
                rss = proc.memory_info().rss + sum(c.memory_info().rss for c in proc.children(recursive=True))
                peak = max(peak, rss)
            except psutil.Error:
                pass
            time.sleep(0.1)

    th = threading.Thread(target=sample, daemon=True)
    th.start()
    code = p.wait()
    done.set()
    th.join()
    return code, time.time() - t0, peak


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sizes", type=int, nargs="+", default=[1_000_000, 10_000_000])
    ap.add_argument("--rows-per-file", type=int, default=500_000)
    ap.add_argument("--memory-limit", default="1GB")
    ap.add_argument("--threads", type=int, default=4)
    ap.add_argument("--work", type=Path, default=ROOT / "data" / "scale")
    ap.add_argument("--keep", action="store_true", help="keep the data after measuring")
    a = ap.parse_args()

    out_path = ROOT / "docs" / "scale-results.json"
    results = json.loads(out_path.read_text()) if out_path.exists() else {"runs": []}
    vm = psutil.virtual_memory()
    results["machine"] = {"cpu": platform.processor(), "logical_cores": psutil.cpu_count(),
                          "ram_gb": round(vm.total / 2**30, 1), "os": platform.platform()}

    for n in a.sizes:
        files = max(2, n // a.rows_per_file)
        w = a.work / f"n{n}"
        shutil.rmtree(w, ignore_errors=True)
        print(f"\n== {n:,} events in {files} files", flush=True)
        t0 = time.time()
        gen = generate(w, n, files, 30, 2000, 42, "ndjson", redeliver=files // 2, quiet=True)
        gen_s = time.time() - t0
        print(f"  generated {gen['lines']:,} lines in {gen_s:.0f}s", flush=True)

        db = w / "ledger.duckdb"
        code, secs, peak = run_measured([sys.executable, "-m", "ledger", "run", "--db", str(db),
                                         "--landing", str(w / "landing"), "--quiet",
                                         "--memory-limit", a.memory_limit, "--threads", str(a.threads)])
        if code != 0:
            raise SystemExit(f"ingest failed at {n:,} with exit code {code}")
        t1 = time.time()
        problems = audit.verify(db)
        bank = audit.reconcile(db, w / "truth" / "settlement.csv")
        check_s = time.time() - t1
        row = {
            "events": n, "files": files + 1, "lines": gen["lines"],
            "landing_mb": round(dir_bytes(w / "landing") / 2**20, 1),
            "ledger_mb": round(db.stat().st_size / 2**20, 1),
            "generate_s": round(gen_s, 1), "ingest_s": round(secs, 1),
            "lines_per_s": int(gen["lines"] / secs), "peak_rss_mb": round(peak / 2**20),
            "memory_limit": a.memory_limit, "threads": a.threads,
            "verify_and_reconcile_s": round(check_s, 1),
            "checks_failed": sum(1 for v in problems.values() if v),
            "bank_rows_compared": bank["rows_compared"],
            "bank_rows_different": bank["rows_with_different_amounts"] + bank["rows_only_in_bank_file"]
                                   + bank["rows_only_in_ledger"],
            "net_paise_equal": bank["bank_net_paise"] == bank["ledger_net_paise"],
            "net_paise": bank["ledger_net_paise"],
        }
        c = duckdb.connect(str(db), read_only=True)
        row["slowest_file_s"], row["first_file_s"], row["last_file_s"] = c.execute(
            "SELECT max(seconds), arg_min(seconds, file_id), arg_max(seconds, file_id) FROM files").fetchone()
        c.close()
        print(json.dumps(row, indent=2), flush=True)
        results["runs"] = [r for r in results["runs"] if r["events"] != n] + [row]
        results["runs"].sort(key=lambda r: r["events"])
        out_path.parent.mkdir(exist_ok=True)
        out_path.write_text(json.dumps(results, indent=2))
        if not a.keep:
            shutil.rmtree(w, ignore_errors=True)

    print("\nevents | lines/s | ingest s | peak MB | checks failed | bank rows different | net equal")
    for r in results["runs"]:
        print(f"{r['events']:>12,} | {r['lines_per_s']:>9,} | {r['ingest_s']:>8} | {r['peak_rss_mb']:>7} | "
              f"{r['checks_failed']} | {r['bank_rows_different']} | {r['net_paise_equal']}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
