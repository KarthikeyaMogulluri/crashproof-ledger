"""Command line: python -m ledger <command> ...

  generate   write messy landing files and the independent bank file
  run        ingest every new landing file (safe to run again at any time)
  verify     re-check every rule from the stored data
  reconcile  compare the settlement with the bank file
  digest     fingerprint of the ledger, for comparing two runs
  report     what is in the ledger
"""
from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python -m ledger", description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)

    g = sub.add_parser("generate", help="write landing files and the bank file")
    g.add_argument("--out", type=Path, required=True)
    g.add_argument("--rows", type=int, default=1_000_000)
    g.add_argument("--files", type=int, default=20)
    g.add_argument("--days", type=int, default=30)
    g.add_argument("--merchants", type=int, default=2000)
    g.add_argument("--seed", type=int, default=42)
    g.add_argument("--format", choices=["ndjson", "parquet"], default="ndjson")
    g.add_argument("--redeliver", type=int, default=None,
                   help="also deliver this file index a second time under a new name")

    r = sub.add_parser("run", help="ingest new landing files")
    r.add_argument("--db", type=Path, required=True)
    r.add_argument("--landing", type=Path, required=True)
    r.add_argument("--memory-limit", default="1GB")
    r.add_argument("--threads", type=int, default=4)
    r.add_argument("--verify-hashes", action="store_true",
                   help="re-hash already-ingested files to detect changed content (slower)")
    r.add_argument("--quiet", action="store_true")

    for name in ("verify", "digest", "report"):
        p = sub.add_parser(name)
        p.add_argument("--db", type=Path, required=True)
    rc = sub.add_parser("reconcile")
    rc.add_argument("--db", type=Path, required=True)
    rc.add_argument("--bank-file", type=Path, required=True)

    a = ap.parse_args(argv)
    if a.cmd == "generate":
        from .gen import generate
        res = generate(a.out, a.rows, a.files, a.days, a.merchants, a.seed, a.format, a.redeliver)
        print(json.dumps(res))
        return 0
    if a.cmd == "run":
        from .pipeline import Config, run
        stats = run(Config(db=a.db, landing=a.landing, memory_limit=a.memory_limit,
                           threads=a.threads, verify_hashes=a.verify_hashes, quiet=a.quiet))
        print(json.dumps({"files_ingested": len(stats)}))
        return 0

    from . import audit
    if a.cmd == "verify":
        res = audit.verify(a.db)
        print(json.dumps(res, indent=2))
        return 0 if not any(res.values()) else 1
    if a.cmd == "reconcile":
        res = audit.reconcile(a.db, a.bank_file)
        print(json.dumps(res, indent=2))
        ok = (res["rows_only_in_ledger"] == res["rows_only_in_bank_file"] == res["rows_with_different_amounts"] == 0
              and res["bank_net_paise"] == res["ledger_net_paise"])
        return 0 if ok else 1
    if a.cmd == "digest":
        print(json.dumps(audit.digest(a.db), indent=2))
        return 0
    print(json.dumps(audit.report(a.db), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
