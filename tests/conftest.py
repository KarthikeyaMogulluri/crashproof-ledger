from __future__ import annotations

import gzip
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from ledger import audit  # noqa: E402
from ledger.gen import generate  # noqa: E402
from ledger.pipeline import Config, run  # noqa: E402

SMALL = dict(rows=24_000, files=6, days=4, merchants=60, seed=11)


def build(tmp: Path, fmt: str = "ndjson", redeliver: int | None = None, **kw) -> Path:
    args = {**SMALL, **kw}
    generate(tmp, args["rows"], args["files"], args["days"], args["merchants"], args["seed"],
             fmt, redeliver, quiet=True)
    return tmp


def ingest(world: Path, db_name: str = "ledger.duckdb", **kw) -> list[dict]:
    return run(Config(db=world / db_name, landing=world / "landing", quiet=True, memory_limit="256MB",
                      threads=2, **kw))


def cli_run(world: Path, db_name: str, env_extra: dict | None = None) -> int:
    env = {**os.environ, **(env_extra or {})}
    p = subprocess.run([sys.executable, "-m", "ledger", "run", "--db", str(world / db_name),
                        "--landing", str(world / "landing"), "--quiet", "--memory-limit", "256MB",
                        "--threads", "2"], cwd=ROOT, env=env, capture_output=True, text=True)
    return p.returncode


def truth(world: Path) -> dict:
    return json.loads((world / "truth" / "summary.json").read_text())


def counts_from_ledger(db: Path) -> dict[str, int]:
    r = audit.report(db)
    c = {**r["quarantined"], **r["rejected"]}
    c["payments_accepted"] = r["payments"]
    c["refunds_accepted"] = r["refunds"]
    c["refunds_pending"] = r["pending_refunds"]
    c["duplicates"] = r["duplicates"]
    c["conflicts"] = r["conflicts"]
    c["lines"] = r["lines"]
    return c


def write_ndjson(path: Path, lines: list) -> None:
    """Write lines to a gzip file. dicts become JSON; str/bytes are written as they are."""
    with gzip.open(path, "wb") as f:
        for x in lines:
            if isinstance(x, dict):
                f.write(json.dumps(x).encode() + b"\n")
            elif isinstance(x, str):
                f.write(x.encode() + b"\n")
            else:
                f.write(x + b"\n")


@pytest.fixture(scope="session")
def clean_world(tmp_path_factory) -> Path:
    """One generated world ingested once, cleanly. Shared by tests that only read it."""
    w = build(tmp_path_factory.mktemp("clean"), redeliver=2)
    ingest(w)
    return w
