"""Write messy landing files, and separately write down what the right answer is.

Two outputs:

``<out>/landing/``  the files the pipeline has to ingest (NDJSON.gz or Parquet), with
                    duplicates, late events, broken rows, corrupt lines and a schema
                    change half way through.
``<out>/truth/``    ``settlement.csv`` (the "bank file") and ``summary.json`` (how many
                    rows of each kind exist). These come straight from the id ranges in
                    ``model.py`` and never from the landing files or the pipeline.
"""
from __future__ import annotations

import gzip
import json
import time
from pathlib import Path

import duckdb
import numpy as np
import pyarrow as pa

from . import model as m
from .model import World

REASON_OF_BAD = {
    m.BAD_NEG_AMOUNT: "bad_amount",
    m.BAD_NULL_AMOUNT: "bad_amount",
    m.BAD_FRACTION_AMOUNT: "bad_amount",
    m.BAD_KIND: "bad_kind",
    m.BAD_MERCHANT: "bad_merchant",
    m.BAD_TIME: "bad_time",
    m.BAD_NO_ID: "bad_event_id",
}

CORRUPT_LINES = [
    b'{"event_id": 1000000000042, "kind": "PAYMENT", "amt":',  # cut off mid-record
    b"%%% this line is not JSON at all %%%",
    b"[1, 2, 3]",                                               # valid JSON, wrong shape
    b'"just a string"',
    b'{"event_id": 12, "kind": "PAYMENT"} trailing junk',
]


def file_ids(w: World, i: int) -> np.ndarray:
    lo = i * w.per_file
    hi = w.n_events if i == w.n_files - 1 else lo + w.per_file
    return np.arange(lo, hi, dtype=np.int64)


def emission(w: World, i: int) -> tuple[np.ndarray, np.ndarray]:
    """Which event numbers file ``i`` delivers, and which of them carry a changed payload."""
    rng = np.random.default_rng([w.seed, i])
    own = file_ids(w, i)
    parts = [own]
    flags = [np.zeros(len(own), dtype=bool)]

    def take(src: np.ndarray, frac: float, at_least: int = 1) -> np.ndarray:
        k = min(len(src), max(at_least, int(len(src) * frac)))
        return rng.choice(src, size=k, replace=False) if k else src[:0]

    dup_here = take(own, 0.005)                       # delivered twice in the same file
    parts.append(dup_here); flags.append(np.zeros(len(dup_here), dtype=bool))
    if i >= 1:
        prev = file_ids(w, i - 1)
        again = take(prev, 0.005)                     # redelivered one file later
        parts.append(again); flags.append(np.zeros(len(again), dtype=bool))
        good_prev = prev[w.bad_type(prev) == 0]
        clash = take(good_prev, 0.0002)               # same id, different amount
        parts.append(clash); flags.append(np.ones(len(clash), dtype=bool))
    if i >= 3:
        old = take(file_ids(w, i - 3), 0.001)         # redelivered much later
        parts.append(old); flags.append(np.zeros(len(old), dtype=bool))

    ids = np.concatenate(parts)
    conflict = np.concatenate(flags)
    order = rng.permutation(len(ids))
    return ids[order], conflict[order]


def n_corrupt(i: int) -> int:
    return 3 + i % 5


def _select_sql(version: int, fmt: str) -> str:
    amount_json = (
        "CASE WHEN bad=1 THEN to_json(-amount) WHEN bad=2 THEN NULL "
        "WHEN bad=6 THEN to_json(amount + 0.5) ELSE to_json(amount) END"
    )
    # Parquet carries money as a 64-bit integer column; a fraction cannot be written there,
    # so the "fraction" defect becomes a missing amount (still quarantined as bad_amount)
    amount_int = "CASE WHEN bad=1 THEN -amount WHEN bad IN (2, 6) THEN NULL ELSE amount END"
    amount = amount_json if fmt == "ndjson" else amount_int
    common = f"""
        CASE WHEN bad=7 THEN NULL ELSE event_id END AS event_id,
        txn_id,
        CASE WHEN bad=3 THEN 'CHARGEBACK?' WHEN kind=0 THEN 'PAYMENT' ELSE 'REFUND' END AS kind,
        CASE WHEN bad=4 THEN '' ELSE format('M{{:06d}}', merchant) END AS merchant_id,
    """
    if fmt == "ndjson":
        time_v2 = ("CASE WHEN bad=5 THEN '2026-13-45T99:00:00+05:30' "
                   "ELSE strftime(make_timestamp(ts_ms*1000) + INTERVAL '5 hours 30 minutes', "
                   "'%Y-%m-%dT%H:%M:%S.%g+05:30') END")
    else:  # a native, zone-aware Parquet timestamp; the defect is a time before 2020
        time_v2 = ("CASE WHEN bad=5 THEN TIMESTAMPTZ '2001-01-01 00:00:00+00' "
                   "ELSE CAST(make_timestamp(ts_ms*1000) AS TIMESTAMPTZ) END")
    if version == 1:
        return f"""SELECT {common}
            {amount} AS amt,
            CASE WHEN bad=5 THEN -1 ELSE ts_ms END AS ts
        FROM t"""
    return f"""SELECT {common}
        {amount} AS amount_paise,
        {time_v2} AS event_time,
        (5000 + merchant % 1000)::INTEGER AS mcc,
        2 AS schema_version
    FROM t"""


def write_file(con, w: World, i: int, path: Path, fmt: str, version: int,
               ids: np.ndarray, conflict: np.ndarray, corrupt: int) -> int:
    ev = w.events(ids)
    amount = ev["amount"] + conflict.astype(np.int64)  # a conflicting copy is 1 paisa off
    t = pa.table({
        "event_id": ev["event_id"], "txn_id": ev["txn_id"], "kind": ev["kind"],
        "merchant": ev["merchant"], "amount": amount, "ts_ms": ev["ts_ms"], "bad": ev["bad"],
    })
    con.register("t", t)
    sql = _select_sql(version, fmt)
    tmp = path.with_name(path.name + ".tmp")
    if fmt == "ndjson":
        con.execute(f"COPY ({sql}) TO '{tmp.as_posix()}' (FORMAT JSON, COMPRESSION gzip)")
        with gzip.open(tmp, "ab") as f:  # a second gzip member holding the corrupt lines
            for k in range(corrupt):
                f.write(CORRUPT_LINES[(i + k) % len(CORRUPT_LINES)] + b"\n")
        lines = len(ids) + corrupt
    else:
        con.execute(f"COPY ({sql}) TO '{tmp.as_posix()}' (FORMAT PARQUET, COMPRESSION zstd)")
        lines = len(ids)
    con.unregister("t")
    tmp.replace(path)  # a landing file appears whole or not at all
    return lines


class Truth:
    """Accumulates the expected answer from id ranges only."""

    def __init__(self, w: World):
        self.w = w
        shape = w.n_days * w.n_merchants
        self.pay_cnt = np.zeros(shape, dtype=np.int64)
        self.pay_amt = np.zeros(shape, dtype=np.int64)
        self.ref_cnt = np.zeros(shape, dtype=np.int64)
        self.ref_amt = np.zeros(shape, dtype=np.int64)
        self.counts: dict[str, int] = {
            "lines": 0, "bad_json": 0, "bad_amount": 0, "bad_kind": 0, "bad_merchant": 0,
            "bad_time": 0, "bad_event_id": 0, "duplicates": 0, "conflicts": 0,
            "payments_accepted": 0, "refunds_accepted": 0, "refunds_pending": 0,
            "refund_merchant_mismatch": 0, "refund_exceeds_payment": 0,
        }
        self.per_file: dict[str, int] = {}
        self._ref_parts: list[tuple] = []

    def add_unique(self, ids: np.ndarray) -> None:
        """Classify each event that exists (once, however often it is delivered)."""
        w = self.w
        ev = w.events(ids)
        good = ev["bad"] == 0
        pay = good & (ev["kind"] == 0)
        ref = good & (ev["kind"] == 1)

        parent = ev["txn_id"][ref] - m.ID_BASE
        exists = parent < w.n_events
        p = np.where(exists, parent, 0)
        parent_ok = exists & (w.bad_type(p) == 0) & ~w.is_refund(p)
        mismatch = parent_ok & (ev["merchant"][ref] != w.pay_merchant(p))
        cand = parent_ok & ~mismatch  # decided later, once every refund on a payment is known

        c = self.counts
        c["payments_accepted"] += int(pay.sum())
        c["refunds_pending"] += int((~parent_ok).sum())
        c["refund_merchant_mismatch"] += int(mismatch.sum())

        day = (ev["ts_ms"] - m.BASE_MS) // m.DAY_MS
        key = day * w.n_merchants + ev["merchant"]
        size = len(self.pay_cnt)
        self.pay_cnt += np.bincount(key[pay], minlength=size)
        np.add.at(self.pay_amt, key[pay], ev["amount"][pay])  # exact int64 sums, no floats

        g_r = ids[ref][cand]
        par = parent[cand]
        # arrival order: the file a refund first came in, then its time, then its id
        arrival = w.file_of(g_r).astype(np.int32)
        self._ref_parts.append((par, arrival, ev["ts_ms"][ref][cand], g_r, ev["amount"][ref][cand],
                                key[ref][cand].astype(np.int64)))

    def add_delivery(self, name: str, ids: np.ndarray, conflict: np.ndarray,
                     corrupt: int, lines: int) -> None:
        """Count what one delivered file contributes to the per-line tallies."""
        bad = self.w.bad_type(ids)
        c = self.counts
        c["lines"] += lines
        c["bad_json"] += corrupt
        for code, reason in REASON_OF_BAD.items():
            c[reason] += int((bad == code).sum())
        c["conflicts"] += int(conflict.sum())
        self.per_file[name] = lines
        self._good_deliveries = getattr(self, "_good_deliveries", 0) + int(((bad == 0) & ~conflict).sum())

    def _decide_refunds(self) -> None:
        """Walk every payment's refunds in arrival order and book them while they fit."""
        w = self.w
        if not self._ref_parts:
            return
        par, arrival, ts, g, amt, key = (np.concatenate(x) for x in zip(*self._ref_parts))
        self._ref_parts = []
        order = np.lexsort((g, ts, arrival, par))
        par, amt, key = par[order], amt[order], key[order]
        cap = w.pay_amount(par)
        booked = np.zeros(len(par), dtype=bool)
        new_payment = np.ones(len(par), dtype=bool)
        new_payment[1:] = par[1:] != par[:-1]
        used = 0
        for j in range(len(par)):  # plain loop on purpose: the slow, obvious version of the rule
            if new_payment[j]:
                used = 0
            if used + int(amt[j]) <= int(cap[j]):
                booked[j] = True
                used += int(amt[j])
        size = len(self.ref_cnt)
        self.ref_cnt += np.bincount(key[booked], minlength=size)
        np.add.at(self.ref_amt, key[booked], amt[booked])
        self.counts["refunds_accepted"] += int(booked.sum())
        self.counts["refund_exceeds_payment"] += int((~booked).sum())

    def finish(self, out: Path) -> None:
        w = self.w
        self._decide_refunds()
        all_good = 0
        step = 5_000_000
        for lo in range(0, w.n_events, step):
            g = np.arange(lo, min(lo + step, w.n_events), dtype=np.int64)
            all_good += int((w.bad_type(g) == 0).sum())
        self.counts["duplicates"] = self._good_deliveries - all_good
        out.mkdir(parents=True, exist_ok=True)
        nz = np.nonzero(self.pay_cnt + self.ref_cnt)[0]
        base = np.datetime64("2026-01-01")
        with open(out / "settlement.csv", "w", newline="\n") as f:
            f.write("settle_date,merchant_id,payments_count,payments_paise,refunds_count,refunds_paise,net_paise\n")
            for k in nz:
                d = base + np.timedelta64(int(k // w.n_merchants), "D")
                f.write(f"{d},{int(k % w.n_merchants)},{self.pay_cnt[k]},{self.pay_amt[k]},"
                        f"{self.ref_cnt[k]},{self.ref_amt[k]},{self.pay_amt[k] - self.ref_amt[k]}\n")
        summary = {
            "world": {"seed": w.seed, "events": w.n_events, "files": w.n_files,
                      "days": w.n_days, "merchants": w.n_merchants},
            "counts": self.counts,
            "lines_per_file": self.per_file,
            "totals": {"payments_paise": int(self.pay_amt.sum()), "refunds_paise": int(self.ref_amt.sum()),
                       "net_paise": int(self.pay_amt.sum() - self.ref_amt.sum())},
        }
        (out / "summary.json").write_text(json.dumps(summary, indent=2))


def generate(out: Path, rows: int, files: int, days: int, merchants: int, seed: int,
             fmt: str = "ndjson", redeliver: int | None = None, quiet: bool = False) -> dict:
    if rows // files < m.SAFE_PAYMENT_PREFIX:
        raise SystemExit(f"need at least {m.SAFE_PAYMENT_PREFIX} rows per file")
    w = World(seed=seed, n_events=rows, n_files=files, n_days=days, n_merchants=merchants)
    landing = out / "landing"
    landing.mkdir(parents=True, exist_ok=True)
    ext = "ndjson.gz" if fmt == "ndjson" else "parquet"
    truth = Truth(w)
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    t0 = time.time()
    for i in range(files):
        version = 1 if i < files // 2 else 2
        ids, conflict = emission(w, i)
        corrupt = n_corrupt(i) if fmt == "ndjson" else 0
        name = f"events_{i:05d}.{ext}"
        lines = write_file(con, w, i, landing / name, fmt, version, ids, conflict, corrupt)
        truth.add_unique(file_ids(w, i))
        truth.add_delivery(name, ids, conflict, corrupt, lines)
        if redeliver is not None and i == redeliver:
            # the same events arrive again under a new name, re-exported in another order
            # (so the bytes differ and the pipeline has to dedupe it line by line)
            name2 = f"events_{i:05d}_redelivery.{ext}"
            shuffle = np.random.default_rng([w.seed, i, 7]).permutation(len(ids))
            lines = write_file(con, w, i, landing / name2, fmt, version, ids[shuffle], conflict[shuffle], corrupt)
            truth.add_delivery(name2, ids, conflict, corrupt, lines)
        if not quiet:
            print(f"  wrote {name} ({lines:,} lines) {time.time() - t0:.1f}s", flush=True)
    truth.finish(out / "truth")
    return {"seconds": time.time() - t0, "lines": truth.counts["lines"]}
