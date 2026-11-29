# crashproof-ledger

A payments ledger pipeline that books every payment and refund **exactly once**, from messy input files, even when it is killed in the middle. It proves this by matching an independently computed bank file **to the paisa**.

Built on a laptop (8 GB RAM, DuckDB capped at 1 GB) with synthetic data.

## What it proves

| Claim | Evidence |
|---|---|
| Exactly-once under hard kills | `scripts/chaos.py`, run on the final code: 60 trials, 152 hard kills at random moments, at all 18 progress points. All 146 half-finished ledgers that existed when killed passed every check, and all 60 final ledgers were identical to a run never killed (`docs/chaos-result.json`) |
| Matches an independent bank file | The generator computes expected settlement from id ranges, never from landing files or the pipeline. 10M events: 55,070 day × merchant rows, 0 different, net equal to the paisa |
| Every line accounted for | Each line lands in exactly one place; if a file's counts don't add up, its transaction is rolled back |
| Consistent from its own data | `verify` runs 12 checks, including rebuilding settlement from events and refund totals per payment |
| Scale | Ingested 1M, 10M and 100M events (up to 101.6M lines), with every check passing and 0 differences against the bank file at each size. At 100M events: 201 files, 672 s of ingest (about 151,000 lines a second), peak memory about 1.5 GB with DuckDB capped at 1 GB, net equal to the paisa. The slowest single file took 7.2 s against 2.1 s for the first. All figures are in `docs/scale-results.json` |

## The mess it handles

Duplicates (in a file, in a later file, a whole file resent under a new name) · conflicting versions of one event · refunds that arrive before their payment · several refunds on one payment · broken JSON, `"amount": true`, `"12.5"` paise, times without a zone · a schema change half way (`amt` + epoch ms → `amount_paise` + ISO time) · events up to 5 days late · NDJSON.gz or Parquet.

## Run it

```bash
python -m venv .venv
.venv/Scripts/python -m pip install -r requirements.txt     # Linux/macOS: .venv/bin/python
.venv/Scripts/python -m ledger generate --out data/demo --rows 1000000 --files 10 --redeliver 3
.venv/Scripts/python -m ledger run --db data/demo/ledger.duckdb --landing data/demo/landing
.venv/Scripts/python -m ledger verify --db data/demo/ledger.duckdb
.venv/Scripts/python -m ledger reconcile --db data/demo/ledger.duckdb --bank-file data/demo/truth/settlement.csv
.venv/Scripts/python -m ledger report --db data/demo/ledger.duckdb
```

`verify` and `reconcile` exit with code 1 if anything is off. `run` is safe to repeat: it only ingests files it has not seen.

Kill it yourself: start `run`, press Ctrl+C or end the process at any point, run it again, then compare `python -m ledger digest` with a clean run.

## Tests and proofs

```bash
.venv/Scripts/python -m pytest -q                         # 60 tests, about two minutes
.venv/Scripts/python scripts/chaos.py --trials 60         # random hard kills, a few minutes
.venv/Scripts/python scripts/scale.py --sizes 1000000 10000000
```

Tests include trap files for every rule, 60 random property cases, kills at 5 named points, an error inside the transaction, tampering that drops or doubles a row, a changed file, a half-written file, and 32 regression tests from an outside review (29 of them failed on the code before the fixes; the other 3 are boundary checks).

## Bugs found while building

These three were caught by my own checks or by attacking the rules, and each has a test now.

1. **Refunds could add up to more than their payment.** On 200,000 events: 646 refunds too many, ₹1,10,09,623.93 over-refunded on 622 payments. The independent truth had the same rule, so reconciliation agreed. Lesson: agreement is not correctness.
2. **One poisoned line could stop the pipeline forever.** `"amount": true` crashed the file even behind a pattern check.
3. **A kill before the tables existed** broke the audit and showed the schema was created piece by piece.

An outside review (a separate AI reviewer with no access to the build reasoning) then found ten more, all fixed with tests: SQL run through a landing file's name (a file name could empty the ledger), one unreadable file blocking every later file, Parquet input skipping the money rules, times rounding across midnight, refund order not matching the written rule, a commit check that could not fail, settlement totals that could overflow, and smaller ones. See `docs/DESIGN.md`.

## Layout

```
ledger/model.py      the synthetic world: every event is a pure function of its number and the seed
ledger/gen.py        writes landing files + the independent bank file
ledger/pipeline.py   ingest: one file = one transaction
ledger/audit.py      verify / reconcile / digest / report
scripts/chaos.py     random hard kills
scripts/scale.py     size ladder with memory sampling
docs/DESIGN.md       rules, decisions, known limits
docs/TALK-TRACK.md   how to explain it in an interview
```

## Limits

One writer at a time; files must be written then renamed; late events reopen past days; file name order is the processing order; single machine; synthetic data. See `docs/DESIGN.md`.
