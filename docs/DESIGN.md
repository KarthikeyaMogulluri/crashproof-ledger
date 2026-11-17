# Design: how crashproof-ledger stays correct

## The problem

Payment events arrive as files from an upstream system. Real feeds are messy:

| What happens upstream | What it would do to a naive pipeline |
|---|---|
| The same event is sent twice (in one file, a later file, or a whole file resent under a new name) | Money counted twice |
| The pipeline is killed half way through a file | Half a file booked; a restart books the first half again |
| A refund arrives before its payment | Refund dropped, or booked against nothing |
| Several refunds on one payment | Customer refunded more than they paid |
| The same event id arrives again with a different amount | Silent overwrite, or a second booking |
| One line is not JSON, or has `"amount": true`, or `"12.5"` paise | The whole file fails forever (a "poison pill"), or 12.5 is rounded to 13 |
| The format changes half way (`amt` + epoch ms becomes `amount_paise` + ISO time with zone) | Old or new files misread |
| Events arrive days late | The wrong settlement day |

The job: book every real payment and refund exactly once, refuse everything else with a reason, and be able to prove it.

## The rules (the contract)

1. **Money is whole paise** in 64-bit integers. Never floating point. A text amount must be digits only (`"0012"` is 12 paise; `"12.5"`, `"1e3"`, `" 7"`, `true` are quarantined).
2. **Time must carry a zone** (`+05:30`, `Z`). A time without a zone is quarantined, because guessing the zone moves money between days. The settlement day is the **Indian calendar day** of the event time.
3. **Files are processed in name order.** That order is part of the contract, because rules 6 and 7 depend on order.
4. **One file = one transaction.** Everything a file changes, plus the row saying "this file is done", is committed together. A kill leaves the ledger exactly as before the file or exactly as after it.
5. **Duplicate** = same `event_id`, same content. Counted, not stored again.
6. **Conflict** = same `event_id`, different content. The first version booked wins; the other is kept in `conflicts` for a person to look at. Inside one file, the winner is chosen by content, not line order, so shuffling a file never changes the result.
7. **Refunds:**
   - A refund points at its payment through `txn_id`. If the payment has not arrived yet, the refund waits in `pending_refunds` and is decided in the file where the payment lands.
   - A refund for a different merchant than its payment is rejected (`refund_merchant_mismatch`).
   - Refunds on one payment are taken in arrival order (file order; inside a file, by event time, then event id). Each is booked only if all refunds booked on that payment, plus this one, still fit inside the payment. Otherwise `refund_exceeds_payment`.
8. **Two payments may not share a `txn_id`** (`duplicate_txn_id`).
9. **Every line is accounted for.** Each line ends in exactly one place: quarantine, duplicate count, conflicts, events, pending, or rejected. If the counts for a file do not add up, the transaction is rolled back and the run stops.

## Why each choice

| Decision | Why | What was not chosen, and why not |
|---|---|---|
| DuckDB, one file on disk | Real transactions, fast set-based SQL, runs on a laptop with a memory cap and spills to disk | Spark: no transactions across the steps of a file, and far more machinery for one machine. Postgres: works, but needs a server; the design would carry over unchanged |
| Per-file transaction, not a checkpoint file | A checkpoint written separately from the data can disagree with it after a crash. Inside one transaction they cannot | "Write data, then write checkpoint": a crash between the two books the file twice on restart |
| Settlement updated by adding each file's change | Constant work per file instead of re-summing everything | Rebuilding settlement each time: correct but slower every file. `verify` does the full rebuild as a cross-check instead |
| Independent truth from the generator | The pipeline cannot mark its own homework | Comparing against a second run of the pipeline: shares every bug |
| Every attribute of event *g* is a pure function of *g* and the seed | The truth can be computed without reading any landing file, and file 57 can be written without files 0-56 | Storing generated events: memory grows with size |
| The cumulative refund rule is written twice (pipeline: per file in SQL + numpy; truth: one plain loop over all refunds) | If either is wrong, they disagree | Sharing one function: a bug in it would pass every check |

## How it is proven

| Check | What it shows |
|---|---|
| `reconcile` | Every settlement row (day × merchant) equals the bank file to the paisa |
| `verify` (12 checks) | The ledger obeys every rule using only its own data: settlement rebuilds from events, no event stored twice, no refund total above its payment, every line accounted for, and so on |
| 28 tests | Trap files for each rule, 60 random property cases, kill at 5 named points, error inside the transaction, changed file, half-written file |
| `scripts/chaos.py` | Hard kills at random moments, repeated; every half-finished ledger passes `verify`, and every final ledger is identical to a run never killed |
| `scripts/scale.py` | Speed, peak memory and the same checks at growing sizes |

## Bugs the checks found while building (all fixed, each with a test)

1. **Poison pill.** `"amount": true` crashed the whole file. DuckDB evaluated a cast for a row the pattern check had already rejected. Fix: safe casts everywhere after the check.
2. **Kill before the tables existed.** The audit crashed on an empty database file, and the seven tables were created one by one, so a kill could leave some of them. Fix: create all tables in one transaction; the audit understands an empty ledger.
3. **Refunds could add up to more than the payment.** Each refund was checked alone. On 200,000 test events this booked 646 refunds too many: ₹1,10,09,623.93 refunded beyond what was paid, on 622 payments. The truth file had the same rule, so reconciliation agreed. Fix: a cumulative rule, written twice; a new `verify` check finds all 622 in the old ledger.

## Known limits (said plainly)

- **One writer at a time.** DuckDB locks the database file, so a second `run` on the same ledger fails to open it rather than corrupting it. There is no queue or leader election.
- **Files must appear whole.** Upstream must write `name.tmp` and rename it, which is how the generator does it. A file written in place under its final name could be read half-done. Files ending in `.tmp` are ignored.
- **A file changed after ingest** is detected by size on every run, and by SHA-256 with `--verify-hashes`. A same-size edit is caught only with that flag.
- **Late events reopen past days.** An event 5 days late changes that day's settlement. A real system would close a day and send late events as adjustments to the next open day.
- **Name order is the processing order.** A file that arrives late with an early name is processed when it is seen, after files with later names.
- **Single machine.** Nothing here is distributed. The design (idempotent, transactional per batch) is what carries over to a warehouse; the code does not.
- **Synthetic data.** The mess is modelled on real feed problems, but no real bank data was used.
