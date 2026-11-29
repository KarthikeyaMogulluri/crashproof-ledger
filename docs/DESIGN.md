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
| One line is not JSON, has `"amount": true`, `"12.5"` paise, a bad byte, or is 2 MB long | The whole file fails, and since files run in order, every file after it is stuck too (a "poison pill"), or 12.5 is rounded to 13 |
| A file name contains a quote | If the name is pasted into SQL: a crash, or someone's SQL runs against the ledger |
| The format changes half way (`amt` + epoch ms → `amount_paise` + ISO time), or arrives as Parquet | Old and new files, or the two formats, follow different rules |
| Events arrive days late, or with a time a hair before midnight | The wrong settlement day |

The job: book every real payment and refund exactly once, refuse everything else with a reason, never let one bad input stop the rest, and be able to prove all of it.

## The rules (the contract)

1. **Money is whole paise** in 64-bit integers, never floating point. Every field is checked as **text** first, in both formats: an amount must be 1-15 digits (`"0012"` is 12 paise; `"12.5"`, `"1e3"`, `" 7"`, `true`, a Parquet DOUBLE `1000.0` are all quarantined). Ids must be 1-18 digits. Settlement totals are 128-bit, so they cannot overflow.
2. **Time must carry a real zone**: `Z` or an offset from `-14:59` to `+14:59`, with at most 6 fraction digits. A Parquet time must be a zone-aware timestamp. Times are rounded **down** to the millisecond, so an event at 23:59:59.9999 stays on its own day. The settlement day is the **Indian calendar day** of the event.
3. **Files are processed in name order.** That order is part of the contract, because rules 6 and 7 depend on order. Names ending `.ndjson`, `.ndjson.gz`, `.jsonl`, `.jsonl.gz`, `.parquet` (any letter case) are landing files; `.tmp` is "still being written" and is left alone; anything else is recorded in `rejected_files` as `unsupported_name`.
4. **One file = one transaction.** Everything a file changes, plus the row saying "this file is done", is committed together. A kill leaves the ledger exactly as before the file or exactly as after it.
5. **Duplicate** = same `event_id`, same content. Counted, not stored again. A file whose bytes are identical to a booked file is skipped and recorded as `same_content_as`.
6. **Conflict** = same `event_id`, different content. The first version booked wins; the other is kept in `conflicts` for a person to look at. Inside one file, the winner is chosen by content, not line order, so shuffling a file never changes the result.
7. **Refunds:**
   - A refund points at its payment through `txn_id`. If the payment has not arrived yet, the refund waits in `pending_refunds` and is decided in the file where the payment lands.
   - A refund for a different merchant than its payment is rejected (`refund_merchant_mismatch`).
   - Refunds on one payment are taken in **arrival order**: the file each refund first arrived in, then event time, then event id. A refund that waited keeps its place in line. Each is booked only if all refunds booked on that payment, plus this one, still fit inside the payment; otherwise `refund_exceeds_payment`.
8. **Two payments may not share a `txn_id`** (`duplicate_txn_id`).
9. **Every line is accounted for, and checked against the real tables.** Each line ends in exactly one place: quarantine, duplicate count, conflicts, events, pending, or rejected. Before committing, the pipeline counts every table and the settlement totals before and after the file, and compares the change with what its classification says should have happened. A row dropped or written twice, or a settlement total off by one paisa, rolls the file back and stops the run (`InvariantBroken`).
10. **A file that cannot be read never blocks the files after it.** A broken line is quarantined (`bad_json`, `bad_encoding`, `line_too_long`, `duplicate_key`, ...). A file that cannot be opened at all (not really gzip, not really Parquet) is recorded in `rejected_files` as `unreadable` and skipped; it is tried again only if its content changes. A file already booked that later changes is recorded as `changed_after_ingest`, never booked twice, and the run carries on.
11. **No input ever becomes SQL.** File names and Parquet column names are never put into a query. NDJSON is read by Python and Parquet by pyarrow; DuckDB only ever receives them as data.

## Why each choice

| Decision | Why | What was not chosen, and why not |
|---|---|---|
| DuckDB, one file on disk | Real transactions, fast set-based SQL, runs on a laptop with a memory cap and spills to disk | Spark: no transaction across the steps of a file, and far more machinery for one machine. Postgres: works, but needs a server; the design carries over unchanged |
| Per-file transaction, not a checkpoint file | A checkpoint written separately from the data can disagree with it after a crash. Inside one transaction they cannot | "Write data, then write checkpoint": a crash between the two books the file twice on restart |
| Every field checked as text, one rule set for both formats | The rules are about the digits that were sent. Converting types first (DOUBLE → BIGINT) silently rounds | Letting each format convert its own way: the review found Parquet rounding ids into other ids and moving money across midnight |
| Read files in Python/pyarrow, not with DuckDB's file readers | Nothing from the outside world reaches the SQL text, and a bad byte or long line affects one line, not the file | DuckDB `read_csv` with the file name in the query: the review ran SQL through a file name, and one long line stopped the file |
| Commit check compares real table counts before and after | It catches a row dropped or doubled by any step, including bugs not yet imagined | Adding up the classification tables (the first version): it could never fail, because the numbers came from the same tables that decided the classification |
| Settlement updated by adding each file's change | Constant work per file instead of re-summing everything | Rebuilding settlement each time: correct but slower every file. `verify` does the full rebuild as a cross-check instead |
| Independent truth from the generator | The pipeline cannot mark its own homework | Comparing against a second run of the pipeline: shares every bug |
| Every attribute of event *g* is a pure function of *g* and the seed | The truth can be computed without reading any landing file, and file 57 can be written without files 0-56 | Storing generated events: memory grows with size |
| The cumulative refund rule is written twice (pipeline: per file; truth: one plain loop over all refunds in the run) | If either is wrong, they disagree | Sharing one function: a bug in it would pass every check |

## How it is proven

| Check | What it shows |
|---|---|
| `reconcile` | Every settlement row (day × merchant) equals the bank file to the paisa |
| `verify` (12 checks, one of them the schema) | The ledger obeys the rules using only its own data: settlement rebuilds from events, no event stored twice, no refund total above its payment, every line accounted for, and so on |
| 60 tests | Trap files for each rule; 60 random property cases; kills at 5 named points; an error inside the transaction; tampering that drops or doubles a row; and 32 regression tests from the outside review (29 failed on the code before the fixes; the other 3 are boundary checks meant to pass on both) |
| `scripts/chaos.py` | Hard kills at random moments, repeated; every half-finished ledger passes `verify`, and every final ledger is identical to a run never killed |
| `scripts/scale.py` | Speed, peak memory and the same checks at growing sizes |

## Bugs found while building (all fixed, each with a test)

Found by my own checks:

1. **Poison line.** `"amount": true` crashed the whole file. DuckDB evaluated a cast for a row the pattern check had already rejected. Fix: safe casts everywhere after a check.
2. **Kill before the tables existed.** The audit crashed on an empty database file, and the tables were created one by one, so a kill could leave some of them. Fix: create all tables in one transaction; the audit understands an empty ledger.
3. **Refunds could add up to more than the payment.** Each refund was checked alone. On 200,000 test events this booked 646 refunds too many: ₹1,10,09,623.93 over-refunded on 622 payments. The truth file had the same rule, so reconciliation agreed. Fix: a cumulative rule, written twice; a `verify` check finds all 622 in the old ledger.

Found by an outside review (a separate AI reviewer with no access to my reasoning, probing a fresh copy):

4. **A file name was run as SQL.** A file named `b'); DELETE FROM events; ...` emptied the ledger, and `o'brien.ndjson` stopped the run.
5. **One bad file still blocked every file after it**: a line over 1 MB, a control byte, one non-UTF-8 byte, a fake `.gz`, or a settlement total over 2^63.
6. **Parquet skipped the money rules**: `"1e3"` and `true` booked as amounts, DOUBLE ids rounded into other ids, a DOUBLE time rounded onto the next day.
7. **Time edges moved money**: 23:59:59.9999 rounded up to the next day; `+99:99` and `+24:00` accepted as offsets.
8. **Refund order did not match the written rule**, and the truth made the same choice. The second time a shared assumption hid a disagreement with the contract.
9. **The commit check could not fail**: it summed the same tables that did the classifying.
10. Smaller: duplicate keys in one JSON object (first one silently won), other extensions silently ignored, ids valid in one format but not the other, a renamed copy re-ingested.

## A wrong conclusion I corrected

At 10M events the first file took about 1 second and later files 4-5 seconds, and I first read that as "each file gets slower as the ledger grows". Timing every step showed the slow step was reading and parsing the file, which never touches the ledger, and the same file on a fresh connection took anywhere from 0.75 s to 2.5 s depending on the machine's state at that moment. The steps that do touch the ledger stayed flat from 0 to 4.5M rows. Per-file times on this laptop are noisy; compare runs by totals, not single files.

## Known limits (said plainly)

- **One writer at a time.** DuckDB locks the database file, so a second `run` fails to open it (checked by the reviewer); there is no queue.
- **Files must appear whole.** Upstream must write `name.tmp` and rename it. A file written in place under its final name could be read half-done.
- **A changed file** is noticed by size on every run, and by SHA-256 with `--verify-hashes`. A same-size edit is caught only with that flag. It is recorded, never booked again.
- **Rejected files need a person.** `rejected_files` says what happened; nothing retries an unreadable file unless its content changes.
- **A whole file is read into memory** before staging. File size is limited by RAM, not by the DuckDB memory cap.
- **Late events reopen past days.** A real system would close a day and post late events as adjustments to the next open day.
- **Name order is the processing order.** A file that arrives late with an early name is processed when it is seen, after files with later names.
- **Subfolders are not scanned**; a folder in the landing area is recorded as `unsupported_name`.
- **Single machine, synthetic data.** The design (idempotent, transactional per batch, independently reconciled) is what carries over to a warehouse; the code does not.
