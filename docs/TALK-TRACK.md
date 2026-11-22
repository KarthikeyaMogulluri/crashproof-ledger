# How to talk about this project

Every number here comes from a run recorded in `docs/` (`chaos-result.json`, `scale-results.json`) or a test. If a number is not in those files, do not say it.

## The 30-second version

> "I built a payments ledger pipeline whose whole job is to never count money twice and never lose it, even when the input is messy and the process gets killed. It ingests payment and refund events from files full of duplicates, late data, broken rows and a format change. To prove it, the data generator also writes a bank file computed independently, and the ledger has to match it to the paisa. I hard-killed it at random moments in 60 trials, 152 kills. Every half-finished state passed all 12 consistency checks, and every final ledger was identical to a run that was never killed. It ingested 100 million events in about 11 minutes on my 8 GB laptop, with the database capped at 1 GB."

## Questions you will get, and honest answers

**"How do you make it idempotent?"**
One file is one database transaction. Everything a file changes (events, quarantine, pending refunds, settlement totals, and the row saying "this file is done") commits together. A restart skips files already marked done, so a kill at any instant means either nothing from that file is in the ledger or all of it is. There is no separate checkpoint file that could disagree with the data.

**"What if the same event comes twice?"**
Same id and same content is a duplicate: counted, not booked. Same id with different content is a conflict: first version wins, the other is kept for a person to review. Inside one file the winner is picked by content, not line position, so shuffling a file never changes the result. There is a test for that.

**"How do you know it's right, not just consistent with itself?"**
Two ways. First, the generator computes the expected settlement straight from the id ranges, never by reading the landing files or running the pipeline. Second, `verify` rebuilds settlement from the stored events and checks 12 rules. And I learned the limit of the first way the hard way (next question).

**"Tell me about a bug you found."** (the best answer you have)
Every test passed and the ledger matched the bank file to the paisa, but refunds were checked one at a time against their payment. Two 60% refunds on the same payment both went through. On 200,000 test events that was 646 refunds too many: ₹1.10 crore refunded beyond what was paid, on 622 payments. Reconciliation didn't catch it because the "independent" truth used the same rule. **Lesson: two calculations agreeing proves they agree, not that the rule is right.** I wrote the rule down (cumulative, in arrival order), implemented it separately on both sides, and added an audit check that sums refunds per payment. On the old ledger that check flags exactly the 622.

**"Did anyone else review it?"**
Yes, on purpose. A separate reviewer with no access to my reasoning attacked a fresh copy and found ten problems my tests missed, the worst being that a landing file's name was pasted into SQL, so a file named with a quote and a DELETE statement emptied the ledger. Now no file name or column name ever reaches SQL; files are read by Python and pyarrow. All ten have regression tests, and 29 of those 32 tests fail on the old code.

**"Another one?"**
- A line with `"amount": true` crashed the whole file. I guarded the cast with a pattern check, but DuckDB evaluated the cast anyway, and because the pipeline retries a failed file, one bad line would have stopped it for good. Fix: safe casts after every check, plus a trap test with eight wrong amount shapes. I also keep the pattern check, because DuckDB's safe cast turns the text "12.5" into 13. For money that's worse than failing.
- The crash harness killed the process after the database file existed but before its tables did. My audit crashed on that, and it showed the seven tables were created one at a time. Now they're created in one transaction, and there's a test that kills at exactly that point.

**"How does it scale?"**
Say what was measured: 10M events, 10.6M lines, about 125,000 lines a second, 85 seconds of ingest, peak memory about 1 GB with DuckDB capped at 1 GB. Per-file time is set by the work in that file, not by ledger size: the ledger-touching steps stayed flat from 0 to 4.5M rows. Also say what I got wrong first: I thought files were slowing down as the ledger grew. Profiling each step showed the slow step never touched the ledger, and the same file on a fresh connection varied from 0.75 to 2.5 seconds with machine state. At 100M events: 101.6M lines in 11.2 minutes, about 151,000 lines a second, every check passing, all 60,000 settlement rows equal to the bank file. Honest correction at that size: the steps that touch the ledger do grow slowly (booking payments went from 0.14 s to 0.58 s per file over 100M rows), so per-file time is 'mostly' independent of ledger size, not fully.

**"Why DuckDB and not Spark?"**
The core need is a transaction across all the steps of one file. Spark doesn't give that. For one machine, DuckDB gives transactions, fast SQL, a memory cap and spilling to disk. The design (idempotent, transactional per batch, independent reconciliation) is what carries over to Postgres or a warehouse with MERGE.

**"What would break it?" (say these before they ask)**
- One writer at a time. DuckDB's file lock stops a second writer; there's no queue.
- Upstream must write a file fully and then rename it; a file written in place could be read half-done.
- Late events reopen past days. A real system would close a day and post late events as adjustments.
- File name order is the processing order.
- Synthetic data, single machine.

## What not to say

- "Production", "used by a bank", "real-time", "distributed". None of that is true.
- "Zero bugs." Three real bugs were found and fixed; that's the better story.
- Any number not in the result files.
