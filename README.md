# Effective-time enrichment with correction receipts

`Enricher.observe(id, subject, tick)` persists a fact with its applicable reference price. It selects the most recent version effective at or before the event tick, or stores an unmatched result. The observation ID identifies the same immutable subject and tick on retry. Retrying that ID with another subject or tick fails.

`Enricher.revise(subject, start, price_cents)` inserts or replaces a reference version. It updates previously materialized facts in the affected interval up to the next version and appends receipts with the old and new matches. Reference, materialized facts and receipts commit together in SQLite. `corrections(after_sequence=...)` provides a resumable ordered read after reopening. Both effective time and price are nonnegative integers. Tick units are chosen by the caller. Consumers manage their own checkpoints, and the store retains observations and receipts.

## Run locally

Requires Python 3.9+ with SQLite 3.24+ and the standard library. The inputs are synthetic SKU events in a temporary database. The tests also inject a SQLite receipt-write rejection after an earlier receipt insert and check that the whole revision rolls back.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
```

Expected demonstration output:

```text
a=unmatched->50 b=100->200 c=300 receipts=1,2 conflicting_id=rejected
```
