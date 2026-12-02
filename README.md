# Effective-time enrichment with correction receipts

`Enricher.observe(id, subject, tick)` persists a fact with its applicable reference price. It selects the most recent version effective at or before the event tick, or stores an unmatched result. The observation ID identifies the same immutable subject and tick on retry. Retrying that ID with another subject or tick fails.

`Enricher.revise(subject, start, price_cents)` inserts or replaces a reference version. It updates previously materialized facts in the affected interval up to the next version and appends receipts with the old and new matches. Reference, materialized facts and receipts commit together in SQLite. `corrections(after_sequence=...)` provides a resumable ordered read after reopening. Both effective time and price are nonnegative integers. Tick units are chosen by the caller. Consumers manage their own checkpoints, and the store retains observations and receipts.

## Period close

`Enricher.start_period_close(period, start, end)` pins the committed state of `[start, end)` and returns a handle over the original book. `read_next(limit=128)` pages through `(observation, subject, tick, match)` in observation-ID order while `observe` and `revise` keep committing from another `Enricher` instance. Pages never change under later writes. Read the empty batch, check it, then call `finish()`; it seals the period and publishes one settlement adjustment per event whose amount differs, while late arrivals after that boundary are accounted from `None`. `cancel()` discards an export without touching source facts, receipts or other periods, leaving the same ID and interval free to restart.

`Enricher.period_rows(period, after_id=None, limit=128)` reads the sealed original book, and `Enricher.settlement_adjustments(after_sequence=0, limit=128)` reads `(sequence, period, observation, before_cents, after_cents)` across all periods. `None` means unmatched and is treated as zero when booking, but stays distinct from an explicit `0`.

Invalid IDs, ticks or limits raise `ValueError`. Conflicts raise `PeriodCloseError` with a `reason` of `period_conflict`, `busy`, `incomplete` or `cancelled`.

```python
from enrichment import Enricher

store = Enricher('matches.db')
store.revise('sku-1', 0, 100)
store.observe('a', 'sku-1', 5)

handle = store.start_period_close('p1', 0, 10)   # pin the original book
settlement = []
while True:
    page = handle.read_next(64)                  # stable pages, live writes continue
    if not page:
        break
    settlement.extend(page)

# Give up instead of finishing:
# handle.cancel()

store.revise('sku-1', 0, 140)                    # live view changes immediately
adjustments = handle.finish()                    # publishes a=100->140
assert adjustments[0].before_cents == 100
assert adjustments[0].after_cents == 140
assert store.period_rows('p1')[0][3].price_cents == 100   # sealed book unchanged
```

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
