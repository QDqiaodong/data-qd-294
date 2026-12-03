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

## Recovering a store from a WAL archive

After a crash, an operator has a verified copy of the SQLite main file plus
offline media captured from the same WAL generation.  `recovery.py` determines
the highest fully committed point that the available media can prove, and only
then publishes a standalone database.

`inspect_wal_archive(base_path, manifest, media_dirs)` is read-only.  It returns
`(commit, commit_frame, first_missing_frame)`: the commit number selected from
the verified contiguous frame prefix (1-based per SQLite commit mark, `0` for
the base alone), the frame carrying that commit mark (`0` for the base), and the
first manifest frame number with no qualifying copy (`None` when the prefix is
complete).  Verified pages after the last commit mark are ignored.

`restore_wal_archive(base_path, manifest, media_dirs, target_path,
minimum_commit=..., expected_target_sha256=...)` recomputes the same state from
the files actually present, re-checks the target's identity as it is now, and
only publishes when the selected commit meets the minimum.  `expected_target_sha256`
is the approved pre-existing target's SHA-256 (atomic replacement); `None`
requires that the target does not exist.  The base, manifest and media are never
modified, and temporary files are created and removed only beside the target.

Media directories contain native WAL frames named `000001.frame`,
`000002.frame`, ...; the same frame number may come from any directory.  The
candidate is replayed by SQLite, checked with `PRAGMA integrity_check`, verified
for the `refs`/`observations`/`receipts` shape `Enricher` reads, converted out of
WAL mode, and published without companion `-wal`/`-shm` files.

```python
from pathlib import Path
from recovery import WalRecoveryError, inspect_wal_archive, restore_wal_archive

manifest = {'base_sha256': '...', 'wal_header_hex': '...', 'frames': ['...', ...]}
base, target = Path('archive/base.db'), Path('matches.db')
media = [Path('media-a'), Path('media-b')]

print(inspect_wal_archive(base, manifest, media))       # (2, 8, None)
try:
    restore_wal_archive(base, manifest, media, target,
                        minimum_commit=2,
                        expected_target_sha256='...')     # approved old target
except WalRecoveryError as error:
    print(error.reason)          # base_mismatch, below_minimum, target_changed,
                                 # invalid_database or publish_failed
else:
    print('published')           # Enricher may now open target
```

Invalid arguments or manifest format raise `ValueError`.  Other expected
refusals carry `WalRecoveryError.reason`.  A base error is reported before the
minimum-commit and target-identity decisions; a stale target fingerprint never
lets this call overwrite the target.

## Staged rate plans with a budgeted, one-shot publish

Preparing a batch of reference-price changes must never expose a half-loaded
rate card, and the publish itself cannot rescan and rewrite every event while
holding the write lock. The rate-plan API therefore splits preparation from
publication: the work is paged ahead of time into private working copies, while
ordinary `observe`/`revise` continue against the committed tables, and the
publish swaps whole tables in one short committed boundary.

- `start_rate_plan(plan_id, edits)` registers up to 32 edits over at most 8
  subjects; the candidate card is the current reference card with those points
  inserted or replaced. Only one plan may be active at a time.
- `rate_plan_step(plan_id, *, limit=256)` recomputes at most `limit` involved
  events per call and returns `(ready, changed, exposure_cents)`. The exposure
  is the exact integer sum of per-event absolute amount differences (`None`
  treated as zero), with no 64-bit overflow.
- `publish_rate_plan(plan_id, *, max_exposure_cents)` publishes in one
  transaction. A stale or unfinished cut raises `RatePlanError('not_ready')`
  before the budget check; an exposure above the cap raises `over_budget`. A
  retry with the same budget returns the stored result without new entries; a
  different budget raises `plan_conflict`.
- `cancel_rate_plan(plan_id)` drops an unpublished plan and frees its id.

New observations, effective reference revisions, and newly sealed periods that
cover involved events invalidate a ready cut until preparation reaches ready
again; no-op revisions, observation replays and unrelated subjects do not. The
publish appends ordinary `Correction` rows ordered by
`(subject, tick, id)`, keeps sealed original books untouched, and appends the
sealed-period differences through `settlement_adjustments`. The measured write
window stays within 256 changed rows, 256 tracked statements and 20,000 VDBE
steps even for the 32,768-event scenario (see `rate_plan_scale_check.py`).

```python
from enrichment import Enricher, RatePlanError

store = Enricher('rates.db')
store.revise('meter', 0, 100)
for event_id, tick in (('a', 5), ('b', 15), ('c', 25)):
    store.observe(event_id, 'meter', tick)

# Stage the new card and page through the preparation work.
store.start_rate_plan('batch-7', [('meter', 0, 140)])
while True:
    ready, changed, exposure = store.rate_plan_step('batch-7', limit=2)
    if ready:
        break
print('prepared', changed, exposure)          # 3 120

# Finance rejects the budget first: live prices and correction streams are
# untouched, and the same prepared result can be retried with a new budget.
try:
    store.publish_rate_plan('batch-7', max_exposure_cents=100)
except RatePlanError as error:
    print(error.reason)                       # over_budget
print(store.observe('a', 'meter', 5))        # Match(effective_from=0, price_cents=100)

changed, exposure = store.publish_rate_plan('batch-7', max_exposure_cents=120)
print('published', changed, exposure)        # 3 120
print(store.observe('a', 'meter', 5))        # Match(effective_from=0, price_cents=140)
```

Invalid identifiers, edits, limits or budgets raise `ValueError` (booleans are
not accepted as integers); the other expected refusals raise `RatePlanError`
with a `.reason` of `not_ready`, `over_budget`, `plan_conflict`, `busy` or
`unknown_plan`.

## Run locally

Requires Python 3.9+ with SQLite 3.24+ and the standard library. The inputs are synthetic SKU events in a temporary database. The tests also inject a SQLite receipt-write rejection after an earlier receipt insert and check that the whole revision rolls back.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B rate_plan_acceptance.py    # acceptance scenario 1, prints amounts/reasons
.venv/bin/python -B rate_plan_scale_check.py   # 32k-event publish window cost
.venv/bin/python -B recovery_demo.py
.venv/bin/python -B recovery_scale_check.py   # Linux peak-RSS check
```

Expected demonstration output:

```text
a=unmatched->50 b=100->200 c=300 receipts=1,2 conflicting_id=rejected
```

`recovery_demo.py` prints the recoverable point per media set, the refusal
reasons, the values read back through `Enricher`, and the measured RSS delta:

```text
recoverable with media-1 only: (1, 3, 5)
recoverable with both media:   (2, 8, None)
media-1 only, minimum commit 2: below_minimum; target unchanged=True
complete media, stale target:    target_changed; target unchanged=True
enabled: commit=2 commit_frame=8 first_missing=None siblings=['matches.db']
rates: a=Match(effective_from=0, price_cents=300) b=Match(effective_from=0, price_cents=300) receipts=[(1, 'a', 200), (2, 'b', 200), (3, 'a', 300), (4, 'b', 300)]
after new fact: a=Match(effective_from=0, price_cents=350)
source archive unchanged=True peak_rss_delta_kb=0
```

`recovery_scale_check.py` builds a base over 20 MiB, restores it in a fresh
process, and asserts the peak RSS increment stays within 8 MiB.
