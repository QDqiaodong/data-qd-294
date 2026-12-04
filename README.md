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

## Correction review tickets, retirement and reclamation

The correction stream can be retired without losing work that a reviewer has
already claimed. A *review ticket* is a durable, subject-scoped reader that
survives process restarts and protects every correction it still owes from
physical reclamation.

- `open_correction_review(review, subject, *, after_sequence=0)` pins the
  database-wide correction high-water mark at open time and returns it. The
  ticket only ever serves this subject's corrections strictly after
  `after_sequence` up to that bound; corrections written later never join.
  Review ids are 1–32 ASCII characters (`A-Za-z0-9_-`) and can never be
  reused, even after the ticket is closed. If this subject already has a
  retired correction whose sequence is greater than `after_sequence`, the call
  raises `CorrectionReviewError('history_retired')` and creates nothing; other
  subjects' retirements do not affect it. Reusing an id raises
  `CorrectionReviewError('review_conflict')`.
- `read_correction_review(review, *, limit=128)` returns one page of
  `Correction` tuples in original sequence order. After a non-empty page is
  pulled it stays pending and every subsequent call returns that same page
  (even with a different `limit` or from another process) until it is
  acknowledged. `ack_correction_review(review, through_sequence)` only accepts
  the pending page's last sequence, advances the confirmed position and
  releases those records; passing the current position is an idempotent
  retry, anything else raises `CorrectionReviewError('ack_mismatch')`.
- `close_correction_review(review)` abandons the ticket and drops its
  protection; closing again is harmless. Reading or acknowledging an unknown
  or closed ticket raises `KeyError`.
- `retire_corrections(through_sequence)` declares every issued correction at
  or below the cutoff retired and returns the effective (monotonic) cutoff,
  which starts at `0`. Retirement changes read eligibility only. Afterwards
  the legacy global `corrections(after_sequence)` raises
  `CorrectionReviewError('history_retired')` if it has missed a retired
  correction; when not behind it reads exactly as before.
- `reclaim_corrections()` physically deletes retired corrections that no open
  ticket protects, then vacuums the space back to the filesystem. It returns
  `(discarded, protected)`: rows first released in this call, and retired rows
  still protected at the end. A correction covered by several tickets is
  counted once and stays until every owning ticket confirms or closes.
  Online (non-retired) corrections are never deleted.

Correction sequences are never reused after reclamation: the durable
high-water mark keeps both ordinary `revise` corrections and the next
published rate-plan batch continuing after the highest sequence ever issued.
All ticket, cutoff and protection state lives in the main database
directory, so claim, read and acknowledge can run in different processes.

```python
from enrichment import Enricher, CorrectionReviewError

store = Enricher('meter.db')

# A reviewer claims the audit subject and works through stable pages.
upper = store.open_correction_review('r1', 'audit')
delivered = []
while True:
    page = store.read_correction_review('r1', limit=64)
    if not page:
        break
    delivered.extend(page)                       # hand the page downstream
    store.ack_correction_review('r1', page[-1].sequence)  # confirm the whole page
store.close_correction_review('r1')

# Later, operations retires the old stream (a no-op-safe, monotonic cutoff)...
cutoff = store.retire_corrections(upper)

# ...and, inside a brief write pause, reclaims whatever no live ticket protects.
discarded, protected = store.reclaim_corrections()
print('released %d corrections, %d still protected' % (discarded, protected))

# A consumer that never held a ticket is told it has missed history:
try:
    store.corrections(0)
except CorrectionReviewError as error:
    print(error.reason)                            # history_retired
```

Invalid review ids, sequences or limits raise `ValueError` (booleans are not
accepted as integers). The expected review refusals raise
`CorrectionReviewError` with a `.reason` of `review_conflict`,
`history_retired` or `ack_mismatch`. Stores that never call these entry
points keep their original on-disk layout and the legacy
`corrections()` behavior unchanged.

## Handing a subject over to another database

A collection team can move a whole metering subject from one SQLite store to
another while ordinary traffic keeps arriving at both ends, including replays
and late events sent to the old address. `SubjectMove(source_path, target_path,
move_id, subject)` registers a resumable handoff; all handoff state lives in
the two databases, so a coordinator that exits can reconstruct the move with
the same arguments and continue. A database may take part in at most eight
handoffs, only one of them unfinished at a time, and it may only successfully
import or export a subject once.

- `prepare(*, limit=128)` pages at most `limit` candidate observations from
  each database per call and returns `True` once a complete, consistent
  candidate is staged. The candidate — observation identities, their matches
  (including unmatched results) and every rate point — comes from one
  committed source state, and the prepared data is invisible to the ordinary
  entry points. New observations of the subject, or a change to its rates,
  invalidate the candidate until preparation reaches ready again; replays,
  same-value revisions and writes to other subjects do not.
- `commit(*, on_boundary=None)` stops source acceptance and checks candidate
  freshness inside the same source write boundary, then activates the target.
  It returns the number of imported observations. A missing or stale candidate
  raises `SubjectMoveError('not_ready')` and the source keeps serving. While
  the outcome is undetermined, both ends refuse the subject with
  `handoff_in_progress` (the call may be retried verbatim); other subjects are
  unaffected on both databases.
- If the target already owns an inbound observation id under another subject,
  the commit raises `SubjectMoveError('id_conflict')` carrying one colliding
  id in `.observation`. Nothing is installed, the local observation is kept,
  the source resumes serving the subject and the target keeps refusing it.
  Repeating the commit always reports the same conflict. After a success the
  source refuses the subject with `not_owner`, while the target recognizes
  replays of migrated ids and prices late, never-seen ids from the imported
  rate card — without ever opening the source again.

`on_boundary`, when given, is called with `'source_fenced'` after the source
stop is committed but before the target has a result, and with
`'target_active'` after the target is enabled and the source has recorded the
export. Both notifications happen with no write transaction held, so the
function may raise or the process may exit: reconstructing the `SubjectMove`
and calling `commit()` again resumes the exact same handoff, returning the
original count or the original conflict with no duplicate business writes.

The final switch only swaps tables already materialized during preparation, so
the measured commit window across both databases stays within 512 changed rows
and 30,000 VDBE steps even for the 16,384-row scenario (see
`subject_move_scale_check.py`). Stores that never use the move API keep their
original on-disk layout.

```python
from pathlib import Path
from tempfile import TemporaryDirectory
from enrichment import Enricher, SubjectMove, SubjectMoveError

with TemporaryDirectory() as tmp:
    source_path, target_path = Path(tmp) / 'source.db', Path(tmp) / 'target.db'
    source, target = Enricher(source_path), Enricher(target_path)
    source.revise('meter', 0, 100)
    source.observe('a', 'meter', 5)
    target.revise('other', 0, 700)

    move = SubjectMove(source_path, target_path, 'handoff-1', 'meter')
    while not move.prepare():          # page the candidate until ready
        pass

    # A coordinator that dies while fenced leaves both ends refusing the
    # subject; reconstructing the move and committing again resumes it.
    def stop_after_fence(stage):
        if stage == 'source_fenced':
            raise RuntimeError('coordinator exiting at the fence')
    try:
        move.commit(on_boundary=stop_after_fence)
    except RuntimeError:
        imported = SubjectMove(source_path, target_path,
                               'handoff-1', 'meter').commit()
    print(imported)                                          # 1
    print(target.observe('a', 'meter', 5))                  # Match(0, 100)
    print(target.observe('late', 'meter', 9))               # Match(0, 100)
    try:
        source.observe('n', 'meter', 9)
    except SubjectMoveError as error:
        print(error.reason)                                  # not_owner

    # After an id_conflict the *source* keeps serving the subject; the target
    # still refuses it but its colliding local observation stays untouched.
    second_src, second_tgt = Path(tmp) / 's2.db', Path(tmp) / 't2.db'
    s2, t2 = Enricher(second_src), Enricher(second_tgt)
    s2.revise('meter', 0, 100)
    s2.observe('dup', 'meter', 4)
    t2.revise('other', 0, 700)
    t2.observe('dup', 'other', 4)                            # local id first
    conflicted = SubjectMove(second_src, second_tgt, 'handoff-2', 'meter')
    while not conflicted.prepare():
        pass
    try:
        conflicted.commit()
    except SubjectMoveError as error:
        print(error.reason, error.observation)               # id_conflict dup
    print(s2.observe('more', 'meter', 6))                    # Match(0, 100)
```

Invalid paths, move ids (1–32 ASCII letters, digits, `_` or `-`), subjects,
and limits raise `ValueError` (booleans are not accepted as integers). The
other expected refusals raise `SubjectMoveError` with a `.reason` of
`move_conflict`, `not_owner`, `handoff_in_progress`, `not_ready` or
`id_conflict`.

## Publishing read-only query editions to an edge

A central collector keeps the observations and the tick-effective rate card in
a SQLite store. The edge值班 process answers read-only observation lookups but
cannot always receive observation bodies; small control packets can still get
through. `edge_lookup.py` publishes an immutable query edition from the existing
store and lets an independent edge install it without ever opening the source.

`LookupPublisher(source_path, edition_dir)` opens the existing store and
publishes into its own directory (created if absent). A publisher reopened on
the same directory keeps serving the editions already published there.

- `publish(edition, *, on_cut=None)` freezes the cut committed before this call
  into edition `edition` and returns it. The cut contains every observation and
  rate point committed up to that moment; later source writes never change it.
  `on_cut`, when given, is called once after the cut is fixed and before the
  edition is readable; it may synchronously write to the store through another
  `Enricher` (those writes belong to a later cut). If it raises, the edition is
  not readable and retrying the same number takes a fresh cut. Publishing an
  already successful edition returns it without a new cut or callback; an
  unpublished older number raises `EdgeLookupError('edition_conflict')`.
  Versions are increasing 32-bit positive integers (booleans are rejected).
- `control(base, edition)` returns a `bytes` packet installing `edition` on an
  edge currently at `base` (`base=0` means nothing installed). Compare the
  actual query results at both endpoints: a value that changed and then
  returned to the same answer stays usable. The packet is complete — installing
  it needs no body, shared directory, second packet or source access — and is
  at most 98,304 bytes, first installs included. Every successful edition is
  kept, so an edge may jump several versions.
- `fetch(edition, observation)` returns the body for one key of one edition,
  including an explicit "not this id" answer, so the receiver can tell it from
  a body that never arrived. Old editions stay readable. Asking for an
  unpublished edition raises `EdgeLookupError('unknown_edition')`; invalid
  versions, ids, callbacks or argument types raise `ValueError`.

`EdgeLookup(fetch)` takes the body transport `fetch(edition, observation)`
returning `bytes` or `None` on a missing body. `apply_control(packet)` installs
the packet, returns the serving edition and verifies it targets the current
source and baseline: the first install must carry `base=0`, and a wrong source,
wrong baseline or delayed packet raises `EdgeLookupError('base_mismatch')`
leaving the current edition and its cache untouched. Re-sending the packet that
installed the current edition returns that edition unchanged. Malformed packets
raise `invalid_control`. Installation never calls the transport.

`lookup(observation)` returns `(edition, record)`, where `record` is
`(subject, tick, match)` for a stored id (`match` is `None` for an unmatched
event) and `None` for an id that has never appeared. With no edition installed
it raises `no_edition`. Up to 128 proved results are cached in-process, positives
and negatives sharing the limit. Every transition keeps only cached keys whose
two-endpoint answer is identical, and those are answered by the new edition
without content; a changed `Match`, a previously absent id that now exists, or
any unproved key asks the transport at most once per lookup. A missing body
raises `payload_unavailable`; a body for another edition, key or a malformed
one raises `payload_mismatch`. Failures are not cached, and other keys keep
working; once content returns the lookup may be retried.

```python
import os, tempfile
from edge_lookup import EdgeLookup, EdgeLookupError, LookupPublisher
from enrichment import Enricher

work = tempfile.mkdtemp()
source = os.path.join(work, 'meter.db')
editions = os.path.join(work, 'editions')
store = Enricher(source)
store.revise('meter', 0, 100)
store.observe('a', 'meter', 5)

pub = LookupPublisher(source, editions)
pub.publish(1)

bodies = {}                                   # the content channel's carrier

def fetch(edition, key):
    return bodies.get((edition, key))

edge = EdgeLookup(fetch)
print(edge.apply_control(pub.control(0, 1)))  # 1

bodies[(1, 'a')] = pub.fetch(1, 'a')          # a body arrived
print(edge.lookup('a'))                       # (1, ('meter', 5, Match(0, 100)))
print(edge.lookup('never'))                   # (1, None) — negative cached

store.revise('meter', 0, 140)                 # ordinary source write
pub.publish(2)
print(edge.apply_control(pub.control(1, 2)))  # 2, no transport calls
try:
    print(edge.lookup('a'))                   # cached 100 no longer valid
except EdgeLookupError as error:
    print(error.reason)                       # payload_unavailable
bodies[(2, 'a')] = pub.fetch(2, 'a')
print(edge.lookup('a'))                       # (2, ('meter', 5, Match(0, 140)))
```

New deployments keep at most four successful editions, at most 32,768
observations across 8 subjects, 256 rate points per subject and 512 UTF-8 bytes
each for ids and subjects. Starting from the first successful cut, all later
editions together add at most 64 observation ids. Later changes go through
`observe` and `revise` only (including retries); the ordinary entry points and
legacy stores keep their existing contracts. `edge_lookup_scale_check.py`
measures both control packets on the 32,704-event scenario, runs the edge with
the source and edition directory removed, and counts actual transport calls.

## Run locally

Requires Python 3.9+ with SQLite 3.33+ and the standard library. The inputs are synthetic SKU events in a temporary database. The tests also inject a SQLite receipt-write rejection after an earlier receipt insert and check that the whole revision rolls back.

```sh
python3 -m venv .venv
.venv/bin/python -m pip check
.venv/bin/python -B -m unittest -v
.venv/bin/python -B demo.py
.venv/bin/python -B rate_plan_acceptance.py    # acceptance scenario 1, prints amounts/reasons
.venv/bin/python -B rate_plan_scale_check.py   # 32k-event publish window cost
.venv/bin/python -B retirement_acceptance.py   # cross-process review/retire/reclaim + space reclaimed
.venv/bin/python -B subject_move_demo.py       # two-file handoff incl. fenced retry and id_conflict
.venv/bin/python -B subject_move_acceptance.py # cross-process resume, collision and standalone target
.venv/bin/python -B subject_move_scale_check.py # 16k-row handoff switch window cost
.venv/bin/python -B recovery_demo.py
.venv/bin/python -B recovery_scale_check.py   # Linux peak-RSS check
.venv/bin/python -B edge_lookup_demo.py        # publish/install/retry after a body loss
.venv/bin/python -B edge_lookup_acceptance.py  # cross-process publish, on_cut and channel-down retry
.venv/bin/python -B edge_lookup_scale_check.py # 32,704-event control-packet bytes and off-line edge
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
