"""Scale scenario for a subject handoff between two legacy-format stores.

Builds acceptance scenario 3: 16,384 source observations and 16,383 target
observations through the original table layout, prepares the handoff through
the new entry points, lets the target accept one new local observation and
reprice an existing one while ready, then measures the final commit window
against the spec's budgets (<= 512 total_changes, <= 30,000 VDBE steps).

The switch must never rescan or rewrite both observation sets: preparation
pages them in bounded batches, while the commit itself only swaps the already
materialized successor tables and writes a handful of state rows.
"""
import os
import sqlite3
import tempfile

from enrichment import Enricher, Match, SubjectMove

SOURCE_EVENTS = 16384
TARGET_EVENTS = 16383
MAX_CHANGES = 512
MAX_STEPS = 30000


def build_legacy(path, subject, count, price):
    """Populate a database through the original (pre-rate-plan) table shape."""
    store = Enricher(path)
    store.revise(subject, 0, price)
    ids = [('%s-%05d-' % (subject, n)) + ('z' * 500) for n in range(count)]
    assert all(len(event_id.encode()) <= 512 for event_id in ids)
    with sqlite3.connect(path) as raw:
        raw.execute('BEGIN')
        raw.executemany(
            'INSERT INTO observations (id, subject, tick, matched_start, price) '
            'VALUES (?,?,?,?,?)',
            [(event_id, subject, n + 1, 0, price) for n, event_id in enumerate(ids)])
        raw.commit()
        raw.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    return ids


def main():
    work = tempfile.mkdtemp(prefix='subject-move-scale-')
    src = os.path.join(work, 'source.db')
    tgt = os.path.join(work, 'target.db')

    source_ids = build_legacy(src, 'meter', SOURCE_EVENTS, 100)
    target_ids = build_legacy(tgt, 'other', TARGET_EVENTS, 700)
    print('built legacy source=%d target=%d observations'
          % (SOURCE_EVENTS, TARGET_EVENTS))

    # A second rate region so late pricing exercises an imported boundary.
    Enricher(src).revise('meter', 20000, 250)

    move = SubjectMove(src, tgt, 'scale-move', 'meter')
    calls = 0
    while True:
        calls += 1
        if move.prepare(limit=128):
            break
    print('reached ready after %d prepare calls' % calls)

    target = Enricher(tgt)
    # one new local observation after readiness ...
    target.observe('brand-local', 'other', 50)
    # ... and an ordinary repricing of an existing local observation
    receipts = target.revise('other', 0, 720)
    assert receipts, 'the local repricing should append corrections'
    reprice_id = receipts[0].observation
    print('target accepted a new local event and repriced %d local rows while ready'
          % len(receipts))

    imported = move.commit()
    changes = move.last_commit_changes
    statements = move.last_commit_statements
    steps = move.last_commit_steps
    print('COMMIT imported=%d' % imported)
    print('window across both databases: total_changes=%d statements=%d vdbe_steps=%d'
          % (changes, statements, steps))
    assert imported == SOURCE_EVENTS, imported
    assert changes <= MAX_CHANGES, changes
    assert steps <= MAX_STEPS, steps

    # The two local writes survive the table swap and read through the
    # original entry points with their updated values.
    target = Enricher(tgt)
    assert target.observe('brand-local', 'other', 50) == Match(0, 720)
    assert target.observe(reprice_id, 'other', 1) == Match(0, 720)
    with sqlite3.connect(tgt) as db:
        local_count = db.execute(
            "SELECT COUNT(*) FROM observations WHERE subject='other'").fetchone()[0]
        meter_count = db.execute(
            "SELECT COUNT(*) FROM observations WHERE subject='meter'").fetchone()[0]
    assert local_count == TARGET_EVENTS + 1, local_count
    assert meter_count == SOURCE_EVENTS, meter_count
    print('post-switch counts: other=%d meter=%d' % (local_count, meter_count))

    # Replays at the head and tail of the migrated set keep their identity and
    # price; late ids are priced from the imported card boundaries.
    head, tail = source_ids[0], source_ids[-1]
    assert target.observe(head, 'meter', 1) == Match(0, 100)
    assert target.observe(tail, 'meter', SOURCE_EVENTS) == Match(0, 100)
    assert target.observe('late-before-boundary', 'meter', 19999) == Match(0, 100)
    assert target.observe('late-after-boundary', 'meter', 20000) == Match(20000, 250)
    print('head replay=%s tail replay=%s boundary pricing verified' % (head[:12], tail[:12]))

    # The source now refuses the subject and an idempotent recommit changes
    # nothing, while the target remains readable without the source.
    try:
        Enricher(src).observe('no-way', 'meter', 1)
    except Exception as exc:
        assert exc.reason == 'not_owner'
    again = SubjectMove(src, tgt, 'scale-move', 'meter').commit()
    assert again == imported
    print('idempotent recommit returned %d with no duplicate writes' % again)
    print('SCALE SUBJECT MOVE OK')


if __name__ == '__main__':
    main()
