"""Scale scenario for a prepared, whole-batch rate-plan publish.

Builds the acceptance scenario 2: 32,767 meter events with ~512-byte ids, a plan
that reprices point 0 and inserts a new point, a late event inserted after the
first ready cut, and then a publish whose write window is measured against the
spec's row/statement/step budgets.
"""
import os
import random
import sqlite3
import string
import tempfile

from enrichment import Enricher

EVENTS = 32767
MAX_ROWS = 256
MAX_STATEMENTS = 256
MAX_STEPS = 20000


def main():
    tmp = tempfile.mkdtemp()
    path = os.path.join(tmp, 'scale.db')
    rng = random.Random(11)
    alphabet = string.ascii_letters + string.digits
    ids = [('e%05d-' % n) + ''.join(rng.choices(alphabet, k=500)) for n in range(EVENTS)]
    assert all(len(event_id.encode()) <= 512 for event_id in ids)

    store = Enricher(path)
    store.revise('meter', 0, 100)
    with sqlite3.connect(path) as db:
        db.execute('BEGIN')
        db.executemany(
            'INSERT INTO observations (id, subject, tick, matched_start, price) '
            'VALUES (?,?,?,?,?)',
            [(event_id, 'meter', n + 1, 0, 100) for n, event_id in enumerate(ids)])
        db.commit()

    # Reprice point 0 to 110 and insert a new point at tick 16,385 priced 120.
    store.start_rate_plan('big', [('meter', 0, 110), ('meter', 16385, 120)])
    calls = 0
    while True:
        ready, changed, exposure = store.rate_plan_step('big', limit=256)
        calls += 1
        if ready:
            break
    print('first ready after %d steps: changed=%d exposure=%d' % (calls, changed, exposure))

    # A real late event at tick 1 sorts ahead of every existing event.
    late_id = '000000-late'
    store.observe(late_id, 'meter', 1)
    with sqlite3.connect(path) as db:
        late_seq = db.execute('SELECT obs_seq FROM observations WHERE id=?',
                              (late_id,)).fetchone()[0]
        total_events = db.execute('SELECT COUNT(*) FROM observations').fetchone()[0]
    print('late event inserted, total events now=%d obs_seq=%d' % (total_events, late_seq))

    # The stale cut must be rebuilt; drive it back to ready with bounded steps.
    re_ready = store.rate_plan_step('big', limit=256)
    assert re_ready[0] is False, re_ready
    calls = 1
    while True:
        ready, changed, exposure = store.rate_plan_step('big', limit=256)
        calls += 1
        if ready:
            break
    print('re-ready after %d steps: changed=%d exposure=%d' % (calls, changed, exposure))

    # Matches on either side of the new effective boundary before publish.
    before_low = store.observe(ids[10], 'meter', 11)
    before_high = store.observe(ids[20000], 'meter', 20001)
    assert before_low == __import__('enrichment').Match(0, 100), before_low
    assert before_high == __import__('enrichment').Match(0, 100), before_high

    changed, exposure = store.publish_rate_plan('big', max_exposure_cents=10**18)
    rows = store.last_publish_changes
    statements = store.last_publish_statements
    steps = store.last_publish_steps
    print('PUBLISH changed=%d exposure=%d' % (changed, exposure))
    print('window: total_changes=%d statements=%d vdbe_steps<=%d'
          % (rows, statements, steps))
    assert rows <= MAX_ROWS, rows
    assert statements <= MAX_STATEMENTS, statements
    assert steps <= MAX_STEPS, steps

    # Boundary matches through the public entry points after publish.
    from enrichment import Match
    assert store.observe(ids[10], 'meter', 11) == Match(0, 110)
    assert store.observe(ids[16384], 'meter', 16385) == Match(16385, 120)
    assert store.observe(late_id, 'meter', 1) == Match(0, 110)
    print('boundary checks: tick11=%s tick16385=%s late=%s'
          % (store.observe(ids[10], 'meter', 11),
             store.observe(ids[16384], 'meter', 16385),
             store.observe(late_id, 'meter', 1)))

    # The late event must be part of the published correction batch, in order.
    receipts = store.corrections()
    names = [c.observation for c in receipts]
    assert names[0] == late_id, names[:3]
    assert late_id in names and len(names) == changed
    print('correction batch size=%d first=%s last=%s'
          % (len(names), names[0], names[-1]))

    # Exclusive-cursor style resumable read at the tail of the long sequence range.
    seq_watermark = receipts[-1].sequence
    tail = store.corrections(after_sequence=seq_watermark - 2)
    assert [c.sequence for c in tail] == [seq_watermark - 1, seq_watermark]
    print('tail cursor sequences=%s' % [c.sequence for c in tail])

    # Idempotent retry stays inside the same measured shape and changes nothing.
    again_changed, again_exposure = store.publish_rate_plan('big', max_exposure_cents=10**18)
    assert (again_changed, again_exposure) == (changed, exposure)
    assert len(store.corrections()) == len(names)
    print('idempotent retry: changed=%d exposure=%d receipts unchanged'
          % (again_changed, again_exposure))
    print('SCALE OK')


if __name__ == '__main__':
    main()
