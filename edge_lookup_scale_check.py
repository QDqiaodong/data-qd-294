"""Scale check for edge lookup publishing and control-packet size.

Builds acceptance scenario 3: 32,704 observations with ~512-byte random ids
across 8 subjects, publishes edition 1, then adds 64 long-lived ids through the
ordinary entry point and changes one rate segment covering over 16,384
observations.  A simulated edge pre-caches positives inside and outside the
changed interval, the interval boundary, other subjects and a persistent
negative, then switches with the *actual* control packet while the content
channel is down.  The source store and edition directory are moved out of
reach before the edge runs, so only the packet and the offline body snapshot
are available.
"""
import os
import random
import shutil
import sqlite3
import string
import tempfile

from edge_lookup import EdgeLookup, EdgeLookupError, LookupPublisher, Match
from enrichment import Enricher

EVENTS = 32704
NEW_IDS = 64
LIMIT = 98304


def build(path):
    rng = random.Random(23)
    alphabet = string.ascii_letters + string.digits
    ids = [('e%06d-' % n) + ''.join(rng.choices(alphabet, k=504)) for n in range(EVENTS)]
    assert all(len(event_id.encode()) == 512 for event_id in ids)
    subjects = ['s%d' % n for n in range(8)]
    store = Enricher(path)
    for subject in subjects:
        store.revise(subject, 0, 100)
    with sqlite3.connect(path) as db:
        db.execute('BEGIN')
        db.executemany(
            'INSERT INTO observations (id, subject, tick, matched_start, price) '
            'VALUES (?,?,?,?,?)',
            [(event_id, subjects[n % 8], n + 1, 0, 100) for n, event_id in enumerate(ids)])
        db.commit()
        db.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    return ids, subjects


def main():
    work = tempfile.mkdtemp(prefix='edge-lookup-scale-')
    src = os.path.join(work, 'source.db')
    editions = os.path.join(work, 'editions')
    ids, subjects = build(src)
    print('built %d observations across %d subjects' % (len(ids), len(subjects)))

    pub = LookupPublisher(src, editions)
    pub.publish(1)
    packet1 = pub.control(0, 1)
    print('initial control packet: %d bytes (limit %d)' % (len(packet1), LIMIT))
    assert len(packet1) <= LIMIT

    calls = [0]

    def fetch(edition, observation):
        calls[0] += 1
        return pub.fetch(edition, observation)

    edge = EdgeLookup(fetch)
    assert edge.apply_control(packet1) == 1

    # Subject s0 spans every eighth event; the repricing below covers all of it.
    changed = [ids[EVENTS // 8], ids[EVENTS // 8 * 3], ids[EVENTS // 8 * 7]]
    stable = [ids[1], ids[EVENTS // 8 * 2 + 1], ids[EVENTS // 8 * 6 + 3]]
    boundary = ids[EVENTS - 7]          # last row outside the changed subject
    absent = 'persistently-absent-' + 'q' * 490
    for key in changed + stable + [boundary]:
        assert edge.lookup(key)[1][2].price_cents == 100
    assert edge.lookup(absent) == (1, None)
    print('edition-1 edge cached %d positives and 1 negative using %d fetches'
          % (len(changed) + len(stable) + 1, calls[0]))

    # 64 new long ids through the ordinary entry point; some sort before ids.
    new_ids = ['!%04d-' % n + 'z' * 506 for n in range(NEW_IDS)]
    store = Enricher(src)
    for n, key in enumerate(new_ids):
        store.observe(key, subjects[n % 8], n + 1)
    store.revise(subjects[0], 0, 140)        # every s0 row: EVENTS/8 > 16,384
    pub.publish(2)
    packet2 = pub.control(1, 2)
    print('switch control packet 1->2: %d bytes (limit %d)' % (len(packet2), LIMIT))
    assert len(packet2) <= LIMIT, len(packet2)

    # Snapshot the bodies the edge may ask for, then take the source and the
    # edition directory away before the edge runs.
    offline = {}
    for key in changed + stable + [boundary, absent] + new_ids:
        for edition in (1, 2):
            offline[(edition, key)] = pub.fetch(edition, key)

    def offline_fetch(edition, observation):
        calls[0] += 1
        if channel['broken']:
            return None
        return offline.get((edition, observation))

    channel = {'broken': True}
    hidden_src, hidden_ed = src + '.hidden', editions + '.hidden'
    shutil.move(src, hidden_src)
    shutil.move(editions, hidden_ed)
    try:
        edge._fetch = offline_fetch
        before = calls[0]
        assert edge.apply_control(packet2) == 2
        assert calls[0] == before, 'install must not use content'

        # Unchanged positives and the persistent negative answer without content.
        for key in stable + [boundary]:
            edition, record = edge.lookup(key)
            assert (edition, record[2]) == (2, Match(0, 100)), record
        assert edge.lookup(absent) == (2, None)
        assert calls[0] == before, 'unchanged keys must not request content'

        refused = []
        for key in changed + new_ids:
            try:
                edge.lookup(key)
            except EdgeLookupError as exc:
                refused.append(exc.reason)
        print('channel down: %d unchanged answers without content; %d refused (%s)'
              % (len(stable) + 2, len(refused), ','.join(sorted(set(refused)))))
        assert set(refused) == {'payload_unavailable'}, refused
        assert calls[0] == before + len(refused), 'one fetch per refused key'

        channel['broken'] = False
        for key in changed:
            edition, record = edge.lookup(key)
            assert (edition, record[2]) == (2, Match(0, 140)), record
        for key in new_ids:
            edition, record = edge.lookup(key)
            expected = Match(0, 140) if record[0] == subjects[0] else Match(0, 100)
            assert (edition, record[2]) == (2, expected), record
        print('recovered: changed=%s boundary=%s new=%s absent=%s'
              % (edge.lookup(changed[0])[1][2],
                 edge.lookup(boundary)[1][2],
                 edge.lookup(new_ids[0])[1][2],
                 edge.lookup(absent)))
    finally:
        shutil.move(hidden_src, src)
        shutil.move(hidden_ed, editions)

    print('total content fetches: %d' % calls[0])
    print('SCALE EDGE LOOKUP OK')


if __name__ == '__main__':
    main()
