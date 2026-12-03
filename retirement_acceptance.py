"""Acceptance scenario for correction retirement and review tickets.

Drives the full story through real operating-system processes (so no ticket
state can rely on a live connection):

  1. an audit revision emits three corrections and a 16,384-event bulk rate
     plan emits one correction each;
  2. a reviewer process opens ticket ``r1``, acks the first correction and
     exits with the second pulled-but-unacknowledged;
  3. an operations process retires every issued correction;
  4. late global readers and a late audit ticket observe ``history_retired``
     while other subjects and post-retirement audit writes still flow;
  5. a third process reclaims: the unacknowledged and unread r1 rows stay
     protected, the rest is physically released and the file shrinks.

All measurement points happen with no other file activity.
"""
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
from pathlib import Path

ROOT = Path(__file__).resolve().parent
BULK_EVENTS = 16384


def _run(workdir, snippet):
    source = textwrap.dedent(snippet).strip()
    completed = subprocess.run(
        [sys.executable, '-I', '-c',
         'import sys; sys.path.insert(0, %r); exec(compile(%r, "child", "exec"))'
         % (str(ROOT), source)],
        capture_output=True, text=True, cwd=workdir)
    if completed.returncode:
        raise SystemExit('child failed:\nSTDOUT:\n%s\nSTDERR:\n%s'
                         % (completed.stdout, completed.stderr))
    return completed.stdout.strip()


def _dir_bytes(directory):
    return sum(entry.stat().st_size
               for entry in os.scandir(directory) if entry.is_file())


def main():
    workdir = tempfile.mkdtemp(prefix='retire-acceptance-')
    db_path = os.path.join(workdir, 'meter.db')
    print('workdir:', workdir)

    # --------------------------------------------------------------- writer
    # Three audit corrections, then the original bulk build format for the
    # 16,384 large observation ids, then a real bulk plan producing receipts.
    _run(workdir, """
        import sqlite3
        from enrichment import Enricher
        path = %r
        store = Enricher(path)
        store.revise('audit', 0, 100)
        for i in range(3):
            store.observe('audit-%%d' %% i, 'audit', i + 1)
        first = store.revise('audit', 0, 140)
        assert [c.sequence for c in first] == [1, 2, 3], first

        store.revise('bulk', 0, 100)
        ids = [('b%%05d-' %% n) + ('z' * 500) for n in range(%d)]
        assert all(len(x.encode()) <= 512 for x in ids)
        with sqlite3.connect(path) as raw:
            raw.execute('BEGIN')
            raw.executemany(
                'INSERT INTO observations (id, subject, tick, matched_start, price) '
                'VALUES (?,?,?,?,?)',
                [(x, 'bulk', n + 1, 0, 100) for n, x in enumerate(ids)])
            raw.commit()
        store.start_rate_plan('bulk-1', [('bulk', 0, 110)])
        while True:
            ready, changed, exposure = store.rate_plan_step('bulk-1', limit=256)
            if ready:
                break
        changed, exposure = store.publish_rate_plan('bulk-1', max_exposure_cents=10**18)
        assert changed == %d, changed
        print('bulk changed=%%d exposure=%%d' %% (changed, exposure))
    """ % (db_path, BULK_EVENTS, BULK_EVENTS))
    issued = 3 + BULK_EVENTS
    print('issued corrections: 3 audit + %d bulk = %d' % (BULK_EVENTS, issued))

    size_before_ticket = _dir_bytes(workdir)

    # --------------------------------------------- reviewer process for r1
    _run(workdir, """
        from enrichment import Enricher
        store = Enricher(%r)
        upper = store.open_correction_review('r1', 'audit')
        assert upper == %d, upper
        first = store.read_correction_review('r1', limit=1)
        assert [c.sequence for c in first] == [1], first
        assert store.ack_correction_review('r1', 1) == 1
        second = store.read_correction_review('r1', limit=1)
        assert [c.sequence for c in second] == [2], second
        # exit without acknowledging sequence 2
    """ % (db_path, issued))
    print('reviewer: r1 opened, seq 1 acked, seq 2 pulled unacked, process exited')

    size_after_ticket = _dir_bytes(workdir)
    ticket_growth = size_after_ticket - size_before_ticket
    print('ticket process directory growth: %d bytes (limit 1 MiB)' % ticket_growth)
    assert ticket_growth <= 1024 * 1024, ticket_growth

    # --------------------------------------------- operations: retire all
    retire_out = _run(workdir, """
        from enrichment import Enricher, CorrectionReviewError
        store = Enricher(%r)
        effective = store.retire_corrections(%d)
        assert effective == %d, effective
        try:
            store.corrections(0)
        except CorrectionReviewError as error:
            assert error.reason == 'history_retired'
            print('global corrections(0) rejected:', error.reason)
        try:
            store.open_correction_review('late-audit', 'audit')
        except CorrectionReviewError as error:
            assert error.reason == 'history_retired'
            print('late audit ticket rejected:', error.reason)
    """ % (db_path, issued, issued))
    print(retire_out)

    # ------------------ other subject writes and a new audit correction
    late_out = _run(workdir, """
        from enrichment import Enricher, CorrectionReviewError
        store = Enricher(%r)
        store.revise('other', 0, 50)
        store.observe('o1', 'other', 1)
        other_first = store.revise('other', 0, 60)
        assert [c.sequence for c in other_first] == [%d], other_first
        # a brand-new subject ticket still opens at position 0
        upper = store.open_correction_review('other-r1', 'other', after_sequence=0)
        assert upper == %d, upper
        page = store.read_correction_review('other-r1')
        assert [c.sequence for c in page] == [%d], page
        store.ack_correction_review('other-r1', %d)
        store.close_correction_review('other-r1')
        # the global stream past the retired cutoff only sees the new row
        tail = store.corrections(%d)
        assert [c.sequence for c in tail] == [%d], tail
        # one new audit correction beyond the cutoff
        audit_new = store.revise('audit', 0, 180)
        assert [c.sequence for c in audit_new] == [%d, %d, %d], audit_new
        # ticket positioned on the old third audit sequence still admits, and
        # only sees the newly written corrections
        upper = store.open_correction_review('audit-new', 'audit', after_sequence=3)
        assert upper == %d, upper
        page = store.read_correction_review('audit-new')
        assert [c.sequence for c in page] == [%d, %d, %d], page
        print('late writes: other=%%d audit-ticket=%%s' %% (
            other_first[0].sequence, [c.sequence for c in page]))
    """ % (db_path,
           issued + 1, issued + 1, issued + 1, issued + 1,
           issued, issued + 1,
           issued + 2, issued + 3, issued + 4,
           issued + 4,
           issued + 2, issued + 3, issued + 4))
    print(late_out)

    size_before_reclaim = _dir_bytes(workdir)

    # --------------------------------------------- third process: reclaim
    reclaim_out = _run(workdir, """
        from enrichment import Enricher, CorrectionReviewError
        store = Enricher(%r)
        discarded, protected = store.reclaim_corrections()
        # r1 protects unacked seq 2 and unread seq 3; everything else retired
        # (all bulk rows + audit seq 1) is released.
        assert protected == 2, protected
        assert discarded == %d - 2, discarded
        print('first reclaim: discarded=%%d protected=%%d' %% (discarded, protected))
        # reopening the ticket: trying to ack seq 3 first is a mismatch
        try:
            store.ack_correction_review('r1', 3)
        except CorrectionReviewError as error:
            assert error.reason == 'ack_mismatch'
            print('ack seq 3 before re-reading rejected:', error.reason)
        # a different page size still returns the previously pulled seq 2
        again = store.read_correction_review('r1', limit=7)
        assert [c.sequence for c in again] == [2], again
        assert store.ack_correction_review('r1', 2) == 2
        rest = store.read_correction_review('r1')
        assert [c.sequence for c in rest] == [3], rest
        # r1 can never see the post-retirement audit corrections
        assert store.ack_correction_review('r1', 3) == 3
        assert store.read_correction_review('r1') == ()
        store.close_correction_review('r1')
        discarded2, protected2 = store.reclaim_corrections()
        assert (discarded2, protected2) == (2, 0), (discarded2, protected2)
        print('second reclaim: discarded=%%d protected=%%d' %% (discarded2, protected2))
    """ % (db_path, issued))
    print(reclaim_out)

    size_after_reclaim = _dir_bytes(workdir)

    # -------------------------------------------------- size assertions
    shrink = size_before_reclaim - size_after_reclaim
    print('directory size before ticket process : %d bytes' % size_before_ticket)
    print('directory size after ticket process  : %d bytes' % size_after_ticket)
    print('directory size before reclaim        : %d bytes' % size_before_reclaim)
    print('directory size after reclaim         : %d bytes' % size_after_reclaim)
    print('reclaim shrinkage                    : %d bytes (%.2f MiB)'
          % (shrink, shrink / 1048576))
    assert shrink >= 4 * 1024 * 1024, 'expected at least 4 MiB released'

    # --------------------------------------- final online-stream sanity
    final_out = _run(workdir, """
        from enrichment import Enricher
        store = Enricher(%r)
        # the new audit ticket and the global stream still read online rows
        page = store.read_correction_review('audit-new')
        assert [c.sequence for c in page] == [%d, %d, %d], page
        tail = store.corrections(%d)
        seqs = [c.sequence for c in tail]
        assert seqs == [%d, %d, %d, %d], seqs
        print('final online streams ok:', seqs)
    """ % (db_path,
           issued + 2, issued + 3, issued + 4,
           issued,
           issued + 1, issued + 2, issued + 3, issued + 4))
    print(final_out)
    print('ACCEPTANCE RETIREMENT OK')


if __name__ == '__main__':
    main()
