"""Acceptance scenarios for the resumable subject handoff.

Both scenarios run the coordinator and every verifier in real, independent
operating-system processes so no state can rely on an in-memory handle:

  1. a handoff fenced at ``source_fenced`` collides with a local target id;
     the resumed coordinator reports a deterministic ``id_conflict`` and the
     source keeps serving the subject while the target keeps refusing it;
  2. a handoff fenced at both boundaries activates successfully; the target
     then runs fully independently (the source file is moved away), prices
     late events from the imported rate card, appends ordinary corrections,
     and a later period close sees both migrated and late observations.
"""
import os
import shutil
import subprocess
import sys
import tempfile
import textwrap
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def run(workdir, snippet):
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


def scenario_one(work):
    src = os.path.join(work, 's1-src.db')
    tgt = os.path.join(work, 's1-tgt.db')
    print('--- scenario 1: collision after a source_fenced exit ---')
    run(work, """
        from enrichment import Enricher, SubjectMove, SubjectMoveError
        s, t = Enricher(%r), Enricher(%r)
        s.revise('meter', 0, 100)
        s.observe('a', 'meter', 5)
        t.revise('other', 0, 700)
        m = SubjectMove(%r, %r, 'h1', 'meter')
        while not m.prepare(limit=2):
            pass
        # a late event after the first ready cut invalidates it
        s.observe('late', 'meter', 7)
        try:
            m.commit()
        except SubjectMoveError as e:
            print('stale candidate refused:', e.reason)
        print('source still accepts the late replay:',
              s.observe('late', 'meter', 7).price_cents)
        while not m.prepare(limit=2):
            pass
        def boom(stage):
            if stage == 'source_fenced':
                raise SystemExit(11)
        try:
            m.commit(on_boundary=boom)
        except SystemExit as e:
            assert e.code == 11
        print('coordinator exited at source_fenced')
    """ % (src, tgt, src, tgt))

    print(run(work, """
        from enrichment import Enricher, SubjectMoveError
        reasons = []
        for path, label in ((%r, 'source'), (%r, 'target')):
            store = Enricher(path)
            try:
                store.observe('a', 'meter', 5)
            except SubjectMoveError as e:
                reasons.append(label + '=' + e.reason)
        print('replay of meter/a on both ends:', ', '.join(reasons))
        # the target's other subject keeps accepting
        print('target other/a accepted:', Enricher(%r).observe('a', 'other', 5).price_cents)
    """ % (src, tgt, tgt)))

    print(run(work, """
        from enrichment import SubjectMove, SubjectMoveError
        m = SubjectMove(%r, %r, 'h1', 'meter')
        try:
            m.commit()
        except SubjectMoveError as e:
            print('resumed commit:', e.reason, 'observation=' + str(e.observation))
        # the same conflict is reported again, identically
        try:
            SubjectMove(%r, %r, 'h1', 'meter').commit()
        except SubjectMoveError as e:
            print('repeated commit:', e.reason, 'observation=' + str(e.observation))
    """ % (src, tgt, src, tgt)))

    print(run(work, """
        from enrichment import Enricher, SubjectMoveError
        s, t = Enricher(%r), Enricher(%r)
        print('source accepts a new meter event:',
              s.observe('fresh', 'meter', 3).price_cents)
        try:
            t.observe('x', 'meter', 3)
        except SubjectMoveError as e:
            print('target still refuses meter:', e.reason)
        print('target keeps serving other/a:',
              t.observe('a', 'other', 5).price_cents)
        print('target rate card for other still intact:',
              t.observe('a', 'other', 5).effective_from)
    """ % (src, tgt)))


def scenario_two(work):
    src = os.path.join(work, 's2-src.db')
    tgt = os.path.join(work, 's2-tgt.db')
    print('--- scenario 2: successful activation, independent target ---')
    run(work, """
        from enrichment import Enricher, SubjectMove
        s, t = Enricher(%r), Enricher(%r)
        # the observation at tick 3 predates every rate point, so it stays
        # genuinely unmatched; the two regions start at ticks 10 and 20.
        s.observe('unmatched-event', 'meter', 3)
        s.revise('meter', 10, 100)
        s.revise('meter', 20, 200)
        s.observe('a', 'meter', 15)
        s.observe('b', 'meter', 25)
        t.revise('other', 0, 700)
        m = SubjectMove(%r, %r, 'h2', 'meter')
        while not m.prepare(limit=2):
            pass
        def boom(stage):
            if stage == 'source_fenced':
                raise SystemExit(12)
        try:
            m.commit(on_boundary=boom)
        except SystemExit as e:
            assert e.code == 12
        print('coordinator exited at source_fenced')
    """ % (src, tgt, src, tgt))

    # before resuming, the target only accepts non-colliding local work
    run(work, """
        from enrichment import Enricher
        t = Enricher(%r)
        print('non-colliding local event:', t.observe('local1', 'other', 2).price_cents)
        print('ordinary local repricing:', t.revise('other', 0, 750)[0].after.price_cents)
    """ % tgt)

    run(work, """
        from enrichment import SubjectMove
        events = []
        m = SubjectMove(%r, %r, 'h2', 'meter')
        def boom(stage):
            if stage == 'target_active':
                raise SystemExit(13)
        try:
            m.commit(on_boundary=boom)
        except SystemExit as e:
            assert e.code == 13
        print('coordinator exited at target_active')
        # reopening completes the durable bookkeeping without duplicate writes
        n = SubjectMove(%r, %r, 'h2', 'meter').commit()
        print('resumed commit imported count:', n)
    """ % (src, tgt, src, tgt))

    # move the source away, then drive the target as a standalone process
    hidden = src + '.hidden'
    shutil.move(src, hidden)
    try:
        print(run(work, """
            import sqlite3
            from enrichment import Enricher, Match
            t = Enricher(%r)
            # the migrated unmatched observation stays unmatched on the target
            assert t.observe('unmatched-event', 'meter', 3) is None
            # replays of migrated ids create nothing new
            assert t.observe('a', 'meter', 15) == Match(10, 100)
            assert t.observe('b', 'meter', 25) == Match(20, 200)
            with sqlite3.connect(%r) as db:
                assert db.execute("SELECT COUNT(*) FROM observations WHERE id='a'").fetchone()[0] == 1
            # using a migrated id for another subject still identity-conflicts
            try:
                t.observe('a', 'other', 5)
            except ValueError:
                print('migrated id reused elsewhere: ValueError')
            # late events are priced from the imported card boundaries
            print('late@5 stays unmatched:', t.observe('late-low', 'meter', 5))
            print('late@12 priced:', t.observe('late-mid', 'meter', 12).price_cents)
            print('late@22 priced:', t.observe('late-high', 'meter', 22).price_cents)
            # an ordinary target repricing appends corrections with the right order
            receipts = t.revise('meter', 10, 140)
            print('revision corrections:',
                  [(r.observation,
                    None if r.before is None else r.before.price_cents,
                    r.after.price_cents) for r in receipts])
            handle = t.start_period_close('pc', 0, 30)
            rows = []
            while True:
                page = handle.read_next(128)
                if not page:
                    break
                rows.extend(page)
            handle.finish()
            ids = sorted(row[0] for row in rows)
            print('period close ids:', ids)
            assert 'unmatched-event' in ids and 'a' in ids and 'b' in ids
            assert 'late-low' in ids and 'late-mid' in ids and 'late-high' in ids
            print('standalone target verified with source file unreachable')
        """ % (tgt, tgt)))
    finally:
        shutil.move(hidden, src)

    # with the source back, retrying the commit is idempotent and correction-free
    print(run(work, """
        import sqlite3
        from enrichment import SubjectMove
        before = sqlite3.connect(%r).execute('SELECT COUNT(*) FROM receipts').fetchone()[0]
        n = SubjectMove(%r, %r, 'h2', 'meter').commit()
        after = sqlite3.connect(%r).execute('SELECT COUNT(*) FROM receipts').fetchone()[0]
        print('retry after source restored: count=%%d receipts %%d->%%d' %% (n, before, after))
        assert n == 3 and before == after
    """ % (tgt, src, tgt, tgt)))


def main():
    work = tempfile.mkdtemp(prefix='subject-move-acceptance-')
    print('workdir:', work)
    scenario_one(work)
    scenario_two(work)
    print('ACCEPTANCE SUBJECT MOVE OK')


if __name__ == '__main__':
    main()
