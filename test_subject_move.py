"""Unit tests for the resumable SubjectMove handoff between two stores."""
import os
import sqlite3
import subprocess
import sys
import tempfile
import textwrap
import unittest
from pathlib import Path

from enrichment import Enricher, Match, SubjectMove, SubjectMoveError

ROOT = Path(__file__).resolve().parent


def drive_ready(move, limit=128, max_calls=500):
    for _ in range(max_calls):
        if move.prepare(limit=limit):
            return True
    raise AssertionError('prepare never reached ready')


def run_child(workdir, snippet):
    source = textwrap.dedent(snippet).strip()
    completed = subprocess.run(
        [sys.executable, '-I', '-c',
         'import sys; sys.path.insert(0, %r); exec(compile(%r, "child", "exec"))'
         % (str(ROOT), source)],
        capture_output=True, text=True, cwd=workdir)
    if completed.returncode:
        raise AssertionError('child failed:\nSTDOUT:\n%s\nSTDERR:\n%s'
                             % (completed.stdout, completed.stderr))
    return completed.stdout.strip()


class SubjectMoveValidationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.src = Path(self.tmp.name) / 'src.db'
        self.tgt = Path(self.tmp.name) / 'tgt.db'
        Enricher(self.src)
        Enricher(self.tgt)

    def test_input_validation(self):
        with self.assertRaises(ValueError):
            SubjectMove(1, self.tgt, 'm', 'meter')
        with self.assertRaises(ValueError):
            SubjectMove(self.src, self.tgt, 'bad id', 'meter')
        with self.assertRaises(ValueError):
            SubjectMove(self.src, self.tgt, 'm' * 33, 'meter')
        with self.assertRaises(ValueError):
            SubjectMove(self.src, self.tgt, 'm', '')
        with self.assertRaises(ValueError):
            SubjectMove(self.src, self.tgt, 'm', 5)
        with self.assertRaises(ValueError):
            SubjectMove(self.src, Path(self.tmp.name) / 'missing.db', 'm', 'meter')

    def test_same_file_is_move_conflict(self):
        with self.assertRaises(SubjectMoveError) as caught:
            SubjectMove(self.src, self.src, 'm', 'meter')
        self.assertEqual(caught.exception.reason, 'move_conflict')

    def test_limit_rejects_bad_values_and_bools(self):
        move = SubjectMove(self.src, self.tgt, 'm', 'meter')
        for bad in (0, 129, -1, True, False, 1.5, '8'):
            with self.assertRaises(ValueError):
                move.prepare(limit=bad)

    def test_id_reuse_with_other_arguments_conflicts(self):
        SubjectMove(self.src, self.tgt, 'm', 'meter')
        with self.assertRaises(SubjectMoveError) as caught:
            SubjectMove(self.src, self.tgt, 'm', 'other')
        self.assertEqual(caught.exception.reason, 'move_conflict')
        # reconstructing with the identical arguments is a resume, not an error
        SubjectMove(self.src, self.tgt, 'm', 'meter')

    def test_target_already_holding_subject_conflicts(self):
        target = Enricher(self.tgt)
        target.revise('meter', 0, 1)
        with self.assertRaises(SubjectMoveError) as caught:
            SubjectMove(self.src, self.tgt, 'm', 'meter')
        self.assertEqual(caught.exception.reason, 'move_conflict')
        target.observe('x', 'meter', 1)
        with self.assertRaises(SubjectMoveError):
            SubjectMove(self.src, self.tgt, 'm2', 'meter')

    def test_failed_target_registration_rolls_back_source(self):
        target = Enricher(self.tgt)
        target.revise('meter', 0, 1)
        with self.assertRaises(SubjectMoveError):
            SubjectMove(self.src, self.tgt, 'm', 'meter')
        with sqlite3.connect(self.src) as db:
            self.assertEqual(
                db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='subject_moves'")
                .fetchall(), [])
        # a corrected attempt registers cleanly
        SubjectMove(self.src, self.tgt, 'm', 'other')

    def test_max_eight_moves_per_database(self):
        # Eight terminal (conflict) handoffs fill the registration capacity;
        # conflict rows count toward the eight-move cap but not toward the
        # once-per-direction success limit.
        central = Path(self.tmp.name) / 'central.db'
        central_store = Enricher(central)
        central_store.revise('occupant', 0, 1)
        for index in range(8):
            peer = Path(self.tmp.name) / ('peer%d.db' % index)
            peer_store = Enricher(peer)
            subject = 'subj%d' % index
            peer_store.revise(subject, 0, 1)
            peer_store.observe('shared-id', subject, 1)
            move = SubjectMove(peer, central, 'mv%d' % index, subject)
            drive_ready(move)
            # central already owns the id under another subject -> id_conflict
            central_store.observe('shared-id', 'occupant', 1)
            with self.assertRaises(SubjectMoveError):
                move.commit()
        extra = Path(self.tmp.name) / 'extra.db'
        Enricher(extra)
        with self.assertRaises(SubjectMoveError) as caught:
            SubjectMove(extra, central, 'ninth', 'ninth-subject')
        self.assertEqual(caught.exception.reason, 'move_conflict')

    def test_one_success_per_direction_blocks_a_second(self):
        target = Path(self.tmp.name) / 'done.db'
        Enricher(target)
        move = SubjectMove(self.src, target, 'm1', 'meter')
        drive_ready(move)
        move.commit()
        # the source cannot export again even though no move is unfinished
        other = Path(self.tmp.name) / 'other.db'
        Enricher(other)
        with self.assertRaises(SubjectMoveError) as caught:
            SubjectMove(self.src, other, 'm2', 'water')
        self.assertEqual(caught.exception.reason, 'move_conflict')

    def test_only_one_unfinished_move_at_a_time(self):
        other_target = Path(self.tmp.name) / 'other.db'
        Enricher(other_target)
        SubjectMove(self.src, self.tgt, 'm1', 'meter')
        with self.assertRaises(SubjectMoveError) as caught:
            SubjectMove(self.src, other_target, 'm2', 'water')
        self.assertEqual(caught.exception.reason, 'move_conflict')

    def test_sealed_period_blocks_registration(self):
        store = Enricher(self.src)
        store.revise('meter', 0, 100)
        store.observe('a', 'meter', 1)
        handle = store.start_period_close('p1', 0, 10)
        while handle.read_next(128):
            pass
        handle.finish()
        with self.assertRaises(SubjectMoveError) as caught:
            SubjectMove(self.src, self.tgt, 'm', 'meter')
        self.assertEqual(caught.exception.reason, 'move_conflict')


class SubjectMoveFlowTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.src = Path(self.tmp.name) / 'src.db'
        self.tgt = Path(self.tmp.name) / 'tgt.db'
        self.source = Enricher(self.src)
        self.target = Enricher(self.tgt)
        self.source.revise('meter', 0, 100)
        self.source.revise('meter', 10, 200)
        self.source.observe('a', 'meter', 5)
        self.source.observe('b', 'meter', 15)
        self.source.observe('u', 'sparse', 2)
        self.target.revise('other', 0, 700)
        self.target.observe('o1', 'other', 1)

    def _move(self, move_id='m1', subject='meter'):
        return SubjectMove(self.src, self.tgt, move_id, subject)

    def test_prepare_is_invisible_to_legacy_entries(self):
        move = self._move()
        drive_ready(move, limit=1)
        # target cannot write the moving subject, other subjects keep working
        with self.assertRaises(SubjectMoveError) as caught:
            self.target.observe('z', 'meter', 1)
        self.assertEqual(caught.exception.reason, 'not_owner')
        with self.assertRaises(SubjectMoveError):
            self.target.revise('meter', 0, 1)
        self.assertEqual(self.target.observe('o2', 'other', 2), Match(0, 700))
        # source keeps serving while preparing
        self.assertEqual(self.source.observe('a', 'meter', 5), Match(0, 100))
        # the moved subject and its rates are not visible through legacy reads
        with sqlite3.connect(self.tgt) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM observations WHERE subject='meter'").fetchone()[0], 0)
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM refs WHERE subject='meter'").fetchone()[0], 0)

    def test_successful_commit_transfers_observations_and_rates(self):
        move = self._move()
        drive_ready(move)
        count = move.commit()
        self.assertEqual(count, 2)
        # source lost ownership
        for call in (lambda: self.source.observe('n', 'meter', 9),
                     lambda: self.source.revise('meter', 0, 9)):
            with self.assertRaises(SubjectMoveError) as caught:
                call()
            self.assertEqual(caught.exception.reason, 'not_owner')
        # target serves replays and late ids with the imported rate card
        self.assertEqual(self.target.observe('a', 'meter', 5), Match(0, 100))
        self.assertEqual(self.target.observe('b', 'meter', 15), Match(10, 200))
        self.assertEqual(self.target.observe('late', 'meter', 12), Match(10, 200))
        self.assertEqual(self.target.observe('early', 'meter', 1), Match(0, 100))
        # unrelated target data survived
        self.assertEqual(self.target.observe('o1', 'other', 1), Match(0, 700))
        # inbound id reused for another subject still raises the legacy conflict
        with self.assertRaises(ValueError):
            self.target.observe('a', 'other', 5)
        # no corrections were produced by the move itself
        self.assertEqual(self.target.corrections(), ())
        # the source's own correction history is untouched
        self.assertEqual(self.source.corrections(), ())

    def test_unmatched_observation_stays_unmatched(self):
        self.source.observe('lonely', 'blank', 4)
        move = SubjectMove(self.src, self.tgt, 'm2', 'blank')
        drive_ready(move)
        self.assertEqual(move.commit(), 1)
        self.assertIsNone(Enricher(self.tgt).observe('lonely', 'blank', 4))

    def test_drift_invalidates_until_reprepared(self):
        move = self._move()
        drive_ready(move)
        self.source.observe('late', 'meter', 7)
        with self.assertRaises(SubjectMoveError) as caught:
            move.commit()
        self.assertEqual(caught.exception.reason, 'not_ready')
        # source still accepting after the refused commit
        self.assertEqual(self.source.observe('late', 'meter', 7), Match(0, 100))
        drive_ready(move)
        self.assertEqual(move.commit(), 3)
        self.assertEqual(Enricher(self.tgt).observe('late', 'meter', 7), Match(0, 100))

    def test_rate_change_invalidates_but_replay_and_noop_do_not(self):
        move = self._move()
        drive_ready(move)
        # benign writes keep the candidate valid
        self.source.observe('a', 'meter', 5)                    # replay
        self.source.revise('meter', 0, 100)                     # no-op repricing
        self.source.observe('zz', 'sparse', 1)                  # unrelated subject
        self.assertTrue(move.prepare())
        # an actual price change invalidates it
        self.source.revise('meter', 0, 101)
        with self.assertRaises(SubjectMoveError):
            move.commit()
        drive_ready(move)
        self.assertEqual(move.commit(), 2)
        self.assertEqual(Enricher(self.tgt).observe('a', 'meter', 5), Match(0, 101))

    def test_id_conflict_preserves_local_data_and_restores_source(self):
        move = self._move()
        drive_ready(move)
        self.target.observe('a', 'other', 9)   # colliding local observation
        with self.assertRaises(SubjectMoveError) as caught:
            move.commit()
        self.assertEqual(caught.exception.reason, 'id_conflict')
        self.assertEqual(caught.exception.observation, 'a')
        # local observation and rate preserved
        self.assertEqual(self.target.observe('a', 'other', 9), Match(0, 700))
        # nothing migrated
        with sqlite3.connect(self.tgt) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM observations WHERE subject='meter'").fetchone()[0], 0)
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM refs WHERE subject='meter'").fetchone()[0], 0)
        # source serves again, target still refuses the subject
        self.assertEqual(self.source.observe('new', 'meter', 8), Match(0, 100))
        with self.assertRaises(SubjectMoveError) as caught:
            self.target.observe('m', 'meter', 8)
        self.assertEqual(caught.exception.reason, 'not_owner')
        # repeating the commit reports the same conflict deterministically
        with self.assertRaises(SubjectMoveError) as caught:
            move.commit()
        self.assertEqual(caught.exception.reason, 'id_conflict')
        self.assertEqual(caught.exception.observation, 'a')

    def test_non_colliding_local_writes_survive_activation(self):
        move = self._move()
        drive_ready(move)
        self.target.observe('local', 'other', 4)
        self.target.revise('other', 0, 750)
        self.assertEqual(move.commit(), 2)
        target = Enricher(self.tgt)
        self.assertEqual(target.observe('local', 'other', 4), Match(0, 750))
        self.assertEqual(target.observe('o1', 'other', 1), Match(0, 750))
        self.assertEqual(target.observe('a', 'meter', 5), Match(0, 100))
        # ordinary target revision appends corrections in the normal sequence
        receipts = target.revise('meter', 0, 140)
        self.assertEqual([r.observation for r in receipts], ['a'])
        self.assertEqual(receipts[0].before, Match(0, 100))
        self.assertEqual(receipts[0].after, Match(0, 140))

    def test_fenced_state_refuses_both_ends_but_other_subjects_flow(self):
        move = self._move()
        drive_ready(move)

        def fence(stage):
            if stage == 'source_fenced':
                raise RuntimeError('stop here')
        with self.assertRaises(RuntimeError):
            move.commit(on_boundary=fence)
        for store in (self.source, self.target):
            with self.assertRaises(SubjectMoveError) as caught:
                store.observe('a', 'meter', 5)
            self.assertEqual(caught.exception.reason, 'handoff_in_progress')
            with self.assertRaises(SubjectMoveError) as caught:
                store.revise('meter', 0, 5)
            self.assertEqual(caught.exception.reason, 'handoff_in_progress')
        # other subjects are unaffected on both databases
        self.assertEqual(self.target.observe('o3', 'other', 2), Match(0, 700))
        self.assertEqual(self.source.observe('s1', 'sparse', 9), None)
        # resume completes the handoff
        self.assertEqual(SubjectMove(self.src, self.tgt, 'm1', 'meter').commit(), 2)

    def test_commit_before_ready_is_not_ready(self):
        move = self._move()
        move.prepare(limit=1)
        with self.assertRaises(SubjectMoveError) as caught:
            move.commit()
        self.assertEqual(caught.exception.reason, 'not_ready')

    def test_on_boundary_receives_both_stages_after_commits(self):
        move = self._move()
        drive_ready(move)
        events = []
        count = move.commit(on_boundary=events.append)
        self.assertEqual(count, 2)
        self.assertEqual(events, ['source_fenced', 'target_active'])

    def test_reopen_completes_handoff_without_source_reachable_for_target(self):
        move = self._move()
        drive_ready(move)
        self.assertEqual(move.commit(), 2)
        # the target database is independently openable and writable
        target = Enricher(self.tgt)
        self.assertEqual(target.observe('a', 'meter', 5), Match(0, 100))
        target.observe('brandnew', 'meter', 6)
        self.assertEqual(target.observe('brandnew', 'meter', 6), Match(0, 100))

    def test_subject_size_limits_enforced(self):
        long_subject = 's' * 513
        with self.assertRaises(ValueError):
            SubjectMove(self.src, self.tgt, 'm', long_subject)
        # 512 UTF-8 bytes is accepted
        extra = Path(self.tmp.name) / 'e.db'
        Enricher(extra)
        SubjectMove(self.src, extra, 'm', 's' * 512)

    def test_period_close_after_handoff_includes_migrated_and_late(self):
        move = self._move()
        drive_ready(move)
        move.commit()
        target = Enricher(self.tgt)
        target.observe('late-close', 'meter', 8)
        handle = target.start_period_close('pc', 0, 20)
        rows = []
        while True:
            page = handle.read_next(128)
            if not page:
                break
            rows.extend(page)
        sealed = handle.finish()
        ids = {row[0] for row in rows}
        self.assertIn('a', ids)
        self.assertIn('b', ids)
        self.assertIn('late-close', ids)
        # local other-subject data is in the same book as well
        self.assertIn('o1', ids)


class SubjectMoveCrossProcessTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.work = self.tmp.name
        self.src = str(Path(self.work) / 'src.db')
        self.tgt = str(Path(self.work) / 'tgt.db')

    def test_fenced_resume_and_conflict_in_separate_processes(self):
        run_child(self.work, """
            from enrichment import Enricher, SubjectMove
            s = Enricher(%r); t = Enricher(%r)
            s.revise('meter', 0, 100)
            s.observe('a', 'meter', 5)
            t.revise('other', 0, 700)
            m = SubjectMove(%r, %r, 'm1', 'meter')
            while not m.prepare(limit=2):
                pass
            s.observe('late', 'meter', 7)
            try:
                m.commit()
            except Exception as e:
                assert e.reason == 'not_ready'
            while not m.prepare(limit=2):
                pass
            def boom(stage):
                if stage == 'source_fenced':
                    raise SystemExit(7)
            try:
                m.commit(on_boundary=boom)
            except SystemExit as e:
                assert e.code == 7
        """ % (self.src, self.tgt, self.src, self.tgt))
        # a second process finds both ends fenced for the moving subject
        out = run_child(self.work, """
            from enrichment import Enricher, SubjectMoveError
            for path, label in ((%r, 'source'), (%r, 'target')):
                store = Enricher(path)
                try:
                    store.observe('a', 'meter', 5)
                except SubjectMoveError as e:
                    print(label, e.reason)
        """ % (self.src, self.tgt))
        self.assertEqual(out.split(), ['source', 'handoff_in_progress',
                                       'target', 'handoff_in_progress'])
        # target still accepts other subjects and then creates a collision
        run_child(self.work, """
            from enrichment import Enricher
            t = Enricher(%r)
            assert t.observe('a', 'other', 9).price_cents == 700
        """ % self.tgt)
        # resuming coordinator gets the deterministic id_conflict
        out = run_child(self.work, """
            from enrichment import SubjectMove, SubjectMoveError
            m = SubjectMove(%r, %r, 'm1', 'meter')
            try:
                m.commit()
            except SubjectMoveError as e:
                print(e.reason, e.observation)
        """ % (self.src, self.tgt))
        self.assertEqual(out, 'id_conflict a')
        # afterwards source serves, target still refuses the subject
        out = run_child(self.work, """
            from enrichment import Enricher, SubjectMoveError
            s = Enricher(%r)
            print('source', s.observe('fresh', 'meter', 3).price_cents)
            t = Enricher(%r)
            print('local', t.observe('a', 'other', 9).price_cents)
            try:
                t.observe('x', 'meter', 3)
            except SubjectMoveError as e:
                print('target', e.reason)
        """ % (self.src, self.tgt))
        self.assertEqual(out.split(),
                         ['source', '100', 'local', '700', 'target', 'not_owner'])


if __name__ == '__main__':
    unittest.main()
