import os
import sqlite3
import subprocess
import sys
import textwrap
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from enrichment import (Correction, CorrectionReviewError, Enricher, Match,
                        RatePlanError)


def _audit_store(path, *, observations=3):
    store = Enricher(path)
    store.revise('audit', 0, 100)
    for index in range(observations):
        store.observe('a%d' % index, 'audit', index + 1)
    return store


class ReviewValidationTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = _audit_store(Path(self.tmp.name) / 'm.db')
        self.store.revise('audit', 0, 140)

    def test_review_id_and_integer_validation(self):
        for bad in ('', 'bad id', 'x' * 33, 1, b'ok'):
            with self.assertRaises(ValueError):
                self.store.open_correction_review(bad, 'audit')
        with self.assertRaises(ValueError):
            self.store.open_correction_review('r', 'audit', after_sequence=True)
        with self.assertRaises(ValueError):
            self.store.open_correction_review('r', 'audit', after_sequence=-1)
        with self.assertRaises(ValueError):
            self.store.open_correction_review('r', 'audit', after_sequence=2**63)
        with self.assertRaises(ValueError):
            self.store.read_correction_review('r', limit=0)
        with self.assertRaises(ValueError):
            self.store.read_correction_review('r', limit=129)
        with self.assertRaises(ValueError):
            self.store.ack_correction_review('r', True)
        with self.assertRaises(ValueError):
            self.store.retire_corrections(True)

    def test_after_sequence_cannot_exceed_issued_max(self):
        with self.assertRaises(ValueError):
            self.store.open_correction_review('r', 'audit', after_sequence=999)

    def test_review_id_never_reused_even_after_close(self):
        self.store.open_correction_review('r1', 'audit')
        with self.assertRaises(CorrectionReviewError) as caught:
            self.store.open_correction_review('r1', 'audit')
        self.assertEqual(caught.exception.reason, 'review_conflict')
        self.store.close_correction_review('r1')
        with self.assertRaises(CorrectionReviewError) as caught:
            self.store.open_correction_review('r1', 'audit')
        self.assertEqual(caught.exception.reason, 'review_conflict')

    def test_unknown_and_closed_tickets_raise_keyerror(self):
        with self.assertRaises(KeyError):
            self.store.read_correction_review('ghost')
        with self.assertRaises(KeyError):
            self.store.ack_correction_review('ghost', 1)
        with self.assertRaises(KeyError):
            self.store.close_correction_review('ghost')
        self.store.open_correction_review('r1', 'audit')
        self.store.close_correction_review('r1')
        self.store.close_correction_review('r1')  # repeatable
        with self.assertRaises(KeyError):
            self.store.read_correction_review('r1')
        with self.assertRaises(KeyError):
            self.store.ack_correction_review('r1', 1)

    def test_retire_cutoff_bounds(self):
        with self.assertRaises(ValueError):
            self.store.retire_corrections(-1)
        with self.assertRaises(ValueError):
            self.store.retire_corrections(2**63)
        with self.assertRaises(ValueError):
            self.store.retire_corrections(999)


class ReviewFlowTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'm.db'
        self.store = _audit_store(self.path, observations=4)
        self.corrections = self.store.revise('audit', 0, 140)
        self.assertEqual([c.sequence for c in self.corrections], [1, 2, 3, 4])

    def test_ticket_pins_upper_bound_and_paging(self):
        upper = self.store.open_correction_review('r1', 'audit')
        self.assertEqual(upper, 4)
        # corrections written after opening never join the ticket
        later = self.store.revise('audit', 0, 999)
        self.assertEqual([c.sequence for c in later], [5, 6, 7, 8])
        page = self.store.read_correction_review('r1', limit=2)
        self.assertEqual([c.sequence for c in page], [1, 2])
        # the pulled page is stable across limit changes and new instances
        self.assertEqual([c.sequence for c in
                          self.store.read_correction_review('r1', limit=128)], [1, 2])
        reopened = Enricher(self.path)
        self.assertEqual([c.sequence for c in
                          reopened.read_correction_review('r1', limit=1)], [1, 2])
        with self.assertRaises(CorrectionReviewError) as caught:
            reopened.ack_correction_review('r1', 1)
        self.assertEqual(caught.exception.reason, 'ack_mismatch')
        self.assertEqual(reopened.ack_correction_review('r1', 2), 2)
        # idempotent retry at the confirmed position
        self.assertEqual(reopened.ack_correction_review('r1', 2), 2)
        next_page = reopened.read_correction_review('r1')
        self.assertEqual([c.sequence for c in next_page], [3, 4])
        self.assertEqual(reopened.ack_correction_review('r1', 4), 4)
        self.assertEqual(reopened.read_correction_review('r1'), ())
        # no pending page: only the current position is accepted idempotently
        self.assertEqual(reopened.ack_correction_review('r1', 4), 4)
        with self.assertRaises(CorrectionReviewError) as caught:
            reopened.ack_correction_review('r1', 3)
        self.assertEqual(caught.exception.reason, 'ack_mismatch')
        # later corrections stay invisible to the closed-range ticket
        self.assertEqual(reopened.read_correction_review('r1'), ())

    def test_ticket_state_survives_reopen(self):
        self.store.open_correction_review('r1', 'audit', after_sequence=1)
        page = self.store.read_correction_review('r1', limit=2)
        self.assertEqual([c.sequence for c in page], [2, 3])
        reopened = Enricher(self.path)
        self.assertEqual([c.sequence for c in
                          reopened.read_correction_review('r1')], [2, 3])
        self.assertEqual(reopened.ack_correction_review('r1', 3), 3)
        again = Enricher(self.path)
        self.assertEqual([c.sequence for c in again.read_correction_review('r1')], [4])

    def test_correction_content_round_trips(self):
        self.store.open_correction_review('r1', 'audit')
        page = self.store.read_correction_review('r1')
        self.assertEqual(page, tuple(self.corrections))
        first = page[0]
        self.assertEqual(first.before, Match(0, 100))
        self.assertEqual(first.after, Match(0, 140))
        self.assertEqual(first.observation, 'a0')

    def test_subject_scoped_retirement_check(self):
        # another subject retires first; the audit ticket is unaffected
        self.store.revise('other', 0, 50)
        self.store.observe('o1', 'other', 1)
        other_corr = self.store.revise('other', 0, 60)
        self.assertEqual([c.sequence for c in other_corr], [5])
        self.assertEqual(self.store.retire_corrections(5), 5)
        # the global stream has lost retired history past cursor 0
        with self.assertRaises(CorrectionReviewError) as caught:
            self.store.corrections(0)
        self.assertEqual(caught.exception.reason, 'history_retired')
        # but a fresh audit ticket is fine: audit's own retired mark is 4...
        # audit corrections 1..4 are retired too, so cursor 0 must be refused
        with self.assertRaises(CorrectionReviewError) as caught:
            self.store.open_correction_review('r-audit', 'audit')
        self.assertEqual(caught.exception.reason, 'history_retired')
        # while a ticket past the audit retired mark is allowed
        self.assertEqual(self.store.open_correction_review(
            'r-audit2', 'audit', after_sequence=4), 5)

    def test_other_subject_retirement_does_not_block_ticket(self):
        store = Enricher(Path(self.tmp.name) / 'iso.db')
        store.revise('s1', 0, 10)
        store.observe('x', 's1', 1)
        s1_corr = store.revise('s1', 0, 20)
        store.retire_corrections(s1_corr[-1].sequence)
        # a brand new subject with no retired corrections can still open at 0
        store.revise('s2', 0, 70)
        store.observe('y', 's2', 1)
        store.revise('s2', 0, 80)
        self.assertEqual(store.open_correction_review('r2', 's2',
                                                       after_sequence=0),
                         max(c.sequence for c in store.corrections(
                             s1_corr[-1].sequence)))

    def test_global_corrections_unchanged_without_retirement(self):
        # legacy behavior: no maintenance tables, plain reads
        fresh = Enricher(Path(self.tmp.name) / 'legacy.db')
        fresh.revise('z', 0, 1)
        fresh.observe('q', 'z', 1)
        rows = fresh.revise('z', 0, 2)
        self.assertEqual([c.sequence for c in fresh.corrections()],
                         [c.sequence for c in rows])
        self.assertEqual(fresh.corrections(rows[0].sequence), rows[1:])
        with sqlite3.connect(fresh.path) as db:
            names = {r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertNotIn('correction_meta', names)


class RetireReclaimTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.path = Path(self.tmp.name) / 'm.db'
        self.store = _audit_store(self.path, observations=4)
        self.store.revise('audit', 0, 140)  # sequences 1..4

    def test_retirement_only_moves_forward_and_is_idempotent(self):
        self.assertEqual(self.store.retire_corrections(2), 2)
        self.assertEqual(self.store.retire_corrections(2), 2)
        self.assertEqual(self.store.retire_corrections(1), 2)
        self.assertEqual(self.store.retire_corrections(4), 4)

    def test_reclaim_protects_pending_and_unread_then_releases(self):
        self.store.open_correction_review('r1', 'audit')
        page = self.store.read_correction_review('r1', limit=2)  # pending 1,2
        self.assertEqual([c.sequence for c in page], [1, 2])
        self.store.ack_correction_review('r1', 2)
        self.store.retire_corrections(4)
        # 1,2 were confirmed; 3,4 remain inside the unread ticket range
        self.assertEqual(self.store.reclaim_corrections(), (2, 2))
        # already-released rows are not counted again
        self.assertEqual(self.store.reclaim_corrections(), (0, 2))
        # cannot ack an unread sequence without pulling its page
        with self.assertRaises(CorrectionReviewError) as caught:
            self.store.ack_correction_review('r1', 3)
        self.assertEqual(caught.exception.reason, 'ack_mismatch')
        rest = self.store.read_correction_review('r1')
        self.assertEqual([c.sequence for c in rest], [3, 4])
        self.store.ack_correction_review('r1', 4)
        self.assertEqual(self.store.reclaim_corrections(), (2, 0))
        # protected rows remain readable through the ticket even while retired
        self.assertEqual(self.store.read_correction_review('r1'), ())

    def test_protected_retired_row_still_reads_original_content(self):
        self.store.open_correction_review('r1', 'audit', after_sequence=2)
        self.store.retire_corrections(4)
        self.assertEqual(self.store.reclaim_corrections(), (2, 2))
        page = self.store.read_correction_review('r1')
        self.assertEqual([c.sequence for c in page], [3, 4])
        self.assertEqual(page[0].after, Match(0, 140))

    def test_two_tickets_on_one_row_close_one_keeps_protection(self):
        later = self.store.revise('audit', 0, 200)  # seq 5..8
        self.assertEqual([c.sequence for c in later], [5, 6, 7, 8])
        self.store.open_correction_review('t1', 'audit', after_sequence=4)
        self.store.open_correction_review('t2', 'audit', after_sequence=4)
        self.assertEqual([c.sequence for c in
                          self.store.read_correction_review('t1')], [5, 6, 7, 8])
        self.assertEqual([c.sequence for c in
                          self.store.read_correction_review('t2')], [5, 6, 7, 8])
        self.store.retire_corrections(8)
        # both tickets start after sequence 4, so 1..4 are released while
        # 5..8 are protected by both (counted once)
        self.assertEqual(self.store.reclaim_corrections(), (4, 4))
        self.store.close_correction_review('t1')
        # t2 still owes every row, so nothing more is released
        self.assertEqual(self.store.reclaim_corrections(), (0, 4))
        self.assertEqual([c.sequence for c in
                          self.store.read_correction_review('t2')], [5, 6, 7, 8])
        self.store.ack_correction_review('t2', 8)
        self.store.close_correction_review('t2')
        self.assertEqual(self.store.reclaim_corrections(), (4, 0))

    def test_online_rows_are_never_reclaimed(self):
        self.store.open_correction_review('r1', 'audit')
        self.store.read_correction_review('r1', limit=2)  # pending 1,2
        self.store.retire_corrections(2)
        discarded, protected = self.store.reclaim_corrections()
        # ticket protects 1,2 (unread) so nothing goes yet
        self.assertEqual((discarded, protected), (0, 2))
        self.store.ack_correction_review('r1', 2)
        self.assertEqual(self.store.reclaim_corrections(), (2, 0))
        # sequences 3,4 stay online even though nothing protects them
        self.assertEqual(
            [c.sequence for c in self.store.corrections(2)], [3, 4])

    def test_sequences_continue_after_full_reclaim_for_revise(self):
        self.store.retire_corrections(4)
        self.assertEqual(self.store.reclaim_corrections(), (4, 0))
        with sqlite3.connect(self.path) as db:
            self.assertEqual(db.execute('SELECT COUNT(*) FROM receipts').fetchone()[0], 0)
        later = self.store.revise('audit', 0, 222)
        self.assertEqual([c.sequence for c in later], [5, 6, 7, 8])
        with sqlite3.connect(self.path) as db:
            high = db.execute('SELECT max_sequence FROM correction_meta').fetchone()[0]
        self.assertEqual(high, 8)

    def test_sequences_continue_after_full_reclaim_for_rate_plan(self):
        # provision rate planning, publish once, retire everything, then publish
        # again and confirm the batch continues from the durable high-water mark
        store = self.store
        store.retire_corrections(0)  # provision the maintenance tables
        store.start_rate_plan('p1', [('audit', 0, 150)])
        while True:
            ready, _c, _e = store.rate_plan_step('p1')
            if ready:
                break
        changed, _exp = store.publish_rate_plan('p1', max_exposure_cents=10**12)
        self.assertEqual(changed, 4)
        with sqlite3.connect(self.path) as db:
            high = db.execute('SELECT max_sequence FROM correction_meta').fetchone()[0]
        self.assertEqual(high, 8)  # 1..4 revise + 4 plan corrections
        store.retire_corrections(8)
        self.assertEqual(store.reclaim_corrections(), (8, 0))
        # ordinary revision continues at 9
        ordinary = store.revise('audit', 0, 250)
        self.assertEqual([c.sequence for c in ordinary], [9, 10, 11, 12])
        # a second published batch continues after the ordinary ones
        store.start_rate_plan('p2', [('audit', 0, 260)])
        while True:
            ready, _c, _e = store.rate_plan_step('p2')
            if ready:
                break
        changed, _exp = store.publish_rate_plan('p2', max_exposure_cents=10**12)
        self.assertEqual(changed, 4)
        rows = store.corrections(12)
        self.assertEqual([c.sequence for c in rows], [13, 14, 15, 16])
        self.assertTrue(all(c.after == Match(0, 260) for c in rows))

    def test_reclaim_without_retirement_is_a_noop(self):
        self.assertEqual(self.store.reclaim_corrections(), (0, 0))

    def test_full_retire_reopen_then_both_revision_paths_keep_content_and_sequence(self):
        small_dir = TemporaryDirectory()
        self.addCleanup(small_dir.cleanup)
        small_path = Path(small_dir.name) / 'small.db'
        store = Enricher(small_path)
        store.revise('m', 0, 100)
        store.observe('x', 'm', 1)
        store.observe('y', 'm', 2)
        original = store.revise('m', 0, 140)
        self.assertEqual(original, (
            Correction(1, 'x', Match(0, 100), Match(0, 140)),
            Correction(2, 'y', Match(0, 100), Match(0, 140))))
        store.retire_corrections(2)
        self.assertEqual(store.reclaim_corrections(), (2, 0))

        reopened = Enricher(small_path)
        ordinary = reopened.revise('m', 0, 160)
        self.assertEqual(ordinary, (
            Correction(3, 'x', Match(0, 140), Match(0, 160)),
            Correction(4, 'y', Match(0, 140), Match(0, 160))))

        reopened.start_rate_plan('p', [('m', 0, 180)])
        while not reopened.rate_plan_step('p')[0]:
            pass
        changed, _exp = reopened.publish_rate_plan('p', max_exposure_cents=10**12)
        self.assertEqual(changed, 2)
        batch = reopened.corrections(4)
        self.assertEqual(batch, (
            Correction(5, 'x', Match(0, 160), Match(0, 180)),
            Correction(6, 'y', Match(0, 160), Match(0, 180))))
        # ticket view shows its own range, global stream shows its own position
        self.assertEqual(reopened.open_correction_review('rv', 'm',
                                                         after_sequence=2), 6)
        view = reopened.read_correction_review('rv')
        self.assertEqual([c.sequence for c in view], [3, 4, 5, 6])
        self.assertEqual(view[-1], batch[-1])
        with self.assertRaises(CorrectionReviewError) as caught:
            reopened.corrections(0)
        self.assertEqual(caught.exception.reason, 'history_retired')

    def test_new_corrections_after_retirement_remain_online(self):
        self.store.retire_corrections(4)
        self.assertEqual(self.store.reclaim_corrections(), (4, 0))
        later = self.store.revise('audit', 0, 333)
        self.assertEqual([c.sequence for c in later], [5, 6, 7, 8])
        # global reader past the cutoff sees only the new online tail
        self.assertEqual([c.sequence for c in self.store.corrections(4)],
                         [5, 6, 7, 8])
        # a subject ticket positioned on the old third sequence still admits
        # only the newly written corrections
        upper = self.store.open_correction_review(
            'rnew', 'audit', after_sequence=4)
        self.assertEqual(upper, 8)
        page = self.store.read_correction_review('rnew')
        self.assertEqual([c.sequence for c in page], [5, 6, 7, 8])


class MultiProcessTests(unittest.TestCase):
    """Tickets must live in the database, not in the issuing connection."""

    def _run(self, tmp, snippet):
        script = textwrap.dedent(snippet)
        completed = subprocess.run(
            [sys.executable, '-I', '-c',
             'import sys; sys.path.insert(0, %r); exec(compile(%r, "child", "exec"))'
             % (str(Path(__file__).resolve().parent), script)],
            capture_output=True, text=True, cwd=tmp)
        if completed.returncode:
            self.fail('child failed:\nSTDOUT:\n%s\nSTDERR:\n%s'
                      % (completed.stdout, completed.stderr))
        return completed.stdout

    def test_ticket_used_from_three_independent_processes(self):
        with TemporaryDirectory() as tmp:
            path = os.path.join(tmp, 'm.db')
            self._run(tmp, """
                from enrichment import Enricher
                s = Enricher(%r)
                s.revise('audit', 0, 100)
                for i in range(4):
                    s.observe('a%%d' %% i, 'audit', i + 1)
                s.revise('audit', 0, 140)
            """ % path)
            self._run(tmp, """
                from enrichment import Enricher
                s = Enricher(%r)
                assert s.open_correction_review('r1', 'audit') == 4
                page = s.read_correction_review('r1', limit=2)
                assert [c.sequence for c in page] == [1, 2]
            """ % path)
            # the issuing process is gone; a second one still sees the pin
            out = self._run(tmp, """
                from enrichment import Enricher, CorrectionReviewError
                s = Enricher(%r)
                assert [c.sequence for c in s.read_correction_review('r1', limit=1)] == [1, 2]
                try:
                    s.ack_correction_review('r1', 1)
                except CorrectionReviewError as e:
                    assert e.reason == 'ack_mismatch'
                else:
                    raise AssertionError('ack_mismatch expected')
                assert s.ack_correction_review('r1', 2) == 2
                print('ack-ok')
            """ % path)
            self.assertIn('ack-ok', out)
            self._run(tmp, """
                from enrichment import Enricher
                s = Enricher(%r)
                page = s.read_correction_review('r1')
                assert [c.sequence for c in page] == [3, 4], page
                assert s.ack_correction_review('r1', 4) == 4
                assert s.read_correction_review('r1') == ()
            """ % path)


if __name__ == '__main__':
    unittest.main()
