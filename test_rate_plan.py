import sqlite3
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from enrichment import Adjustment, Correction, Enricher, Match, RatePlanError


def _drive_to_ready(store, plan_id, limit=64):
    while True:
        ready, changed, exposure = store.rate_plan_step(plan_id, limit=limit)
        if ready:
            return changed, exposure


class RatePlanValidationTests(unittest.TestCase):
    def _store(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = Enricher(Path(tmp.name) / 'm.db')
        store.revise('s', 0, 100)
        return store

    def test_plan_id_and_edit_validation(self):
        store = self._store()
        with self.assertRaises(ValueError):
            store.start_rate_plan('bad id', [('s', 0, 1)])
        with self.assertRaises(ValueError):
            store.start_rate_plan('ok', [])
        with self.assertRaises(ValueError):
            store.start_rate_plan('ok', [('s', 0, 1)] * 33)
        with self.assertRaises(ValueError):
            store.start_rate_plan('ok', [('s', 0, 1), ('s', 0, 2)])  # dup key
        with self.assertRaises(ValueError):
            store.start_rate_plan('ok', [('s', 0, -1)])
        with self.assertRaises(ValueError):
            store.start_rate_plan('ok', [('s', 0, True)])  # bool is not an int
        with self.assertRaises(ValueError):
            store.rate_plan_step('ok', limit=0)
        with self.assertRaises(ValueError):
            store.rate_plan_step('ok', limit=257)

    def test_budget_bounds_and_bool_rejection(self):
        store = self._store()
        store.start_rate_plan('p', [('s', 0, 1)])
        _drive_to_ready(store, 'p')
        with self.assertRaises(ValueError):
            store.publish_rate_plan('p', max_exposure_cents=-1)
        with self.assertRaises(ValueError):
            store.publish_rate_plan('p', max_exposure_cents=True)
        with self.assertRaises(ValueError):
            store.publish_rate_plan('p', max_exposure_cents=32768 * (2**63 - 1) + 1)

    def test_busy_conflict_and_unknown_plan(self):
        store = self._store()
        store.start_rate_plan('p1', [('s', 0, 1)])
        # same id conflict takes precedence over the busy plan
        with self.assertRaises(RatePlanError) as caught:
            store.start_rate_plan('p1', [('s', 0, 2)])
        self.assertEqual(caught.exception.reason, 'plan_conflict')
        with self.assertRaises(RatePlanError) as caught:
            store.start_rate_plan('p2', [('s', 0, 2)])
        self.assertEqual(caught.exception.reason, 'busy')
        with self.assertRaises(RatePlanError) as caught:
            store.rate_plan_step('ghost')
        self.assertEqual(caught.exception.reason, 'unknown_plan')
        with self.assertRaises(RatePlanError) as caught:
            store.publish_rate_plan('ghost', max_exposure_cents=0)
        self.assertEqual(caught.exception.reason, 'unknown_plan')

    def test_cancel_is_noop_and_releases_id(self):
        store = self._store()
        store.cancel_rate_plan('never-existed')  # no-op, no error
        store.start_rate_plan('p', [('s', 0, 1)])
        _drive_to_ready(store, 'p')
        store.cancel_rate_plan('p')
        store.start_rate_plan('p', [('s', 0, 2)])  # id reusable
        _drive_to_ready(store, 'p')
        store.publish_rate_plan('p', max_exposure_cents=10**9)
        with self.assertRaises(RatePlanError) as caught:
            store.cancel_rate_plan('p')
        self.assertEqual(caught.exception.reason, 'plan_conflict')
        with self.assertRaises(RatePlanError) as caught:
            store.start_rate_plan('p', [('s', 0, 3)])
        self.assertEqual(caught.exception.reason, 'plan_conflict')

    def test_stepping_a_published_plan_is_a_conflict_not_unknown(self):
        store = self._store()
        store.start_rate_plan('p', [('s', 0, 1)])
        _drive_to_ready(store, 'p')
        store.publish_rate_plan('p', max_exposure_cents=10**9)
        with self.assertRaises(RatePlanError) as caught:
            store.rate_plan_step('p')
        self.assertEqual(caught.exception.reason, 'plan_conflict')
        # a genuinely unknown id stays unknown_plan
        with self.assertRaises(RatePlanError) as caught:
            store.rate_plan_step('ghost')
        self.assertEqual(caught.exception.reason, 'unknown_plan')


class RatePlanFlowTests(unittest.TestCase):
    def _scenario(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = Enricher(Path(tmp.name) / 'm.db')
        store.revise('meter', 0, 100)
        store.revise('meter', 20, 300)
        for event_id, tick in (('a', 5), ('c', 11), ('b', 15), ('d', 20)):
            store.observe(event_id, 'meter', tick)
        store.observe('u', 'sparse', 7)
        handle = store.start_period_close('p1', 0, 10)
        while handle.read_next(128):
            pass
        handle.finish()
        return store

    def test_preparation_is_invisible_until_publish(self):
        store = self._scenario()
        store.start_rate_plan('p', [('meter', 0, 140), ('meter', 10, 130), ('sparse', 0, 0)])
        ready, _c, _e = store.rate_plan_step('p', limit=3)
        self.assertFalse(ready)
        # another instance still sees the ordinary committed view
        other = Enricher(store.path)
        self.assertEqual(other.observe('a', 'meter', 5), Match(0, 100))
        self.assertEqual(other.observe('u', 'sparse', 7), None)
        self.assertEqual(other.corrections(), ())
        changed, exposure = _drive_to_ready(store, 'p', limit=3)
        self.assertEqual((changed, exposure), (4, 100))
        # still invisible while merely ready
        self.assertEqual(other.observe('a', 'meter', 5), Match(0, 100))

    def test_drift_invalidates_then_recomputes(self):
        store = self._scenario()
        store.start_rate_plan('p', [('meter', 0, 140), ('meter', 10, 130), ('sparse', 0, 0)])
        _drive_to_ready(store, 'p')
        # ordinary revision and a late arrival invalidate the cut
        store.revise('meter', 12, 125)
        store.observe('00-late', 'meter', 5)
        with self.assertRaises(RatePlanError) as caught:
            store.publish_rate_plan('p', max_exposure_cents=10**9)
        self.assertEqual(caught.exception.reason, 'not_ready')
        changed, exposure = _drive_to_ready(store, 'p', limit=4)
        # b@15 now picks the unedited 12->125 point; exposure rises to 110
        self.assertEqual((changed, exposure), (4, 110))
        with self.assertRaises(RatePlanError) as caught:
            store.publish_rate_plan('p', max_exposure_cents=105)
        self.assertEqual(caught.exception.reason, 'over_budget')
        # the rejected publish changed nothing publicly
        self.assertEqual(store.observe('a', 'meter', 5), Match(0, 100))

    def test_noop_revision_and_unrelated_writes_do_not_invalidate(self):
        store = self._scenario()
        store.revise('other', 0, 50)
        store.start_rate_plan('p', [('meter', 0, 140)])
        _drive_to_ready(store, 'p')
        store.revise('meter', 20, 300)       # same value, no effect
        store.revise('other', 0, 60)         # unrelated subject
        store.observe('zzz', 'other', 1)     # unrelated subject
        # replay an existing observation
        self.assertEqual(store.observe('a', 'meter', 5), Match(0, 100))
        # meter point 0 moves 100->140 for a,c,b; d@20 and sparse u are untouched
        ready, changed, exposure = store.rate_plan_step('p')
        self.assertEqual((ready, changed, exposure), (True, 3, 120))

    def test_effective_from_only_change_is_counted(self):
        store = self._scenario()
        # add a point at 10 keeping the same price: c@11 and b@15 move from
        # (0,100) to (10,100) -- effective_from changes, price does not.
        store.start_rate_plan('p', [('meter', 10, 100)])
        changed, exposure = _drive_to_ready(store, 'p')
        # two events change identity, zero amount difference each
        self.assertEqual(changed, 2)
        self.assertEqual(exposure, 0)
        last_before = max((c.sequence for c in store.corrections()), default=0)
        store.publish_rate_plan('p', max_exposure_cents=0)  # equal to budget is allowed
        receipts = store.corrections(after_sequence=last_before)
        self.assertEqual({c.observation for c in receipts}, {'b', 'c'})
        for receipt in receipts:
            self.assertEqual(receipt.before, Match(0, 100))
            self.assertEqual(receipt.after, Match(10, 100))

    def test_publish_receipts_order_and_idempotency(self):
        store = self._scenario()
        store.start_rate_plan('p', [('meter', 0, 140), ('meter', 10, 130), ('sparse', 0, 0)])
        _drive_to_ready(store, 'p')
        last_before = max((c.sequence for c in store.corrections()), default=0)
        changed, exposure = store.publish_rate_plan('p', max_exposure_cents=110)
        self.assertEqual((changed, exposure), (4, 100))
        receipts = store.corrections(after_sequence=last_before)
        # batch ordered by (subject, tick, id): meter events then sparse u
        self.assertEqual([c.observation for c in receipts],
                         ['a', 'c', 'b', 'u'])
        self.assertEqual([c.sequence for c in receipts],
                         list(range(last_before + 1, last_before + 5)))
        # unmatched -> explicit zero is a real change and stays distinct
        u = next(c for c in receipts if c.observation == 'u')
        self.assertIsNone(u.before)
        self.assertEqual(u.after, Match(0, 0))
        # b@15 moves from the (0,100) point to the new (10,130) point
        b = next(c for c in receipts if c.observation == 'b')
        self.assertEqual(b.before, Match(0, 100))
        self.assertEqual(b.after, Match(10, 130))
        # d@20 uses the untouched (20,300) point and is not in the batch
        self.assertFalse(any(c.observation == 'd' for c in receipts))
        # idempotent retry at the same budget produces nothing new
        again = store.publish_rate_plan('p', max_exposure_cents=110)
        self.assertEqual(again, (4, 100))
        self.assertEqual(len(store.corrections()), last_before + 4)
        with self.assertRaises(RatePlanError) as caught:
            store.publish_rate_plan('p', max_exposure_cents=999)
        self.assertEqual(caught.exception.reason, 'plan_conflict')

    def test_live_writes_after_publish_continue_sequence(self):
        store = self._scenario()
        store.start_rate_plan('p', [('meter', 0, 140)])
        _drive_to_ready(store, 'p')
        store.publish_rate_plan('p', max_exposure_cents=10**9)
        last = max(c.sequence for c in store.corrections())
        later = store.revise('meter', 0, 999)
        self.assertEqual([c.sequence for c in later],
                         list(range(last + 1, last + 1 + len(later))))
        # a later-arriving event cannot join the published batch
        store.observe('brand-new', 'meter', 5)
        self.assertEqual(store.observe('brand-new', 'meter', 5), Match(0, 999))

    def test_sealed_period_book_untouched_but_adjustments_appended(self):
        store = self._scenario()
        store.start_rate_plan('p', [('meter', 0, 140), ('sparse', 0, 0)])
        _drive_to_ready(store, 'p')
        before_adj = len(store.settlement_adjustments())
        store.publish_rate_plan('p', max_exposure_cents=10**9)
        # original sealed book keeps the old price of 100
        book = store.period_rows('p1')
        self.assertEqual(book[0][3], Match(0, 100))
        adjustments = store.settlement_adjustments(after_sequence=before_adj)
        a = next(x for x in adjustments if x.observation == 'a')
        self.assertEqual((a.before_cents, a.after_cents), (100, 140))
        u = next(x for x in adjustments if x.observation == 'u')
        self.assertEqual((u.before_cents, u.after_cents), (None, 0))

    def test_exporting_period_keeps_pre_publish_snapshot(self):
        store = self._scenario()
        store.start_rate_plan('p', [('meter', 0, 140)])
        _drive_to_ready(store, 'p')
        p2 = store.start_period_close('p2', 10, 20)
        p2.read_next(128)
        # watermark of every adjustment booked before the publish
        before_watermark = max((a.sequence for a in store.settlement_adjustments(limit=128)),
                               default=0)
        store.publish_rate_plan('p', max_exposure_cents=10**9)
        # the publish appends adjustments for the already-sealed p1 only, never
        # for the still-exporting p2
        new_adjustments = store.settlement_adjustments(after_sequence=before_watermark)
        self.assertTrue(new_adjustments)
        self.assertTrue(all(a.period != 'p2' for a in new_adjustments))
        while p2.read_next(128):
            pass
        # the normal seal then books the difference against the pinned snapshot
        sealed = p2.finish()
        self.assertEqual([a.observation for a in sealed], ['b', 'c'])
        for adjustment in sealed:
            self.assertEqual(adjustment.before_cents, 100)
            self.assertEqual(adjustment.after_cents, 140)
        # the sealed original book still carries the snapshot-era price
        rows = store.period_rows('p2')
        self.assertTrue(all(row[3] is None or row[3].price_cents in (100, 300)
                            for row in rows))

    def test_state_survives_reopen(self):
        store = self._scenario()
        store.start_rate_plan('p', [('meter', 0, 140)])
        _drive_to_ready(store, 'p')
        reopened = Enricher(store.path)
        ready, changed, exposure = reopened.rate_plan_step('p')
        self.assertEqual((ready, changed, exposure), (True, 3, 120))
        reopened.publish_rate_plan('p', max_exposure_cents=10**9)
        again = Enricher(store.path)
        self.assertEqual(again.observe('a', 'meter', 5), Match(0, 140))
        self.assertEqual(again.publish_rate_plan('p', max_exposure_cents=10**9), (3, 120))

    def test_sealing_a_period_after_ready_invalidates_the_cut(self):
        store = self._scenario()
        # a plan that changes nothing in price keeps the event set identical;
        # only a later seal of a period containing an involved event matters.
        store.revise('meter', 0, 140)
        store.revise('meter', 10, 130)
        store.start_rate_plan('p', [('meter', 0, 140), ('meter', 10, 130)])
        _drive_to_ready(store, 'p')
        handle = store.start_period_close('px', 10, 20)
        while handle.read_next(128):
            pass
        handle.finish()
        with self.assertRaises(RatePlanError) as caught:
            store.publish_rate_plan('p', max_exposure_cents=10**9)
        self.assertEqual(caught.exception.reason, 'not_ready')
        # re-preparation reaches ready again and the publish still succeeds
        changed, exposure = _drive_to_ready(store, 'p')
        self.assertEqual((changed, exposure), (0, 0))
        changed, exposure = store.publish_rate_plan('p', max_exposure_cents=0)
        self.assertEqual((changed, exposure), (0, 0))

    def test_deployment_limits_on_subjects_and_points(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = Enricher(Path(tmp.name) / 'm.db')
        for index in range(9):
            store.revise('subj%d' % index, 0, 100)
        with self.assertRaises(ValueError):
            store.start_rate_plan('too-many',
                                  [('subj%d' % i, 0, 1) for i in range(9)])
        # 256 existing points plus one new candidate point exceeds the cap
        store.revise('crowded', 0, 100)
        for start in range(1, 256):
            store.revise('crowded', start, 100)
        with self.assertRaises(ValueError):
            store.start_rate_plan('crowded-plan', [('crowded', 300, 1)])

    def test_exposure_keeps_full_precision_beyond_64_bits(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = Enricher(Path(tmp.name) / 'm.db')
        big = 2**63 - 1
        store.revise('m', 0, big)
        for index in range(3):
            store.observe('e%d' % index, 'm', index + 1)
        store.start_rate_plan('p', [('m', 0, 0)])
        changed, exposure = _drive_to_ready(store, 'p')
        self.assertEqual(exposure, 3 * big)
        self.assertGreater(exposure, 2**63)
        # equal budget is allowed and the oversized integer round-trips on retry
        result = store.publish_rate_plan('p', max_exposure_cents=3 * big)
        self.assertEqual(result, (3, 3 * big))
        self.assertEqual(
            store.publish_rate_plan('p', max_exposure_cents=3 * big), (3, 3 * big))

    def test_publish_window_stays_inside_the_tracked_budgets(self):
        store = self._scenario()
        store.start_rate_plan('p', [('meter', 0, 140), ('sparse', 0, 0)])
        _drive_to_ready(store, 'p')
        store.publish_rate_plan('p', max_exposure_cents=10**9)
        # DDL swaps change no rows; only the refs upserts and the plan update do.
        self.assertLessEqual(store.last_publish_changes, 256)
        self.assertLessEqual(store.last_publish_statements, 256)
        self.assertLessEqual(store.last_publish_steps, 20000)


if __name__ == '__main__':
    unittest.main()
