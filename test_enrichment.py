import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import EXPECTED, exercise
from enrichment import Adjustment, Correction, Enricher, Match, PeriodCloseError


class EnrichmentTests(unittest.TestCase):
    def test_correction_bounds_survive_reopen(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'matches.db'
            self.assertEqual(exercise(path), (EXPECTED, Match(30, 300)))
            materialized = Enricher(path)
            self.assertEqual(materialized.observe('b', 'sku-1', 20), Match(20, 200))
            self.assertEqual(materialized.revise('sku-1', 20, 200), ())
            self.assertEqual(materialized.corrections(after_sequence=1), (EXPECTED[1],))

    def test_receipt_write_failure_rolls_back_all_matching_and_reference_changes(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'matches.db'
            materialized = Enricher(path)
            materialized.revise('sku-1', 0, 100)
            materialized.observe('a', 'sku-1', 2)
            materialized.observe('b', 'sku-1', 3)
            with closing(sqlite3.connect(path)) as db:
                db.execute("CREATE TRIGGER reject_receipt BEFORE INSERT ON receipts WHEN NEW.observation='b' "
                           "BEGIN SELECT RAISE(ABORT, 'receipt unavailable'); END")
                db.commit()
                with self.assertRaisesRegex(sqlite3.IntegrityError, 'receipt unavailable'):
                    materialized.revise('sku-1', 1, 150)
                self.assertEqual(materialized.corrections(), ())
                self.assertEqual(materialized.observe('a', 'sku-1', 2), Match(0, 100))
                self.assertEqual(materialized.observe('b', 'sku-1', 3), Match(0, 100))
                self.assertEqual(materialized.observe('c', 'sku-1', 4), Match(0, 100))
                db.execute('DROP TRIGGER reject_receipt')
                db.commit()
            self.assertEqual(materialized.revise('sku-1', 1, 150), (
                Correction(1, 'a', Match(0, 100), Match(1, 150)),
                Correction(2, 'b', Match(0, 100), Match(1, 150)),
                Correction(3, 'c', Match(0, 100), Match(1, 150)),
            ))


class PeriodCloseTests(unittest.TestCase):
    def _read_all(self, handle, limit=128):
        pages = []
        while True:
            page = handle.read_next(limit)
            pages.append(page)
            if not page:
                return pages

    def test_paged_export_is_stable_across_live_writes(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'matches.db'
            store = Enricher(path)
            store.revise('sku-1', 0, 100)
            self.assertEqual(store.observe('a', 'sku-1', 5), Match(0, 100))
            p1 = store.start_period_close('p1', 0, 10)
            self.assertEqual(self._read_all(p1), [(('a', 'sku-1', 5, Match(0, 100)),), ()])
            self.assertEqual(p1.finish(), ())

            store.observe('b', 'sku-1', 12)
            store.observe('c', 'sku-1', 15)
            store.observe('u', 'sku-2', 13)
            store.revise('sku-1', 20, 300)
            store.observe('d', 'sku-1', 20)
            p2 = store.start_period_close('p2', 10, 20)
            self.assertEqual(p2.read_next(1), (('b', 'sku-1', 12, Match(0, 100)),))
            self.assertEqual(store.observe('aa', 'sku-2', 11), None)
            other = Enricher(path)
            self.assertEqual([c.observation for c in other.revise('sku-1', 0, 140)],
                             ['a', 'b', 'c'])
            self.assertEqual(other.observe('late', 'sku-1', 14), Match(0, 140))
            self.assertEqual([c.observation for c in other.revise('sku-1', 15, 100)],
                             ['c'])
            self.assertEqual(store.settlement_adjustments(), (
                Adjustment(1, 'p1', 'a', 100, 140),))
            with self.assertRaises(KeyError):
                store.period_rows('p2')
            self.assertEqual(self._read_all(p2), [
                (('c', 'sku-1', 15, Match(0, 100)), ('u', 'sku-2', 13, None)), ()])
            self.assertEqual(p2.finish(), (
                Adjustment(2, 'p2', 'b', 100, 140),
                Adjustment(3, 'p2', 'late', None, 140)))
            self.assertEqual(store.period_rows('p1'),
                             (('a', 'sku-1', 5, Match(0, 100)),))
            self.assertEqual(store.period_rows('p2'), (
                ('b', 'sku-1', 12, Match(0, 100)),
                ('c', 'sku-1', 15, Match(0, 100)),
                ('u', 'sku-2', 13, None)))
            # d stays outside both periods.
            self.assertEqual(store.observe('d', 'sku-1', 20), Match(20, 300))

    def test_sealed_revisions_arrivals_and_paging(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'matches.db'
            store = Enricher(path)
            store.revise('sku-1', 0, 100)
            store.observe('a', 'sku-1', 5)
            p1 = store.start_period_close('p1', 0, 10)
            self._read_all(p1)
            p1.finish()

            self.assertEqual(store.revise('sku-1', 0, 150), (
                Correction(1, 'a', Match(0, 100), Match(0, 150)),))
            self.assertEqual(store.observe('late', 'sku-1', 5), Match(0, 150))
            self.assertEqual(store.observe('late', 'sku-1', 5), Match(0, 150))
            self.assertEqual(store.observe('unmatched', 'sku-9', 5), None)
            store.revise('sku-9', 0, 0)
            adjustments = store.settlement_adjustments()
            self.assertEqual(len(adjustments), 3)
            self.assertEqual(adjustments[-1], Adjustment(3, 'p1', 'unmatched', None, 0))
            self.assertEqual(store.settlement_adjustments(2, limit=2),
                             (adjustments[2],))
            reopened = Enricher(path)
            self.assertEqual(reopened.period_rows('p1'),
                             (('a', 'sku-1', 5, Match(0, 100)),))
            self.assertEqual(reopened.settlement_adjustments(), adjustments)

    def test_cross_period_revision_rolls_back_on_receipt_failure(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'matches.db'
            store = Enricher(path)
            store.revise('sku-1', 0, 100)
            store.observe('a', 'sku-1', 5)
            p1 = store.start_period_close('p1', 0, 10)
            self._read_all(p1)
            p1.finish()
            with closing(sqlite3.connect(path)) as db:
                db.execute("CREATE TRIGGER reject_receipt BEFORE INSERT ON receipts "
                           "WHEN NEW.observation='b' BEGIN SELECT RAISE(ABORT, "
                           "'receipt unavailable'); END")
                db.commit()
            store.observe('b', 'sku-1', 12)
            with closing(sqlite3.connect(path)) as db:
                with self.assertRaisesRegex(sqlite3.IntegrityError, 'receipt unavailable'):
                    store.revise('sku-1', 0, 140)
                self.assertEqual(store.corrections(), ())
                self.assertEqual(store.settlement_adjustments(), ())
                db.execute('DROP TRIGGER reject_receipt')
                db.commit()
            self.assertEqual([c.observation for c in store.revise('sku-1', 0, 140)],
                             ['a', 'b'])

    def test_cancel_discards_export_but_keeps_source_and_adjustments(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'matches.db'
            store = Enricher(path)
            store.revise('sku-1', 0, 100)
            store.observe('a', 'sku-1', 5)
            p1 = store.start_period_close('p1', 0, 10)
            p1.read_next()
            store.observe('b', 'sku-1', 6)
            store.revise('sku-1', 0, 130)
            p1.cancel()
            p1.cancel()
            with self.assertRaises(KeyError):
                store.period_rows('p1')
            self.assertEqual(store.settlement_adjustments(), ())
            fresh = store.start_period_close('p1', 0, 10)
            self.assertEqual(self._read_all(fresh), [
                (('a', 'sku-1', 5, Match(0, 130)), ('b', 'sku-1', 6, Match(0, 130)),), ()])
            self.assertEqual(fresh.finish(), ())

    def test_error_reasons_and_incomplete_close_side_effects(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'matches.db'
            store = Enricher(path)
            store.revise('sku-1', 0, 100)
            store.observe('a', 'sku-1', 5)
            first = store.start_period_close('p1', 0, 10)
            with self.assertRaises(PeriodCloseError) as caught:
                store.start_period_close('p1', 0, 10)
            self.assertEqual(caught.exception.reason, 'period_conflict')
            with self.assertRaises(PeriodCloseError) as caught:
                store.start_period_close('p2', 10, 20)
            self.assertEqual(caught.exception.reason, 'busy')
            with self.assertRaises(PeriodCloseError) as caught:
                first.finish()
            self.assertEqual(caught.exception.reason, 'incomplete')
            self.assertEqual(store.settlement_adjustments(), ())
            first.cancel()
            with self.assertRaises(PeriodCloseError) as caught:
                first.read_next()
            self.assertEqual(caught.exception.reason, 'cancelled')
            with self.assertRaises(PeriodCloseError) as caught:
                first.finish()
            self.assertEqual(caught.exception.reason, 'cancelled')
            with self.assertRaises(ValueError):
                store.start_period_close('bad id', 0, 1)
            with self.assertRaises(ValueError):
                store.start_period_close('p3', 5, 5)

    def test_legacy_database_is_opened_in_place(self):
        with TemporaryDirectory() as tmp:
            path = Path(tmp) / 'matches.db'
            with closing(sqlite3.connect(path)) as db:
                db.execute('CREATE TABLE refs (subject TEXT, start INTEGER, price INTEGER NOT NULL, '
                           'PRIMARY KEY (subject, start))')
                db.execute('CREATE TABLE observations (id TEXT PRIMARY KEY, subject TEXT NOT NULL, '
                           'tick INTEGER NOT NULL, matched_start INTEGER, price INTEGER)')
                db.execute('CREATE INDEX observations_by_time ON observations (subject, tick, id)')
                db.execute('CREATE TABLE receipts (sequence INTEGER PRIMARY KEY, observation TEXT, '
                           'old_start INTEGER, old_price INTEGER, new_start INTEGER, new_price INTEGER)')
                db.execute("INSERT INTO refs VALUES ('sku-1', 0, 100)")
                db.execute("INSERT INTO observations (id, subject, tick, matched_start, price) VALUES ('old', 'sku-1', 5, 0, 100)")
                db.execute('INSERT INTO receipts (observation, old_start, old_price, new_start, '
                           'new_price) VALUES (?,?,?,?,?)', ('old', None, None, 0, 100))
                db.commit()
            store = Enricher(path)
            self.assertEqual(store.observe('old', 'sku-1', 5), Match(0, 100))
            self.assertEqual(len(store.corrections()), 1)
            handle = store.start_period_close('legacy', 0, 10)
            self.assertEqual(self._read_all(handle), [(('old', 'sku-1', 5, Match(0, 100)),), ()])
            handle.finish()

