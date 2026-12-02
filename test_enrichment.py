import sqlite3
import unittest
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from demo import EXPECTED, exercise
from enrichment import Correction, Enricher, Match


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
