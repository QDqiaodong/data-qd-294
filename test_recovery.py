"""Acceptance scenarios for WAL-archive recovery, using real SQLite WAL files."""
import hashlib
import os
import shutil
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from urllib.parse import quote

from enrichment import Enricher, Match
from recovery import WalRecoveryError, inspect_wal_archive, restore_wal_archive
from wal_fixture import PAGE, Archive, parse_wal, sha256_file


def _readonly_uri(path):
    return 'file:%s?mode=ro&immutable=1' % quote(os.path.abspath(path), safe='/')


class RealWalRecoveryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls._fixture = tempfile.TemporaryDirectory()
        cls.archive = Archive(cls._fixture.name)

    @classmethod
    def tearDownClass(cls):
        cls._fixture.cleanup()

    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)

    def tearDown(self):
        self._tmp.cleanup()

    def test_single_medium_selects_first_commit_and_reports_missing_frame(self):
        a = self.archive
        self.assertEqual(inspect_wal_archive(a.base, a.manifest, [a.media1]),
                         (1, a.commit1_frame, a.corrupt_index))

    def test_combined_media_selects_second_commit(self):
        a = self.archive
        self.assertEqual(inspect_wal_archive(a.base, a.manifest, [a.media1, a.media2]),
                         (2, a.commit2_frame, None))
        self.assertEqual(inspect_wal_archive(a.base, a.manifest, [a.media2, a.media1]),
                         (2, a.commit2_frame, None))

    def test_inspect_is_read_only_and_reports_base_commit(self):
        a = self.archive
        before = sorted(os.listdir(a.base.parent))
        self.assertEqual(inspect_wal_archive(a.base, a.manifest, []), (0, 0, 1))
        self.assertEqual(sorted(os.listdir(a.base.parent)), before)
        for suffix in ('-wal', '-shm', '-journal'):
            self.assertFalse(os.path.exists(str(a.base) + suffix))

    def test_media_only_reaches_first_commit(self):
        a = self.archive
        target = self.root / 'partial.db'
        result = restore_wal_archive(a.base, a.manifest, [a.media1], target,
                                     minimum_commit=1, expected_target_sha256=None)
        self.assertEqual(result, (1, a.commit1_frame, a.corrupt_index))
        with closing(sqlite3.connect(_readonly_uri(target), uri=True)) as db:
            self.assertEqual(db.execute('PRAGMA integrity_check').fetchall(), [('ok',)])
            self.assertEqual(db.execute(
                "SELECT price FROM refs WHERE subject='sku-1'").fetchall(), [(200,)])
            self.assertEqual(db.execute(
                "SELECT count(*) FROM observations WHERE id LIKE 'tx3-%'").fetchone()[0], 0)

    def test_below_minimum_leaves_existing_target_byte_identical(self):
        a = self.archive
        target = self.root / 'target' / 'matches.db'
        target.parent.mkdir()
        target.write_bytes(b'previous target bytes')
        before = target.read_bytes()
        with self.assertRaises(WalRecoveryError) as caught:
            restore_wal_archive(a.base, a.manifest, [a.media1], target,
                                minimum_commit=2,
                                expected_target_sha256=hashlib.sha256(before).hexdigest())
        self.assertEqual(caught.exception.reason, 'below_minimum')
        self.assertEqual(target.read_bytes(), before)
        self.assertEqual(sorted(p.name for p in target.parent.iterdir()), ['matches.db'])

    def test_stale_target_identity_is_rejected_then_actual_identity_succeeds(self):
        a = self.archive
        target = self.root / 'target' / 'matches.db'
        target.parent.mkdir()
        target.write_bytes(b'approved old database body')

        stale = hashlib.sha256(b'a different body').hexdigest()
        with self.assertRaises(WalRecoveryError) as caught:
            restore_wal_archive(a.base, a.manifest, [a.media1, a.media2], target,
                                minimum_commit=0, expected_target_sha256=stale)
        self.assertEqual(caught.exception.reason, 'target_changed')
        self.assertEqual(target.read_bytes(), b'approved old database body')

        actual = sha256_file(target)
        result = restore_wal_archive(a.base, a.manifest, [a.media1, a.media2], target,
                                     minimum_commit=2, expected_target_sha256=actual)
        self.assertEqual(result, (2, a.commit2_frame, None))
        self.assertEqual(sorted(p.name for p in target.parent.iterdir()), ['matches.db'])

        with closing(sqlite3.connect(_readonly_uri(target), uri=True)) as db:
            self.assertEqual(db.execute('PRAGMA integrity_check').fetchall(), [('ok',)])
            self.assertEqual(db.execute('PRAGMA page_count').fetchone()[0], a.commit2_pages)
            self.assertEqual(db.execute(
                "SELECT price FROM refs WHERE subject='sku-1'").fetchall(), [(300,)])
            self.assertEqual(db.execute(
                "SELECT count(*) FROM observations WHERE id LIKE 'tx3-%'").fetchone()[0], 0)

        # The restored file stands alone; reopen it from an otherwise empty directory.
        isolated = self.root / 'isolated'
        isolated.mkdir()
        moved = isolated / 'matches.db'
        shutil.move(str(target), str(moved))
        self.assertEqual(sorted(p.name for p in isolated.iterdir()), ['matches.db'])

        store = Enricher(moved)
        self.assertEqual(store.observe('a', 'sku-1', 10), Match(0, 300))
        self.assertEqual(store.observe('b', 'sku-1', 20), Match(0, 300))
        receipts = store.corrections()
        self.assertEqual([(item.observation, item.after.price_cents) for item in receipts],
                         [('a', 200), ('b', 200), ('a', 300), ('b', 300)])
        self.assertEqual(store.observe('fresh', 'sku-1', 15), Match(0, 300))
        self.assertEqual(len(store.revise('sku-1', 0, 350)), 3)
        self.assertEqual(store.observe('fresh', 'sku-1', 15), Match(0, 350))

    def test_new_target_must_not_exist(self):
        a = self.archive
        target = self.root / 'target' / 'matches.db'
        target.parent.mkdir()
        target.write_bytes(b'surprise target')
        with self.assertRaises(WalRecoveryError) as caught:
            restore_wal_archive(a.base, a.manifest, [a.media1, a.media2], target,
                                minimum_commit=0, expected_target_sha256=None)
        self.assertEqual(caught.exception.reason, 'target_changed')
        self.assertEqual(target.read_bytes(), b'surprise target')

        target.unlink()
        result = restore_wal_archive(a.base, a.manifest, [a.media1, a.media2], target,
                                     minimum_commit=2, expected_target_sha256=None)
        self.assertEqual(result, (2, a.commit2_frame, None))
        self.assertTrue(target.is_file())
        self.assertEqual(sorted(p.name for p in target.parent.iterdir()), ['matches.db'])

    def test_base_only_restore_publishes_commit_zero(self):
        a = self.archive
        target = self.root / 'base-copy.db'
        result = restore_wal_archive(a.base, a.manifest, [], target,
                                     minimum_commit=0, expected_target_sha256=None)
        self.assertEqual(result, (0, 0, 1))
        with closing(sqlite3.connect(_readonly_uri(target), uri=True)) as db:
            self.assertEqual(db.execute(
                "SELECT price FROM refs WHERE subject='sku-1'").fetchall(), [(100,)])

    def test_source_archive_is_unchanged(self):
        a = self.archive
        target = self.root / 'restored.db'
        restore_wal_archive(a.base, a.manifest, [a.media1, a.media2], target,
                            minimum_commit=2, expected_target_sha256=None)
        for path, digest in a.source_hashes.items():
            self.assertEqual(sha256_file(path), digest, path)
        self.assertEqual(sha256_file(a.base), a.manifest['base_sha256'])

    def test_bad_base_reports_base_mismatch(self):
        a = self.archive
        bad = dict(a.manifest, base_sha256='0' * 64)
        with self.assertRaises(WalRecoveryError) as caught:
            inspect_wal_archive(a.base, bad, [a.media1])
        self.assertEqual(caught.exception.reason, 'base_mismatch')

        truncated = self.root / 'truncated.db'
        shutil.copyfile(a.base, truncated)
        with open(truncated, 'r+b') as handle:
            handle.truncate(5000)
        with self.assertRaises(WalRecoveryError) as caught:
            inspect_wal_archive(truncated, a.manifest, [a.media1])
        self.assertEqual(caught.exception.reason, 'base_mismatch')

    def test_invalid_arguments_and_manifest_raise_value_error(self):
        a = self.archive
        with self.assertRaises(ValueError):
            inspect_wal_archive(a.base, a.manifest, a.media1)  # bare path
        with self.assertRaises(ValueError):
            inspect_wal_archive(a.base, a.manifest, [a.media1] * 5)
        with self.assertRaises(ValueError):
            inspect_wal_archive(a.base, {'frames': []}, [a.media1])
        with self.assertRaises(ValueError):
            inspect_wal_archive(a.base, dict(a.manifest, wal_header_hex='00'), [a.media1])
        with self.assertRaises(ValueError):
            inspect_wal_archive(a.base, dict(a.manifest, frames=['XYZ']), [a.media1])
        with self.assertRaises(ValueError):
            inspect_wal_archive(a.base, dict(a.manifest, frames=['0' * 64] * 8193), [a.media1])
        with self.assertRaises(ValueError):
            restore_wal_archive(a.base, a.manifest, [a.media1], a.target,
                                minimum_commit=True, expected_target_sha256=None)
        with self.assertRaises(ValueError):
            restore_wal_archive(a.base, a.manifest, [a.media1], a.target,
                                minimum_commit=9000, expected_target_sha256=None)

    def test_legacy_base_without_close_book_tables_is_valid(self):
        legacy = self.root / 'legacy.db'
        with closing(sqlite3.connect(legacy)) as db:
            db.execute('CREATE TABLE refs (subject TEXT, start INTEGER, '
                       'price INTEGER NOT NULL, PRIMARY KEY (subject, start))')
            db.execute('CREATE TABLE observations (id TEXT PRIMARY KEY, subject TEXT NOT NULL, '
                       'tick INTEGER NOT NULL, matched_start INTEGER, price INTEGER)')
            db.execute('CREATE INDEX observations_by_time ON observations (subject, tick, id)')
            db.execute('CREATE TABLE receipts (sequence INTEGER PRIMARY KEY, observation TEXT, '
                       'old_start INTEGER, old_price INTEGER, new_start INTEGER, '
                       'new_price INTEGER)')
            db.execute("INSERT INTO refs VALUES ('sku-1', 0, 100)")
            db.execute("INSERT INTO observations (id, subject, tick, matched_start, price) VALUES ('old', 'sku-1', 5, 0, 100)")
            db.commit()
        manifest = dict(self.archive.manifest, base_sha256=sha256_file(legacy))
        target = self.root / 'legacy-copy.db'
        result = restore_wal_archive(legacy, manifest, [], target,
                                     minimum_commit=0, expected_target_sha256=None)
        self.assertEqual(result, (0, 0, 1))
        store = Enricher(target)
        self.assertEqual(store.observe('old', 'sku-1', 5), Match(0, 100))

    def test_rejected_restore_leaves_no_temporary_files(self):
        a = self.archive
        target = self.root / 'target' / 'matches.db'
        target.parent.mkdir()
        target.write_bytes(b'victim target')
        before = hashlib.sha256(target.read_bytes()).hexdigest()
        with self.assertRaises(WalRecoveryError) as caught:
            restore_wal_archive(a.base, a.manifest, [a.media1], target,
                                minimum_commit=2, expected_target_sha256=before)
        self.assertEqual(caught.exception.reason, 'below_minimum')
        self.assertEqual([p.name for p in target.parent.iterdir()], ['matches.db'])
        self.assertEqual(hashlib.sha256(target.read_bytes()).hexdigest(), before)

    def test_base_with_trailing_bytes_is_trimmed_to_its_declared_pages(self):
        a = self.archive
        padded = self.root / 'padded.db'
        shutil.copyfile(a.base, padded)
        with open(padded, 'ab') as handle:
            handle.write(b'\xCD' * (PAGE * 2))
        manifest = dict(a.manifest, base_sha256=sha256_file(padded))
        target = self.root / 'padded-copy.db'
        self.assertEqual(inspect_wal_archive(padded, manifest, []), (0, 0, 1))
        result = restore_wal_archive(padded, manifest, [], target,
                                     minimum_commit=0, expected_target_sha256=None)
        self.assertEqual(result, (0, 0, 1))
        self.assertEqual(target.stat().st_size, a.base_size)
        with closing(sqlite3.connect(_readonly_uri(target), uri=True)) as db:
            self.assertEqual(db.execute('PRAGMA integrity_check').fetchall(), [('ok',)])

    def test_growing_database_is_published_at_the_selected_commit(self):
        live = self.root / 'grow.db'
        archive = self.root / 'grow-archive'
        media = self.root / 'grow-media'
        archive.mkdir()
        media.mkdir()
        connection = sqlite3.connect(live)
        connection.execute('PRAGMA page_size=%d' % PAGE)
        connection.execute('PRAGMA journal_mode=WAL')
        connection.execute('PRAGMA wal_autocheckpoint=0')
        store = Enricher(live)
        store.revise('sku-1', 0, 100)
        connection.commit()
        connection.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        base = archive / 'base.db'
        shutil.copyfile(live, base)

        connection.execute('BEGIN IMMEDIATE')
        connection.executemany('INSERT INTO observations (id, subject, tick, matched_start, price) VALUES (?,?,?,?,?)',
                               [('g%04d' % index, 'sku-1', 10 + index, 0, 100)
                                for index in range(300)])
        connection.commit()
        _header, first = parse_wal(str(live) + '-wal')
        first_pages = int.from_bytes(first[-1][4:8], 'big')

        connection.execute('BEGIN IMMEDIATE')
        connection.executemany('INSERT INTO observations (id, subject, tick, matched_start, price) VALUES (?,?,?,?,?)',
                               [('h%04d' % index, 'sku-1', 1000 + index, 0, 100)
                                for index in range(400)])
        connection.commit()
        header, frames = parse_wal(str(live) + '-wal')
        connection.close()
        for index, frame in enumerate(frames, 1):
            (media / ('%06d.frame' % index)).write_bytes(frame)
        manifest = {
            'base_sha256': sha256_file(base),
            'wal_header_hex': header.hex(),
            'frames': [hashlib.sha256(frame).hexdigest() for frame in frames],
        }

        target = self.root / 'grown.db'
        result = restore_wal_archive(base, manifest, [media], target,
                                     minimum_commit=0, expected_target_sha256=None)
        self.assertEqual(result[0], 2)
        with closing(sqlite3.connect(_readonly_uri(target), uri=True)) as db:
            self.assertEqual(db.execute('PRAGMA page_count').fetchone()[0],
                             int.from_bytes(frames[-1][4:8], 'big'))
            self.assertGreater(db.execute('PRAGMA page_count').fetchone()[0], first_pages)
            self.assertEqual(db.execute('SELECT count(*) FROM observations').fetchone()[0],
                             700)


if __name__ == '__main__':
    unittest.main()
