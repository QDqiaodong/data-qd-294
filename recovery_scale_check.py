"""Linux peak-RSS check for WAL-archive recovery on a >20 MiB base.

The fixture is built once (that cost is not measured).  The recovery runs in a
fresh child process, which snapshots its peak RSS immediately before reading the
base and media and again as soon as ``restore_wal_archive`` returns.
"""
import hashlib
import json
import os
import resource
import sqlite3
import subprocess
import sys
import tempfile
from pathlib import Path

from wal_fixture import PAGE, parse_wal, sha256_file

LIMIT_BYTES = 8 * 1024 * 1024


def build_fixture(root):
    from enrichment import Enricher

    root = Path(root)
    live = root / 'live.db'
    archive = root / 'archive'
    media = root / 'media'
    archive.mkdir()
    media.mkdir()

    keeper = sqlite3.connect(live, timeout=30)
    keeper.execute('PRAGMA page_size=%d' % PAGE)
    keeper.execute('PRAGMA auto_vacuum=FULL')
    keeper.execute('PRAGMA journal_mode=WAL')
    keeper.execute('PRAGMA wal_autocheckpoint=0')
    store = Enricher(live)
    store.revise('sku-1', 0, 100)
    store.observe('a', 'sku-1', 10)

    keeper.execute('CREATE TABLE filler (payload BLOB)')
    keeper.executemany('INSERT INTO filler VALUES (?)',
                       [(os.urandom(PAGE),) for _ in range(5300)])
    keeper.commit()
    keeper.execute('PRAGMA wal_checkpoint(TRUNCATE)')
    base = archive / 'base.db'
    with open(live, 'rb') as source, open(base, 'wb') as target:
        while True:
            chunk = source.read(1024 * 1024)
            if not chunk:
                break
            target.write(chunk)
    base_bytes = base.stat().st_size
    assert base_bytes > 20 * 1024 * 1024, base_bytes

    Enricher(live).revise('sku-1', 0, 200)
    _header, after_one = parse_wal(str(live) + '-wal')
    commit1 = len(after_one)

    keeper.execute('BEGIN IMMEDIATE')
    keeper.execute("UPDATE refs SET price=300 WHERE subject='sku-1' AND start=0")
    keeper.execute("UPDATE observations SET matched_start=0, price=300")
    keeper.execute("INSERT INTO receipts (observation,old_start,old_price,new_start,new_price) "
                   "VALUES ('a',0,200,0,300)")
    keeper.execute('DROP TABLE filler')
    keeper.commit()
    header, frames = parse_wal(str(live) + '-wal')
    commit2 = len(frames)
    assert len(frames) <= 8192, len(frames)
    assert commit2 > commit1
    final_pages = int.from_bytes(frames[-1][4:8], 'big')
    assert final_pages < base_bytes // PAGE

    for index, frame in enumerate(frames, 1):
        (media / ('%06d.frame' % index)).write_bytes(frame)

    manifest = {
        'base_sha256': sha256_file(base),
        'wal_header_hex': header.hex(),
        'frames': [hashlib.sha256(frame).hexdigest() for frame in frames],
    }
    keeper.close()
    (root / 'manifest.json').write_text(json.dumps(manifest))
    return {'commit2': commit2, 'final_pages': final_pages, 'base_bytes': base_bytes}


def _rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def run_child(root):
    root = Path(root)
    manifest = json.loads((root / 'manifest.json').read_text())
    target = root / 'target' / 'matches.db'
    target.parent.mkdir()

    from recovery import restore_wal_archive

    baseline = _rss()
    result = restore_wal_archive(
        root / 'archive' / 'base.db', manifest, [root / 'media'], target,
        minimum_commit=2, expected_target_sha256=None)
    peak = _rss()

    from enrichment import Enricher, Match

    store = Enricher(target)
    match = store.observe('a', 'sku-1', 10)
    receipts = [(item.sequence, item.observation, item.after.price_cents)
                for item in store.corrections()]
    store.revise('sku-1', 0, 350)
    later = store.observe('a', 'sku-1', 10)
    with sqlite3.connect('file:%s?mode=ro&immutable=1' % target, uri=True) as db:
        integrity = db.execute('PRAGMA integrity_check').fetchone()[0]
        pages = db.execute('PRAGMA page_count').fetchone()[0]
        leaks = db.execute("SELECT count(*) FROM observations WHERE id LIKE 'tx3-%'").fetchone()[0]
    print(json.dumps({
        'result': list(result),
        'rss_delta': peak - baseline,
        'match': [match.effective_from, match.price_cents],
        'later': [later.effective_from, later.price_cents],
        'receipts': receipts,
        'integrity': integrity,
        'pages': pages,
        'tx3_leaks': leaks,
        'siblings': sorted(p.name for p in target.parent.iterdir()),
    }))


def main():
    if len(sys.argv) == 3 and sys.argv[1] == '--restore':
        run_child(sys.argv[2])
        return
    with tempfile.TemporaryDirectory() as tmp:
        info = build_fixture(tmp)
        completed = subprocess.run(
            [sys.executable, '-B', os.path.abspath(__file__), '--restore', tmp],
            capture_output=True, text=True)
        if completed.returncode:
            sys.stderr.write(completed.stdout)
            sys.stderr.write(completed.stderr)
            raise SystemExit(completed.returncode)
        outcome = json.loads(completed.stdout)
        commit, commit_frame, first_missing = outcome['result']
        print('base_bytes=%d pages=%d commit=%d commit_frame=%d first_missing=%s' % (
            info['base_bytes'], outcome['pages'], commit, commit_frame, first_missing))
        print('match=%s later=%s receipts=%s tx3_leaks=%d integrity=%s siblings=%s' % (
            outcome['match'], outcome['later'], outcome['receipts'],
            outcome['tx3_leaks'], outcome['integrity'], outcome['siblings']))
        print('rss_delta_kb=%d limit_kb=%d within_limit=%s' % (
            outcome['rss_delta'] // 1024, LIMIT_BYTES // 1024,
            outcome['rss_delta'] <= LIMIT_BYTES))
        assert commit == 2 and first_missing is None
        assert outcome['pages'] == info['final_pages']
        assert outcome['match'] == [0, 300]
        assert outcome['later'] == [0, 350]
        assert outcome['receipts'] == [[1, 'a', 200], [2, 'a', 300]]
        assert outcome['tx3_leaks'] == 0
        assert outcome['integrity'] == 'ok'
        assert outcome['siblings'] == ['matches.db']
        assert outcome['rss_delta'] <= LIMIT_BYTES


if __name__ == '__main__':
    main()
