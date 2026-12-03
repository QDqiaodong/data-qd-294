"""Scale check for a large period export with live writes in between pages."""
import os
import random
import resource
import sqlite3
import string
import tempfile

from enrichment import Enricher


def _dir_bytes(directory):
    return sum(entry.stat().st_size for entry in os.scandir(directory) if entry.is_file())


def _rss_bytes():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def main():
    with tempfile.TemporaryDirectory() as tmp:
        path = os.path.join(tmp, 'scale.db')
        rng = random.Random(7)
        alphabet = string.ascii_letters + string.digits
        big = [('h%05d' % n) + ''.join(rng.choices(alphabet, k=507)) for n in range(32760)]
        small = ['small-1', 'small-2']

        store = Enricher(path)
        store.revise('big', 0, 100)
        store.revise('small', 0, 100)
        with sqlite3.connect(path) as db:
            db.execute('BEGIN')
            db.executemany('INSERT INTO observations (id, subject, tick, matched_start, price) VALUES (?,?,?,?,?)',
                           [(event_id, 'big', 0, 0, 100) for event_id in big])
            db.executemany('INSERT INTO observations (id, subject, tick, matched_start, price) VALUES (?,?,?,?,?)',
                           [(event_id, 'small', 0, 0, 100) for event_id in small])
            db.commit()
            db.execute('PRAGMA wal_checkpoint(TRUNCATE)')

        base_rss, base_dir = _rss_bytes(), _dir_bytes(tmp)
        handle = store.start_period_close('scale', 0, 10)
        peak_rss, peak_dir = _rss_bytes(), _dir_bytes(tmp)

        first = handle.read_next(128)
        peak_rss, peak_dir = max(peak_rss, _rss_bytes()), max(peak_dir, _dir_bytes(tmp))

        # Reprice the small group and accept a late event, both after page one.
        store.revise('small', 0, 250)
        store.observe('late-big', 'big', 5)

        count, pages = len(first), 1
        while True:
            page = handle.read_next(16)
            if not page:
                break
            count += len(page)
            pages += 1
            peak_rss, peak_dir = max(peak_rss, _rss_bytes()), max(peak_dir, _dir_bytes(tmp))

        assert count == 32762, count
        assert len(first) == 128
        assert len(first[0][0].encode()) >= 512
        print('events=%d pages=%d first_page=%d' % (count, pages, len(first)))
        handle.finish()
        rows = []
        cursor = None
        while True:
            page = store.period_rows('scale', after_id=cursor)
            if not page:
                break
            rows.extend(page)
            cursor = page[-1][0]
        assert all(row[3].price_cents == 100 for row in rows if row[3] is not None)
        assert not any(row[0] == 'late-big' for row in rows)
        small_prices = sorted(row[3].price_cents for row in rows if row[0].startswith('small'))
        print('sealed_events=%d late_excluded=True small_prices=%s' % (len(rows), small_prices))
        print('rss_delta_kb=%d dir_delta_bytes=%d' % (
            (peak_rss - base_rss) // 1024, peak_dir - base_dir))


if __name__ == '__main__':
    main()
