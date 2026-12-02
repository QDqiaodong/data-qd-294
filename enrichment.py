"""Materialize event-time reference matches and publish atomic corrections."""
import os
import re
import sqlite3
import weakref
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import NamedTuple, Optional

_PERIOD_PATTERN = re.compile(r'[A-Za-z0-9_-]{1,32}\Z')
_FAST_SNAPSHOT_SQL = ('SELECT id, subject, tick, matched_start, price FROM observations '
                      'INDEXED BY sqlite_autoindex_observations_1 '
                      'WHERE tick>=? AND tick<? ORDER BY id')
_SNAPSHOT_SQL = ('SELECT id, subject, tick, matched_start, price FROM observations '
                 'WHERE tick>=? AND tick<? ORDER BY id')

# Handles whose in-process export is still live.  The database row alone cannot
# distinguish a crashed process from a running coordinator, so a weak registry
# lets a fresh Enricher resume after the previous owner disappeared.
_LIVE_EXPORTS = weakref.WeakSet()


@dataclass(frozen=True)
class Match:
    effective_from: int
    price_cents: int


@dataclass(frozen=True)
class Correction:
    sequence: int
    observation: str
    before: Optional[Match]
    after: Match


class Adjustment(NamedTuple):
    sequence: int
    period: str
    observation: str
    before_cents: Optional[int]
    after_cents: Optional[int]


class PeriodCloseError(Exception):
    def __init__(self, reason, detail='period close cannot proceed'):
        super().__init__('%s: %s' % (reason, detail))
        self.reason = reason


def _match(effective_from, price):
    return None if effective_from is None else Match(effective_from, price)


def _time(value):
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError('expected nonnegative 64-bit integer time')


def _key(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError('expected nonempty string key')


def _period_id(value):
    if not isinstance(value, str) or _PERIOD_PATTERN.fullmatch(value) is None:
        raise ValueError('expected 1-32 character ASCII period id')
    return value


def _limit(value):
    if type(value) is not int or not 1 <= value <= 128:
        raise ValueError('expected integer limit between 1 and 128')
    return value


class _PeriodClose:
    """Resumable read of one immutable export snapshot."""

    def __init__(self, owner, period, start, end):
        self._owner = owner
        self._path_key = owner._path_key
        self.period = period
        self.start = start
        self.end = end
        self._reader = None
        self._cursor = None
        self._exhausted = False
        self._finished = False
        self._cancelled = False
        self._active = True

    def _open(self):
        reader = sqlite3.connect(self._owner.path, timeout=2)
        reader.execute('PRAGMA cache_size=-1024')
        reader.execute('BEGIN')
        try:
            try:
                cursor = reader.execute(_FAST_SNAPSHOT_SQL, (self.start, self.end))
            except sqlite3.OperationalError:
                cursor = reader.execute(_SNAPSHOT_SQL, (self.start, self.end))
        except Exception:
            reader.close()
            raise
        self._reader = reader
        self._cursor = cursor

    def _close_reader(self):
        if self._cursor is not None:
            self._cursor.close()
            self._cursor = None
        if self._reader is not None:
            self._reader.close()
            self._reader = None

    def __del__(self):
        try:
            self._close_reader()
        except Exception:
            pass

    def read_next(self, limit=128):
        limit = _limit(limit)
        if self._cancelled:
            raise PeriodCloseError('cancelled', 'period close was cancelled')
        if self._finished or self._exhausted:
            return ()
        rows = self._cursor.fetchmany(limit)
        if not rows:
            self._exhausted = True
            return ()
        return tuple((observation, subject, tick, _match(matched_start, price))
                     for observation, subject, tick, matched_start, price in rows)

    def cancel(self):
        if self._cancelled or self._finished:
            return
        self._close_reader()
        self._active = False
        try:
            with self._owner._db(write=True) as db:
                db.execute("DELETE FROM periods WHERE period=? AND state='exporting'",
                           (self.period,))
        finally:
            self._cancelled = True

    def finish(self):
        if self._cancelled:
            raise PeriodCloseError('cancelled', 'period close was cancelled')
        if self._finished:
            return ()
        if not self._exhausted:
            raise PeriodCloseError('incomplete', 'read the empty batch before finishing')

        owner = self._owner
        period = self.period
        start = self.start
        end = self.end
        adjustments = []
        published = []
        with owner._db(write=True) as db:
            state = db.execute('SELECT state FROM periods WHERE period=?', (period,)).fetchone()
            if state is None:
                raise PeriodCloseError('cancelled', 'period close was discarded')
            if state[0] == 'sealed':
                self._finished = True
                self._active = False
                self._close_reader()
                return ()
            if state[0] != 'exporting':
                raise PeriodCloseError('incomplete', 'period close is not exporting')

            # The reader transaction still pins the snapshot taken by start().
            snapshot = self._reader.execute(_FAST_SNAPSHOT_SQL, (start, end))
            while True:
                rows = snapshot.fetchmany(512)
                if not rows:
                    break
                for observation, subject, tick, matched_start, price in rows:
                    db.execute('INSERT INTO period_events '
                               '(period, event_id, subject, tick, matched_start, price) '
                               'VALUES (?,?,?,?,?,?)',
                               (period, observation, subject, tick, matched_start, price))
                    current = db.execute('SELECT price FROM observations WHERE id=?',
                                         (observation,)).fetchone()
                    current_price = price if current is None else current[0]
                    db.execute('INSERT INTO period_seen (period, event_id, price) VALUES (?,?,?)',
                               (period, observation, current_price))
                    if price != current_price:
                        adjustments.append((observation, price, current_price))
            snapshot.close()

            # First-time arrivals after the snapshot enter the period baseline
            # as unmatched and are accounted by a single None -> price entry.
            arrivals = db.execute(
                'SELECT o.id, o.price FROM observations AS o '
                'WHERE o.tick>=? AND o.tick<? AND NOT EXISTS ('
                'SELECT 1 FROM period_events AS e WHERE e.period=? AND e.event_id=o.id) '
                'ORDER BY o.id', (start, end, period))
            while True:
                rows = arrivals.fetchmany(512)
                if not rows:
                    break
                for observation, price in rows:
                    db.execute('INSERT INTO period_seen (period, event_id, price) VALUES (?,?,?)',
                               (period, observation, price))
                    if price is not None:
                        adjustments.append((observation, None, price))
            arrivals.close()

            adjustments.sort(key=lambda item: item[0])
            for observation, before, after in adjustments:
                cursor = db.execute(
                    'INSERT INTO adjustments (period, observation, before_cents, after_cents) '
                    'VALUES (?,?,?,?)', (period, observation, before, after))
                published.append(Adjustment(cursor.lastrowid, period, observation,
                                            before, after))
            db.execute("UPDATE periods SET state='sealed' WHERE period=?", (period,))

        self._finished = True
        self._exhausted = True
        self._active = False
        self._close_reader()
        return tuple(published)


class Enricher:
    def __init__(self, path):
        self.path = path
        self._path_key = os.path.realpath(os.fspath(path))
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('BEGIN IMMEDIATE')
            try:
                db.execute('CREATE TABLE IF NOT EXISTS refs (subject TEXT, start INTEGER, '
                           'price INTEGER NOT NULL, PRIMARY KEY (subject, start))')
                db.execute('CREATE TABLE IF NOT EXISTS observations (id TEXT PRIMARY KEY, '
                           'subject TEXT NOT NULL, tick INTEGER NOT NULL, matched_start INTEGER, '
                           'price INTEGER)')
                db.execute('CREATE INDEX IF NOT EXISTS observations_by_time '
                           'ON observations (subject, tick, id)')
                db.execute('CREATE TABLE IF NOT EXISTS receipts (sequence INTEGER PRIMARY KEY, '
                           'observation TEXT, old_start INTEGER, old_price INTEGER, '
                           'new_start INTEGER, new_price INTEGER)')
                db.execute('CREATE TABLE IF NOT EXISTS periods (period TEXT PRIMARY KEY, '
                           'start INTEGER NOT NULL, end INTEGER NOT NULL, state TEXT NOT NULL)')
                db.execute('CREATE TABLE IF NOT EXISTS period_events (period TEXT NOT NULL, '
                           'event_id TEXT NOT NULL, subject TEXT NOT NULL, tick INTEGER NOT NULL, '
                           'matched_start INTEGER, price INTEGER, PRIMARY KEY (period, event_id))')
                db.execute('CREATE TABLE IF NOT EXISTS period_seen (period TEXT NOT NULL, '
                           'event_id TEXT NOT NULL, price INTEGER, PRIMARY KEY (period, event_id))')
                db.execute('CREATE TABLE IF NOT EXISTS adjustments ('
                           'sequence INTEGER PRIMARY KEY AUTOINCREMENT, period TEXT NOT NULL, '
                           'observation TEXT NOT NULL, before_cents INTEGER, after_cents INTEGER)')
                db.commit()
            except Exception:
                db.rollback()
                raise

    @contextmanager
    def _db(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    def observe(self, observation, subject, tick):
        _key(observation)
        _key(subject)
        _time(tick)
        with self._db(write=True) as db:
            row = db.execute('SELECT subject, tick, matched_start, price FROM observations WHERE id=?',
                             (observation,)).fetchone()
            if row is not None:
                if row[:2] != (subject, tick):
                    raise ValueError('observation ID already identifies another event')
                return _match(*row[2:])
            selected = db.execute('SELECT start, price FROM refs WHERE subject=? AND start<=? '
                                  'ORDER BY start DESC LIMIT 1', (subject, tick)).fetchone()
            db.execute('INSERT INTO observations VALUES (?,?,?,?,?)',
                       (observation, subject, tick, *(selected or (None, None))))
            price = selected[1] if selected else None
            period = self._sealed_period_for(db, tick)
            if period is not None:
                self._record_first_entry(db, period, observation, price)
            return _match(*selected) if selected else None

    def revise(self, subject, start, price_cents):
        _key(subject)
        _time(start)
        if type(price_cents) is not int or not 0 <= price_cents < 2**63:
            raise ValueError('expected nonnegative 64-bit integer cents')
        with self._db(write=True) as db:
            old_price = db.execute('SELECT price FROM refs WHERE subject=? AND start=?',
                                   (subject, start)).fetchone()
            if old_price == (price_cents,):
                return ()
            end = db.execute('SELECT MIN(start) FROM refs WHERE subject=? AND start>?',
                             (subject, start)).fetchone()[0]
            db.execute('INSERT INTO refs VALUES (?,?,?) '
                       'ON CONFLICT(subject, start) DO UPDATE SET price=excluded.price',
                       (subject, start, price_cents))
            query = 'SELECT id, tick, matched_start, price FROM observations WHERE subject=? AND tick>=?'
            args = (subject, start)
            if end is not None:
                query += ' AND tick<?'
                args += (end,)
            affected = db.execute(query + ' ORDER BY tick,id', args).fetchall()
            sealed = db.execute("SELECT period, start, end FROM periods WHERE state='sealed'").fetchall()
            receipts = []
            for observation, tick, old_start, old in affected:
                db.execute('UPDATE observations SET matched_start=?, price=? WHERE id=?',
                           (start, price_cents, observation))
                cursor = db.execute('INSERT INTO receipts '
                                    '(observation,old_start,old_price,new_start,new_price) '
                                    'VALUES (?,?,?,?,?)',
                                    (observation, old_start, old, start, price_cents))
                receipts.append(Correction(cursor.lastrowid, observation, _match(old_start, old),
                                           Match(start, price_cents)))
                period = self._period_at(sealed, tick)
                if period is not None:
                    self._record_sealed_change(db, period, observation, price_cents)
            return tuple(receipts)

    def corrections(self, after_sequence=0):
        _time(after_sequence)
        with self._db() as db:
            rows = db.execute('SELECT * FROM receipts WHERE sequence>? ORDER BY sequence',
                              (after_sequence,))
            return tuple(Correction(seq, observation, _match(old_start, old), Match(start, new))
                         for seq, observation, old_start, old, start, new in rows)

    def start_period_close(self, period, start, end):
        _period_id(period)
        _time(start)
        _time(end)
        if start >= end:
            raise ValueError('period start must be before its end')

        with self._db(write=True) as db:
            row = db.execute('SELECT state FROM periods WHERE period=?', (period,)).fetchone()
            live = [handle for handle in list(_LIVE_EXPORTS)
                    if handle._path_key == self._path_key and handle._active]
            if row is not None and row[0] == 'sealed':
                raise PeriodCloseError('period_conflict', 'period id is already sealed')
            if db.execute("SELECT 1 FROM periods WHERE state='sealed' AND start<? AND ?<end",
                          (end, start)).fetchone() is not None:
                raise PeriodCloseError('period_conflict', 'period interval overlaps a sealed period')
            if row is not None and row[0] == 'exporting':
                if any(handle.period == period for handle in live):
                    raise PeriodCloseError('period_conflict', 'period is already being exported')
                if live:
                    raise PeriodCloseError('busy', 'another period close is already exporting')
            if live:
                raise PeriodCloseError('busy', 'another period close is already exporting')
            db.execute("DELETE FROM periods WHERE state='exporting'")
            db.execute("INSERT INTO periods (period, start, end, state) VALUES (?,?,?, 'exporting')",
                       (period, start, end))

        handle = _PeriodClose(self, period, start, end)
        try:
            handle._open()
        except Exception:
            handle._close_reader()
            with self._db(write=True) as db:
                db.execute("DELETE FROM periods WHERE period=? AND state='exporting'", (period,))
            raise
        _LIVE_EXPORTS.add(handle)
        return handle

    def period_rows(self, period, *, after_id=None, limit=128):
        _period_id(period)
        if after_id is not None:
            _key(after_id)
        limit = _limit(limit)
        with self._db() as db:
            state = db.execute('SELECT state FROM periods WHERE period=?', (period,)).fetchone()
            if state is None or state[0] != 'sealed':
                raise KeyError(period)
            query = ('SELECT event_id, subject, tick, matched_start, price FROM period_events '
                     'WHERE period=?')
            args = (period,)
            if after_id is not None:
                query += ' AND event_id>?'
                args += (after_id,)
            rows = db.execute(query + ' ORDER BY event_id LIMIT ?', args + (limit,)).fetchall()
            return tuple((observation, subject, tick, _match(matched_start, price))
                         for observation, subject, tick, matched_start, price in rows)

    def settlement_adjustments(self, after_sequence=0, *, limit=128):
        _time(after_sequence)
        limit = _limit(limit)
        with self._db() as db:
            rows = db.execute('SELECT sequence, period, observation, before_cents, after_cents '
                              'FROM adjustments WHERE sequence>? ORDER BY sequence LIMIT ?',
                              (after_sequence, limit)).fetchall()
            return tuple(Adjustment(*row) for row in rows)

    @staticmethod
    def _sealed_period_for(db, tick):
        row = db.execute("SELECT period FROM periods WHERE state='sealed' AND start<=? AND ?<end",
                         (tick, tick)).fetchone()
        return None if row is None else row[0]

    @staticmethod
    def _period_at(sealed, tick):
        for period, start, end in sealed:
            if start <= tick < end:
                return period
        return None

    @staticmethod
    def _record_first_entry(db, period, observation, price):
        db.execute('INSERT INTO period_seen (period, event_id, price) VALUES (?,?,?)',
                   (period, observation, price))
        if price is not None:
            db.execute('INSERT INTO adjustments (period, observation, before_cents, after_cents) '
                       'VALUES (?,?,?,?)', (period, observation, None, price))

    @staticmethod
    def _record_sealed_change(db, period, observation, price):
        row = db.execute('SELECT price FROM period_seen WHERE period=? AND event_id=?',
                         (period, observation)).fetchone()
        before = None if row is None else row[0]
        if row is None:
            db.execute('INSERT INTO period_seen (period, event_id, price) VALUES (?,?,?)',
                       (period, observation, price))
        elif before != price:
            db.execute('UPDATE period_seen SET price=? WHERE period=? AND event_id=?',
                       (price, period, observation))
        if before != price:
            db.execute('INSERT INTO adjustments (period, observation, before_cents, after_cents) '
                       'VALUES (?,?,?,?)', (period, observation, before, price))
