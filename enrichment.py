"""Materialize event-time reference matches and publish atomic corrections."""
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import Optional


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


def _match(effective_from, price):
    return None if effective_from is None else Match(effective_from, price)


def _time(value):
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError('expected nonnegative 64-bit integer time')


def _key(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError('expected nonempty string key')


class Enricher:
    def __init__(self, path):
        self.path = path
        with self._db(write=True) as db:
            db.execute('CREATE TABLE IF NOT EXISTS refs (subject TEXT, start INTEGER, '
                       'price INTEGER NOT NULL, PRIMARY KEY (subject, start))')
            db.execute('CREATE TABLE IF NOT EXISTS observations (id TEXT PRIMARY KEY, subject TEXT NOT NULL, '
                       'tick INTEGER NOT NULL, matched_start INTEGER, price INTEGER)')
            db.execute('CREATE INDEX IF NOT EXISTS observations_by_time ON observations (subject, tick, id)')
            db.execute('CREATE TABLE IF NOT EXISTS receipts (sequence INTEGER PRIMARY KEY, observation TEXT, '
                       'old_start INTEGER, old_price INTEGER, new_start INTEGER, new_price INTEGER)')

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
            return _match(*selected) if selected else None

    def revise(self, subject, start, price_cents):
        _key(subject)
        _time(start)
        if type(price_cents) is not int or not 0 <= price_cents < 2**63:
            raise ValueError('expected nonnegative 64-bit integer cents')
        with self._db(write=True) as db:
            old_price = db.execute('SELECT price FROM refs WHERE subject=? AND start=?', (subject, start)).fetchone()
            if old_price == (price_cents,):
                return ()
            end = db.execute('SELECT MIN(start) FROM refs WHERE subject=? AND start>?', (subject, start)).fetchone()[0]
            db.execute('INSERT INTO refs VALUES (?,?,?) ON CONFLICT(subject, start) DO UPDATE SET price=excluded.price',
                       (subject, start, price_cents))
            query = 'SELECT id, matched_start, price FROM observations WHERE subject=? AND tick>=?'
            args = (subject, start)
            if end is not None:
                query += ' AND tick<?'
                args += (end,)
            affected = db.execute(query + ' ORDER BY tick,id', args).fetchall()
            receipts = []
            for observation, old_start, old in affected:
                db.execute('UPDATE observations SET matched_start=?, price=? WHERE id=?',
                           (start, price_cents, observation))
                cursor = db.execute('INSERT INTO receipts (observation,old_start,old_price,new_start,new_price) '
                                    'VALUES (?,?,?,?,?)', (observation, old_start, old, start, price_cents))
                receipts.append(Correction(cursor.lastrowid, observation, _match(old_start, old),
                                           Match(start, price_cents)))
            return tuple(receipts)

    def corrections(self, after_sequence=0):
        _time(after_sequence)
        with self._db() as db:
            rows = db.execute('SELECT * FROM receipts WHERE sequence>? ORDER BY sequence', (after_sequence,))
            return tuple(Correction(seq, observation, _match(old_start, old), Match(start, new))
                         for seq, observation, old_start, old, start, new in rows)
