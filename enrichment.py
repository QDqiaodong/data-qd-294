"""Materialize event-time reference matches and publish atomic corrections."""
import os
import re
import sqlite3
import weakref
from contextlib import closing, contextmanager
from dataclasses import dataclass
from typing import NamedTuple, Optional

_PERIOD_PATTERN = re.compile(r'[A-Za-z0-9_-]{1,32}\Z')
_PLAN_PATTERN = re.compile(r'[A-Za-z0-9_-]{1,32}\Z')
_REVIEW_PATTERN = re.compile(r'[A-Za-z0-9_-]{1,32}\Z')
_MAX_PLAN_EDITS = 32
_MAX_PLAN_SUBJECTS = 8
_MAX_POINTS_PER_SUBJECT = 256
_MAX_PLAN_EVENTS = 32768
_MAX_BUDGET = _MAX_PLAN_EVENTS * (2**63 - 1)
_FAST_SNAPSHOT_SQL = ('SELECT id, subject, tick, matched_start, price FROM observations '
                      'INDEXED BY sqlite_autoindex_observations_1 '
                      'WHERE tick>=? AND tick<? ORDER BY id')
_SNAPSHOT_SQL = ('SELECT id, subject, tick, matched_start, price FROM observations '
                 'WHERE tick>=? AND tick<? ORDER BY id')
# Table suffixes appended after a publish swap; kept for the next swap target.
_OLD_SUFFIX = '_old'
_SHADOW_SUFFIX = '_sh'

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


class RatePlanError(Exception):
    def __init__(self, reason, detail='rate plan operation cannot proceed'):
        super().__init__('%s: %s' % (reason, detail))
        self.reason = reason


class CorrectionReviewError(Exception):
    def __init__(self, reason, detail='correction review cannot proceed'):
        super().__init__('%s: %s' % (reason, detail))
        self.reason = reason


def _match(effective_from, price):
    return None if effective_from is None else Match(effective_from, price)


def _time(value):
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError('expected nonnegative 64-bit integer time')


def _seq64(value, label='sequence'):
    if type(value) is not int or not 0 <= value < 2**63:
        raise ValueError('expected nonnegative 64-bit integer %s' % label)
    return value


def _review_id(value):
    if not isinstance(value, str) or _REVIEW_PATTERN.fullmatch(value) is None:
        raise ValueError('expected 1-32 character ASCII review id')
    return value


def _key(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError('expected nonempty string key')


def _period_id(value):
    if not isinstance(value, str) or _PERIOD_PATTERN.fullmatch(value) is None:
        raise ValueError('expected 1-32 character ASCII period id')
    return value


def _plan_id(value):
    if not isinstance(value, str) or _PLAN_PATTERN.fullmatch(value) is None:
        raise ValueError('expected 1-32 character ASCII plan id')
    return value


def _limit(value, high=128):
    if type(value) is not int or not 1 <= value <= high:
        raise ValueError('expected integer limit between 1 and %d' % high)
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

    def _snapshot(self):
        """Re-prepare the pinned snapshot; the read txn keeps the pre-swap table."""
        try:
            return self._reader.execute(_FAST_SNAPSHOT_SQL, (self.start, self.end))
        except sqlite3.OperationalError:
            return self._reader.execute(_SNAPSHOT_SQL, (self.start, self.end))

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
            # A rate-plan publish may have renamed the live table in the
            # meantime; the prepared snapshot statement keeps reading the old
            # one inside this read transaction.
            snapshot = self._snapshot()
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
            if owner._has_rate_schema(db):
                db.execute("UPDATE periods SET state='sealed', "
                           "seal_seq=COALESCE(seal_seq,0)+1 WHERE period=?", (period,))
            else:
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
        self._rate_ready = False
        with closing(sqlite3.connect(self.path, timeout=2)) as db:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('BEGIN IMMEDIATE')
            try:
                self._create_schema(db)
                db.commit()
            except Exception:
                db.rollback()
                raise

    def _create_schema(self, db):
        # Only the original tables are created on open.  The rate-plan
        # machinery is provisioned lazily by _ensure_rate_schema() so databases
        # that never use the new entry points keep their old on-disk layout,
        # WAL frame counts and recovery behavior.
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
        self._rate_ready = self._has_rate_schema(db)

    def _has_rate_schema(self, db):
        names = {r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        return 'rate_plans' in names

    def _ensure_rate_schema(self, db):
        """Provision (once) every object the new entry points rely on."""
        if self._has_rate_schema(db):
            self._rate_ready = True
            return
        columns = {row[1] for row in db.execute('PRAGMA table_info(observations)')}
        if 'obs_seq' not in columns:
            db.execute('ALTER TABLE observations ADD COLUMN obs_seq INTEGER')
        # Dedicated indexes keep the publish-window drift probes at O(log n);
        # without them a 32k-row MAX/JOIN would blow the VDBE step budget.
        db.execute('CREATE INDEX IF NOT EXISTS observations_obs_seq ON observations (obs_seq)')
        pcolumns = {row[1] for row in db.execute('PRAGMA table_info(periods)')}
        if 'seal_seq' not in pcolumns:
            db.execute('ALTER TABLE periods ADD COLUMN seal_seq INTEGER')
        db.execute('CREATE INDEX IF NOT EXISTS periods_seal_seq ON periods (seal_seq)')
        db.execute('CREATE TABLE IF NOT EXISTS rate_plans (plan_id TEXT PRIMARY KEY, '
                   'state TEXT NOT NULL, base_obs_seq INTEGER NOT NULL, base_seal_seq INTEGER NOT NULL, '
                   'base_rev_id INTEGER NOT NULL DEFAULT 0, '
                   'next_subject INTEGER NOT NULL DEFAULT 0, '
                   'cursor_id TEXT, changed INTEGER NOT NULL DEFAULT 0, exposure_text TEXT NOT NULL '
                   "DEFAULT '0', total_events INTEGER NOT NULL DEFAULT 0, budget TEXT, "
                   'published_changed INTEGER, published_exposure_text TEXT, '
                   "swapped_tables TEXT NOT NULL DEFAULT '')")
        db.execute('CREATE TABLE IF NOT EXISTS rate_plan_edits (plan_id TEXT NOT NULL, '
                   'subject TEXT NOT NULL, start INTEGER NOT NULL, price INTEGER NOT NULL, '
                   'PRIMARY KEY (plan_id, subject, start))')
        db.execute('CREATE TABLE IF NOT EXISTS rate_plan_subjects (plan_id TEXT NOT NULL, '
                   'subject TEXT NOT NULL, PRIMARY KEY (plan_id, subject))')
        # Actual reference revisions committed while rate planning exists; a
        # plan snapshots the high-water mark and is invalidated only by later
        # revisions of its own subjects, so no-op revisions and replays stay
        # invisible to drift detection.
        db.execute('CREATE TABLE IF NOT EXISTS rate_ref_revisions '
                   '(rev_id INTEGER PRIMARY KEY AUTOINCREMENT, subject TEXT NOT NULL, '
                   'start INTEGER NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS rate_plan_events (plan_id TEXT NOT NULL, '
                   'subject TEXT NOT NULL, event_id TEXT NOT NULL, tick INTEGER NOT NULL, '
                   'old_start INTEGER, old_price INTEGER, new_start INTEGER, new_price INTEGER, '
                   'delta_text TEXT NOT NULL, changed INTEGER NOT NULL, '
                   'PRIMARY KEY (plan_id, subject, tick, event_id))')
        db.execute('CREATE INDEX IF NOT EXISTS rate_plan_events_order '
                   'ON rate_plan_events (plan_id, subject, tick, event_id)')
        self._install_seq_trigger(db)
        self._rate_ready = True

    def _install_seq_trigger(self, db):
        # observe() assigns obs_seq explicitly; this trigger only backfills
        # rows inserted through raw SQL (e.g. test fixtures).  Publish recreates
        # it on the new live table after the swap.
        db.execute('DROP TRIGGER IF EXISTS observations_000_obs_seq')
        db.execute('CREATE TRIGGER observations_000_obs_seq AFTER INSERT ON observations '
                   'WHEN NEW.obs_seq IS NULL BEGIN UPDATE observations SET obs_seq='
                   '(SELECT COALESCE(MAX(obs_seq),0)+1 FROM observations) '
                   'WHERE id=NEW.id; END')

    def _has_review_schema(self, db):
        names = {r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        return 'correction_reviews' in names

    def _ensure_review_schema(self, db):
        """Provision (once) every object the correction-review flow relies on.

        The maintenance tables are created lazily, just like the rate-plan
        ones, so stores that never retire or review corrections keep their
        original on-disk layout.  ``correction_meta`` owns the issued
        high-water mark so correction sequences survive physical reclamation.
        """
        if self._has_review_schema(db):
            return
        db.execute('CREATE TABLE IF NOT EXISTS correction_meta ('
                   'id INTEGER PRIMARY KEY CHECK (id=1), '
                   'max_sequence INTEGER NOT NULL, retire_through INTEGER NOT NULL)')
        max_seq = db.execute('SELECT COALESCE(MAX(sequence),0) FROM receipts').fetchone()[0]
        db.execute('INSERT INTO correction_meta (id, max_sequence, retire_through) '
                   'VALUES (1, ?, 0)', (max_seq,))
        db.execute('CREATE TABLE IF NOT EXISTS correction_subject_retired ('
                   'subject TEXT PRIMARY KEY, through_sequence INTEGER NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS correction_reviews ('
                   'review TEXT PRIMARY KEY, subject TEXT NOT NULL, '
                   'after_sequence INTEGER NOT NULL, upper_sequence INTEGER NOT NULL, '
                   'ack_sequence INTEGER NOT NULL, state TEXT NOT NULL)')
        db.execute('CREATE TABLE IF NOT EXISTS correction_review_pages ('
                   'review TEXT NOT NULL, slot INTEGER NOT NULL, '
                   'sequence INTEGER NOT NULL, PRIMARY KEY (review, slot))')
        db.execute('CREATE INDEX IF NOT EXISTS correction_review_pages_review '
                   'ON correction_review_pages (review, sequence)')

    @contextmanager
    def _db(self, *, write=False):
        with closing(sqlite3.connect(self.path, timeout=2)) as db, db:
            db.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield db

    @contextmanager
    def _metered_db(self):
        """Short write window for publish, with the spec's three counters."""
        # isolation_level=None puts the connection in autocommit so the explicit
        # BEGIN/COMMIT here are the only transaction boundary being measured.
        db = sqlite3.connect(self.path, timeout=10, isolation_level=None)
        statements = []
        steps = [0]
        db.set_trace_callback(statements.append)
        db.set_progress_handler(lambda: steps.__setitem__(0, steps[0] + 1), 128)
        base_changes = db.total_changes
        try:
            db.execute('BEGIN IMMEDIATE')
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            self.last_publish_changes = db.total_changes - base_changes
            self.last_publish_statements = len(statements)
            # The progress handler reports every 128 VDBE steps; the billed
            # count never exceeds this rounded-up ceiling.
            self.last_publish_steps = steps[0] * 128
            db.set_progress_handler(None, 0)
            db.set_trace_callback(None)
            db.close()

    # ------------------------------------------------------------------
    # Subject handoff gates (state lives in the lazily provisioned move tables)
    # ------------------------------------------------------------------
    def _has_move_schema(self, db):
        names = {r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        return 'subject_moves' in names

    def _move_gate(self, db, subject):
        """Return the refusal reason for this subject, or None when writes flow."""
        if not self._has_move_schema(db):
            return None
        row = db.execute(
            'SELECT state, role FROM subject_moves WHERE subject=? '
            "ORDER BY CASE state WHEN 'done' THEN 0 ELSE 1 END LIMIT 1",
            (subject,)).fetchone()
        if row is None:
            return None
        state, role = row
        if state in ('preparing', 'ready'):
            if role == 'target':
                return 'not_owner'
            return None  # the source keeps accepting while merely preparing
        if state in ('fenced', 'committing'):
            return 'handoff_in_progress'
        if state == 'conflict':
            # A failed handoff restores the source as the serving owner, while
            # the target must still refuse the subject it never adopted.
            return None if role == 'source' else 'not_owner'
        # A finished handoff: the source lost ownership, the target gained it.
        return 'not_owner' if role == 'source' else None

    def _record_move_collision(self, db, observation):
        """A brand-new target observation may collide with an inbound move."""
        if not self._has_move_schema(db):
            return
        # The inbound identity set is immutable once transferred; unlike the
        # successor shadow it can never be overwritten by a local write.
        active = db.execute(
            "SELECT m.move_id FROM subject_moves m WHERE m.role='target' "
            "AND m.state IN ('preparing','ready','fenced','committing') "
            'AND EXISTS (SELECT 1 FROM move_stage_obs s WHERE s.move_id=m.move_id '
            'AND s.observation=?) LIMIT 1', (observation,)).fetchone()
        if active is not None:
            db.execute(
                'INSERT OR IGNORE INTO move_collisions (move_id, observation) VALUES (?,?)',
                (active[0], observation))

    def _next_obs_seq(self, db):
        """High-water obs_seq including rows staged in an inbound shadow."""
        value = db.execute('SELECT COALESCE(MAX(obs_seq),0) FROM observations').fetchone()[0]
        for (table_name,) in db.execute('SELECT obs_table FROM move_shadows'):
            value = max(value, db.execute(
                'SELECT COALESCE(MAX(obs_seq),0) FROM %s' % table_name).fetchone()[0])
        return value + 1

    # ------------------------------------------------------------------
    # Original public entry points
    # ------------------------------------------------------------------
    def observe(self, observation, subject, tick):
        _key(observation)
        _key(subject)
        _time(tick)
        with self._db(write=True) as db:
            refusal = self._move_gate(db, subject)
            if refusal is not None:
                raise SubjectMoveError(refusal, 'subject handoff refuses this write')
            row = db.execute('SELECT subject, tick, matched_start, price FROM observations WHERE id=?',
                             (observation,)).fetchone()
            if row is not None:
                if row[:2] != (subject, tick):
                    raise ValueError('observation ID already identifies another event')
                return _match(*row[2:])
            selected = db.execute('SELECT start, price FROM refs WHERE subject=? AND start<=? '
                                  'ORDER BY start DESC LIMIT 1', (subject, tick)).fetchone()
            if self._has_rate_schema(db):
                next_seq = self._next_obs_seq(db) if self._has_move_schema(db) else \
                    db.execute('SELECT COALESCE(MAX(obs_seq),0)+1 FROM observations').fetchone()[0]
                db.execute('INSERT INTO observations '
                           '(id, subject, tick, matched_start, price, obs_seq) '
                           'VALUES (?,?,?,?,?,?)',
                           (observation, subject, tick, *(selected or (None, None)), next_seq))
            else:
                db.execute('INSERT INTO observations '
                           '(id, subject, tick, matched_start, price) VALUES (?,?,?,?,?)',
                           (observation, subject, tick, *(selected or (None, None))))
            self._record_move_collision(db, observation)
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
            refusal = self._move_gate(db, subject)
            if refusal is not None:
                raise SubjectMoveError(refusal, 'subject handoff refuses this write')
            old_price = db.execute('SELECT price FROM refs WHERE subject=? AND start=?',
                                   (subject, start)).fetchone()
            if old_price == (price_cents,):
                return ()
            end = db.execute('SELECT MIN(start) FROM refs WHERE subject=? AND start>?',
                             (subject, start)).fetchone()[0]
            db.execute('INSERT INTO refs VALUES (?,?,?) '
                       'ON CONFLICT(subject, start) DO UPDATE SET price=excluded.price',
                       (subject, start, price_cents))
            # Only databases using rate planning track revisions, and only an
            # actually applied revision reaches this point (same-value returns
            # above), so no-op revisions never look like drift.
            if self._has_rate_schema(db):
                db.execute('INSERT INTO rate_ref_revisions (subject, start) VALUES (?,?)',
                           (subject, start))
            query = 'SELECT id, tick, matched_start, price FROM observations WHERE subject=? AND tick>=?'
            args = (subject, start)
            if end is not None:
                query += ' AND tick<?'
                args += (end,)
            affected = db.execute(query + ' ORDER BY tick,id', args).fetchall()
            sealed = db.execute("SELECT period, start, end FROM periods WHERE state='sealed'").fetchall()
            review_ready = self._has_review_schema(db)
            if review_ready:
                # Allocate from the persistent high-water mark rather than the
                # receipts table itself, so sequences are never reused after
                # retired rows have been physically reclaimed.
                next_seq = db.execute(
                    'SELECT max_sequence+1 FROM correction_meta WHERE id=1').fetchone()[0]
            receipts = []
            for observation, tick, old_start, old in affected:
                db.execute('UPDATE observations SET matched_start=?, price=? WHERE id=?',
                           (start, price_cents, observation))
                if review_ready:
                    db.execute('INSERT INTO receipts '
                               '(sequence,observation,old_start,old_price,new_start,new_price) '
                               'VALUES (?,?,?,?,?,?)',
                               (next_seq, observation, old_start, old, start, price_cents))
                    seq = next_seq
                    next_seq += 1
                else:
                    cursor = db.execute('INSERT INTO receipts '
                                        '(observation,old_start,old_price,new_start,new_price) '
                                        'VALUES (?,?,?,?,?)',
                                        (observation, old_start, old, start, price_cents))
                    seq = cursor.lastrowid
                receipts.append(Correction(seq, observation, _match(old_start, old),
                                           Match(start, price_cents)))
                period = self._period_at(sealed, tick)
                if period is not None:
                    self._record_sealed_change(db, period, observation, price_cents)
            if review_ready and affected:
                db.execute('UPDATE correction_meta SET max_sequence=? WHERE id=1',
                           (next_seq - 1,))
            return tuple(receipts)

    def corrections(self, after_sequence=0):
        _seq64(after_sequence)
        with self._db() as db:
            if self._has_review_schema(db):
                retire_through = db.execute(
                    'SELECT retire_through FROM correction_meta WHERE id=1').fetchone()[0]
                # A global reader that never pinned a ticket has lost access to
                # every retired correction past its cursor, even when the rows
                # have not been physically reclaimed yet.
                if retire_through > after_sequence:
                    raise CorrectionReviewError(
                        'history_retired',
                        'retired corrections at or before sequence %d are no longer '
                        'globally readable' % retire_through)
            rows = db.execute('SELECT * FROM receipts WHERE sequence>? ORDER BY sequence',
                              (after_sequence,)).fetchall()
            return tuple(Correction(seq, observation, _match(old_start, old), Match(start, new))
                         for seq, observation, old_start, old, start, new in rows)

    # ------------------------------------------------------------------
    # Correction retirement: review tickets, retirement and reclamation
    # ------------------------------------------------------------------
    @staticmethod
    def _correction_tuple(row):
        seq, observation, old_start, old, start, new = row
        return Correction(seq, observation, _match(old_start, old), Match(start, new))

    def _review_row(self, db, review):
        if not self._has_review_schema(db):
            raise KeyError(review)
        row = db.execute(
            'SELECT review, subject, after_sequence, upper_sequence, ack_sequence, state '
            'FROM correction_reviews WHERE review=?', (review,)).fetchone()
        if row is None or row[5] == 'closed':
            raise KeyError(review)
        return row

    def open_correction_review(self, review, subject, *, after_sequence=0):
        _review_id(review)
        _key(subject)
        _seq64(after_sequence, 'after_sequence')
        with self._db(write=True) as db:
            self._ensure_review_schema(db)
            max_sequence = db.execute(
                'SELECT max_sequence FROM correction_meta WHERE id=1').fetchone()[0]
            if after_sequence > max_sequence:
                raise ValueError('after_sequence cannot exceed the highest issued sequence')
            if db.execute('SELECT 1 FROM correction_reviews WHERE review=?',
                          (review,)).fetchone() is not None:
                raise CorrectionReviewError('review_conflict',
                                            'review id %r is already in use' % review)
            # The eligibility check uses this subject's own retirement mark,
            # never the database-wide cutoff: another subject's retirement
            # must not block the ticket.
            retired = db.execute(
                'SELECT through_sequence FROM correction_subject_retired WHERE subject=?',
                (subject,)).fetchone()
            if retired is not None and retired[0] > after_sequence:
                raise CorrectionReviewError(
                    'history_retired',
                    'subject %r has retired corrections past sequence %d'
                    % (subject, after_sequence))
            db.execute('INSERT INTO correction_reviews '
                       '(review, subject, after_sequence, upper_sequence, ack_sequence, state) '
                       "VALUES (?,?,?,?,?, 'open')",
                       (review, subject, after_sequence, max_sequence, after_sequence))
            return max_sequence

    def read_correction_review(self, review, *, limit=128):
        _review_id(review)
        limit = _limit(limit)
        with self._db(write=True) as db:
            _rid, subject, after_sequence, upper, ack, _state = self._review_row(db, review)
            pending = db.execute(
                'SELECT sequence FROM correction_review_pages WHERE review=? ORDER BY slot',
                (review,)).fetchall()
            if pending:
                # A pulled page is pinned until acknowledged; changing the
                # limit or reopening the process cannot change its contents.
                placeholders = ','.join('?' * len(pending))
                rows = db.execute(
                    'SELECT r.sequence, r.observation, r.old_start, r.old_price, '
                    'r.new_start, r.new_price FROM receipts AS r '
                    'JOIN correction_review_pages AS p ON p.sequence=r.sequence AND p.review=? '
                    'WHERE r.sequence IN (%s) ORDER BY r.sequence' % placeholders,
                    (review, *(row[0] for row in pending))).fetchall()
                return tuple(self._correction_tuple(row) for row in rows)
            rows = db.execute(
                'SELECT r.sequence, r.observation, r.old_start, r.old_price, '
                'r.new_start, r.new_price FROM receipts AS r '
                'JOIN observations AS o ON o.id=r.observation '
                'WHERE o.subject=? AND r.sequence>? AND r.sequence<=? '
                'ORDER BY r.sequence LIMIT ?',
                (subject, ack, upper, limit)).fetchall()
            if not rows:
                return ()
            db.executemany('INSERT INTO correction_review_pages (review, slot, sequence) '
                           'VALUES (?,?,?)',
                           ((review, slot, row[0]) for slot, row in enumerate(rows)))
            return tuple(self._correction_tuple(row) for row in rows)

    def ack_correction_review(self, review, through_sequence):
        _review_id(review)
        _seq64(through_sequence, 'through_sequence')
        with self._db(write=True) as db:
            _rid, _subject, _after, upper, ack, _state = self._review_row(db, review)
            pending = db.execute(
                'SELECT sequence FROM correction_review_pages WHERE review=? ORDER BY slot',
                (review,)).fetchall()
            if not pending:
                # Idempotent retry of the already confirmed position; any other
                # position has no pending page to advance through.
                if through_sequence == ack:
                    return ack
                raise CorrectionReviewError('ack_mismatch',
                                            'no pending page ends at sequence %d'
                                            % through_sequence)
            last_pending = pending[-1][0]
            if through_sequence != last_pending:
                raise CorrectionReviewError('ack_mismatch',
                                            'pending page ends at sequence %d, not %d'
                                            % (last_pending, through_sequence))
            db.execute('DELETE FROM correction_review_pages WHERE review=?', (review,))
            db.execute('UPDATE correction_reviews SET ack_sequence=? WHERE review=?',
                       (through_sequence, review))
            return through_sequence

    def close_correction_review(self, review):
        _review_id(review)
        with self._db(write=True) as db:
            if not self._has_review_schema(db):
                raise KeyError(review)
            row = db.execute('SELECT state FROM correction_reviews WHERE review=?',
                             (review,)).fetchone()
            if row is None:
                raise KeyError(review)
            if row[0] == 'closed':
                return
            db.execute('DELETE FROM correction_review_pages WHERE review=?', (review,))
            db.execute("UPDATE correction_reviews SET state='closed' WHERE review=?",
                       (review,))

    def retire_corrections(self, through_sequence):
        _seq64(through_sequence, 'through_sequence')
        with self._db(write=True) as db:
            self._ensure_review_schema(db)
            max_sequence = db.execute(
                'SELECT max_sequence FROM correction_meta WHERE id=1').fetchone()[0]
            if through_sequence > max_sequence:
                raise ValueError('retirement cutoff cannot exceed the highest issued sequence')
            current = db.execute(
                'SELECT retire_through FROM correction_meta WHERE id=1').fetchone()[0]
            effective = max(current, through_sequence)
            db.execute('UPDATE correction_meta SET retire_through=? WHERE id=1', (effective,))
            if through_sequence > current:
                # Record the actual highest retired sequence per subject.  The
                # receipts rows may later be reclaimed, so the marks are the
                # only durable evidence a new ticket can consult.
                marks = db.execute(
                    'SELECT o.subject, MAX(r.sequence) FROM receipts AS r '
                    'JOIN observations AS o ON o.id=r.observation '
                    'WHERE r.sequence<=? GROUP BY o.subject', (through_sequence,)).fetchall()
                for subject, mark in marks:
                    db.execute('INSERT INTO correction_subject_retired (subject, through_sequence) '
                               'VALUES (?,?) ON CONFLICT(subject) DO UPDATE SET '
                               'through_sequence=MAX(through_sequence, excluded.through_sequence)',
                               (subject, mark))
            return effective

    def reclaim_corrections(self):
        with self._db(write=True) as db:
            self._ensure_review_schema(db)
            retire_through = db.execute(
                'SELECT retire_through FROM correction_meta WHERE id=1').fetchone()[0]
            if retire_through == 0:
                return (0, 0)
            try:
                # A retired row is protected while any open ticket still owes
                # it: either it sits in an unacknowledged pulled page or it
                # remains inside the ticket's unread range.  Multiple tickets
                # protecting the same sequence collapse through DISTINCT.
                db.execute('CREATE TEMP TABLE _reclaim_protected '
                           '(sequence INTEGER PRIMARY KEY)')
                db.execute('INSERT INTO _reclaim_protected '
                           'SELECT DISTINCT p.sequence FROM correction_review_pages AS p '
                           'JOIN correction_reviews AS v ON v.review=p.review '
                           "WHERE v.state='open'")
                db.execute('INSERT OR IGNORE INTO _reclaim_protected '
                           'SELECT r.sequence FROM receipts AS r '
                           'JOIN observations AS o ON o.id=r.observation '
                           'JOIN correction_reviews AS v ON v.subject=o.subject '
                           "WHERE v.state='open' AND r.sequence>v.ack_sequence "
                           'AND r.sequence<=v.upper_sequence')
                before = db.execute('SELECT COUNT(*) FROM receipts WHERE sequence<=?',
                                    (retire_through,)).fetchone()[0]
                db.execute('DELETE FROM receipts WHERE sequence<=? AND sequence NOT IN '
                           '(SELECT sequence FROM _reclaim_protected)', (retire_through,))
                discarded = before - db.execute(
                    'SELECT COUNT(*) FROM receipts WHERE sequence<=?',
                    (retire_through,)).fetchone()[0]
                protected = db.execute(
                    'SELECT COUNT(*) FROM _reclaim_protected AS p WHERE p.sequence<=?',
                    (retire_through,)).fetchone()[0]
            finally:
                db.execute('DROP TABLE IF EXISTS _reclaim_protected')
        if discarded:
            # Return the freed pages to the filesystem.  VACUUM needs no other
            # transaction on this connection; the maintenance window guarantees
            # no concurrent writer, and -wal/-shm are removed on close.
            with closing(sqlite3.connect(self.path, timeout=30)) as compact:
                compact.execute('PRAGMA wal_checkpoint(TRUNCATE)')
                compact.execute('VACUUM')
                compact.execute('PRAGMA wal_checkpoint(TRUNCATE)')
        return (discarded, protected)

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
            db.execute('INSERT INTO periods (period, start, end, state) VALUES (?,?,?,?)',
                       (period, start, end, 'exporting'))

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

    # ------------------------------------------------------------------
    # Rate plan: staged preparation and one-shot budgeted publish
    # ------------------------------------------------------------------
    def _validated_edits(self, edits):
        if not isinstance(edits, (list, tuple)) or not 1 <= len(edits) <= _MAX_PLAN_EDITS:
            raise ValueError('edits must be a sequence of 1-%d rate edits' % _MAX_PLAN_EDITS)
        normalized = []
        seen = set()
        for item in edits:
            if not isinstance(item, (list, tuple)) or len(item) != 3:
                raise ValueError('each edit must be (subject, start, price_cents)')
            subject, start, price = item
            _key(subject)
            _time(start)
            if type(price) is not int or not 0 <= price < 2**63:
                raise ValueError('expected nonnegative 64-bit integer cents')
            key = (subject, start)
            if key in seen:
                raise ValueError('duplicate edit for subject/start pair')
            seen.add(key)
            normalized.append((subject, start, price))
        subjects = sorted({subject for subject, _start, _price in normalized})
        if len(subjects) > _MAX_PLAN_SUBJECTS:
            raise ValueError('a plan may touch at most %d subjects' % _MAX_PLAN_SUBJECTS)
        return normalized, subjects

    def _plan_row(self, db, plan_id):
        return db.execute('SELECT state FROM rate_plans WHERE plan_id=?',
                          (plan_id,)).fetchone()

    def start_rate_plan(self, plan_id, edits):
        _plan_id(plan_id)
        normalized, subjects = self._validated_edits(edits)
        with self._db(write=True) as db:
            self._ensure_rate_schema(db)
            row = self._plan_row(db, plan_id)
            if row is not None and row[0] in ('preparing', 'ready', 'published'):
                raise RatePlanError('plan_conflict', 'plan id is already in use')
            active = db.execute("SELECT plan_id FROM rate_plans WHERE state IN ('preparing','ready') "
                                'LIMIT 1').fetchone()
            if active is not None:
                raise RatePlanError('busy', 'another rate plan is being prepared')

            for subject in subjects:
                existing = {r[0] for r in db.execute(
                    'SELECT start FROM refs WHERE subject=?', (subject,))}
                points = existing | {start for s, start, _p in normalized if s == subject}
                if len(points) > _MAX_POINTS_PER_SUBJECT:
                    raise ValueError('subject %r would exceed %d rate points'
                                     % (subject, _MAX_POINTS_PER_SUBJECT))

            base_obs = db.execute('SELECT COALESCE(MAX(obs_seq),0) FROM observations').fetchone()[0]
            base_seal = db.execute('SELECT COALESCE(MAX(seal_seq),0) FROM periods').fetchone()[0]
            base_rev = db.execute(
                'SELECT COALESCE(MAX(rev_id),0) FROM rate_ref_revisions').fetchone()[0]

            if row is not None:  # tombstoned (cancelled) plan: clear and reuse the id
                db.execute('DELETE FROM rate_plans WHERE plan_id=?', (plan_id,))
            db.execute('INSERT INTO rate_plans (plan_id, state, base_obs_seq, base_seal_seq, '
                       "base_rev_id) VALUES (?, 'preparing', ?, ?, ?)",
                       (plan_id, base_obs, base_seal, base_rev))
            db.executemany('INSERT INTO rate_plan_edits (plan_id, subject, start, price) '
                           'VALUES (?,?,?,?)',
                           [(plan_id, subject, start, price)
                            for subject, start, price in normalized])
            db.executemany('INSERT INTO rate_plan_subjects (plan_id, subject) VALUES (?,?)',
                           [(plan_id, subject) for subject in subjects])

    def cancel_rate_plan(self, plan_id):
        _plan_id(plan_id)
        with self._db(write=True) as db:
            if not self._has_rate_schema(db):
                return  # cancelling an unknown plan on a legacy store is a no-op
            row = self._plan_row(db, plan_id)
            if row is None:
                return
            state = row[0]
            if state == 'published':
                raise RatePlanError('plan_conflict', 'plan is already published')
            # preparing or ready: discard every private working object and the
            # plan row so the id can be registered again.
            self._drop_ready_artifacts(db)
            db.execute('DELETE FROM rate_plan_events WHERE plan_id=?', (plan_id,))
            db.execute('DELETE FROM rate_plan_edits WHERE plan_id=?', (plan_id,))
            db.execute('DELETE FROM rate_plan_subjects WHERE plan_id=?', (plan_id,))
            db.execute('DELETE FROM rate_plans WHERE plan_id=?', (plan_id,))

    def _plan_drift(self, db, plan):
        plan_id, state, base_obs, base_seal, base_rev = plan
        max_obs = db.execute('SELECT COALESCE(MAX(obs_seq),0) FROM observations').fetchone()[0]
        if max_obs != base_obs:
            # Only an event of an involved subject can invalidate the cut.
            hit = db.execute(
                'SELECT 1 FROM observations o JOIN rate_plan_subjects s '
                'ON s.plan_id=? AND s.subject=o.subject WHERE o.obs_seq>? LIMIT 1',
                (plan_id, base_obs)).fetchone()
            if hit is not None:
                return True
        revision = db.execute(
            'SELECT 1 FROM rate_ref_revisions r JOIN rate_plan_subjects s '
            'ON s.plan_id=? AND s.subject=r.subject WHERE r.rev_id>? LIMIT 1',
            (plan_id, base_rev)).fetchone()
        if revision is not None:
            return True
        max_seal = db.execute('SELECT COALESCE(MAX(seal_seq),0) FROM periods').fetchone()[0]
        if max_seal != base_seal:
            subjects = [r[0] for r in db.execute(
                'SELECT subject FROM rate_plan_subjects WHERE plan_id=?', (plan_id,))]
            if subjects:
                placeholders = ','.join('?' * len(subjects))
                sealed = db.execute(
                    "SELECT p.start, p.end FROM periods p WHERE p.state='sealed' "
                    'AND p.seal_seq>? ORDER BY p.seal_seq', (base_seal,)).fetchall()
                for start, end in sealed:
                    if db.execute(
                            'SELECT 1 FROM observations WHERE tick>=? AND tick<? '
                            'AND subject IN (%s) LIMIT 1' % placeholders,
                            (start, end, *subjects)).fetchone() is not None:
                        return True
        return False

    def _reset_progress(self, db, plan_id, subjects):
        # The cut is stale because of writes already committed; after dropping
        # it, move the baselines to the current committed state so those same
        # writes do not invalidate the next preparation on every step.
        self._drop_ready_artifacts(db)
        db.execute('DELETE FROM rate_plan_events WHERE plan_id=?', (plan_id,))
        db.execute("UPDATE rate_plans SET state='preparing', next_subject=0, cursor_id=NULL, "
                   "changed=0, exposure_text='0', total_events=0 WHERE plan_id=?", (plan_id,))
        self._refresh_baselines(db, plan_id, subjects)

    def _refresh_baselines(self, db, plan_id, subjects):
        base_obs = db.execute('SELECT COALESCE(MAX(obs_seq),0) FROM observations').fetchone()[0]
        base_seal = db.execute('SELECT COALESCE(MAX(seal_seq),0) FROM periods').fetchone()[0]
        base_rev = db.execute(
            'SELECT COALESCE(MAX(rev_id),0) FROM rate_ref_revisions').fetchone()[0]
        db.execute('UPDATE rate_plans SET base_obs_seq=?, base_seal_seq=?, base_rev_id=? '
                   'WHERE plan_id=?', (base_obs, base_seal, base_rev, plan_id))

    def rate_plan_step(self, plan_id, *, limit=256):
        _plan_id(plan_id)
        _limit(limit, 256)
        with self._db(write=True) as db:
            if not self._has_rate_schema(db):
                raise RatePlanError('unknown_plan', 'plan is not registered')
            row = self._plan_row(db, plan_id)
            if row is None:
                raise RatePlanError('unknown_plan', 'plan is not registered')
            if row[0] == 'published':
                raise RatePlanError('plan_conflict', 'plan is already published')
            if row[0] not in ('preparing', 'ready'):
                raise RatePlanError('unknown_plan', 'plan is not registered')
            subjects = [r[0] for r in db.execute(
                'SELECT subject FROM rate_plan_subjects WHERE plan_id=? ORDER BY subject',
                (plan_id,))]
            full = db.execute('SELECT plan_id, state, base_obs_seq, base_seal_seq, base_rev_id '
                              'FROM rate_plans WHERE plan_id=?',
                              (plan_id,)).fetchone()
            if self._plan_drift(db, full):
                self._reset_progress(db, plan_id, subjects)
            current = self._plan_row(db, plan_id)[0]
            if current == 'ready':
                return (True,
                        db.execute('SELECT changed FROM rate_plans WHERE plan_id=?',
                                   (plan_id,)).fetchone()[0],
                        int(db.execute('SELECT exposure_text FROM rate_plans WHERE plan_id=?',
                                       (plan_id,)).fetchone()[0]))

            next_subject, cursor_id = db.execute(
                'SELECT next_subject, cursor_id FROM rate_plans WHERE plan_id=?',
                (plan_id,)).fetchone()
            processed = 0
            changed = 0
            exposure = 0
            while processed < limit and next_subject < len(subjects):
                subject = subjects[next_subject]
                query = ('SELECT o.id, o.tick, o.matched_start, o.price FROM observations o '
                         'WHERE o.subject=?')
                args = [subject]
                if cursor_id is not None:
                    query += ' AND o.id>?'
                    args.append(cursor_id)
                query += ' ORDER BY o.id LIMIT ?'
                args += [limit - processed]
                batch = db.execute(query, (*args,)).fetchall()
                if not batch:
                    next_subject += 1
                    # A cursor id belongs to the subject we just finished; the
                    # next subject must restart from its own first event.
                    cursor_id = None
                    continue
                for event_id, tick, old_start, old_price in batch:
                    candidate = self._candidate_match(db, plan_id, subject, tick)
                    new_start, new_price = candidate if candidate is not None else (None, None)
                    is_changed = (old_start != new_start) or (old_price != new_price)
                    old_amount = old_price if old_price is not None else 0
                    new_amount = new_price if new_price is not None else 0
                    delta = abs(new_amount - old_amount)
                    exposure += delta
                    if is_changed:
                        changed += 1
                    db.execute('INSERT INTO rate_plan_events (plan_id, subject, event_id, tick, '
                               'old_start, old_price, new_start, new_price, delta_text, changed) '
                               'VALUES (?,?,?,?,?,?,?,?,?,?) '
                               'ON CONFLICT(plan_id, subject, tick, event_id) DO UPDATE SET '
                               'old_start=excluded.old_start, old_price=excluded.old_price, '
                               'new_start=excluded.new_start, new_price=excluded.new_price, '
                               'delta_text=excluded.delta_text, changed=excluded.changed',
                               (plan_id, subject, event_id, tick, old_start, old_price,
                                new_start, new_price, str(delta), 1 if is_changed else 0))
                    processed += 1
                cursor_id = batch[-1][0]

            totals = db.execute(
                'SELECT COUNT(*), COALESCE(SUM(changed),0) FROM rate_plan_events WHERE plan_id=?',
                (plan_id,)).fetchone()
            total_events, total_changed = totals
            total_exposure = sum(int(r[0]) for r in db.execute(
                'SELECT delta_text FROM rate_plan_events WHERE plan_id=?', (plan_id,)))
            ready = next_subject >= len(subjects)
            db.execute('UPDATE rate_plans SET next_subject=?, cursor_id=?, total_events=?, '
                       'changed=?, exposure_text=? WHERE plan_id=?',
                       (next_subject, cursor_id, total_events, total_changed,
                        str(total_exposure), plan_id))
            if ready:
                self._refresh_baselines(db, plan_id, subjects)
                self._build_ready_artifacts(db, plan_id)
                db.execute("UPDATE rate_plans SET state='ready' WHERE plan_id=?", (plan_id,))
                return True, total_changed, total_exposure
            return False, None, None

    @staticmethod
    def _candidate_match(db, plan_id, subject, tick):
        row = db.execute(
            'SELECT src, start, price FROM ('
            'SELECT 0 AS src, start, price FROM rate_plan_edits '
            'WHERE plan_id=? AND subject=? AND start<=? '
            'UNION ALL '
            'SELECT 1 AS src, start, price FROM refs WHERE subject=? AND start<=?'
            ') ORDER BY start DESC, src ASC LIMIT 1',
            (plan_id, subject, tick, subject, tick)).fetchone()
        return None if row is None else (row[1], row[2])

    # ------------------------------------------------------------------
    # Ready-state working copies and live mirrors
    # ------------------------------------------------------------------
    def _drop_ready_artifacts(self, db):
        for name in ('observations', 'receipts', 'adjustments', 'period_seen'):
            db.execute('DROP TABLE IF EXISTS %s%s' % (name, _SHADOW_SUFFIX))
        db.execute('DROP TABLE IF EXISTS receipts_plan_mark')
        db.execute('DROP TABLE IF EXISTS adjustments_plan_mark')
        # Frozen sequence snapshots keep the renumbering triggers off the
        # self-referential subqueries that SQLite would re-evaluate forever.
        db.execute('DROP TABLE IF EXISTS _r_freeze')
        db.execute('DROP TABLE IF EXISTS _a_freeze')
        for trigger in self._mirror_trigger_names():
            db.execute('DROP TRIGGER IF EXISTS %s' % trigger)

    @staticmethod
    def _mirror_trigger_names():
        return (
            'observations_mirror',
            'receipts_mirror',
            'adjustments_mirror',
            'period_seen_mirror_i',
            'period_seen_mirror_u',
        )

    def _build_ready_artifacts(self, db, plan_id):
        self._drop_ready_artifacts(db)
        db.execute('CREATE TABLE observations_sh (id TEXT PRIMARY KEY, subject TEXT NOT NULL, '
                   'tick INTEGER NOT NULL, matched_start INTEGER, price INTEGER, obs_seq INTEGER)')
        # Indexes need fresh names per generation: after a publish swap the
        # previous shadow's indexes stay attached to the renamed old table.
        existing = {r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='index'")}
        time_index = 'observations_sh_time'
        seq_index = 'observations_sh_obs_seq'
        generation = 1
        while time_index in existing or seq_index in existing:
            generation += 1
            time_index = 'observations_sh_time%d' % generation
            seq_index = 'observations_sh_obs_seq%d' % generation
        db.execute('CREATE INDEX %s ON observations_sh (subject, tick, id)' % time_index)
        db.execute('CREATE INDEX %s ON observations_sh (obs_seq)' % seq_index)
        db.execute('INSERT INTO observations_sh '
                   'SELECT id, subject, tick, matched_start, price, obs_seq FROM observations')
        db.execute('UPDATE observations_sh SET matched_start=e.new_start, price=e.new_price '
                   'FROM rate_plan_events e WHERE e.plan_id=? AND e.changed=1 '
                   'AND observations_sh.id=e.event_id', (plan_id,))

        db.execute('CREATE TEMP TABLE _stage_receipts (rid INTEGER PRIMARY KEY, '
                   'observation TEXT, old_start INTEGER, old_price INTEGER, '
                   'new_start INTEGER, new_price INTEGER)')
        db.execute('INSERT INTO _stage_receipts '
                   '(observation, old_start, old_price, new_start, new_price) '
                   'SELECT e.event_id, e.old_start, e.old_price, e.new_start, e.new_price '
                   'FROM rate_plan_events e WHERE e.plan_id=? AND e.changed=1 '
                   'ORDER BY e.subject, e.tick, e.event_id', (plan_id,))
        db.execute('CREATE TABLE receipts_sh (sequence INTEGER PRIMARY KEY, observation TEXT, '
                   'old_start INTEGER, old_price INTEGER, new_start INTEGER, new_price INTEGER)')
        db.execute('INSERT INTO receipts_sh SELECT * FROM receipts')
        if self._has_review_schema(db):
            # Reclaimed rows are gone from receipts but their sequences remain
            # issued; the batch must continue past the durable high-water mark.
            max_seq = db.execute(
                'SELECT max_sequence FROM correction_meta WHERE id=1').fetchone()[0]
        else:
            max_seq = db.execute('SELECT COALESCE(MAX(sequence),0) FROM receipts').fetchone()[0]
        db.execute('INSERT INTO receipts_sh (sequence, observation, old_start, old_price, '
                   'new_start, new_price) SELECT ? + rid, observation, old_start, old_price, '
                   'new_start, new_price FROM _stage_receipts', (max_seq,))
        db.execute('CREATE TABLE receipts_plan_mark (sequence INTEGER PRIMARY KEY)')
        db.execute('INSERT INTO receipts_plan_mark SELECT sequence FROM receipts_sh '
                   'WHERE sequence>?', (max_seq,))
        db.execute('CREATE TABLE _r_freeze (old INTEGER PRIMARY KEY)')
        db.execute('DROP TABLE _stage_receipts')

        # Sealed-period accounting only needs shadow copies (and therefore
        # swap work at publish) when a changed event lands in a sealed period.
        sealed_changed = db.execute(
            'SELECT DISTINCT e.event_id, o.tick, e.subject FROM rate_plan_events e '
            'JOIN observations o ON o.id=e.event_id WHERE e.plan_id=? AND e.changed=1 '
            'ORDER BY e.subject, o.tick, e.event_id', (plan_id,)).fetchall()
        swapped = ['observations', 'receipts']
        if sealed_changed:
            db.execute('CREATE TABLE adjustments_sh (sequence INTEGER PRIMARY KEY, '
                       'period TEXT NOT NULL, observation TEXT NOT NULL, '
                       'before_cents INTEGER, after_cents INTEGER)')
            db.execute('INSERT INTO adjustments_sh SELECT * FROM adjustments')
            db.execute('CREATE TABLE period_seen_sh (period TEXT NOT NULL, event_id TEXT NOT NULL, '
                       'price INTEGER, PRIMARY KEY (period, event_id))')
            db.execute('INSERT INTO period_seen_sh SELECT * FROM period_seen')
            db.execute('CREATE TEMP TABLE _stage_sealed (rid INTEGER PRIMARY KEY, '
                       'event_id TEXT, tick INTEGER)')
            db.executemany('INSERT INTO _stage_sealed (event_id, tick) VALUES (?,?)',
                           [(event_id, tick) for event_id, tick, _subject in sealed_changed])
            db.execute('CREATE TEMP TABLE _stage_sealed2 (rid INTEGER PRIMARY KEY, '
                       'period TEXT, event_id TEXT, before_cents INTEGER, after_cents INTEGER)')
            # before = baseline price recorded for the sealed period (NULL when the
            # event was still unmatched in that book); after = the candidate price.
            # IS NOT is SQLite's null-aware inequality, keeping None distinct from 0.
            db.execute('INSERT INTO _stage_sealed2 (period, event_id, before_cents, after_cents) '
                       "SELECT p.period, s.event_id, ps.price, o.price FROM _stage_sealed s "
                       "JOIN periods p ON p.state='sealed' AND p.start<=s.tick AND s.tick<p.end "
                       'JOIN observations_sh o ON o.id=s.event_id '
                       'LEFT JOIN period_seen_sh ps ON ps.period=p.period AND ps.event_id=s.event_id '
                       'WHERE ps.price IS NOT o.price')
            db.execute('INSERT OR REPLACE INTO period_seen_sh (period, event_id, price) '
                       'SELECT period, event_id, after_cents FROM _stage_sealed2')
            adj_max = db.execute('SELECT COALESCE(MAX(sequence),0) FROM adjustments').fetchone()[0]
            db.execute('INSERT INTO adjustments_sh (sequence, period, observation, '
                       'before_cents, after_cents) SELECT ? + rid, period, event_id, '
                       'before_cents, after_cents FROM _stage_sealed2', (adj_max,))
            db.execute('CREATE TABLE adjustments_plan_mark (sequence INTEGER PRIMARY KEY)')
            db.execute('INSERT INTO adjustments_plan_mark SELECT sequence FROM adjustments_sh '
                       'WHERE sequence>?', (adj_max,))
            db.execute('CREATE TABLE _a_freeze (old INTEGER PRIMARY KEY)')
            db.execute('DROP TABLE _stage_sealed')
            db.execute('DROP TABLE _stage_sealed2')
            swapped += ['adjustments', 'period_seen']
        else:
            db.execute('CREATE TABLE adjustments_plan_mark (sequence INTEGER PRIMARY KEY)')
            db.execute('CREATE TABLE _a_freeze (old INTEGER PRIMARY KEY)')

        db.execute('UPDATE rate_plans SET swapped_tables=? WHERE plan_id=?',
                   (','.join(swapped), plan_id))
        self._create_mirrors(db, sealed=bool(sealed_changed))

    def _create_mirrors(self, db, *, sealed):
        # Trigger root names sort AFTER the seq backfill (observations_000_*)
        # so the backfill runs first under reverse-name firing order.
        db.execute('CREATE TRIGGER observations_mirror AFTER INSERT ON observations BEGIN '
                   'INSERT OR REPLACE INTO observations_sh VALUES '
                   '(NEW.id, NEW.subject, NEW.tick, NEW.matched_start, NEW.price, '
                   '(SELECT obs_seq FROM observations WHERE id=NEW.id)); END')
        if sealed:
            db.execute('CREATE TRIGGER period_seen_mirror_i AFTER INSERT ON period_seen BEGIN '
                       'INSERT OR REPLACE INTO period_seen_sh VALUES '
                       '(NEW.period, NEW.event_id, NEW.price); END')
            db.execute('CREATE TRIGGER period_seen_mirror_u AFTER UPDATE ON period_seen BEGIN '
                       'INSERT OR REPLACE INTO period_seen_sh VALUES '
                       '(NEW.period, NEW.event_id, NEW.price); END')
        # A live receipt/adjustment must keep order ahead of staged plan rows:
        # renumber the staged tail by one, then mirror the new live row.  The
        # freeze table snapshots the affected sequences so each UPDATE's WHERE
        # clause cannot observe rows that an earlier UPDATE just moved.
        db.execute('CREATE TRIGGER receipts_mirror AFTER INSERT ON receipts BEGIN '
                   'DELETE FROM _r_freeze; '
                   'INSERT INTO _r_freeze SELECT sequence FROM receipts_plan_mark '
                   'WHERE sequence>=NEW.sequence; '
                   'UPDATE receipts_plan_mark SET sequence=-sequence WHERE sequence IN '
                   '(SELECT old FROM _r_freeze); '
                   'UPDATE receipts_sh SET sequence=-sequence WHERE sequence IN '
                   '(SELECT old FROM _r_freeze); '
                   'UPDATE receipts_plan_mark SET sequence=1-sequence WHERE sequence<0; '
                   'UPDATE receipts_sh SET sequence=1-sequence WHERE sequence<0; '
                   'INSERT INTO receipts_sh VALUES '
                   '(NEW.sequence, NEW.observation, NEW.old_start, NEW.old_price, '
                   'NEW.new_start, NEW.new_price); END')
        if sealed:
            db.execute('CREATE TRIGGER adjustments_mirror AFTER INSERT ON adjustments BEGIN '
                       'DELETE FROM _a_freeze; '
                       'INSERT INTO _a_freeze SELECT sequence FROM adjustments_plan_mark '
                       'WHERE sequence>=NEW.sequence; '
                       'UPDATE adjustments_plan_mark SET sequence=-sequence WHERE sequence IN '
                       '(SELECT old FROM _a_freeze); '
                       'UPDATE adjustments_sh SET sequence=-sequence WHERE sequence IN '
                       '(SELECT old FROM _a_freeze); '
                       'UPDATE adjustments_plan_mark SET sequence=1-sequence WHERE sequence<0; '
                       'UPDATE adjustments_sh SET sequence=1-sequence WHERE sequence<0; '
                       'INSERT INTO adjustments_sh VALUES '
                       '(NEW.sequence, NEW.period, NEW.observation, NEW.before_cents, NEW.after_cents); '
                       'END')

    # ------------------------------------------------------------------
    # Publish
    # ------------------------------------------------------------------
    def publish_rate_plan(self, plan_id, *, max_exposure_cents):
        _plan_id(plan_id)
        if type(max_exposure_cents) is not int or not 0 <= max_exposure_cents <= _MAX_BUDGET:
            raise ValueError('max_exposure_cents must be an integer between 0 and %d' % _MAX_BUDGET)
        with self._metered_db() as db:
            if not self._has_rate_schema(db):
                raise RatePlanError('unknown_plan', 'plan is not registered')
            row = db.execute(
                "SELECT state, changed, exposure_text, budget, published_changed, "
                "published_exposure_text, base_obs_seq, base_seal_seq, base_rev_id "
                'FROM rate_plans WHERE plan_id=?', (plan_id,)).fetchone()
            if row is None:
                raise RatePlanError('unknown_plan', 'plan is not registered')
            (state, changed, exposure_text, budget, published_changed,
             published_exposure, base_obs, base_seal, base_rev) = row
            if state == 'published':
                if int(budget) == max_exposure_cents:
                    return published_changed, int(published_exposure)
                raise RatePlanError('plan_conflict', 'plan was published with another budget')
            full = (plan_id, state, base_obs, base_seal, base_rev)
            # not_ready takes precedence over the budget decision, and both are
            # evaluated inside the same committed boundary as the swap.
            if state != 'ready' or self._plan_drift(db, full):
                raise RatePlanError('not_ready', 'the prepared result is incomplete or stale')
            exposure = int(exposure_text)
            if exposure > max_exposure_cents:
                raise RatePlanError('over_budget', 'exposure %d exceeds budget %d'
                                    % (exposure, max_exposure_cents))

            edits = db.execute(
                'SELECT subject, start, price FROM rate_plan_edits WHERE plan_id=? '
                'ORDER BY subject, start', (plan_id,)).fetchall()
            swapped = [name for name in
                       db.execute('SELECT swapped_tables FROM rate_plans WHERE plan_id=?',
                                  (plan_id,)).fetchone()[0].split(',') if name]
            # Only the triggers actually present (sealed-accounting mirrors are
            # created conditionally) are dropped.
            live_triggers = {r[0] for r in db.execute(
                "SELECT name FROM sqlite_master WHERE type='trigger'")}
            for trigger in self._mirror_trigger_names():
                if trigger in live_triggers:
                    db.execute('DROP TRIGGER %s' % trigger)
            for name in swapped:
                old = name + _OLD_SUFFIX
                db.execute('DROP TABLE IF EXISTS %s' % old)
                db.execute('ALTER TABLE %s RENAME TO %s' % (name, old))
                db.execute('ALTER TABLE %s%s RENAME TO %s' % (name, _SHADOW_SUFFIX, name))
            self._reinstall_live_triggers(db)
            for subject, start, price in edits:
                db.execute('INSERT INTO refs VALUES (?,?,?) '
                           'ON CONFLICT(subject, start) DO UPDATE SET price=excluded.price',
                           (subject, start, price))
            if self._has_review_schema(db):
                # The swapped-in receipts continue the global sequence range;
                # keep the durable high-water mark ahead of them so later
                # revisions keep allocating past the published batch even once
                # the old rows have been reclaimed.
                top = db.execute('SELECT COALESCE(MAX(sequence),0) FROM receipts').fetchone()[0]
                db.execute('UPDATE correction_meta SET max_sequence=MAX(max_sequence, ?) WHERE id=1',
                           (top,))
            db.execute('UPDATE rate_plans SET state=?, budget=?, published_changed=?, '
                       'published_exposure_text=? WHERE plan_id=?',
                       ('published', str(max_exposure_cents), changed,
                        exposure_text, plan_id))
        return changed, exposure

    def _reinstall_live_triggers(self, db):
        # The old seq trigger moved with the renamed-away table; the new live
        # observations table needs its own backfill trigger.
        db.execute('DROP TRIGGER IF EXISTS observations_000_obs_seq')
        db.execute('CREATE TRIGGER observations_000_obs_seq AFTER INSERT ON observations '
                   'WHEN NEW.obs_seq IS NULL BEGIN UPDATE observations SET obs_seq='
                   '(SELECT COALESCE(MAX(obs_seq),0)+1 FROM observations) '
                   'WHERE id=NEW.id; END')


# ----------------------------------------------------------------------
# Subject handoff: resumable ownership transfer between two databases
# ----------------------------------------------------------------------
_MOVE_ID_PATTERN = re.compile(r'[A-Za-z0-9_-]{1,32}\Z')
_MAX_MOVES_PER_DB = 8
_MAX_MOVE_RATE_POINTS = 256
_MAX_MOVE_OBSERVATIONS = 32768


class SubjectMoveError(Exception):
    def __init__(self, reason, detail='subject move cannot proceed', observation=None):
        super().__init__('%s: %s' % (reason, detail))
        self.reason = reason
        self.observation = observation


def _validate_move_inputs(source_path, target_path, move_id, subject):
    for label, path in (('source_path', source_path), ('target_path', target_path)):
        if not isinstance(path, (str, os.PathLike)):
            raise ValueError('%s must be a string or path-like object' % label)
    if not isinstance(move_id, str) or _MOVE_ID_PATTERN.fullmatch(move_id) is None:
        raise ValueError('expected 1-32 character ASCII move id')
    if not isinstance(subject, str) or not subject.strip():
        raise ValueError('expected nonempty string subject')
    if len(subject.encode('utf-8')) > 512:
        raise ValueError('subject must be at most 512 UTF-8 bytes')


class SubjectMove:
    """A resumable handoff of one subject from a source store to a target.

    All handoff state lives inside the two databases themselves, so a fresh
    coordinator process can reopen the same move by reconstructing it with the
    original arguments.  Ordinary :class:`Enricher` writes from other
    processes keep flowing throughout, except for the moving subject.
    """

    def __init__(self, source_path, target_path, move_id, subject):
        _validate_move_inputs(source_path, target_path, move_id, subject)
        self.source_path = os.path.realpath(os.fspath(source_path))
        self.target_path = os.path.realpath(os.fspath(target_path))
        if self.source_path == self.target_path:
            raise SubjectMoveError(
                'move_conflict', 'source and target must be different database files')
        if not os.path.isfile(self.source_path) or not os.path.isfile(self.target_path):
            raise ValueError('both paths must point at existing SQLite database files')
        self.move_id = move_id
        self.subject = subject
        # Move ids may contain '-' which is illegal inside unquoted trigger or
        # table names; the hex form keeps every generated identifier valid and
        # unique while the original id stays the durable key in the tables.
        self._suffix = move_id.encode('ascii').hex()
        # Measurement window of the most recent commit() call, summed over
        # every SQLite connection it opened on both databases.
        self.last_commit_changes = 0
        self.last_commit_statements = 0
        self.last_commit_steps = 0
        self._register()

    # ------------------------------------------------------------------
    # Connection helpers
    # ------------------------------------------------------------------
    def _connect(self, path):
        return sqlite3.connect(path, timeout=10, isolation_level=None)

    @contextmanager
    def _write(self, path):
        db = self._connect(path)
        try:
            db.execute('BEGIN IMMEDIATE')
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            db.close()

    @contextmanager
    def _metered(self, path, totals):
        db = self._connect(path)
        statements = []
        steps = [0]
        db.set_trace_callback(statements.append)
        db.set_progress_handler(lambda: steps.__setitem__(0, steps[0] + 1), 128)
        base_changes = db.total_changes
        try:
            db.execute('BEGIN IMMEDIATE')
            yield db
            db.commit()
        except Exception:
            db.rollback()
            raise
        finally:
            totals['changes'] += db.total_changes - base_changes
            totals['statements'] += len(statements)
            totals['steps'] += steps[0] * 128
            db.set_progress_handler(None, 0)
            db.set_trace_callback(None)
            db.close()

    # ------------------------------------------------------------------
    # Schema and registration
    # ------------------------------------------------------------------
    def _assert_store(self, db, path):
        names = {r[0] for r in db.execute(
            "SELECT name FROM sqlite_master WHERE type='table'")}
        for required in ('refs', 'observations'):
            if required not in names:
                raise ValueError('%s is not an enrichment database' % path)

    def _ensure_move_schema(self, db):
        if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='subject_moves'")\
                .fetchone() is not None:
            return
        db.execute('CREATE TABLE subject_moves (move_id TEXT PRIMARY KEY, role TEXT NOT NULL, '
                   "subject TEXT NOT NULL, state TEXT NOT NULL, created_seq INTEGER NOT NULL, "
                   'imported_count INTEGER)')
        db.execute('CREATE INDEX subject_moves_subject ON subject_moves (subject, state)')
        db.execute('CREATE TABLE move_progress (move_id TEXT PRIMARY KEY, based INTEGER NOT NULL, '
                   'obs_base INTEGER NOT NULL, ref_base INTEGER NOT NULL, '
                   'obs_cursor TEXT, ref_cursor TEXT, target_cursor TEXT, '
                   'transfer_cursor TEXT, transfer_done INTEGER NOT NULL DEFAULT 0, '
                   'generation INTEGER NOT NULL DEFAULT 0, '
                   'merged INTEGER NOT NULL, ready INTEGER NOT NULL)')
        db.execute('CREATE TABLE move_watermarks (subject TEXT PRIMARY KEY, '
                   'obs_watermark INTEGER NOT NULL, ref_watermark INTEGER NOT NULL)')
        db.execute('CREATE TABLE move_stage_obs (move_id TEXT NOT NULL, observation TEXT NOT NULL, '
                   'tick INTEGER NOT NULL, matched_start INTEGER, price INTEGER, '
                   'PRIMARY KEY (move_id, observation))')
        db.execute('CREATE INDEX move_stage_obs_id ON move_stage_obs (move_id, observation)')
        db.execute('CREATE TABLE move_stage_refs (move_id TEXT NOT NULL, start INTEGER NOT NULL, '
                   'price INTEGER NOT NULL, PRIMARY KEY (move_id, start))')
        db.execute('CREATE TABLE move_collisions (move_id TEXT NOT NULL, observation TEXT NOT NULL, '
                   'PRIMARY KEY (move_id, observation))')
        db.execute('CREATE TABLE move_shadows (move_id TEXT PRIMARY KEY, '
                   'obs_table TEXT NOT NULL, refs_table TEXT NOT NULL)')

    def _install_watermark_triggers(self, db):
        subject_literal = self._sql_literal(self.subject)
        # Persistent triggers: every helper opens a short-lived connection, so
        # TEMP triggers would not survive between calls.  An upsert that hits
        # the (subject, start) primary key fires AFTER UPDATE rather than AFTER
        # INSERT, so a same-point repricing needs its own trigger.
        db.execute('DROP TRIGGER IF EXISTS move_obs_wm_%s' % self._suffix)
        db.execute('DROP TRIGGER IF EXISTS move_ref_wm_%s' % self._suffix)
        db.execute('DROP TRIGGER IF EXISTS move_ref_upd_wm_%s' % self._suffix)
        db.execute(
            'CREATE TRIGGER move_obs_wm_%s AFTER INSERT ON observations '
            'WHEN NEW.subject=%s BEGIN INSERT INTO move_watermarks (subject, obs_watermark, '
            'ref_watermark) VALUES (%s, 1, 0) ON CONFLICT(subject) DO UPDATE SET '
            'obs_watermark=obs_watermark+1; END' % (self._suffix, subject_literal, subject_literal))
        db.execute(
            'CREATE TRIGGER move_ref_wm_%s AFTER INSERT ON refs '
            'WHEN NEW.subject=%s BEGIN INSERT INTO move_watermarks (subject, obs_watermark, '
            'ref_watermark) VALUES (%s, 0, 1) ON CONFLICT(subject) DO UPDATE SET '
            'ref_watermark=ref_watermark+1; END' % (self._suffix, subject_literal, subject_literal))
        db.execute(
            'CREATE TRIGGER move_ref_upd_wm_%s AFTER UPDATE OF price ON refs '
            'WHEN NEW.subject=%s BEGIN INSERT INTO move_watermarks (subject, obs_watermark, '
            'ref_watermark) VALUES (%s, 0, 1) ON CONFLICT(subject) DO UPDATE SET '
            'ref_watermark=ref_watermark+1; END' % (self._suffix, subject_literal, subject_literal))

    @staticmethod
    def _sql_literal(value):
        return "'%s'" % value.replace("'", "''")

    def _baselines(self, db):
        row = db.execute('SELECT obs_watermark, ref_watermark FROM move_watermarks WHERE subject=?',
                         (self.subject,)).fetchone()
        if row is None:
            obs_count = db.execute(
                'SELECT COUNT(*) FROM observations WHERE subject=?', (self.subject,)).fetchone()[0]
            ref_count = db.execute(
                'SELECT COUNT(*) FROM refs WHERE subject=?', (self.subject,)).fetchone()[0]
            db.execute('INSERT INTO move_watermarks (subject, obs_watermark, ref_watermark) '
                       'VALUES (?,?,?)', (self.subject, obs_count, ref_count))
            return obs_count, ref_count
        return row

    def _current_watermarks(self, db):
        row = db.execute('SELECT obs_watermark, ref_watermark FROM move_watermarks WHERE subject=?',
                         (self.subject,)).fetchone()
        return (0, 0) if row is None else row

    def _registration_conflicts(self, db, role):
        rows = db.execute('SELECT move_id, role, state FROM subject_moves').fetchall()
        if len(rows) >= _MAX_MOVES_PER_DB:
            return 'move_conflict'
        for other_id, other_role, state in rows:
            if other_id == self.move_id:
                continue
            if state not in ('done', 'conflict'):
                return 'move_conflict'
            # A database may only succeed once in each direction.
            if other_role == role and state == 'done':
                return 'move_conflict'
        if role == 'target':
            if db.execute('SELECT 1 FROM observations WHERE subject=? LIMIT 1',
                          (self.subject,)).fetchone() is not None:
                return 'move_conflict'
            if db.execute('SELECT 1 FROM refs WHERE subject=? LIMIT 1',
                          (self.subject,)).fetchone() is not None:
                return 'move_conflict'
        # No unfinished period close, no unfinished rate plan, no sealed period.
        if db.execute("SELECT 1 FROM periods WHERE state='exporting' LIMIT 1").fetchone() is not None:
            return 'move_conflict'
        if db.execute("SELECT 1 FROM periods WHERE state='sealed' LIMIT 1").fetchone() is not None:
            return 'move_conflict'
        if db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='rate_plans'")\
                .fetchone() is not None:
            if db.execute(
                    "SELECT 1 FROM rate_plans WHERE state IN ('preparing','ready') LIMIT 1")\
                    .fetchone() is not None:
                return 'move_conflict'
        return None

    def _register(self):
        source_inserted = False
        with self._write(self.source_path) as db:
            self._assert_store(db, self.source_path)
            existing = db.execute(
                'SELECT role, subject, state FROM subject_moves WHERE move_id=?',
                (self.move_id,)).fetchone() \
                if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='subject_moves'")\
                .fetchone() is not None else None
            if existing is not None:
                role, subject, _state = existing
                if role != 'source' or subject != self.subject:
                    raise SubjectMoveError(
                        'move_conflict', 'move id is already registered with other arguments')
                return  # resume: registration already happened
            self._ensure_move_schema(db)
            conflict = self._registration_conflicts(db, 'source')
            if conflict is not None:
                raise SubjectMoveError(conflict, 'source database cannot take this handoff')
            created = db.execute('SELECT COALESCE(MAX(created_seq),0)+1 FROM subject_moves').fetchone()[0]
            db.execute('INSERT INTO subject_moves (move_id, role, subject, state, created_seq) '
                       "VALUES (?, 'source', ?, 'preparing', ?)",
                       (self.move_id, self.subject, created))
            db.execute('INSERT INTO move_progress (move_id, based, obs_base, ref_base, '
                       'obs_cursor, ref_cursor, target_cursor, merged, ready) '
                       "VALUES (?, 0, 0, 0, NULL, NULL, NULL, 0, 0)", (self.move_id,))
            self._baselines(db)
            self._install_watermark_triggers(db)
            source_inserted = True
        try:
            with self._write(self.target_path) as db:
                self._assert_store(db, self.target_path)
                existing = db.execute(
                    'SELECT role, subject, state FROM subject_moves WHERE move_id=?',
                    (self.move_id,)).fetchone() \
                    if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='subject_moves'")\
                    .fetchone() is not None else None
                if existing is not None:
                    role, subject, _state = existing
                    if role != 'target' or subject != self.subject:
                        raise SubjectMoveError(
                            'move_conflict', 'move id is already registered with other arguments')
                    return
                self._ensure_move_schema(db)
                conflict = self._registration_conflicts(db, 'target')
                if conflict is not None:
                    raise SubjectMoveError(conflict, 'target database cannot take this handoff')
                created = db.execute(
                    'SELECT COALESCE(MAX(created_seq),0)+1 FROM subject_moves').fetchone()[0]
                db.execute('INSERT INTO subject_moves (move_id, role, subject, state, created_seq) '
                           "VALUES (?, 'target', ?, 'preparing', ?)",
                       (self.move_id, self.subject, created))
                db.execute('INSERT INTO move_progress (move_id, based, obs_base, ref_base, '
                           'obs_cursor, ref_cursor, target_cursor, merged, ready) '
                           "VALUES (?, 0, 0, 0, NULL, NULL, NULL, 0, 0)", (self.move_id,))
        except Exception:
            if source_inserted:
                # Roll back the source-side registration so a corrected retry
                # starts from the same clean eligibility picture.  When this
                # was the only move on the database, the whole private schema
                # is removed and the store keeps its original on-disk layout.
                with self._write(self.source_path) as db:
                    db.execute('DELETE FROM subject_moves WHERE move_id=?', (self.move_id,))
                    db.execute('DELETE FROM move_progress WHERE move_id=?', (self.move_id,))
                    db.execute('DELETE FROM move_watermarks WHERE subject=?', (self.subject,))
                    db.execute('DROP TRIGGER IF EXISTS move_obs_wm_%s' % self._suffix)
                    db.execute('DROP TRIGGER IF EXISTS move_ref_wm_%s' % self._suffix)
                    db.execute('DROP TRIGGER IF EXISTS move_ref_upd_wm_%s' % self._suffix)
                    if db.execute('SELECT COUNT(*) FROM subject_moves').fetchone()[0] == 0:
                        for table in ('subject_moves', 'move_progress', 'move_watermarks',
                                      'move_stage_obs', 'move_stage_refs', 'move_collisions',
                                      'move_shadows'):
                            db.execute('DROP TABLE IF EXISTS %s' % table)
            raise

    # ------------------------------------------------------------------
    # Private object names on the target
    # ------------------------------------------------------------------
    def _obs_shadow(self):
        return 'move_obs_sh_%s' % self._suffix

    def _refs_shadow(self):
        return 'move_refs_sh_%s' % self._suffix

    def _drop_target_private(self, db):
        db.execute('DROP TABLE IF EXISTS %s' % self._obs_shadow())
        db.execute('DROP TABLE IF EXISTS %s' % self._refs_shadow())
        db.execute('DROP TABLE IF EXISTS move_obs_old_%s' % self._suffix)
        db.execute('DROP TABLE IF EXISTS move_refs_old_%s' % self._suffix)
        for trigger in ('move_obs_mirror_%s' % self._suffix,
                        'move_obs_upd_mirror_%s' % self._suffix,
                        'move_refs_mirror_%s' % self._suffix,
                        'move_refs_upd_mirror_%s' % self._suffix):
            db.execute('DROP TRIGGER IF EXISTS %s' % trigger)
        db.execute('DELETE FROM move_stage_obs WHERE move_id=?', (self.move_id,))
        db.execute('DELETE FROM move_stage_refs WHERE move_id=?', (self.move_id,))
        db.execute('DELETE FROM move_collisions WHERE move_id=?', (self.move_id,))
        db.execute('DELETE FROM move_shadows WHERE move_id=?', (self.move_id,))
        db.execute('DELETE FROM move_progress WHERE move_id=?', (self.move_id,))

    def _reset_source_progress(self, db):
        db.execute('DELETE FROM move_stage_obs WHERE move_id=?', (self.move_id,))
        db.execute('DELETE FROM move_stage_refs WHERE move_id=?', (self.move_id,))
        db.execute(
            "UPDATE subject_moves SET state='preparing', imported_count=NULL WHERE move_id=?",
            (self.move_id,))
        db.execute(
            "UPDATE move_progress SET based=0, obs_base=?, ref_base=?, obs_cursor=NULL, "
            'ref_cursor=NULL, target_cursor=NULL, transfer_cursor=NULL, transfer_done=0, '
            'generation=generation+1, merged=0, ready=0 WHERE move_id=?',
            (*self._current_watermarks(db), self.move_id))

    def _reset_target_progress(self, db, generation=0):
        self._drop_target_private(db)
        db.execute(
            "UPDATE subject_moves SET state='preparing', imported_count=NULL WHERE move_id=?",
            (self.move_id,))
        db.execute('INSERT INTO move_progress (move_id, based, obs_base, ref_base, '
                   'obs_cursor, ref_cursor, target_cursor, transfer_cursor, transfer_done, '
                   'generation, merged, ready) '
                   "VALUES (?, 0, 0, 0, NULL, NULL, NULL, NULL, 0, ?, 0, 0)",
                   (self.move_id, generation))

    # ------------------------------------------------------------------
    # Preparation
    # ------------------------------------------------------------------
    def prepare(self, *, limit=128):
        if type(limit) is not int or not 1 <= limit <= 128:
            raise ValueError('expected integer limit between 1 and 128')
        with self._write(self.source_path) as db:
            state = db.execute('SELECT state FROM subject_moves WHERE move_id=?',
                               (self.move_id,)).fetchone()[0]
            if state not in ('preparing', 'ready'):
                return False
            if self._source_drifted(db):
                self._reset_source_progress(db)
                state = 'preparing'
            if state == 'preparing':
                self._page_source(db, limit)
            source_ready = state == 'ready' or self._maybe_ready_source(db)
            source_generation = db.execute(
                'SELECT generation FROM move_progress WHERE move_id=?',
                (self.move_id,)).fetchone()[0]
        with self._write(self.target_path) as db:
            state = db.execute('SELECT state FROM subject_moves WHERE move_id=?',
                               (self.move_id,)).fetchone()[0]
            if state not in ('preparing', 'ready'):
                return False
            progress = db.execute(
                'SELECT based, merged, ready, target_cursor, transfer_done, generation '
                'FROM move_progress WHERE move_id=?', (self.move_id,)).fetchone()
            based, merged, ready_flag, target_cursor, transfer_done, target_generation = progress
            # A drift reset on the source bumps its generation; every target
            # artifact built from the old candidate must be torn down, even
            # when the source has already reached ready again by this call.
            if target_generation != source_generation or (
                    not source_ready and (merged or ready_flag)):
                self._reset_target_progress(db, source_generation)
                based = merged = ready_flag = False
                target_cursor = None
                transfer_done = False
            if not based:
                self._build_shadows(db)
            if target_cursor != 'done':
                self._page_target(db, limit)
            if source_ready and not transfer_done:
                self._transfer_candidate(db, limit)
            target_ready = self._maybe_ready_target(db, source_ready)
        return bool(source_ready and target_ready)

    def _transfer_candidate(self, db, limit):
        """Copy one bounded page of the source candidate into the target.

        The page is read through its own short-lived source connection while
        the target write transaction stays open, so no cross-database locking
        is held after the call.  Retries use INSERT OR REPLACE, making every
        page idempotent.
        """
        cursor = db.execute(
            'SELECT transfer_cursor FROM move_progress WHERE move_id=?',
            (self.move_id,)).fetchone()[0]
        reader = self._connect(self.source_path)
        try:
            reader.execute('BEGIN')
            if cursor is None:
                batch = reader.execute(
                    'SELECT observation, tick, matched_start, price FROM move_stage_obs '
                    'WHERE move_id=? ORDER BY observation LIMIT ?',
                    (self.move_id, limit)).fetchall()
            else:
                batch = reader.execute(
                    'SELECT observation, tick, matched_start, price FROM move_stage_obs '
                    'WHERE move_id=? AND observation>? ORDER BY observation LIMIT ?',
                    (self.move_id, cursor, limit)).fetchall()
            if batch:
                db.executemany(
                    'INSERT OR REPLACE INTO move_stage_obs '
                    '(move_id, observation, tick, matched_start, price) VALUES (?,?,?,?,?)',
                    [(self.move_id, *row) for row in batch])
                db.execute('UPDATE move_progress SET transfer_cursor=? WHERE move_id=?',
                           (batch[-1][0], self.move_id))
                return
            refs = reader.execute(
                'SELECT start, price FROM move_stage_refs WHERE move_id=?',
                (self.move_id,)).fetchall()
        finally:
            reader.close()
        db.execute('DELETE FROM move_stage_refs WHERE move_id=?', (self.move_id,))
        db.executemany(
            'INSERT INTO move_stage_refs (move_id, start, price) VALUES (?,?,?)',
            [(self.move_id, *row) for row in refs])
        db.execute('UPDATE move_progress SET transfer_done=1 WHERE move_id=?',
                   (self.move_id,))

    def _source_drifted(self, db):
        row = db.execute(
            'SELECT p.based, p.obs_base, p.ref_base, p.ready FROM move_progress p '
            'JOIN subject_moves m ON m.move_id=p.move_id WHERE p.move_id=?',
            (self.move_id,)).fetchone()
        if row is None or not row[0]:
            return False
        based, obs_base, ref_base, ready_flag = row
        obs_now, ref_now = self._current_watermarks(db)
        return obs_now != obs_base or ref_now != ref_base

    def _page_source(self, db, limit):
        progress = db.execute(
            'SELECT based, obs_cursor, ref_cursor FROM move_progress WHERE move_id=?',
            (self.move_id,)).fetchone()
        if not progress[0]:
            obs_base, ref_base = self._current_watermarks(db)
            db.execute('UPDATE move_progress SET based=1, obs_base=?, ref_base=? WHERE move_id=?',
                       (obs_base, ref_base, self.move_id))
            cursor = None
        else:
            cursor = progress[1]
        query = ('SELECT id, tick, matched_start, price FROM observations '
                 'WHERE subject=?')
        args = [self.subject]
        if cursor is not None:
            query += ' AND id>?'
            args.append(cursor)
        query += ' ORDER BY id LIMIT ?'
        args.append(limit)
        batch = db.execute(query, args).fetchall()
        if batch:
            overlong = next((row for row in batch
                             if len(row[0].encode('utf-8')) > 512), None)
            if overlong is not None:
                raise SubjectMoveError(
                    'move_conflict',
                    'observation ids must be at most 512 UTF-8 bytes')
            db.executemany(
                'INSERT INTO move_stage_obs (move_id, observation, tick, matched_start, price) '
                'VALUES (?,?,?,?,?) ON CONFLICT(move_id, observation) DO UPDATE SET '
                'tick=excluded.tick, matched_start=excluded.matched_start, price=excluded.price',
                [(self.move_id, *row) for row in batch])
            db.execute('UPDATE move_progress SET obs_cursor=? WHERE move_id=?',
                       (batch[-1][0], self.move_id))
            return
        # Observation page finished: refresh the (small) reference card.
        refs = db.execute('SELECT start, price FROM refs WHERE subject=? ORDER BY start',
                          (self.subject,)).fetchall()
        if len(refs) > _MAX_MOVE_RATE_POINTS:
            raise SubjectMoveError('move_conflict',
                                   'subject has more than %d rate points' % _MAX_MOVE_RATE_POINTS)
        count = db.execute(
            'SELECT COUNT(*) FROM move_stage_obs WHERE move_id=?', (self.move_id,)).fetchone()[0]
        if count > _MAX_MOVE_OBSERVATIONS:
            raise SubjectMoveError('move_conflict',
                                   'database exceeds the %d observation deployment limit'
                                   % _MAX_MOVE_OBSERVATIONS)
        db.execute('DELETE FROM move_stage_refs WHERE move_id=?', (self.move_id,))
        db.executemany('INSERT INTO move_stage_refs (move_id, start, price) VALUES (?,?,?)',
                       [(self.move_id, *row) for row in refs])
        db.execute('UPDATE move_progress SET ref_cursor=? WHERE move_id=?',
                       ('done', self.move_id))

    def _maybe_ready_source(self, db):
        row = db.execute(
            'SELECT p.obs_cursor, p.ref_cursor, p.ready FROM move_progress p '
            'WHERE p.move_id=?', (self.move_id,)).fetchone()
        if row is None or row[1] != 'done':
            return False
        # Freshness re-check inside this committed boundary: the whole
        # candidate (identities, matches, rate points) comes from one state.
        obs_now, ref_now = self._current_watermarks(db)
        base = db.execute('SELECT obs_base, ref_base FROM move_progress WHERE move_id=?',
                          (self.move_id,)).fetchone()
        if (obs_now, ref_now) != base:
            self._reset_source_progress(db)
            return False
        if not row[2]:
            db.execute("UPDATE move_progress SET ready=1 WHERE move_id=?", (self.move_id,))
            db.execute("UPDATE subject_moves SET state='ready' WHERE move_id=?", (self.move_id,))
        return True

    def _has_obs_seq(self, db):
        return 'obs_seq' in {row[1] for row in db.execute('PRAGMA table_info(observations)')}

    @staticmethod
    def _has_rate_schema(db):
        return db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='rate_plans'")\
            .fetchone() is not None

    def _build_shadows(self, db):
        columns = {row[1] for row in db.execute('PRAGMA table_info(observations)')}
        seq = 'obs_seq INTEGER' if 'obs_seq' in columns else ''
        db.execute('CREATE TABLE %s (id TEXT PRIMARY KEY, subject TEXT NOT NULL, '
                   'tick INTEGER NOT NULL, matched_start INTEGER, price INTEGER%s)'
                   % (self._obs_shadow(), ', ' + seq if seq else ''))
        db.execute('CREATE INDEX %s_time ON %s (subject, tick, id)'
                   % (self._obs_shadow(), self._obs_shadow()))
        if 'obs_seq' in columns:
            # Built during the (unmeasured) preparation window so the swapped-in
            # live table stays fully indexed without paying the cost at commit.
            db.execute('CREATE INDEX %s_obs_seq ON %s (obs_seq)'
                       % (self._obs_shadow(), self._obs_shadow()))
        db.execute('CREATE TABLE %s (subject TEXT, start INTEGER, price INTEGER NOT NULL, '
                   'PRIMARY KEY (subject, start))' % self._refs_shadow())
        # Mirror every ordinary live write so the shadow stays the exact
        # successor state while the handoff is being prepared.  The WHEN
        # guards keep a local write from replacing an inbound identity that
        # shares the same observation id (that case is a collision instead).
        seq_insert = ', NEW.obs_seq' if 'obs_seq' in columns else ''
        seq_update = (', obs_seq=excluded.obs_seq' if 'obs_seq' in columns else '')
        id_literal = self._sql_literal(self.move_id)
        # Explicit ON CONFLICT clauses are required inside these triggers:
        # INSERT OR REPLACE silently loses its REPLACE resolution when the
        # triggering statement is itself an upsert that hit a conflict.
        db.execute('CREATE TRIGGER move_obs_mirror_%s AFTER INSERT ON observations '
                   'WHEN NOT EXISTS (SELECT 1 FROM move_stage_obs WHERE move_id=%s '
                   'AND observation=NEW.id) BEGIN '
                   'INSERT INTO %s VALUES (NEW.id, NEW.subject, NEW.tick, '
                   'NEW.matched_start, NEW.price%s) ON CONFLICT(id) DO UPDATE SET '
                   'subject=excluded.subject, tick=excluded.tick, '
                   'matched_start=excluded.matched_start, price=excluded.price%s; END'
                   % (self._suffix, id_literal, self._obs_shadow(), seq_insert, seq_update))
        db.execute('CREATE TRIGGER move_obs_upd_mirror_%s AFTER UPDATE ON observations '
                   'WHEN NOT EXISTS (SELECT 1 FROM move_stage_obs WHERE move_id=%s '
                   'AND observation=NEW.id) BEGIN '
                   'INSERT INTO %s VALUES (NEW.id, NEW.subject, NEW.tick, '
                   'NEW.matched_start, NEW.price%s) ON CONFLICT(id) DO UPDATE SET '
                   'subject=excluded.subject, tick=excluded.tick, '
                   'matched_start=excluded.matched_start, price=excluded.price%s; END'
                   % (self._suffix, id_literal, self._obs_shadow(), seq_insert, seq_update))
        db.execute('CREATE TRIGGER move_refs_mirror_%s AFTER INSERT ON refs BEGIN '
                   'INSERT INTO %s VALUES (NEW.subject, NEW.start, NEW.price) '
                   'ON CONFLICT(subject,start) DO UPDATE SET price=excluded.price; END'
                   % (self._suffix, self._refs_shadow()))
        db.execute('CREATE TRIGGER move_refs_upd_mirror_%s AFTER UPDATE OF price ON refs BEGIN '
                   'INSERT INTO %s VALUES (NEW.subject, NEW.start, NEW.price) '
                   'ON CONFLICT(subject,start) DO UPDATE SET price=excluded.price; END'
                   % (self._suffix, self._refs_shadow()))
        db.execute('INSERT INTO move_shadows (move_id, obs_table, refs_table) VALUES (?,?,?)',
                   (self.move_id, self._obs_shadow(), self._refs_shadow()))
        db.execute('UPDATE move_progress SET based=1 WHERE move_id=?', (self.move_id,))

    def _page_target(self, db, limit):
        cursor = db.execute('SELECT target_cursor FROM move_progress WHERE move_id=?',
                            (self.move_id,)).fetchone()[0]
        query = 'SELECT id, subject, tick, matched_start, price'
        if self._has_obs_seq(db):
            query += ', obs_seq'
        query += ' FROM observations'
        args = []
        if cursor is not None:
            query += ' WHERE id>?'
            args.append(cursor)
        query += ' ORDER BY id LIMIT ?'
        args.append(limit)
        batch = db.execute(query, args).fetchall()
        if batch:
            placeholders = ', '.join('?' for _ in batch[0])
            db.executemany('INSERT OR REPLACE INTO %s VALUES (%s)'
                           % (self._obs_shadow(), placeholders), batch)
            db.execute('UPDATE move_progress SET target_cursor=? WHERE move_id=?',
                       (batch[-1][0], self.move_id))
        else:
            # Empty fetch (including an initially empty live table): paging is
            # complete; the mirror triggers cover everything committed later.
            db.execute("UPDATE move_progress SET target_cursor='done' WHERE move_id=?",
                       (self.move_id,))

    def _maybe_ready_target(self, db, source_ready):
        row = db.execute(
            'SELECT target_cursor, transfer_done, merged, ready FROM move_progress '
            'WHERE move_id=?', (self.move_id,)).fetchone()
        if row is None:
            return False
        target_cursor, transfer_done, merged, ready_flag = row
        if target_cursor != 'done' or not transfer_done:
            return False
        if not merged:
            self._merge_candidate(db)
        if not ready_flag and source_ready:
            db.execute("UPDATE move_progress SET ready=1 WHERE move_id=?", (self.move_id,))
            db.execute("UPDATE subject_moves SET state='ready' WHERE move_id=?", (self.move_id,))
            return True
        return bool(ready_flag and source_ready)

    def _merge_candidate(self, db):
        # Copy the source rate card wholesale (at most 256 points).
        db.execute('INSERT OR REPLACE INTO %s (subject, start, price) '
                   "SELECT ?, start, price FROM move_stage_refs WHERE move_id=?"
                   % self._refs_shadow(), (self.subject, self.move_id))
        # Authoritative collision set: anything inbound that the local live
        # table already owns under another subject.
        db.execute('INSERT OR IGNORE INTO move_collisions (move_id, observation) '
                   'SELECT s.move_id, s.observation FROM move_stage_obs s '
                   'JOIN observations o ON o.id=s.observation WHERE s.move_id=?',
                   (self.move_id,))
        inbound = db.execute(
            'SELECT COUNT(*) FROM move_stage_obs s WHERE s.move_id=? AND NOT EXISTS ('
            'SELECT 1 FROM move_collisions c WHERE c.move_id=s.move_id '
            'AND c.observation=s.observation)', (self.move_id,)).fetchone()[0]
        local = db.execute('SELECT COUNT(*) FROM observations').fetchone()[0]
        if local + inbound > _MAX_MOVE_OBSERVATIONS:
            raise SubjectMoveError(
                'move_conflict',
                'target would exceed the %d observation deployment limit'
                % _MAX_MOVE_OBSERVATIONS)
        if self._has_obs_seq(db):
            db.execute(
                'INSERT INTO %s (id, subject, tick, matched_start, price, obs_seq) '
                'SELECT s.observation, ?, s.tick, s.matched_start, s.price, '
                '(SELECT COALESCE(MAX(obs_seq),0) FROM %s) '
                '+ ROW_NUMBER() OVER (ORDER BY s.observation) '
                'FROM move_stage_obs s WHERE s.move_id=? AND NOT EXISTS ('
                'SELECT 1 FROM move_collisions c WHERE c.move_id=s.move_id '
                'AND c.observation=s.observation)'
                % (self._obs_shadow(), self._obs_shadow()),
                (self.subject, self.move_id))
        else:
            db.execute(
                'INSERT INTO %s (id, subject, tick, matched_start, price) '
                'SELECT s.observation, ?, s.tick, s.matched_start, s.price '
                'FROM move_stage_obs s WHERE s.move_id=? AND NOT EXISTS ('
                'SELECT 1 FROM move_collisions c WHERE c.move_id=s.move_id '
                'AND c.observation=s.observation)'
                % self._obs_shadow(), (self.subject, self.move_id))
        imported = inbound
        db.execute('UPDATE subject_moves SET imported_count=? WHERE move_id=?',
                   (imported, self.move_id))
        db.execute('UPDATE move_progress SET merged=1 WHERE move_id=?', (self.move_id,))

    # ------------------------------------------------------------------
    # Commit
    # ------------------------------------------------------------------
    def commit(self, *, on_boundary=None):
        if on_boundary is not None and not callable(on_boundary):
            raise ValueError('on_boundary must be callable or None')
        totals = {'changes': 0, 'statements': 0, 'steps': 0}

        with self._metered(self.target_path, totals) as db:
            tstate = db.execute('SELECT state FROM subject_moves WHERE move_id=?',
                                (self.move_id,)).fetchone()[0]
            tready = db.execute(
                'SELECT ready FROM move_progress WHERE move_id=?',
                (self.move_id,)).fetchone()[0]
        with self._metered(self.source_path, totals) as db:
            sstate = db.execute('SELECT state FROM subject_moves WHERE move_id=?',
                                (self.move_id,)).fetchone()[0]
            if sstate == 'done':
                result = db.execute(
                    'SELECT imported_count FROM subject_moves WHERE move_id=?',
                    (self.move_id,)).fetchone()[0]
                self._record_window(totals)
                return result
            if sstate == 'conflict':
                pass  # the target row remembers the exact collision id
            elif sstate == 'preparing':
                raise SubjectMoveError('not_ready', 'no complete valid candidate is ready')
            elif sstate == 'ready':
                # The target must hold a complete candidate too; otherwise the
                # source stays open and the caller simply prepares further.
                if tstate != 'ready' or not tready:
                    raise SubjectMoveError(
                        'not_ready', 'the target candidate is not fully prepared')
                # Fence + freshness check inside the same source write
                # boundary: once this commits, the source accepts nothing more
                # for the subject and the candidate cannot have gone stale.
                obs_now, ref_now = self._current_watermarks(db)
                base = db.execute(
                    'SELECT obs_base, ref_base FROM move_progress WHERE move_id=?',
                    (self.move_id,)).fetchone()
                if (obs_now, ref_now) != base:
                    raise SubjectMoveError('not_ready', 'the prepared candidate is stale')
                db.execute("UPDATE subject_moves SET state='fenced' WHERE move_id=?",
                           (self.move_id,))
                fenced_now = True
            else:  # fenced / committing: resume an earlier boundary
                fenced_now = False
        with self._metered(self.target_path, totals) as db:
            current_tstate = db.execute(
                'SELECT state FROM subject_moves WHERE move_id=?',
                (self.move_id,)).fetchone()[0]
            if current_tstate == 'ready':
                db.execute("UPDATE subject_moves SET state='fenced' WHERE move_id=?",
                           (self.move_id,))
        if sstate == 'conflict':
            return self._resolve_conflict(totals)
        if fenced_now and on_boundary is not None:
            # Both transactions are committed and closed before the callback.
            on_boundary('source_fenced')
        return self._activate_or_resolve(totals, on_boundary)

    def _resolve_conflict(self, totals):
        with self._metered(self.target_path, totals) as db:
            observation = db.execute(
                'SELECT observation FROM move_collisions WHERE move_id=? LIMIT 1',
                (self.move_id,)).fetchone()
        self._record_window(totals)
        raise SubjectMoveError('id_conflict',
                               'an inbound observation id is already owned locally',
                               observation=observation[0] if observation else None)

    def _record_window(self, totals):
        self.last_commit_changes = totals['changes']
        self.last_commit_statements = totals['statements']
        self.last_commit_steps = totals['steps']

    def _activate_or_resolve(self, totals, on_boundary):
        # Reopen the source to learn where the earlier attempt stopped; never
        # unfence it speculatively before the target outcome is known.
        with self._metered(self.source_path, totals) as db:
            sstate = db.execute('SELECT state FROM subject_moves WHERE move_id=?',
                                (self.move_id,)).fetchone()[0]
        if sstate == 'done':
            with self._metered(self.target_path, totals) as db:
                result = db.execute(
                    'SELECT imported_count FROM subject_moves WHERE move_id=?',
                    (self.move_id,)).fetchone()[0]
            self._record_window(totals)
            return result
        if sstate == 'conflict':
            return self._resolve_conflict(totals)
        return self._run_activation(totals, on_boundary)

    def _run_activation(self, totals, on_boundary):
        conflict_id = None
        with self._metered(self.target_path, totals) as db:
            tstate = db.execute('SELECT state FROM subject_moves WHERE move_id=?',
                                (self.move_id,)).fetchone()[0]
            if tstate == 'done':
                # The previous attempt already activated the target but died
                # before marking the source: finish only the durable bookkeeping.
                imported = db.execute(
                    'SELECT imported_count FROM subject_moves WHERE move_id=?',
                    (self.move_id,)).fetchone()[0]
            elif tstate == 'conflict':
                # The target already resolved a previous attempt as a conflict.
                collision = db.execute(
                    'SELECT observation FROM move_collisions WHERE move_id=? LIMIT 1',
                    (self.move_id,)).fetchone()
                conflict_id = collision[0] if collision else None
            else:
                db.execute("UPDATE subject_moves SET state='committing' WHERE move_id=?",
                           (self.move_id,))
                collision = db.execute(
                    'SELECT observation FROM move_collisions WHERE move_id=? LIMIT 1',
                    (self.move_id,)).fetchone()
                imported = db.execute(
                    'SELECT imported_count FROM subject_moves WHERE move_id=?',
                    (self.move_id,)).fetchone()[0]
                if collision is not None:
                    db.execute("UPDATE subject_moves SET state='conflict' WHERE move_id=?",
                               (self.move_id,))
                    conflict_id = collision[0]
                else:
                    conflict_id = None
                    self._activate(db, imported)
                    db.execute("UPDATE subject_moves SET state='done' WHERE move_id=?",
                               (self.move_id,))
        if tstate != 'done' and conflict_id is not None:
            with self._metered(self.source_path, totals) as db:
                db.execute("UPDATE subject_moves SET state='conflict' WHERE move_id=?",
                           (self.move_id,))
            self._record_window(totals)
            raise SubjectMoveError('id_conflict',
                                   'an inbound observation id is already owned locally',
                                   observation=conflict_id)
        with self._metered(self.source_path, totals) as db:
            # Idempotent: a reopened source already marked done is untouched.
            cursor = db.execute(
                "UPDATE subject_moves SET state='done', imported_count=? "
                "WHERE move_id=? AND state!='done'", (imported, self.move_id))
            source_marked_here = cursor.rowcount > 0
        # target_active follows the source's own transition to done, so it is
        # delivered once even when resuming after a crash between the target's
        # activation commit and the source bookkeeping commit.
        if source_marked_here and on_boundary is not None:
            # Both databases are committed; no write transaction is held.
            on_boundary('target_active')
        self._record_window(totals)
        return imported

    def _activate(self, db, imported):
        """Install the prepared successor tables in pure-DDL, bounded writes."""
        obs_shadow = self._obs_shadow()
        refs_shadow = self._refs_shadow()
        for trigger in ('move_obs_mirror_%s' % self._suffix,
                        'move_obs_upd_mirror_%s' % self._suffix,
                        'move_refs_mirror_%s' % self._suffix,
                        'move_refs_upd_mirror_%s' % self._suffix):
            db.execute('DROP TRIGGER IF EXISTS %s' % trigger)
        # The shadow already holds the complete successor content: every local
        # observation and rate point plus the inbound ones.  Swap it in while
        # retaining the old tables for a rollback-free, single-commit switch.
        db.execute('DROP TABLE IF EXISTS move_obs_old_%s' % self._suffix)
        db.execute('DROP TABLE IF EXISTS move_refs_old_%s' % self._suffix)
        db.execute('ALTER TABLE observations RENAME TO move_obs_old_%s' % self._suffix)
        db.execute('ALTER TABLE %s RENAME TO observations' % obs_shadow)
        db.execute('ALTER TABLE refs RENAME TO move_refs_old_%s' % self._suffix)
        db.execute('ALTER TABLE %s RENAME TO refs' % refs_shadow)
        db.execute('DROP TABLE move_obs_old_%s' % self._suffix)
        db.execute('DROP TABLE move_refs_old_%s' % self._suffix)
        # The backfill trigger belongs to the rate-plan schema; keep it live on
        # the new table when that schema is present.
        if self._has_rate_schema(db):
            db.execute('DROP TRIGGER IF EXISTS observations_000_obs_seq')
            db.execute('CREATE TRIGGER observations_000_obs_seq AFTER INSERT ON observations '
                       'WHEN NEW.obs_seq IS NULL BEGIN UPDATE observations SET obs_seq='
                       '(SELECT COALESCE(MAX(obs_seq),0)+1 FROM observations) '
                       'WHERE id=NEW.id; END')
        db.execute('DELETE FROM move_shadows WHERE move_id=?', (self.move_id,))
        # Private stage/collision rows are retained: a reopened commit must be
        # able to replay the exact count and the exact id_conflict.
