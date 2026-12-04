"""Publish immutable query editions and serve them at a read-only edge.

``LookupPublisher`` freezes one committed cut of an existing SQLite store into
an independently readable edition directory.  ``EdgeLookup`` installs a small
control packet describing the target edition's rate card, and answers
observation lookups without ever opening the source store or its edition
directory.  Only a key whose answer may have changed needs its content payload
to cross the content channel.
"""
import hashlib
import os
import re
import sqlite3
import struct
import time
import zlib
from bisect import bisect_right
from collections import OrderedDict
from contextlib import closing

try:  # prefer the collection-side value type so records compare directly
    from enrichment import Match
except ImportError:  # pragma: no cover - the module also works standalone
    class Match:
        """A query answer: the effective reference point and its price."""

        __slots__ = ('effective_from', 'price_cents')

        def __init__(self, effective_from, price_cents):
            self.effective_from = effective_from
            self.price_cents = price_cents

        def __eq__(self, other):
            return (hasattr(other, 'effective_from')
                    and hasattr(other, 'price_cents')
                    and other.effective_from == self.effective_from
                    and other.price_cents == self.price_cents)

        def __hash__(self):
            return hash((self.effective_from, self.price_cents))

        def __repr__(self):
            return 'Match(effective_from=%r, price_cents=%r)' % (
                self.effective_from, self.price_cents)


MASK32 = 0xFFFFFFFF
MASK64 = 0x7FFFFFFFFFFFFFFF
CONTROL_LIMIT = 98304
CACHE_LIMIT = 128
_MAX_KEY_BYTES = 512

_PAYLOAD_MAGIC = b'ELP1'
_CONTROL_MAGIC = b'ELC1'
_STATE_MAGIC = b'ELS1'
_EDITION_RE = re.compile(r'edition-([0-9]{10})\.db\Z')
_STATE_RE = re.compile(r'edition-([0-9]{10})\.state\Z')

__all__ = ['EdgeLookup', 'EdgeLookupError', 'LookupPublisher', 'Match']


class EdgeLookupError(Exception):
    """A business refusal carrying a stable ``reason``."""

    def __init__(self, reason, detail='edge lookup cannot proceed'):
        super().__init__('%s: %s' % (reason, detail))
        self.reason = reason


def _version(value, label='edition', allow_zero=False):
    if type(value) is not int:
        raise ValueError('expected integer %s' % label)
    low = 0 if allow_zero else 1
    if not low <= value <= MASK32:
        raise ValueError('expected %s between %d and %d' % (label, low, MASK32))
    return value


def _key(value):
    if not isinstance(value, str) or not value:
        raise ValueError('expected nonempty string observation id')
    try:
        raw = value.encode('utf-8')
    except UnicodeEncodeError:
        raise ValueError('observation id is not valid UTF-8')
    if len(raw) > _MAX_KEY_BYTES:
        raise ValueError('observation id exceeds 512 UTF-8 bytes')
    return value


def _path(value, label):
    try:
        result = os.fspath(value)
    except TypeError:
        raise ValueError('expected a path for %s' % label)
    if not isinstance(result, str):
        try:
            result = os.fsdecode(result)
        except (TypeError, UnicodeDecodeError):
            raise ValueError('expected a string or PathLike for %s' % label)
    if not result:
        raise ValueError('expected a nonempty path for %s' % label)
    return result


def _dec(fmt, data):
    return struct.unpack(fmt, data)[0]


_ABSENT = object()


def _canonical(record):
    if record is None:
        return None
    if record is _ABSENT:
        return _ABSENT
    return (record.effective_from, record.price_cents)


def _ref_match(points, tick):
    """Latest reference point effective at or before ``tick``, or None."""
    if not points:
        return None
    index = bisect_right(points, (tick, MASK64)) - 1
    if index < 0:
        return None
    start, price = points[index]
    return Match(start, price)


def _source_id(path):
    """Stable identity of a source file, independent of its size or WAL."""
    st = os.stat(path)
    return hashlib.sha256(b'edge-lookup-source\x00'
                          + str(st.st_dev).encode() + b'\x00'
                          + os.path.realpath(path).encode('utf-8')).digest()[:16]


# ---------------------------------------------------------------- payload

def encode_payload(source_id, edition, key, present=False, subject=None,
                   tick=None, record=None):
    """Return the content body confirming one key of one edition."""
    raw = key.encode('utf-8')
    body = (_PAYLOAD_MAGIC + source_id + struct.pack('>I', edition)
            + len(raw).to_bytes(2, 'big') + raw)
    if not present:
        return _wrap(body + b'\x00')
    body += b'\x01' + len(subject.encode('utf-8')).to_bytes(2, 'big')
    body += subject.encode('utf-8') + struct.pack('>q', tick)
    if record is None:
        body += b'\x00'
    else:
        body += b'\x01' + struct.pack('>qq', record.effective_from,
                                      record.price_cents)
    return _wrap(body)


def _wrap(body):
    return struct.pack('>I', len(body)) + body + struct.pack(
        '>I', zlib.crc32(body) & MASK32)


def _unwrap(raw, minimum):
    if not isinstance(raw, bytes) or len(raw) < minimum + 8:
        raise ValueError('body too short')
    length = _dec('>I', raw[:4])
    if length != len(raw) - 8:
        raise ValueError('body length mismatch')
    body, digest = raw[4:4 + length], _dec('>I', raw[4 + length:])
    if zlib.crc32(body) & MASK32 != digest:
        raise ValueError('body checksum mismatch')
    return body


def parse_payload(raw):
    """Return (source_id, edition, key, present, subject, tick, record)."""
    body = _unwrap(raw, 28)
    if body[:4] != _PAYLOAD_MAGIC:
        raise ValueError('body magic mismatch')
    source_id = body[4:20]
    edition = _dec('>I', body[20:24])
    _version(edition)
    klen = int.from_bytes(body[24:26], 'big')
    pos = 26
    if klen == 0 or pos + klen + 1 > len(body):
        raise ValueError('body id truncated')
    try:
        key = body[pos:pos + klen].decode('utf-8')
    except UnicodeDecodeError:
        raise ValueError('body id is not UTF-8')
    _key(key)
    pos += klen
    status = body[pos]
    pos += 1
    if status == 0:
        if pos != len(body):
            raise ValueError('body trailing bytes')
        return source_id, edition, key, False, None, None, None
    if status != 1 or pos + 2 > len(body):
        raise ValueError('body status invalid')
    slen = int.from_bytes(body[pos:pos + 2], 'big')
    pos += 2
    if slen == 0 or pos + slen + 9 > len(body):
        raise ValueError('body subject truncated')
    try:
        subject = body[pos:pos + slen].decode('utf-8')
    except UnicodeDecodeError:
        raise ValueError('body subject is not UTF-8')
    if len(subject.encode('utf-8')) > _MAX_KEY_BYTES:
        raise ValueError('body subject too long')
    pos += slen
    tick = _dec('>q', body[pos:pos + 8])
    pos += 8
    if not 0 <= tick <= MASK64:
        raise ValueError('body tick out of range')
    flag = body[pos]
    pos += 1
    if flag == 0:
        if pos != len(body):
            raise ValueError('body trailing bytes')
        return source_id, edition, key, True, subject, tick, None
    if flag != 1 or pos + 16 != len(body):
        raise ValueError('body record truncated')
    start, price = struct.unpack('>qq', body[pos:pos + 16])
    if not (0 <= start <= MASK64 and 0 <= price <= MASK64):
        raise ValueError('body record out of range')
    return source_id, edition, key, True, subject, tick, Match(start, price)


# ---------------------------------------------------------------- control

def _encode_refs(refs):
    blob = len(refs).to_bytes(2, 'big')
    for subject in sorted(refs):
        raw = subject.encode('utf-8')
        blob += len(raw).to_bytes(2, 'big') + raw
        points = refs[subject]
        blob += len(points).to_bytes(2, 'big')
        for start, price in points:
            blob += struct.pack('>qq', start, price)
    return zlib.compress(blob, 9)


def _decode_refs(blob):
    try:
        blob = zlib.decompress(blob)
    except zlib.error:
        raise ValueError('control rate card is not valid')
    if len(blob) < 2:
        raise ValueError('control rate card truncated')
    count = int.from_bytes(blob[:2], 'big')
    pos = 2
    refs = {}
    for _ in range(count):
        if pos + 2 > len(blob):
            raise ValueError('control subject truncated')
        slen = int.from_bytes(blob[pos:pos + 2], 'big')
        pos += 2
        if slen == 0 or pos + slen + 2 > len(blob):
            raise ValueError('control subject truncated')
        try:
            subject = blob[pos:pos + slen].decode('utf-8')
        except UnicodeDecodeError:
            raise ValueError('control subject is not UTF-8')
        if slen > _MAX_KEY_BYTES or subject in refs:
            raise ValueError('control subject invalid')
        pos += slen
        npoints = int.from_bytes(blob[pos:pos + 2], 'big')
        pos += 2
        if pos + npoints * 16 > len(blob):
            raise ValueError('control rate points truncated')
        points = []
        last = None
        for _n in range(npoints):
            start, price = struct.unpack('>qq', blob[pos:pos + 16])
            pos += 16
            if not (0 <= start <= MASK64 and 0 <= price <= MASK64):
                raise ValueError('control rate point out of range')
            if last is not None and start <= last:
                raise ValueError('control rate points unordered')
            last = start
            points.append((start, price))
        refs[subject] = points
    if pos != len(blob):
        raise ValueError('control rate card trailing bytes')
    return refs


def encode_control(source_id, base, edition, new_ids, refs):
    """Return the install packet moving an edge from ``base`` to ``edition``."""
    ids = b''.join(len(key.encode('utf-8')).to_bytes(2, 'big')
                   + key.encode('utf-8') for key in new_ids)
    rblob = _encode_refs(refs)
    head = (_CONTROL_MAGIC + source_id + struct.pack('>I', edition)
            + struct.pack('>I', base) + struct.pack('>I', len(ids))
            + struct.pack('>I', len(rblob)) + ids + rblob)
    return head + struct.pack('>I', zlib.crc32(head) & MASK32)


def parse_control(packet):
    """Return (source_id, base, edition, new_ids, refs)."""
    if not isinstance(packet, bytes) or len(packet) < 40:
        raise ValueError('control packet too short')
    if packet[:4] != _CONTROL_MAGIC:
        raise ValueError('control magic mismatch')
    source_id = packet[4:20]
    edition = _dec('>I', packet[20:24])
    base = _dec('>I', packet[24:28])
    nlen = _dec('>I', packet[28:32])
    rlen = _dec('>I', packet[32:36])
    end = 36 + nlen + rlen
    if len(packet) != end + 4:
        raise ValueError('control length mismatch')
    if zlib.crc32(packet[:end]) & MASK32 != _dec('>I', packet[end:]):
        raise ValueError('control checksum mismatch')
    _version(edition, 'edition')
    _version(base, 'base edition', allow_zero=True)
    if base >= edition:
        raise ValueError('control base is not older than the target')
    ids = []
    pos = 36
    while pos < 36 + nlen:
        if pos + 2 > 36 + nlen:
            raise ValueError('control id truncated')
        klen = int.from_bytes(packet[pos:pos + 2], 'big')
        pos += 2
        if klen == 0 or pos + klen > 36 + nlen:
            raise ValueError('control id truncated')
        try:
            key = packet[pos:pos + klen].decode('utf-8')
        except UnicodeDecodeError:
            raise ValueError('control id is not UTF-8')
        _key(key)
        pos += klen
        ids.append(key)
    refs = _decode_refs(packet[36 + nlen:end])
    return source_id, base, edition, ids, refs



# ---------------------------------------------------------------- publisher

class LookupPublisher:
    """Publish immutable, self-contained query editions from one source.

    A coordinator calls every publish serially.  Each file is written to a
    temporary name and renamed, so an interrupted process leaves the prior
    committed edition intact and a reopen resumes from the same directory.
    """

    def __init__(self, source_path, edition_dir):
        self.source_path = _path(source_path, 'source_path')
        self.edition_dir = _path(edition_dir, 'edition_dir')
        if not os.path.isfile(self.source_path):
            raise ValueError('source database does not exist')
        try:
            with closing(sqlite3.connect(_read_uri(self.source_path), uri=True)) as db:
                db.execute('SELECT COUNT(*) FROM sqlite_master').fetchone()
                db.execute('SELECT id, subject, tick FROM observations LIMIT 1')
                db.execute('SELECT subject, start, price FROM refs LIMIT 1')
        except sqlite3.DatabaseError:
            raise ValueError('source database is not readable')
        self._source = _source_id(self.source_path)
        if os.path.isdir(self.edition_dir):
            self._recover()
        else:
            os.makedirs(self.edition_dir)
        self._states = self._load()

    # ------------------------------------------------------------ storage
    def _tmp(self, kind):
        return os.path.join(self.edition_dir, '.tmp-%d-%d-%d-%s' % (
            os.getpid(), id(self), time.monotonic_ns(), kind))

    def _write_atomic(self, path, data):
        tmp = self._tmp('file')
        try:
            with open(tmp, 'wb') as handle:
                handle.write(data)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp, path)
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)

    def _db_path(self, edition):
        return os.path.join(self.edition_dir, 'edition-%010d.db' % edition)

    def _state_path(self, edition):
        return os.path.join(self.edition_dir, 'edition-%010d.state' % edition)

    def _recover(self):
        # Renames are atomic; only a temporary file or a state marker whose
        # database never landed can remain, and neither ever became current.
        for name in os.listdir(self.edition_dir):
            if name.startswith('.tmp-'):
                try:
                    os.remove(os.path.join(self.edition_dir, name))
                except OSError:
                    pass
        for name in list(os.listdir(self.edition_dir)):
            match = _STATE_RE.match(name)
            if match is None:
                continue
            edition = int(match.group(1))
            if not os.path.isfile(self._db_path(edition)):
                try:
                    os.remove(os.path.join(self.edition_dir, name))
                except OSError:
                    pass

    def _load(self):
        states = []
        editions = sorted(int(_STATE_RE.match(name).group(1))
                          for name in os.listdir(self.edition_dir)
                          if _STATE_RE.match(name)
                          and os.path.isfile(self._db_path(
                              int(_STATE_RE.match(name).group(1)))))
        for edition in editions:
            try:
                states.append(self._read_state(edition))
            except (OSError, ValueError, sqlite3.DatabaseError):
                continue   # an unreadable leftover never becomes current
        return states

    def _read_state(self, edition):
        with closing(open(self._state_path(edition), 'rb')) as handle:
            raw = handle.read()
        source_id, base, stored, digest = _unpack_state(raw)
        if stored != edition or source_id != self._source:
            raise ValueError('state marker mismatch')
        refs, observations = _read_edition(self._db_path(edition), edition)
        if _digest(refs, observations) != digest:
            raise ValueError('edition content mismatch')
        records = OrderedDict((row[0], (row[1], row[2],
                                        None if row[3] is None else Match(row[3], row[4])))
                              for row in observations)
        return _State(edition, base, source_id, digest, refs, records)

    def _state_for(self, edition):
        for state in self._states:
            if state.edition == edition:
                return state
        return None

    def _last(self):
        return self._states[-1] if self._states else None

    # ---------------------------------------------------------- publishing
    def publish(self, edition, *, on_cut=None):
        _version(edition)
        if on_cut is not None and not callable(on_cut):
            raise ValueError('on_cut must be callable')
        # Reload first: a reopen may start after another handle published.
        self._states = self._load()
        known = self._state_for(edition)
        if known is not None:
            return edition
        last = self._last()
        if last is not None and edition < last.edition:
            raise EdgeLookupError('edition_conflict',
                                  'older edition was never published')
        snapshot = _Snapshot(self.source_path).capture()
        if on_cut is not None:
            on_cut()
        base = 0 if last is None else last.edition
        records = _records(snapshot)
        digest = snapshot.digest()
        state = _State(edition, base, self._source, digest, snapshot.refs, records)
        self._write_edition(state, snapshot.left())
        self._write_atomic(self._state_path(edition),
                           _pack_state(base, edition, self._source, digest))
        self._states.append(state)
        return edition

    def _write_edition(self, state, rows):
        tmp = self._tmp('db')
        try:
            with closing(sqlite3.connect(tmp)) as db, db:
                db.execute('CREATE TABLE refs (subject TEXT, start INTEGER, '
                           'price INTEGER NOT NULL, PRIMARY KEY (subject, start))')
                db.execute('CREATE TABLE observations (id TEXT PRIMARY KEY, '
                           'subject TEXT NOT NULL, tick INTEGER NOT NULL, '
                           'matched_start INTEGER, price INTEGER)')
                for subject in sorted(state.refs):
                    for start, price in state.refs[subject]:
                        db.execute('INSERT INTO refs VALUES (?,?,?)',
                                   (subject, start, price))
                for key, subject, tick, record in rows:
                    db.execute('INSERT INTO observations VALUES (?,?,?,?,?)',
                               (key, subject, tick,
                                None if record is None else record.effective_from,
                                None if record is None else record.price_cents))
                db.execute('PRAGMA user_version=%d' % state.edition)
            self._publish_file(tmp, self._db_path(state.edition))
        finally:
            if os.path.exists(tmp):
                os.remove(tmp)

    def _publish_file(self, tmp, final):
        staged = self._tmp('stage')
        try:
            with open(tmp, 'rb') as source, open(staged, 'wb') as target:
                for chunk in iter(lambda: source.read(1 << 20), b''):
                    target.write(chunk)
                target.flush()
                os.fsync(target.fileno())
            os.replace(staged, final)
        finally:
            if os.path.exists(staged):
                os.remove(staged)

    # ------------------------------------------------------------- queries
    def _require(self, edition, label='edition'):
        state = self._state_for(edition)
        if state is None:
            raise EdgeLookupError('unknown_edition', '%s %d is not published'
                                  % (label, edition))
        return state

    def control(self, base, edition):
        """Return the install packet moving an edge from ``base`` to ``edition``."""
        _version(base, 'base edition', allow_zero=True)
        _version(edition)
        target = self._require(edition)
        if base >= edition:
            raise ValueError('base edition must be older than the target')
        if base:
            self._require(base, 'base edition')
        new_ids = []
        if base:
            before = self._state_for(base).records
            for key in target.records:
                if key not in before:
                    new_ids.append(key)
        packet = encode_control(target.source_id, base, edition, new_ids,
                                target.refs)
        if len(packet) > CONTROL_LIMIT:
            raise EdgeLookupError('control_too_large',
                                  'packet is %d bytes' % len(packet))
        return packet

    def fetch(self, edition, observation):
        """Return the content body confirming one key of one edition."""
        _version(edition)
        _key(observation)
        state = self._require(edition)
        entry = state.records.get(observation)
        if entry is None:
            return encode_payload(state.source_id, edition, observation)
        return encode_payload(state.source_id, edition, observation, True,
                              entry[0], entry[1], entry[2])


def _read_edition(path, edition):
    with closing(sqlite3.connect(_read_uri(path, immutable=True), uri=True)) as db:
        db.execute('PRAGMA query_only=ON')
        if db.execute('PRAGMA user_version').fetchone()[0] != edition:
            raise ValueError('edition file belongs to another edition')
        observations = [(row[0], row[1], row[2], row[3], row[4])
                        for row in db.execute(
                            'SELECT id, subject, tick, matched_start, price '
                            'FROM observations')]
        refs = {}
        for subject, start, price in db.execute(
                'SELECT subject, start, price FROM refs ORDER BY subject, start'):
            refs.setdefault(subject, []).append((start, price))
    return refs, observations



def _pack_state(base, edition, source_id, digest):
    body = (_STATE_MAGIC + struct.pack('>I', base) + source_id
            + struct.pack('>I', edition) + digest)
    return body + struct.pack('>I', zlib.crc32(body) & MASK32)


def _unpack_state(raw):
    """Return (source_id, base, edition, digest)."""
    size = 4 + 4 + 16 + 4 + 32 + 4
    if not isinstance(raw, bytes) or len(raw) != size:
        raise ValueError('state marker is malformed')
    body = raw[:-4]
    if zlib.crc32(body) & MASK32 != _dec('>I', raw[-4:]) or body[:4] != _STATE_MAGIC:
        raise ValueError('state marker is malformed')
    base = _dec('>I', body[4:8])
    source_id = body[8:24]
    edition = _dec('>I', body[24:28])
    _version(edition, 'edition')
    _version(base, 'state base', allow_zero=True)
    return source_id, base, edition, body[28:60]


# ---------------------------------------------------------------- cut

def _read_uri(path, immutable=False):
    from urllib.parse import quote
    suffix = '&immutable=1' if immutable else ''
    return 'file:%s?mode=ro%s' % (quote(os.path.abspath(path), safe='/'), suffix)


class _Snapshot:
    """One committed cut of the source store, read without any write lock.

    The reference card is read first, every observation is then priced from
    that exact card.  A concurrent revision can only make a stored row older
    than the card, so an observation whose canonical answer disagrees with its
    stored values is re-read by the publisher until the two agree.
    """

    __slots__ = ('path', 'refs', 'observations', '_left')

    def __init__(self, path):
        self.path = path
        self.refs = {}
        self.observations = []
        self._left = None

    def capture(self):
        # One explicit read transaction pins every statement to the same WAL
        # snapshot while ordinary writers keep committing.
        with closing(sqlite3.connect(_read_uri(self.path), uri=True)) as db:
            db.execute('PRAGMA query_only=ON')
            db.execute('BEGIN')
            try:
                points = {}
                try:
                    rows = db.execute(
                        'SELECT subject, start, price FROM refs ORDER BY subject, start')
                    for subject, start, price in rows:
                        points.setdefault(subject, []).append((start, price))
                except (sqlite3.OperationalError, sqlite3.DatabaseError):
                    points = {}
                observations = [(row[0], row[1], row[2], row[3], row[4])
                                for row in db.execute(
                                    'SELECT id, subject, tick, matched_start, price '
                                    'FROM observations')]
            finally:
                db.rollback()
        # Recompute every answer against the card read in the same snapshot;
        # this keeps an explicit 0 distinct from an unmatched None and stays
        # identical to what the Enricher committed for the same cut.
        priced = []
        for oid, subject, tick, _start, _price in observations:
            found = _ref_match(points.get(subject), tick)
            priced.append((oid, subject, tick,
                           None if found is None else found.effective_from,
                           None if found is None else found.price_cents))
        self.refs = points
        self.observations = priced
        self._left = None
        return self

    def left(self):
        """Rows in ``(subject, tick, id)`` order with materialized records."""
        if self._left is None:
            self._left = [(row[0], row[1], row[2],
                           None if row[3] is None else Match(row[3], row[4]))
                          for row in self.observations]
            self._left.sort(key=lambda row: (row[1], row[2], row[0]))
        return self._left

    def digest(self):
        return _digest(self.refs, self.observations)


def _digest(refs, observations):
    h = hashlib.sha256()
    h.update(b'EL-REFS\x00')
    for subject in sorted(refs):
        h.update(subject.encode('utf-8') + b'\x00')
        for start, price in refs[subject]:
            h.update(struct.pack('>qq', start, price))
    h.update(b'EL-OBS\x00')
    for row in sorted(observations, key=lambda item: (item[1], item[2], item[0])):
        h.update(row[0].encode('utf-8') + b'\x00' + row[1].encode('utf-8') + b'\x00')
        h.update(struct.pack('>qqq', row[2],
                             -1 if row[3] is None else row[3],
                             -1 if row[4] is None else row[4]))
    return h.digest()


class _State:
    """Everything a published edition serves, held by the publisher."""

    __slots__ = ('edition', 'base', 'source_id', 'digest', 'refs', 'records')

    def __init__(self, edition, base, source_id, digest, refs, records):
        self.edition = edition
        self.base = base
        self.source_id = source_id
        self.digest = digest
        self.refs = refs
        self.records = records   # OrderedDict key -> (subject, tick, Match|None)


def _records(snapshot):
    return OrderedDict((row[0], (row[1], row[2], row[3])) for row in snapshot.left())


# ---------------------------------------------------------------- edge

class _Edition:
    """Everything installed for one control packet, plus its carried cache.

    ``cache`` maps key -> ``(subject, tick, record|None)`` with ``record``
    either the proven answer or a sentinel meaning "proven absent".  Every
    carried entry is valid for this edition's rate card; anything else is
    fetched from the content channel on first use.
    """

    __slots__ = ('edition', 'source_id', 'refs', 'control', 'cache')

    def __init__(self, edition, source_id, refs, control):
        self.edition = edition
        self.source_id = source_id
        self.refs = refs
        self.control = control
        self.cache = OrderedDict()


class EdgeLookup:
    """Install control packets and answer queries without the source store.

    ``fetch(edition, observation)`` is the content channel.  It returns the
    body bytes for that exact edition and key, or ``None`` when no body arrived.
    """

    def __init__(self, fetch):
        if not callable(fetch):
            raise ValueError('fetch must be callable')
        self._fetch = fetch
        self._slot = _Slot()

    # ------------------------------------------------------------ install
    def apply_control(self, packet):
        """Install a packet and return the edition now serving queries."""
        if not isinstance(packet, bytes):
            raise ValueError('control packet must be bytes')
        try:
            source_id, base, edition, new_ids, refs = parse_control(packet)
        except (ValueError, struct.error):
            raise EdgeLookupError('invalid_control', 'control packet is malformed')
        slot = self._slot
        if slot.source is not None and source_id != slot.source:
            raise EdgeLookupError('base_mismatch',
                                  'control packet belongs to another source')
        current = slot.holder
        if current is None:
            if base != 0:
                raise EdgeLookupError('base_mismatch',
                                      'the first install must carry base 0')
            if slot.packet is not None and packet != slot.packet:
                raise EdgeLookupError('invalid_control',
                                      'that control packet was never installed')
            return self._install(None, source_id, edition, new_ids, refs, packet)
        if source_id != current.source_id:
            raise EdgeLookupError('base_mismatch',
                                  'control packet belongs to another source')
        if packet == current.control:
            return current.edition
        if edition <= current.edition:
            raise EdgeLookupError('base_mismatch', 'control is an older edition')
        if edition in slot.retired:
            raise EdgeLookupError('base_mismatch', 'control is a delayed older id')
        if base != current.edition:
            raise EdgeLookupError('base_mismatch', 'control base is not installed')
        return self._install(current, source_id, edition, new_ids, refs, packet)

    def _install(self, previous, source_id, edition, new_ids, refs, packet):
        slot = self._slot
        holder = _Edition(edition, source_id, refs, packet)
        born = set(new_ids)
        if previous is not None:
            # Keep only the carried answers this edition still proves.  A
            # positive is checked against the packet's rate card; a negative
            # survives unless the packet announces the id as newly present.
            for key, (subject, tick, record) in previous.cache.items():
                if record is _ABSENT:
                    if key in born:
                        continue
                    holder.cache[key] = (subject, tick, record)
                    continue
                expected = _ref_match(refs.get(subject), tick)
                if _canonical(record) == _canonical(expected):
                    holder.cache[key] = (subject, tick, record)
            while len(holder.cache) > CACHE_LIMIT:
                holder.cache.popitem(last=False)
            slot.retired.add(previous.edition)
        slot.holder = holder
        slot.packet = packet
        if slot.source is None:
            slot.source = source_id
        return edition

    # -------------------------------------------------------------- lookup
    def lookup(self, observation):
        """Return ``(edition, record)`` for one observation."""
        _key(observation)
        holder = self._slot.holder
        if holder is None:
            raise EdgeLookupError('no_edition', 'no control packet is installed')
        edition = holder.edition
        if observation in holder.cache:
            subject, tick, record = holder.cache[observation]
            holder.cache.move_to_end(observation)
            return edition, (None if record is _ABSENT
                             else (subject, tick, record))
        subject, tick, record = self._fetch_one(holder, observation)
        _remember(holder, observation, subject, tick, record)
        if record is _ABSENT:
            return edition, None
        return edition, (subject, tick, record)

    def _fetch_one(self, holder, key):
        try:
            raw = self._fetch(holder.edition, key)
        except Exception:
            raw = None
        if raw is None:
            raise EdgeLookupError('payload_unavailable',
                                  'no body for %r at edition %d'
                                  % (key, holder.edition))
        try:
            source_id, edition, got, present, subject, tick, record = \
                parse_payload(raw)
        except (ValueError, struct.error):
            raise EdgeLookupError('payload_mismatch', 'body is malformed')
        if source_id != holder.source_id or edition != holder.edition or got != key:
            raise EdgeLookupError('payload_mismatch',
                                  'body belongs to another source, edition or key')
        if not present:
            # A body that explicitly says the id is absent is only a valid
            # negative when it is unmarked; a stale/foreign one was already
            # rejected above.
            return None, 0, _ABSENT
        expected = _ref_match(holder.refs.get(subject), tick)
        if _canonical(record) != _canonical(expected):
            raise EdgeLookupError('payload_mismatch',
                                  'body does not describe this edition')
        return subject, tick, record


def _remember(holder, key, subject, tick, record):
    holder.cache[key] = (subject, tick, record)
    holder.cache.move_to_end(key)
    while len(holder.cache) > CACHE_LIMIT:
        holder.cache.popitem(last=False)


class _Slot:
    __slots__ = ('holder', 'packet', 'retired', 'source')

    def __init__(self):
        self.holder = None
        self.packet = None
        self.retired = set()
        self.source = None



