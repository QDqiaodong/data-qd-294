"""Recover a standalone SQLite main file from a trusted, fragmented WAL archive.

The archive is a static main-file snapshot plus a manifest that binds that file
and every captured WAL frame with SHA-256 digests.  Media directories hold
copies of individual native WAL frames named 000001.frame and up.

Only a contiguous, hash-verified prefix of the manifest frames can be used.
The last SQLite commit mark inside that prefix selects the recovered state;
verified pages after it without another commit mark are ignored.  The candidate
is replayed by SQLite itself, checked for integrity and for the schema Enricher
needs, converted out of WAL mode, and atomically published.
"""
import hashlib
import os
import sqlite3
import stat
import struct
import tempfile
import urllib.parse

PAGE_SIZE = 4096
_FRAME_HEADER = 24
_FRAME_SIZE = PAGE_SIZE + _FRAME_HEADER
_MAX_BASE_BYTES = 64 * 1024 * 1024
_MAX_FRAMES = 8192
_MAX_MEDIA_DIRS = 4
_COPY_CHUNK = 256 * 1024
_WAL_MAGIC_LE = 0x377F0682
_WAL_MAGIC_BE = 0x377F0683
_WAL_VERSION = 3007000
_LOWER_HEX = frozenset('0123456789abcdef')
_HEX = frozenset('0123456789abcdefABCDEF')
_SIDECARS = ('-wal', '-shm', '-journal')

# Tables and columns the current Enricher always uses.  The close-book tables
# were added later; a legacy database without them is valid because Enricher
# creates them on open.
_REQUIRED_SCHEMA = {
    'refs': ('subject', 'start', 'price'),
    'observations': ('id', 'subject', 'tick', 'matched_start', 'price'),
    'receipts': ('sequence', 'observation', 'old_start', 'old_price',
                 'new_start', 'new_price'),
}

__all__ = ['WalRecoveryError', 'inspect_wal_archive', 'restore_wal_archive']


class WalRecoveryError(Exception):
    """An expected refusal with a machine readable reason."""

    def __init__(self, reason, detail=''):
        super().__init__(reason if not detail else '%s: %s' % (reason, detail))
        self.reason = reason


def _path(value, label):
    if isinstance(value, (bytes, bytearray)):
        raise ValueError('%s must be a string or PathLike of str' % label)
    try:
        result = os.fspath(value)
    except TypeError:
        raise ValueError('%s must be a string or PathLike' % label) from None
    if not isinstance(result, str):
        raise ValueError('%s must resolve to a string path' % label)
    if not result:
        raise ValueError('%s must be nonempty' % label)
    return result


def _media_dirs(media_dirs):
    if isinstance(media_dirs, (str, bytes, bytearray, os.PathLike)):
        raise ValueError('media_dirs must be an iterable of directory paths')
    try:
        items = list(media_dirs)
    except TypeError:
        raise ValueError('media_dirs must be an iterable of directory paths') from None
    if len(items) > _MAX_MEDIA_DIRS:
        raise ValueError('at most %d media directories are supported' % _MAX_MEDIA_DIRS)
    return [_path(item, 'media directory') for item in items]


def _is_lower_hex(value, length):
    return (isinstance(value, str) and len(value) == length
            and all(char in _LOWER_HEX for char in value))


def _checksum(chunks, s1, s2, big_endian):
    for chunk in chunks:
        if len(chunk) % 8:
            raise ValueError('WAL checksum input is not a multiple of 8 bytes')
        for offset in range(0, len(chunk), 8):
            first = int.from_bytes(chunk[offset:offset + 4],
                                   'big' if big_endian else 'little')
            second = int.from_bytes(chunk[offset + 4:offset + 8],
                                    'big' if big_endian else 'little')
            s1 = (s1 + first + s2) & 0xFFFFFFFF
            s2 = (s2 + second + s1) & 0xFFFFFFFF
    return s1, s2


def _parse_wal_header(encoded):
    if not isinstance(encoded, str):
        raise ValueError('wal_header_hex must be a hexadecimal string')
    if len(encoded) != 64 or any(char not in _HEX for char in encoded):
        raise ValueError('wal_header_hex must encode exactly 32 bytes')
    header = bytes.fromhex(encoded)
    magic = int.from_bytes(header[0:4], 'big')
    if magic == _WAL_MAGIC_LE:
        big_endian = False
    elif magic == _WAL_MAGIC_BE:
        big_endian = True
    else:
        raise ValueError('wal_header_hex is not a native SQLite WAL header')
    if int.from_bytes(header[4:8], 'big') != _WAL_VERSION:
        raise ValueError('unsupported WAL version')
    if int.from_bytes(header[8:12], 'big') != PAGE_SIZE:
        raise ValueError('WAL page size must be %d bytes' % PAGE_SIZE)
    s1, s2 = _checksum((header[0:24],), 0, 0, big_endian)
    if header[24:32] != struct.pack('>II', s1, s2):
        raise ValueError('WAL header checksum does not match')
    return header, big_endian, header[16:24]


def _parse_manifest(manifest):
    if not isinstance(manifest, dict):
        raise ValueError('manifest must be a dictionary')
    try:
        base_sha = manifest['base_sha256']
        header_hex = manifest['wal_header_hex']
        frames = manifest['frames']
    except KeyError:
        raise ValueError('manifest must contain base_sha256, wal_header_hex and frames') from None
    if not _is_lower_hex(base_sha, 64):
        raise ValueError('base_sha256 must be 64 lowercase hexadecimal characters')
    header, big_endian, salt = _parse_wal_header(header_hex)
    if not isinstance(frames, list):
        raise ValueError('frames must be a list')
    if len(frames) > _MAX_FRAMES:
        raise ValueError('at most %d frames are supported' % _MAX_FRAMES)
    for digest in frames:
        if not _is_lower_hex(digest, 64):
            raise ValueError('each frame digest must be 64 lowercase hexadecimal characters')
    return base_sha, header, big_endian, salt, frames


def _validate_base(path, expected_sha):
    try:
        info = os.stat(path)
    except OSError as exc:
        raise WalRecoveryError('base_mismatch', 'base file is unavailable: %s' % exc) from None
    if not stat.S_ISREG(info.st_mode):
        raise WalRecoveryError('base_mismatch', 'base is not a regular file')
    size = info.st_size
    if size < PAGE_SIZE or size > _MAX_BASE_BYTES or size % PAGE_SIZE:
        raise WalRecoveryError('base_mismatch', 'base size is not a valid 4096-byte page count')
    try:
        with open(path, 'rb') as handle:
            head = handle.read(100)
            if len(head) < 100:
                raise WalRecoveryError('base_mismatch', 'base header is truncated')
            if head[0:15] != b'SQLite format 3' or head[15] != 0:
                raise WalRecoveryError('base_mismatch', 'base is not a SQLite database')
            if int.from_bytes(head[16:18], 'big') != PAGE_SIZE:
                raise WalRecoveryError('base_mismatch', 'base does not use 4096-byte pages')
            if head[18] not in (1, 2) or head[19] not in (1, 2):
                raise WalRecoveryError('base_mismatch', 'base header has an invalid file format')
            digest = hashlib.sha256()
            handle.seek(0)
            while True:
                chunk = handle.read(_COPY_CHUNK)
                if not chunk:
                    break
                digest.update(chunk)
    except OSError as exc:
        raise WalRecoveryError('base_mismatch', 'base file is unreadable: %s' % exc) from None
    if digest.hexdigest() != expected_sha:
        raise WalRecoveryError('base_mismatch', 'base SHA-256 differs from the manifest')
    declared = int.from_bytes(head[28:32], 'big')
    file_pages = size // PAGE_SIZE
    if not 1 <= declared <= file_pages:
        declared = file_pages
    return size, declared


def _scan_prefix(media_paths, frames):
    """Return the verified prefix's commit state and per-frame copy paths."""
    commit = 0
    commit_frame = 0
    first_missing = None
    sources = []
    for index, expected in enumerate(frames, 1):
        name = '%06d.frame' % index
        found_path = None
        found_commit = False
        for directory in media_paths:
            candidate = os.path.join(directory, name)
            try:
                info = os.stat(candidate)
                if not stat.S_ISREG(info.st_mode) or info.st_size != _FRAME_SIZE:
                    continue
                with open(candidate, 'rb') as handle:
                    data = handle.read(_FRAME_SIZE)
            except OSError:
                continue
            if len(data) != _FRAME_SIZE:
                continue
            if hashlib.sha256(data).hexdigest() != expected:
                continue
            found_path = candidate
            found_commit = int.from_bytes(data[4:8], 'big') != 0
            break
        if found_path is None:
            first_missing = index
            break
        sources.append(found_path)
        if found_commit:
            commit += 1
            commit_frame = index
    return commit, commit_frame, first_missing, sources


def _hash_file(path):
    digest = hashlib.sha256()
    with open(path, 'rb') as handle:
        while True:
            chunk = handle.read(_COPY_CHUNK)
            if not chunk:
                break
            digest.update(chunk)
    return digest.hexdigest()


def _check_target(target, expected_sha):
    """Verify the target's identity as actually seen now; return its mode."""
    if expected_sha is None:
        if os.path.lexists(target):
            raise WalRecoveryError('target_changed', 'target already exists')
        return None
    try:
        info = os.stat(target)
    except OSError:
        raise WalRecoveryError('target_changed', 'approved target is missing') from None
    if not stat.S_ISREG(info.st_mode):
        raise WalRecoveryError('target_changed', 'approved target is not a regular file')
    try:
        actual = _hash_file(target)
    except OSError as exc:
        raise WalRecoveryError('target_changed', 'approved target is unreadable: %s' % exc) from None
    if actual != expected_sha:
        raise WalRecoveryError('target_changed', 'target SHA-256 differs from the approved identity')
    return stat.S_IMODE(info.st_mode)


def _copy_base(base_path, candidate, expected_sha):
    try:
        source = open(base_path, 'rb')
    except OSError as exc:
        raise WalRecoveryError('base_mismatch', 'base file is unreadable: %s' % exc) from None
    digest = hashlib.sha256()
    try:
        with source:
            with open(candidate, 'wb') as output:
                while True:
                    try:
                        chunk = source.read(_COPY_CHUNK)
                    except OSError as exc:
                        raise WalRecoveryError(
                            'base_mismatch', 'base file is unreadable: %s' % exc) from None
                    if not chunk:
                        break
                    digest.update(chunk)
                    try:
                        output.write(chunk)
                    except OSError as exc:
                        raise WalRecoveryError(
                            'publish_failed', 'cannot write candidate: %s' % exc) from None
                try:
                    output.flush()
                    os.fsync(output.fileno())
                except OSError as exc:
                    raise WalRecoveryError(
                        'publish_failed', 'cannot flush candidate: %s' % exc) from None
    except OSError as exc:
        raise WalRecoveryError('publish_failed', 'cannot write candidate: %s' % exc) from None
    if digest.hexdigest() != expected_sha:
        raise WalRecoveryError('base_mismatch', 'base SHA-256 changed while copying')


def _write_wal(candidate, header, big_endian, salt, frames, sources, commit_frame):
    s1, s2 = _checksum((header[0:24],), 0, 0, big_endian)
    try:
        with open(candidate + '-wal', 'wb') as output:
            output.write(header)
            for index in range(1, commit_frame + 1):
                source_path = sources[index - 1]
                try:
                    with open(source_path, 'rb') as handle:
                        data = handle.read(_FRAME_SIZE)
                except OSError as exc:
                    raise WalRecoveryError(
                        'publish_failed', 'archive frame is unreadable: %s' % exc) from None
                if len(data) != _FRAME_SIZE or hashlib.sha256(data).hexdigest() != frames[index - 1]:
                    raise WalRecoveryError(
                        'publish_failed', 'archive frame changed while restoring')
                if data[8:16] != salt:
                    raise WalRecoveryError(
                        'invalid_database', 'manifest frames belong to another WAL generation')
                s1, s2 = _checksum((data[0:8], data[_FRAME_HEADER:]), s1, s2, big_endian)
                if data[16:24] != struct.pack('>II', s1, s2):
                    raise WalRecoveryError(
                        'invalid_database', 'manifest frames do not form one valid WAL chain')
                output.write(data)
            try:
                output.flush()
                os.fsync(output.fileno())
            except OSError as exc:
                raise WalRecoveryError(
                    'publish_failed', 'cannot flush candidate WAL: %s' % exc) from None
    except OSError as exc:
        raise WalRecoveryError('publish_failed', 'cannot write candidate WAL: %s' % exc) from None


def _remove(path):
    try:
        os.unlink(path)
    except OSError:
        pass


def _remove_sidecars(path):
    for suffix in _SIDECARS:
        _remove(path + suffix)


def _check_schema(connection):
    try:
        names = {row[0] for row in connection.execute(
            "SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
        for table, required in _REQUIRED_SCHEMA.items():
            if table not in names:
                raise WalRecoveryError(
                    'invalid_database', 'candidate is missing the %s table' % table)
            columns = {row[1] for row in connection.execute(
                'PRAGMA table_info("%s")' % table).fetchall()}
            if not set(required) <= columns:
                raise WalRecoveryError(
                    'invalid_database', 'candidate %s table has an unexpected format' % table)
        connection.execute(
            'SELECT id, subject, tick, matched_start, price FROM observations LIMIT 0').fetchall()
        connection.execute('SELECT subject, start, price FROM refs LIMIT 0').fetchall()
        connection.execute(
            'SELECT sequence, observation, old_start, old_price, new_start, new_price '
            'FROM receipts LIMIT 0').fetchall()
    except sqlite3.Error as exc:
        raise WalRecoveryError('invalid_database', 'candidate schema is unusable: %s' % exc) from None


def _readonly(path):
    uri = 'file:' + urllib.parse.quote(os.path.abspath(path), safe='/') + '?mode=ro&immutable=1'
    return sqlite3.connect(uri, uri=True, timeout=2)


def _configure(connection):
    connection.execute('PRAGMA cache_size=-1024')
    connection.execute('PRAGMA temp_store=FILE')


def _normalize_main(candidate, pages):
    """Write the database size into the header and cut any extra tail pages."""
    expect = pages * PAGE_SIZE
    try:
        size = os.path.getsize(candidate)
    except OSError as exc:
        raise WalRecoveryError('publish_failed', 'cannot inspect candidate: %s' % exc) from None
    if size < PAGE_SIZE:
        raise WalRecoveryError('invalid_database', 'candidate main file is truncated')
    try:
        with open(candidate, 'r+b') as handle:
            header = handle.read(100)
            if len(header) < 100:
                raise WalRecoveryError('invalid_database', 'candidate header is truncated')
            if int.from_bytes(header[28:32], 'big') != pages:
                handle.seek(28)
                handle.write(struct.pack('>I', pages))
            if size > expect:
                handle.truncate(expect)
                size = expect
            handle.flush()
            os.fsync(handle.fileno())
    except OSError as exc:
        raise WalRecoveryError('publish_failed', 'cannot normalize candidate: %s' % exc) from None


def _build_candidate(candidate, base_path, base_sha, base_pages, header, big_endian, salt,
                     frames, sources, commit_frame, final_pages):
    _copy_base(base_path, candidate, base_sha)

    if not commit_frame:
        # The base itself is the recovery point.  Its header declares the real
        # page count; trailing bytes beyond it are not part of the database.
        _normalize_main(candidate, base_pages)
        try:
            connection = sqlite3.connect(candidate, timeout=2)
            try:
                _configure(connection)
                result = connection.execute('PRAGMA integrity_check').fetchall()
                if result != [('ok',)]:
                    raise WalRecoveryError(
                        'invalid_database', 'base integrity check failed: %s' % (result[:3],))
                mode = connection.execute('PRAGMA journal_mode=DELETE').fetchone()[0]
                if str(mode).lower() != 'delete':
                    raise WalRecoveryError(
                        'publish_failed', 'cannot finalize base journal mode')
            finally:
                connection.close()
        except WalRecoveryError:
            raise
        except sqlite3.Error as exc:
            raise WalRecoveryError('invalid_database', 'base is not usable: %s' % exc) from None
        _remove_sidecars(candidate)
        _verify_candidate(candidate, base_pages)
        return

    try:
        connection = sqlite3.connect(candidate, timeout=2)
        try:
            _configure(connection)
            mode = connection.execute('PRAGMA journal_mode=WAL').fetchone()[0]
            if str(mode).lower() != 'wal':
                raise WalRecoveryError('publish_failed', 'cannot prepare candidate WAL mode')
        finally:
            connection.close()
    except WalRecoveryError:
        raise
    except sqlite3.DatabaseError as exc:
        raise WalRecoveryError('invalid_database', 'base is not a usable SQLite database: %s' % exc) from None
    except sqlite3.Error as exc:
        raise WalRecoveryError('publish_failed', 'cannot prepare candidate: %s' % exc) from None

    # Drop any empty WAL/index left by the mode switch before installing the
    # replayed chain, so SQLite cannot pick up a stale wal-index.
    _remove_sidecars(candidate)
    _write_wal(candidate, header, big_endian, salt, frames, sources, commit_frame)

    try:
        connection = sqlite3.connect(candidate, timeout=2)
        try:
            _configure(connection)
            result = connection.execute('PRAGMA integrity_check').fetchall()
            if result != [('ok',)]:
                raise WalRecoveryError(
                    'invalid_database', 'candidate integrity check failed: %s' % (result[:3],))
            if commit_frame:
                busy = connection.execute('PRAGMA wal_checkpoint(TRUNCATE)').fetchone()[0]
                if busy:
                    raise WalRecoveryError('publish_failed', 'candidate WAL is busy')
            mode = connection.execute('PRAGMA journal_mode=DELETE').fetchone()[0]
            if str(mode).lower() != 'delete':
                raise WalRecoveryError('publish_failed', 'cannot finalize candidate journal mode')
        finally:
            connection.close()
    except sqlite3.DatabaseError as exc:
        raise WalRecoveryError('invalid_database', 'candidate is not usable: %s' % exc) from None
    except sqlite3.Error as exc:
        raise WalRecoveryError('publish_failed', 'cannot finalize candidate: %s' % exc) from None

    # A WAL commit that shrinks the database makes the checkpoint truncate the
    # main file; make sure the header's size and the file length agree.
    _normalize_main(candidate, final_pages)
    _remove_sidecars(candidate)
    _verify_candidate(candidate, final_pages)


def _verify_candidate(candidate, expected_pages):
    try:
        connection = _readonly(candidate)
        try:
            _configure(connection)
            result = connection.execute('PRAGMA integrity_check').fetchall()
            if result != [('ok',)]:
                raise WalRecoveryError(
                    'invalid_database', 'published candidate integrity check failed')
            pages = connection.execute('PRAGMA page_count').fetchone()[0]
            if pages != expected_pages:
                raise WalRecoveryError(
                    'invalid_database', 'candidate page count differs from the selected commit')
            _check_schema(connection)
        finally:
            connection.close()
    except WalRecoveryError:
        raise
    except sqlite3.Error as exc:
        raise WalRecoveryError('invalid_database', 'candidate is not usable: %s' % exc) from None


def _fsync_file(path):
    try:
        descriptor = os.open(path, os.O_RDONLY)
    except OSError as exc:
        raise WalRecoveryError('publish_failed', 'cannot open candidate for sync: %s' % exc) from None
    try:
        try:
            os.fsync(descriptor)
        except OSError as exc:
            raise WalRecoveryError(
                'publish_failed', 'cannot sync candidate: %s' % exc) from None
    finally:
        os.close(descriptor)


def _fsync_directory(directory):
    try:
        descriptor = os.open(directory, os.O_RDONLY)
    except OSError:
        return
    try:
        try:
            os.fsync(descriptor)
        except OSError:
            pass
    finally:
        os.close(descriptor)


def inspect_wal_archive(base_path, manifest, media_dirs):
    """Return (commit, commit_frame, first_missing_frame) for the archive."""
    base = _path(base_path, 'base_path')
    media = _media_dirs(media_dirs)
    base_sha, _header, _big, _salt, frames = _parse_manifest(manifest)
    _validate_base(base, base_sha)
    commit, commit_frame, first_missing, _sources = _scan_prefix(media, frames)
    return commit, commit_frame, first_missing


def restore_wal_archive(base_path, manifest, media_dirs, target_path, *,
                        minimum_commit, expected_target_sha256):
    """Publish the highest recoverable commit to target_path, atomically."""
    base = _path(base_path, 'base_path')
    target = _path(target_path, 'target_path')
    media = _media_dirs(media_dirs)
    if type(minimum_commit) is not int or not 0 <= minimum_commit <= _MAX_FRAMES:
        raise ValueError('minimum_commit must be an integer between 0 and %d' % _MAX_FRAMES)
    if expected_target_sha256 is not None:
        if not isinstance(expected_target_sha256, str) or len(expected_target_sha256) != 64 \
                or any(char not in _HEX for char in expected_target_sha256):
            raise ValueError(
                'expected_target_sha256 must be None or 64 hexadecimal characters')
        expected_target_sha256 = expected_target_sha256.lower()

    base_sha, header, big_endian, salt, frames = _parse_manifest(manifest)
    _base_size, base_pages = _validate_base(base, base_sha)
    commit, commit_frame, first_missing, sources = _scan_prefix(media, frames)
    if commit < minimum_commit:
        raise WalRecoveryError(
            'below_minimum', 'recoverable commit %d is below minimum %d'
            % (commit, minimum_commit))

    _check_target(target, expected_target_sha256)

    if commit_frame:
        frame_path = sources[commit_frame - 1]
        try:
            with open(frame_path, 'rb') as handle:
                frame_header = handle.read(_FRAME_HEADER)
        except OSError as exc:
            raise WalRecoveryError(
                'publish_failed', 'selected commit frame is unreadable: %s' % exc) from None
        final_pages = int.from_bytes(frame_header[4:8], 'big')
        max_pages = _MAX_BASE_BYTES // PAGE_SIZE + _MAX_FRAMES
        if not 1 <= final_pages <= max_pages:
            raise WalRecoveryError('invalid_database', 'selected commit has an invalid size')
    else:
        final_pages = base_pages

    directory = os.path.dirname(os.path.abspath(target))
    try:
        descriptor, candidate = tempfile.mkstemp(
            dir=directory, prefix='.enricher-restore-', suffix='.db')
        os.close(descriptor)
    except OSError as exc:
        raise WalRecoveryError('publish_failed', 'cannot create candidate: %s' % exc) from None

    try:
        _build_candidate(candidate, base, base_sha, base_pages, header, big_endian, salt,
                         frames, sources, commit_frame, final_pages)
        _fsync_file(candidate)

        # Re-check identity against the target actually present now.
        target_mode = _check_target(target, expected_target_sha256)
        if target_mode is None:
            target_mode = 0o644
        try:
            os.chmod(candidate, target_mode)
        except OSError as exc:
            raise WalRecoveryError(
                'publish_failed', 'cannot set candidate permissions: %s' % exc) from None

        try:
            if expected_target_sha256 is None:
                try:
                    os.link(candidate, target)
                except FileExistsError:
                    raise WalRecoveryError(
                        'target_changed', 'target appeared during restore') from None
                except OSError:
                    if os.path.lexists(target):
                        raise WalRecoveryError(
                            'target_changed', 'target appeared during restore') from None
                    os.replace(candidate, target)
            else:
                os.replace(candidate, target)
        except WalRecoveryError:
            raise
        except OSError as exc:
            raise WalRecoveryError('publish_failed', 'cannot publish candidate: %s' % exc) from None
        _fsync_directory(directory)
    finally:
        # Removing the temporary name never affects a published target: it was
        # either renamed over the target or linked in before this cleanup.
        _remove(candidate)
        _remove_sidecars(candidate)

    return commit, commit_frame, first_missing
