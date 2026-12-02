"""Walk through querying, refusing, and enabling a restored database."""
import hashlib
import os
import resource
import shutil
import tempfile
from pathlib import Path

from enrichment import Enricher
from recovery import WalRecoveryError, inspect_wal_archive, restore_wal_archive
from wal_fixture import Archive, sha256_file


def _rss():
    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024


def _refusal(call):
    try:
        call()
    except WalRecoveryError as error:
        return error.reason
    return None


def main():
    with tempfile.TemporaryDirectory() as tmp:
        archive = Archive(tmp)
        target = archive.target
        target.write_bytes(b'old operational database')
        original = sha256_file(target)

        print('recoverable with media-1 only: %s' % (
            inspect_wal_archive(archive.base, archive.manifest, [archive.media1]),))
        print('recoverable with both media:   %s' % (
            inspect_wal_archive(archive.base, archive.manifest,
                                [archive.media1, archive.media2]),))

        reason = _refusal(lambda: restore_wal_archive(
            archive.base, archive.manifest, [archive.media1], target,
            minimum_commit=2, expected_target_sha256=original))
        print('media-1 only, minimum commit 2: %s; target unchanged=%s' % (
            reason, sha256_file(target) == original))

        stale = hashlib.sha256(b'stale fingerprint').hexdigest()
        reason = _refusal(lambda: restore_wal_archive(
            archive.base, archive.manifest, [archive.media1, archive.media2], target,
            minimum_commit=2, expected_target_sha256=stale))
        print('complete media, stale target:    %s; target unchanged=%s' % (
            reason, sha256_file(target) == original))

        baseline = _rss()
        commit, commit_frame, first_missing = restore_wal_archive(
            archive.base, archive.manifest, [archive.media1, archive.media2], target,
            minimum_commit=2, expected_target_sha256=original)
        applied_peak = _rss()

        run_dir = Path(tmp) / 'run'
        run_dir.mkdir()
        standalone = run_dir / 'matches.db'
        shutil.move(str(target), str(standalone))
        print('enabled: commit=%d commit_frame=%d first_missing=%s siblings=%s' % (
            commit, commit_frame, first_missing,
            [entry.name for entry in run_dir.iterdir()]))

        store = Enricher(standalone)
        print('rates: a=%s b=%s receipts=%s' % (
            store.observe('a', 'sku-1', 10), store.observe('b', 'sku-1', 20),
            [(item.sequence, item.observation, item.after.price_cents)
             for item in store.corrections()]))
        store.revise('sku-1', 0, 350)
        print('after new fact: a=%s' % (store.observe('a', 'sku-1', 10),))

        changed = [path for path, digest in archive.source_hashes.items()
                   if sha256_file(path) != digest]
        print('source archive unchanged=%s peak_rss_delta_kb=%d' % (
            not changed, (applied_peak - baseline) // 1024))


if __name__ == '__main__':
    main()
