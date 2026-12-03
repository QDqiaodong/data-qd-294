"""Runnable two-file demo of a resumable subject handoff.

Shows the preparation/commit cycle, the retryable fenced window, and the two
terminal outcomes: a successful activation where the target owns the subject,
and an id_conflict where the source keeps serving while the target refuses it.
"""
import tempfile
from pathlib import Path

from enrichment import Enricher, SubjectMove, SubjectMoveError


def prepare(move):
    while not move.prepare(limit=128):
        pass


def main():
    work = Path(tempfile.mkdtemp(prefix='subject-move-demo-'))
    source_path, target_path = work / 'source.db', work / 'target.db'
    source, target = Enricher(source_path), Enricher(target_path)

    # The source prices meter from tick 0 at 100 cents and holds event a@5.
    source.revise('meter', 0, 100)
    source.observe('a', 'meter', 5)
    # The target already serves an unrelated subject with its own rate card.
    target.revise('other', 0, 700)

    move = SubjectMove(source_path, target_path, 'handoff-1', 'meter')
    prepare(move)

    # While merely prepared, the target refuses the moving subject but every
    # other subject keeps flowing through the ordinary entry points.
    try:
        target.observe('x', 'meter', 1)
    except SubjectMoveError as error:
        print('target write to meter refused:', error.reason)   # not_owner
    print('target still serves other:', target.observe('o', 'other', 1))

    # The first attempt stops after the source is fenced; reconstructing the
    # move and calling commit again resumes the exact same handoff.
    class StopAtFence(Exception):
        pass

    def stop(stage):
        if stage == 'source_fenced':
            raise StopAtFence
    try:
        move.commit(on_boundary=stop)
    except StopAtFence:
        print('coordinator stopped while the subject was fenced')

    for store, label in ((Enricher(source_path), 'source'),
                         (Enricher(target_path), 'target')):
        try:
            store.observe('a', 'meter', 5)
        except SubjectMoveError as error:
            print('%s replay while fenced:' % label, error.reason)  # handoff_in_progress

    imported = SubjectMove(source_path, target_path, 'handoff-1', 'meter').commit()
    print('handoff completed, imported observations:', imported)
    print('target now prices a replay:', Enricher(target_path).observe('a', 'meter', 5))
    print('target prices a late id from the imported card:',
          Enricher(target_path).observe('late', 'meter', 9))
    try:
        Enricher(source_path).observe('n', 'meter', 9)
    except SubjectMoveError as error:
        print('source no longer owns meter:', error.reason)        # not_owner

    # A second move demonstrates the collision outcome: the target already
    # owns the inbound id under another subject, so the source keeps serving.
    second_src, second_tgt = work / 's2.db', work / 't2.db'
    s2, t2 = Enricher(second_src), Enricher(second_tgt)
    s2.revise('meter', 0, 100)
    s2.observe('dup', 'meter', 4)
    t2.revise('other', 0, 700)
    t2.observe('dup', 'other', 4)        # same id, different subject, local first
    conflicting = SubjectMove(second_src, second_tgt, 'handoff-2', 'meter')
    prepare(conflicting)
    try:
        conflicting.commit()
    except SubjectMoveError as error:
        print('collision on id %r:' % error.observation, error.reason)
    print('source keeps accepting meter:',
          Enricher(second_src).observe('more', 'meter', 6))
    try:
        Enricher(second_tgt).observe('m', 'meter', 6)
    except SubjectMoveError as error:
        print('target still refuses meter:', error.reason)         # not_owner
    print('local other/dup is untouched:',
          Enricher(second_tgt).observe('dup', 'other', 4).price_cents)


if __name__ == '__main__':
    main()
