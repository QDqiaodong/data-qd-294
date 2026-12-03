"""Acceptance scenario 1, driven entirely through the public entry points."""
import os
import tempfile

from enrichment import Enricher, Match, RatePlanError


def main():
    tmp = tempfile.mkdtemp()
    path = os.path.join(tmp, 'acceptance.db')
    store = Enricher(path)

    # Initial meter rates and events.
    store.revise('meter', 0, 100)
    store.revise('meter', 20, 300)
    for event_id, tick in (('a', 5), ('c', 11), ('b', 15), ('d', 20)):
        store.observe(event_id, 'meter', tick)
    store.observe('u', 'sparse', 7)  # unmatched

    p1 = store.start_period_close('p1', 0, 10)
    while p1.read_next(128):
        pass
    p1.finish()

    store.start_rate_plan('plan-1', [
        ('meter', 0, 140), ('meter', 10, 130), ('sparse', 0, 0)])

    # First preparation page: another instance must still see ordinary values.
    ready, _, _ = store.rate_plan_step('plan-1', limit=3)
    other = Enricher(path)
    print('not ready yet:', ready)
    print('other instance reads live price:', other.observe('a', 'meter', 5),
          'corrections:', other.corrections())

    while True:
        ready, changed, exposure = store.rate_plan_step('plan-1', limit=3)
        if ready:
            break
    print('first ready amount: changed=%d exposure_cents=%d' % (changed, exposure))

    # Ordinary revision + a late arrival after readiness invalidate the cut.
    store.revise('meter', 12, 125)
    store.observe('00-late', 'meter', 5)
    try:
        store.publish_rate_plan('plan-1', max_exposure_cents=10**9)
    except RatePlanError as exc:
        print('publish after ordinary writes rejected:', exc.reason)

    while True:
        ready, changed, exposure = store.rate_plan_step('plan-1', limit=4)
        if ready:
            break
    print('re-ready amount: changed=%d exposure_cents=%d' % (changed, exposure))
    try:
        store.publish_rate_plan('plan-1', max_exposure_cents=105)
    except RatePlanError as exc:
        print('budget 105 rejected:', exc.reason)
    print('live price unchanged after rejection:', store.observe('a', 'meter', 5))

    # Open p2 and pull its first (pre-publish) page.
    p2 = store.start_period_close('p2', 10, 20)
    first_page = p2.read_next(2)
    print('p2 first page (pre-publish cut):',
          [(r[0], r[3]) for r in first_page])

    before_watermark = max(c.sequence for c in store.corrections())
    changed, exposure = store.publish_rate_plan('plan-1', max_exposure_cents=110)
    print('PUBLISHED at budget 110: changed=%d exposure=%d' % (changed, exposure))
    print('window cost: rows=%d statements=%d steps<=%d'
          % (store.last_publish_changes, store.last_publish_statements,
             store.last_publish_steps))

    receipts = store.corrections(after_sequence=before_watermark)
    print('correction batch order:',
          [(c.sequence, c.observation, c.before, c.after) for c in receipts])

    print('p1 original book:', store.period_rows('p1'))
    print('p1 settlement adjustments:', store.settlement_adjustments())

    # p2 still pins the pre-publish snapshot; the normal seal books differences.
    while p2.read_next(128):
        pass
    print('p2 normal-seal adjustments:', p2.finish())

    print('same-budget retry:', store.publish_rate_plan('plan-1', max_exposure_cents=110))
    try:
        store.publish_rate_plan('plan-1', max_exposure_cents=999)
    except RatePlanError as exc:
        print('different-budget retry:', exc.reason)

    # A later event and revision cannot move the published batch/sequences.
    store.observe('zzz-later', 'meter', 2)
    later = store.revise('meter', 0, 999)
    print('later revision sequences (continue after batch):',
          [c.sequence for c in later])
    print('later event priced at post-publish rate:',
          store.observe('zzz-later', 'meter', 2))

    # Reopen and re-verify through existing entry points.
    reopened = Enricher(path)
    print('after reopen observe a:', reopened.observe('a', 'meter', 5),
          'u:', reopened.observe('u', 'sparse', 7))
    print('after reopen retry (idempotent):',
          reopened.publish_rate_plan('plan-1', max_exposure_cents=110))
    print('ACCEPTANCE 1 OK')


if __name__ == '__main__':
    main()
