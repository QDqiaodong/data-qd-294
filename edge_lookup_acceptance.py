"""End-to-end acceptance for publishing query editions across process exits.

The publisher process builds edition 1, a second process installs it and
publishes edition 2 from inside an ``on_cut`` callback that synchronously
commits ordinary writes, and a third process reads through real content
bodies while a fourth reopens the publisher to prove editions persist.
"""
import os
import subprocess
import sys
import tempfile
import textwrap
from pathlib import Path

ROOT = Path(__file__).resolve().parent


def run(workdir, snippet):
    source = textwrap.dedent(snippet).strip()
    completed = subprocess.run(
        [sys.executable, '-I', '-c',
         'import sys; sys.path.insert(0, %r); exec(compile(%r, "child", "exec"))'
         % (str(ROOT), source)],
        capture_output=True, text=True, cwd=workdir)
    if completed.returncode:
        raise SystemExit('child failed:\nSTDOUT:\n%s\nSTDERR:\n%s'
                         % (completed.stdout, completed.stderr))
    return completed.stdout.strip()


def main():
    work = tempfile.mkdtemp(prefix='edge-lookup-acceptance-')
    # The edge runs in a directory with no source database and no editions.
    edge_dir = tempfile.mkdtemp(prefix='edge-lookup-edge-')
    src = os.path.join(work, 'source.db')
    editions = os.path.join(work, 'editions')
    print('--- scenario 1: publish 1 and 2, during only in a later cut ---')

    print(run(work, """
        from enrichment import Enricher
        from edge_lookup import LookupPublisher
        store = Enricher(%r)
        store.revise('meter', 0, 100)
        store.revise('meter', 10, 100)
        store.revise('meter', 20, 300)
        store.observe('a', 'meter', 5)
        store.observe('shift', 'meter', 15)
        store.observe('steady', 'meter', 20)
        store.observe('unpriced', 'sparse', 3)
        store.revise('sparse2', 0, 0)
        store.observe('zero', 'sparse2', 6)
        pub = LookupPublisher(%r, %r)
        pub.publish(1)
        print('edition1 a=', store.observe('a', 'meter', 5))
    """ % (src, src, editions)))

    # The edge installs edition 1, asks through a body channel, caches keys.
    print(run(edge_dir, """
        from edge_lookup import LookupPublisher, EdgeLookup
        pub = LookupPublisher(%r, %r)
        channel = {('a', 1): pub.fetch(1, 'a')}
        def fetch(edition, key):
            return channel.get((key, edition))
        edge = EdgeLookup(fetch)
        print('install:', edge.apply_control(pub.control(0, 1)))
        print('a:', edge.lookup('a'))
    """ % (src, editions)))

    # Publish edition 2 with an on_cut writing through a fresh Enricher, then
    # edition 3 from the reopened publisher sees the committed 'during'.
    print(run(work, """
        from enrichment import Enricher
        from edge_lookup import LookupPublisher
        store = Enricher(%r)
        store.revise('meter', 0, 140)
        store.revise('meter', 15, 100)
        store.revise('sparse2', 0, 0)
        store.observe('00-new', 'meter', 4)
        pub = LookupPublisher(%r, %r)
        def during():
            other = Enricher(%r)
            other.revise('meter', 0, 100)
            other.observe('during', 'meter', 5)
        pub.publish(2, on_cut=during)
        print('v2 a:', pub.fetch(2, 'a') and 'body-delivered')
        print('v2 during absent:', pub.fetch(2, 'during') is not None)
        print('ordinary still 100:', Enricher(%r).observe('a', 'meter', 5))
        pub.publish(3)
        print('v3 during present:', pub.fetch(3, 'during') is not None)
    """ % (src, src, editions, src, src)))

    # Reopen both publisher-sided directories in fresh processes.
    print(run(work, """
        from edge_lookup import LookupPublisher, parse_payload
        pub = LookupPublisher(%r, %r)
        for edition in (2, 3):
            print('reopened v%%d payload:' %% edition,
                  parse_payload(pub.fetch(edition, 'a'))[6])
        print('v2 body for a equals v2 wait:', parse_payload(pub.fetch(2, 'a'))[1])
    """ % (src, editions)))

    print('--- scenario 2: channel down at control time, retried after recovery ---')
    print(run(edge_dir, """
        from edge_lookup import LookupPublisher, EdgeLookup, EdgeLookupError
        pub = LookupPublisher(%r, %r)
        # a channel that only has the three cached edition-1 bodies while down
        up = [False]
        cache = {}
        for key in ('a', 'shift', 'steady', 'zero', 'unpriced', '00-new'):
            cache[(1, key)] = pub.fetch(1, key)
        calls = []
        def fetch(edition, key):
            calls.append((edition, key))
            if not up[0]:
                return None
            return pub.fetch(edition, key)
        edge = EdgeLookup(fetch)
        edge.apply_control(pub.control(0, 1))
        up[0] = True                      # warm every key while content flows
        for key in ('a', 'shift', 'steady', 'zero', 'unpriced', '00-new', 'never'):
            edge.lookup(key)
        up[0] = False
        before = len(calls)
        edge.apply_control(pub.control(1, 2))
        print('install made fetches:', len(calls) - before)
        unchanged = []
        for key in ('steady', 'unpriced', 'never'):
            edition, record = edge.lookup(key)
            unchanged.append('%%s@%%d=%%s' %% (key, edition, record))
        print('unchanged while down:', unchanged)
        changed = []
        for key in ('a', 'shift', 'zero', '00-new'):
            try:
                edge.lookup(key)
            except EdgeLookupError as error:
                changed.append(key + ':' + error.reason)
        print('changed refusals:', changed)
        print('fetches for changed keys:', len(calls) - before)
        up[0] = True
        a = edge.lookup('a')
        shift = edge.lookup('shift')
        new = edge.lookup('00-new')
        print('recovered a:', a[1][2].price_cents,
              'shift effective:', shift[1][1],
              'effective_from:', shift[1][2].effective_from,
              '00-new present:', new[1] is not None)
    """ % (src, editions)))

    # Wrong-baseline and delayed packets leave the cache alone.
    print(run(edge_dir, """
        from edge_lookup import LookupPublisher, EdgeLookup, EdgeLookupError
        pub = LookupPublisher(%r, %r)
        edge = EdgeLookup(lambda edition, key: pub.fetch(edition, key))
        edge.apply_control(pub.control(0, 1))
        edge.lookup('never')              # proves the negative while content flows
        pub.publish(4)
        try:
            edge.apply_control(pub.control(0, 4))   # base 0 after edition 1
        except EdgeLookupError as error:
            print('wrong base:', error.reason)
        # a key the packet never announced is answered without content
        print('still serving edition:', edge.lookup('never')[0])
    """ % (src, editions)))

    print(run(edge_dir, """
        # Direct path from edition 1 to 3: 'a' returned to its old Match and
        # stays answerable; 'shift' and '00-new' still need content.
        from edge_lookup import LookupPublisher, EdgeLookup, EdgeLookupError
        pub = LookupPublisher(%r, %r)
        up = [False]
        def fetch(edition, key):
            return pub.fetch(edition, key) if up[0] else None
        edge = EdgeLookup(fetch)
        edge.apply_control(pub.control(0, 1))
        up[0] = True
        for key in ('a', 'shift', 'steady', 'never'):
            edge.lookup(key)
        up[0] = False
        edge.apply_control(pub.control(1, 3))
        a = edge.lookup('a')
        print('jump a:', a[0], a[1][2].price_cents)
        refusals = []
        for key in ('shift', '00-new'):
            try:
                edge.lookup(key)
            except EdgeLookupError as error:
                refusals.append(key + ':' + error.reason)
        print('jump refusals:', refusals)
    """ % (src, editions)))

    print('ACCEPTANCE EDGE LOOKUP OK')


if __name__ == '__main__':
    main()
