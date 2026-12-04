"""Minimal runnable demo for publishing an edge query edition.

Run ``python3 -B edge_lookup_demo.py``; it prints a small publish/install
sequence, then shows how a lost content channel is retried once it returns.
"""
import os
import tempfile

from edge_lookup import EdgeLookup, EdgeLookupError, LookupPublisher
from enrichment import Enricher


def main():
    work = tempfile.mkdtemp(prefix='edge-lookup-demo-')
    source = os.path.join(work, 'meter.db')
    editions = os.path.join(work, 'editions')

    store = Enricher(source)
    store.revise('meter', 0, 100)
    store.revise('meter', 20, 300)
    store.observe('a', 'meter', 5)
    store.observe('b', 'meter', 25)

    # Fails if the content channel cannot deliver any body for that key.
    payloads = {}

    def fetch(edition, observation):
        return payloads.get((edition, observation))

    pub = LookupPublisher(source, editions)
    pub.publish(1)
    edge = EdgeLookup(fetch)
    print('edition 1 control bytes:', len(pub.control(0, 1)))
    print('install returns:', edge.apply_control(pub.control(0, 1)))

    # Warm the cache while the content channel is up.
    for key in ('a', 'b'):
        payloads[(1, key)] = pub.fetch(1, key)
        print('edition 1', key, edge.lookup(key)[1][2])

    # A later cut changes "a"; "b" stays the same.
    store.revise('meter', 0, 140)
    pub.publish(2)
    packet = pub.control(1, 2)
    print('edition 1->2 control bytes:', len(packet))
    channel_up = [False]

    def flaky_fetch(edition, observation):
        if not channel_up[0]:
            return None                     # transport lost the body
        return pub.fetch(edition, observation)

    edge._fetch = flaky_fetch
    print('install returns:', edge.apply_control(packet))
    print('unchanged b is answered from cache:', edge.lookup('b'))
    try:
        edge.lookup('a')
    except EdgeLookupError as error:
        print('a needs content ->', error.reason)      # payload_unavailable

    channel_up[0] = True                    # content channel comes back
    print('a after retry:', edge.lookup('a')[1][2])


if __name__ == '__main__':
    main()
