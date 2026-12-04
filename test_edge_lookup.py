"""Acceptance and regression tests for ``edge_lookup``."""

import os
import tempfile
import unittest
from pathlib import Path

from edge_lookup import EdgeLookup, EdgeLookupError, LookupPublisher, Match
from enrichment import Enricher


class _Fixture:
    """Small acceptance store from the task description."""

    def __init__(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.src = Path(self.tmp.name) / 'source.db'
        self.ed = Path(self.tmp.name) / 'editions'
        store = Enricher(self.src)
        store.revise('meter', 0, 100)
        store.revise('meter', 10, 100)
        store.revise('meter', 20, 300)
        store.observe('a', 'meter', 5)
        store.observe('shift', 'meter', 15)
        store.observe('steady', 'meter', 20)
        store.observe('unpriced', 'sparse', 6)   # no rate at all
        store.observe('zero', 'sparse2', 6)      # no sparse2 rate yet

    def close(self):
        self.tmp.cleanup()


class _Channel:
    def __init__(self, publisher, broken=False):
        self.publisher = publisher
        self.calls = []
        self.broken = broken

    def __call__(self, edition, observation):
        self.calls.append((edition, observation))
        if self.broken:
            return None
        return self.publisher.fetch(edition, observation)


class PublisherTests(unittest.TestCase):
    def setUp(self):
        self.fx = _Fixture()
        self.pub = LookupPublisher(self.fx.src, self.fx.ed)

    def tearDown(self):
        self.fx.close()

    def test_reopen_resumes_and_republish_is_idempotent(self):
        self.assertEqual(self.pub.publish(1), 1)
        other = LookupPublisher(self.fx.src, self.fx.ed)
        packet = other.control(0, 1)
        self.assertEqual(other.publish(1), 1)
        self.assertEqual(len(packet), len(other.control(0, 1)))
        self.assertFalse([n for n in os.listdir(self.fx.ed) if n.startswith('.tmp')])

    def test_on_cut_writes_are_outside_the_cut_and_retry_takes_a_new_cut(self):
        self.pub.publish(1)
        late = Enricher(self.fx.src)

        def during():
            late.revise('meter', 0, 100)
            late.observe('during', 'meter', 5)

        self.pub.publish(2, on_cut=during)
        state = self.pub._state_for(2)
        self.assertNotIn('during', state.records)
        self.assertEqual(state.records['a'][2], Match(0, 100))
        self.pub.publish(3)   # plain cut now sees the committed 'during'
        self.assertIn('during', self.pub._state_for(3).records)

    def test_failed_cut_leaves_no_edition_and_can_be_retried(self):
        self.pub.publish(1)

        def boom():
            raise RuntimeError('callback failed')

        with self.assertRaises(RuntimeError):
            self.pub.publish(2, on_cut=boom)
        with self.assertRaises(EdgeLookupError) as caught:
            self.pub.fetch(2, 'a')
        self.assertEqual(caught.exception.reason, 'unknown_edition')
        self.assertEqual(self.pub.publish(2), 2)

    def test_edition_conflict_and_validation(self):
        self.pub.publish(2)
        with self.assertRaises(EdgeLookupError) as caught:
            self.pub.publish(1)
        self.assertEqual(caught.exception.reason, 'edition_conflict')
        for bad in (0, -1, True, 2 ** 32, '1', 1.5):
            with self.assertRaises(ValueError):
                self.pub.publish(bad)
        with self.assertRaises(ValueError):
            self.pub.publish(3, on_cut=object())

    def test_unknown_edition_and_argument_validation(self):
        self.pub.publish(1)
        for call in (lambda: self.pub.control(0, 9),
                     lambda: self.pub.fetch(9, 'a')):
            with self.assertRaises(EdgeLookupError) as caught:
                call()
            self.assertEqual(caught.exception.reason, 'unknown_edition')
        with self.assertRaises(ValueError):
            self.pub.control(1, 1)
        with self.assertRaises(ValueError):
            self.pub.fetch(1, '')
        with self.assertRaises(ValueError):
            self.pub.fetch(True, 'a')


class EdgeInstallTests(unittest.TestCase):
    def setUp(self):
        self.fx = _Fixture()
        self.pub = LookupPublisher(self.fx.src, self.fx.ed)
        self.pub.publish(1)

    def tearDown(self):
        self.fx.close()

    def test_first_install_requires_base_zero_and_source(self):
        ch = _Channel(self.pub)
        edge = EdgeLookup(ch)
        with self.assertRaises(EdgeLookupError) as caught:
            edge.lookup('a')
        self.assertEqual(caught.exception.reason, 'no_edition')
        other = Enricher(Path(self.fx.tmp.name) / 'foreign.db')
        other.revise('meter', 0, 1)
        foreign_pub = LookupPublisher(other.path,
                                      Path(self.fx.tmp.name) / 'foreign-editions')
        foreign_pub.publish(1)
        fp = foreign_pub.control(0, 1)
        packet = self.pub.control(0, 1)
        self.assertEqual(edge.apply_control(packet), 1)
        # once this source is installed, a packet from another source is refused
        with self.assertRaises(EdgeLookupError) as caught:
            edge.apply_control(fp)
        self.assertEqual(caught.exception.reason, 'base_mismatch')
        # a packet grounded on a base this edge never installed is refused too
        self.pub.publish(2)
        self.pub.publish(3)
        # a packet grounded on edition 2 arrives while edition 1 is installed
        with self.assertRaises(EdgeLookupError) as caught:
            edge.apply_control(self.pub.control(2, 3))
        self.assertEqual(caught.exception.reason, 'base_mismatch')
        self.assertEqual(edge.lookup('a')[0], 1)

    def test_invalid_and_replay(self):
        ch = _Channel(self.pub)
        edge = EdgeLookup(ch)
        with self.assertRaises(EdgeLookupError) as caught:
            edge.apply_control(b'not a packet')
        self.assertEqual(caught.exception.reason, 'invalid_control')
        packet = self.pub.control(0, 1)
        self.assertEqual(edge.apply_control(packet), 1)
        self.assertEqual(ch.calls, [])       # install never asks for content
        self.assertEqual(edge.apply_control(packet), 1)


if __name__ == '__main__':
    unittest.main()


class EdgeCacheTests(unittest.TestCase):
    def setUp(self):
        self.fx = _Fixture()
        self.pub = LookupPublisher(self.fx.src, self.fx.ed)
        self.pub.publish(1)
        self.ch = _Channel(self.pub)
        self.edge = EdgeLookup(self.ch)
        self.edge.apply_control(self.pub.control(0, 1))
        for key in ('a', 'shift', 'steady', 'unpriced', 'zero', '00-new', 'never'):
            self.edge.lookup(key)
        self.ch.calls.clear()

    def tearDown(self):
        self.fx.close()

    def _publish_two(self):
        store = Enricher(self.fx.src)
        store.revise('meter', 0, 140)
        store.revise('meter', 15, 100)
        store.revise('sparse2', 0, 0)
        store.observe('00-new', 'meter', 4)

        def during():
            other = Enricher(self.fx.src)
            other.revise('meter', 0, 100)
            other.observe('during', 'meter', 5)

        self.pub.publish(2, on_cut=during)
        return self.pub.control(1, 2)

    def assertReason(self, key, reason):
        with self.assertRaises(EdgeLookupError) as caught:
            self.edge.lookup(key)
        self.assertEqual(caught.exception.reason, reason)

    def test_changed_answers_need_content_and_unchanged_answers_do_not(self):
        packet = self._publish_two()
        self.edge.apply_control(packet)
        self.assertEqual(self.ch.calls, [])
        self.ch.broken = True
        edition, record = self.edge.lookup('steady')
        self.assertEqual((edition, record), (2, ('meter', 20, Match(20, 300))))
        self.assertEqual(self.edge.lookup('never'), (2, None))
        self.assertEqual(self.ch.calls, [])
        edition, record = self.edge.lookup('unpriced')
        self.assertEqual((edition, record), (2, ('sparse', 6, None)))
        for key in ('a', 'shift', 'zero', '00-new'):
            self.assertReason(key, 'payload_unavailable')
        self.assertEqual(self.edge.lookup('steady')[0], 2)
        self.assertEqual(self.edge.lookup('steady')[0], 2)

    def test_mismatched_payloads_are_refused_then_correct_body_wins(self):
        packet = self._publish_two()
        self.edge.apply_control(packet)
        handout = _Handout(self.pub)
        handout.queue = [self.pub.fetch(1, 'a'), self.pub.fetch(2, 'steady')]
        self.edge._fetch = handout
        with self.assertRaises(EdgeLookupError) as caught:
            self.edge.lookup('a')
        self.assertEqual(caught.exception.reason, 'payload_mismatch')
        with self.assertRaises(EdgeLookupError) as caught:
            self.edge.lookup('a')
        self.assertEqual(caught.exception.reason, 'payload_mismatch')
        self.assertEqual(self.edge.lookup('steady'), (2, ('meter', 20, Match(20, 300))))
        edition, record = self.edge.lookup('a')
        self.assertEqual(record[2], Match(0, 140))
        self.assertEqual(self.edge.lookup('shift')[1][2], Match(15, 100))
        self.assertEqual(self.edge.lookup('00-new')[0], 2)

    def test_first_explicit_zero_needs_content(self):
        packet = self._publish_two()
        self.edge.apply_control(packet)
        self.ch.broken = True
        # zero matched None at edition 1; sparse2's first rate makes it a
        # real Match(0, 0), which must come from content, not the old cache
        self.assertReason('zero', 'payload_unavailable')
        self.ch.broken = False
        self.assertEqual(self.edge.lookup('zero'), (2, ('sparse2', 6, Match(0, 0))))

    def test_bad_base_packet_keeps_current_cache_and_answers(self):
        packet = self._publish_two()
        self.pub.publish(3)
        with self.assertRaises(EdgeLookupError) as caught:
            self.edge.apply_control(self.pub.control(2, 3))
        self.assertEqual(caught.exception.reason, 'base_mismatch')
        self.assertEqual(self.edge.lookup('steady')[0], 1)
        self.assertEqual(self.ch.calls, [])

    def test_jump_from_edition_one_to_three_keeps_a_and_drops_shift(self):
        self._publish_two()
        store = Enricher(self.fx.src)
        store.revise('meter', 0, 100)          # a returns to its edition-1 Match
        self.pub.publish(3)
        self.edge.apply_control(self.pub.control(1, 3))
        self.assertEqual(self.ch.calls, [])
        self.assertEqual(self.edge.lookup('a')[1][2], Match(0, 100))   # carried
        self.ch.broken = True
        self.assertEqual(self.edge.lookup('steady')[1][2], Match(20, 300))
        for key in ('shift', '00-new', 'during'):
            self.assertReason(key, 'payload_unavailable')
        self.assertEqual(self.edge.lookup('never'), (3, None))


class _Handout(_Channel):
    """Answer ``a`` with a queue of real-but-wrong bodies before going normal."""

    def __init__(self, publisher, broken=False):
        super().__init__(publisher, broken)
        self.queue = []

    def __call__(self, edition, observation):
        self.calls.append((edition, observation))
        if observation == 'a' and self.queue:
            return self.queue.pop(0)
        return self.publisher.fetch(edition, observation)


class CacheBoundTests(unittest.TestCase):
    def setUp(self):
        self.fx = _Fixture()
        self.pub = LookupPublisher(self.fx.src, self.fx.ed)
        self.pub.publish(1)

    def tearDown(self):
        self.fx.close()

    def test_cache_is_shared_and_bounded(self):
        ch = _Channel(self.pub)
        edge = EdgeLookup(ch)
        edge.apply_control(self.pub.control(0, 1))
        # 130 distinct keys: 127 real observations (negative or positive).
        keys = ['k%03d' % n for n in range(127)]
        for key in keys:
            self.assertIsNone(edge.lookup(key)[1])
        self.assertLessEqual(len(edge._slot.holder.cache), 128)
        for key in keys:
            edge.lookup(key)
        self.assertEqual(len(edge._slot.holder.cache), 127)
        self.assertEqual(len(ch.calls), 127)   # every miss went through content once

    def test_lookup_argument_and_control_type_validation(self):
        with self.assertRaises(ValueError):
            EdgeLookup(lambda e, o: None).lookup('')
        with self.assertRaises(ValueError):
            EdgeLookup(object())
        with self.assertRaises(ValueError):
            EdgeLookup(lambda e, o: None).apply_control(bytearray(b'x'))

    def test_pathlike_and_source_required(self):
        with self.assertRaises(ValueError):
            LookupPublisher(Path(self.fx.tmp.name) / 'missing.db', self.fx.ed)
        # string and PathLike are both accepted, and a reopen keeps serving.
        pub = LookupPublisher(self.fx.src, str(self.fx.ed))
        self.assertEqual(pub.publish(1), 1)
        self.assertGreater(len(pub.control(0, 1)), 0)
