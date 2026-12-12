"""0.4.1 flush jitter: each timed flush waits the interval in use (FLUSH_INTERVAL = 10 s by
default, 1 s in fast mode, or an explicit flush_interval) x U(1 - j, 1 + j), j = flush_jitter
(default 0.2: 8 s to 12 s on the default interval), drawn again for every flush; 0 turns it off;
size-triggered flushes never wait. The draw's source is injectable (flush_wait(..., rand), or
the batcher's _flush_random). Offline: 127.0.0.1 only."""

import random
import time
import unittest
from unittest import mock

import ezstat
from test_batching04 import KEY, NO_BYTE_CAP, Stub


def sequence(*values):
    """Plays the given values in turn, then repeats the last one."""
    state = {"i": 0}

    def rand():
        i = min(state["i"], len(values) - 1)
        state["i"] += 1
        return values[i]
    return rand


class FlushWaitTest(unittest.TestCase):
    def test_version_defaults_and_constants(self):
        self.assertEqual(ezstat.__version__, "0.4.1")
        self.assertEqual(ezstat.USER_AGENT, "ezstat-python/0.4.1")
        self.assertEqual(ezstat.FLUSH_JITTER, 0.2)
        self.assertEqual(ezstat.MAX_FLUSH_JITTER, 0.5)
        self.assertEqual(ezstat.EzStat(KEY).flush_jitter, 0.2)
        self.assertEqual(ezstat.EzStat(KEY, flush_jitter=0).flush_jitter, 0.0)
        self.assertEqual(ezstat.EzStat(KEY, flush_jitter=0.1).flush_jitter, 0.1)

    def test_option_is_clamped_and_bad_values_give_the_default(self):
        opt = ezstat.flush_jitter_option
        self.assertEqual(opt(0.9), 0.5)
        self.assertEqual(opt(0.5), 0.5)
        self.assertEqual(opt(-1), 0.0)
        self.assertEqual(opt(0), 0.0)
        self.assertEqual(opt(0.35), 0.35)
        for bad in (None, float("nan"), float("inf"), float("-inf"), "0.3", True, False, [], {}):
            self.assertEqual(opt(bad), 0.2, repr(bad))
        self.assertEqual(ezstat.EzStat(KEY, flush_jitter=2).flush_jitter, 0.5)
        self.assertEqual(ezstat.EzStat(KEY, flush_jitter=-0.3).flush_jitter, 0.0)
        self.assertEqual(ezstat.EzStat(KEY, flush_jitter="x").flush_jitter, 0.2)

    def test_range_within_point8_and_1point2_of_the_interval(self):
        w = ezstat.flush_wait
        self.assertAlmostEqual(w(10.0, 0.2, lambda: 0.0), 8.0, places=12)
        self.assertAlmostEqual(w(10.0, 0.2, lambda: 0.5), 10.0, places=12)
        top = w(10.0, 0.2, lambda: 1 - 2 ** -53)
        self.assertTrue(11.99999 < top <= 12.0, top)
        # A source that strays outside [0, 1) cannot push the wait outside the band.
        self.assertAlmostEqual(w(10.0, 0.2, lambda: -5), 8.0, places=12)
        self.assertAlmostEqual(w(10.0, 0.2, lambda: 7), 12.0, places=12)
        self.assertAlmostEqual(w(10.0, 0.2, lambda: float("nan")), 10.0, places=12)
        # The clamp applies here too: 0.9 acts as 0.5.
        self.assertAlmostEqual(w(10.0, 0.9, lambda: 0.0), 5.0, places=12)
        rng = random.Random(41)
        waits = [w(ezstat.FLUSH_INTERVAL, ezstat.FLUSH_JITTER, rng.random) for _ in range(20000)]
        self.assertGreaterEqual(min(waits), 8.0)
        self.assertLessEqual(max(waits), 12.0)
        # And the whole band is used, not just one corner of it.
        self.assertLess(min(waits), 8.05)
        self.assertGreater(max(waits), 11.95)

    def test_mean_is_near_the_interval(self):
        for rand in (random.Random(7).random, random.random):
            n = 20000
            mean = sum(ezstat.flush_wait(10.0, 0.2, rand) for _ in range(n)) / n
            # sd of U(8, 12) is 1.155 s; the sd of a 20,000-draw mean is 0.0082 s.
            self.assertLess(abs(mean - 10.0), 0.1, mean)

    def test_zero_disables(self):
        for r in (0.0, 0.25, 0.5, 0.999):
            self.assertEqual(ezstat.flush_wait(10.0, 0, lambda r=r: r), 10.0)
        c = ezstat.EzStat(KEY, flush_jitter=0)
        c._batcher._flush_random = lambda: 0.0  # would be 8 s with jitter on
        self.assertEqual(c._batcher._flush_wait(), ezstat.FLUSH_INTERVAL)

    def test_a_forked_child_draws_its_own_wait(self):
        b = ezstat.EzStat(KEY)._batcher
        b._flush_random = lambda: 0.0
        self.assertAlmostEqual(b._flush_wait(), 8.0, places=12)
        b._after_fork_in_child()  # what the at-fork hook runs in the child
        self.assertIsNone(b._wait)
        self.assertIsNot(b._flush_random.__self__, None)  # a new per-process source, not the stub
        self.assertTrue(8.0 <= b._flush_wait() <= 12.0)

    def test_clients_started_together_get_different_waits(self):
        waits = {ezstat.EzStat(KEY)._batcher._flush_wait() for _ in range(50)}
        self.assertGreater(len(waits), 40)
        for v in waits:
            self.assertTrue(8.0 <= v <= 12.0, v)

    def test_jitter_applies_to_the_interval_in_use(self):
        # The wait is the interval the client resolved (default 10 s, fast 1 s, an explicit
        # interval), not the module default: 8-12 s, 0.8-1.2 s and interval x 0.8..1.2.
        default = ezstat.EzStat(KEY)._batcher
        default._flush_random = lambda: 0.0
        self.assertAlmostEqual(default._flush_wait(), 8.0, places=12)
        default._wait = None  # draw again with the next source
        default._flush_random = lambda: 1 - 2 ** -53
        self.assertTrue(11.99999 < default._flush_wait() <= 12.0, default._flush_wait())
        fast = ezstat.EzStat(KEY, fast=True)._batcher
        fast._flush_random = lambda: 0.0
        self.assertAlmostEqual(fast._flush_wait(), 0.8, places=12)
        fast._wait = None
        fast._flush_random = lambda: 1 - 2 ** -53
        self.assertTrue(1.19999 < fast._flush_wait() <= 1.2, fast._flush_wait())
        explicit = ezstat.EzStat(KEY, flush_interval=0.3)._batcher
        explicit._flush_random = lambda: 0.5
        self.assertAlmostEqual(explicit._flush_wait(), 0.3, places=12)
        explicit._wait = None
        explicit._flush_random = lambda: 0.0
        self.assertAlmostEqual(explicit._flush_wait(), 0.24, places=12)

    def test_jittered_wait_is_not_clamped_to_thirty_seconds(self):
        # The interval is clamped to 30 s; the jittered wait is not: it may reach 36 s.
        c = ezstat.EzStat(KEY, flush_interval=120)
        self.assertEqual(c.flush_interval, 30.0)
        c._batcher._flush_random = lambda: 1 - 2 ** -53
        top = c._batcher._flush_wait()
        self.assertTrue(35.99999 < top <= 36.0, top)
        c._batcher._wait = None  # draw again with the next source
        c._batcher._flush_random = lambda: 0.0
        self.assertAlmostEqual(c._batcher._flush_wait(), 24.0, places=12)


class FlushJitterBatcherTest(unittest.TestCase):
    def setUp(self):
        self.stub = Stub()

    def tearDown(self):
        self.stub.stop()

    def client(self, **kw):
        kw.setdefault("backoff_base", 0.02)
        kw.setdefault("timeout", 2)
        c = ezstat.EzStat(KEY, **kw)
        c.base_url = self.stub.url
        return c

    def test_wait_is_drawn_again_for_every_flush(self):
        c = self.client()
        draws = []
        src = sequence(0.0, 0.5, 0.75, 0.25)

        def rand():
            r = src()
            draws.append(r)
            return r
        c._batcher._flush_random = rand
        waits = []
        for i in range(4):
            c.count("d%d" % i)
            waits.append(c._batcher._flush_wait())
            self.assertEqual(c._batcher._flush_wait(), waits[i], "stable until the batch is taken")
            c.flush()
        # The 10 s default: r=0 -> 8 s, 0.5 -> 10 s, 0.75 -> 11 s, 0.25 -> 9 s.
        self.assertEqual([round(v, 9) for v in waits], [8.0, 10.0, 11.0, 9.0])
        self.assertEqual(len(draws), 4, "one draw per flush")
        self.assertEqual(self.stub.wait(4), 4)
        c.close()

    def test_timed_flush_follows_the_drawn_wait(self):
        early = self.client()
        early._batcher._flush_random = lambda: 0.0  # 8 s
        t0 = time.monotonic()
        early.count("early")
        self.assertEqual(self.stub.wait(1, 12.0), 1)
        took = self.stub.requests[0]["t"] - t0
        self.assertTrue(7.9 <= took < 9.0, "low draw flushed after %.3f s" % took)
        early.close()

        late = self.client()
        late._batcher._flush_random = lambda: 0.99  # 11.96 s
        t1 = time.monotonic()
        late.count("late")
        time.sleep(10.5)
        self.assertEqual(len(self.stub.requests), 1, "a high draw has not flushed at 10.5 s")
        self.assertEqual(self.stub.wait(2, 4.0), 2)
        took = self.stub.requests[1]["t"] - t1
        self.assertTrue(11.9 <= took < 13.0, "high draw flushed after %.3f s" % took)
        late.close()

    def test_size_flush_unchanged(self):
        # A full batch (1,000 points) goes out at once, whatever the drawn timed wait is; the
        # byte cap is lifted so the point cap is what fills the batch.
        with mock.patch.object(ezstat, "MAX_BATCH_BYTES", NO_BYTE_CAP):
            c = self.client(flush_jitter=0.5)
            c._batcher._flush_random = lambda: 0.999  # a 15 s timed wait
            t0 = time.monotonic()
            for i in range(ezstat.MAX_BATCH_POINTS):
                c.count("s%d" % i)
            self.assertEqual(self.stub.wait(1, 2.0), 1)
            self.assertLess(self.stub.requests[0]["t"] - t0, 1.0)
            self.assertEqual(len(self.stub.items(0)), ezstat.MAX_BATCH_POINTS)
            c.close()


if __name__ == "__main__":
    unittest.main()
