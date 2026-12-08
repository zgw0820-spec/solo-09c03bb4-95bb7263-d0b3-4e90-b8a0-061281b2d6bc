"""Tests for the bounded WAL fd pool, lease eviction and the mix gate.

Run from the repo root:  python3 -m unittest discover -s tests -v
"""

import os
import sys
import tempfile
import threading
import time
import unittest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))

from fd_pool import MixGate, WalCapacityError, WalFdPool  # noqa: E402

SEG = 64  # small fixed segment size for fast tests


def payload(seed: int, size: int = SEG) -> bytes:
    return bytes((seed + i) & 0xFF for i in range(size))


def count_self_wal_fds() -> int:
    """Count this process's open wal.log handles via /proc (Linux)."""
    try:
        names = os.listdir("/proc/self/fd")
    except OSError:
        return -1
    count = 0
    for name in names:
        try:
            target = os.readlink(f"/proc/self/fd/{name}")
        except OSError:
            continue
        if target.endswith("wal.log"):
            count += 1
    return count


class WalFdPoolTest(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.pool = WalFdPool(self.tmp.name, SEG, max_open=2, wait_timeout=0.5)

    def tearDown(self):
        self.pool.close_all()
        self.tmp.cleanup()

    def test_cap_evicts_lru_idle_and_reopens_old_session(self):
        with self.pool.lease("a") as store:
            self.assertEqual(store.put(0, 1, payload(1)), "stored")
        with self.pool.lease("b") as store:
            self.assertEqual(store.put(0, 1, payload(2)), "stored")
        # Third session forces eviction of the LRU idle session (a).
        with self.pool.lease("c") as store:
            self.assertEqual(store.put(0, 1, payload(3)), "stored")

        snap = self.pool.snapshot()
        self.assertEqual(snap["open_fd_count"], 2)
        open_sessions = {s["session"] for s in snap["states"] if s["fd_open"]}
        self.assertEqual(open_sessions, {"b", "c"})
        self.assertEqual(count_self_wal_fds(), 2)

        # Reopen the evicted old session: fd reopens, index retained and
        # the payload is still readable from the WAL file.
        with self.pool.lease("a") as store:
            self.assertEqual(store.segments(0), [1])
            entry = store._index[(0, 1)]
            self.assertEqual(store.read_payload(entry), payload(1))

        snap = self.pool.snapshot()
        self.assertEqual(snap["open_fd_count"], 2)
        open_sessions = {s["session"] for s in snap["states"] if s["fd_open"]}
        # Opening a evicts the LRU of {b, c} -> b.
        self.assertEqual(open_sessions, {"a", "c"})
        self.assertEqual(count_self_wal_fds(), 2)

        # b still works after being evicted and reopened again.
        with self.pool.lease("b") as store:
            self.assertEqual(store.segments(0), [1])
            self.assertEqual(store.read_payload(store._index[(0, 1)]),
                             payload(2))

    def test_busy_slots_raise_capacity_after_timeout(self):
        lease_a = self.pool.lease("a")
        lease_a.__enter__()
        lease_b = self.pool.lease("b")
        lease_b.__enter__()
        # Both slots are held by live leases -> no victim, timeout.
        with self.assertRaises(WalCapacityError) as ctx:
            self.pool._acquire("c", timeout=0.2)
        self.assertEqual(ctx.exception.max_open, 2)

        # Releasing one lease makes its session evictable; a new
        # acquisition then succeeds (wait + eviction path).
        lease_a.__exit__(None, None, None)
        with self.pool.lease("c") as store:
            self.assertIsNotNone(store)
        lease_b.__exit__(None, None, None)

    def test_waiter_succeeds_when_slot_drains(self):
        lease_a = self.pool.lease("a")
        lease_a.__enter__()
        lease_b = self.pool.lease("b")
        lease_b.__enter__()

        result = {}

        def waiter():
            try:
                with self.pool.lease("c") as store:
                    result["ok"] = store is not None
            except Exception as exc:  # pragma: no cover - failure path
                result["error"] = repr(exc)

        thread = threading.Thread(target=waiter)
        thread.start()
        time.sleep(0.3)  # waiter parks
        self.assertNotIn("ok", result)
        lease_a.__exit__(None, None, None)  # drain one busy slot
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertTrue(result.get("ok"), result)
        lease_b.__exit__(None, None, None)

    def test_concurrent_access_never_exceeds_cap(self):
        pool = WalFdPool(self.tmp.name, SEG, max_open=2, wait_timeout=5)
        stop = threading.Event()
        peak = {"pool": 0, "proc": 0}

        def sampler():
            while not stop.is_set():
                peak["pool"] = max(peak["pool"], pool.summary()["open_fds"])
                proc_count = count_self_wal_fds()
                if proc_count >= 0:
                    peak["proc"] = max(peak["proc"], proc_count)
                time.sleep(0.002)

        sampler_thread = threading.Thread(target=sampler, daemon=True)
        sampler_thread.start()

        errors = []

        def worker(worker_id: int):
            try:
                for i in range(40):
                    session = f"s{(i + worker_id) % 3}"
                    with pool.lease(session) as store:
                        seq = worker_id * 100 + i + 1
                        store.put(0, seq, payload(worker_id * 1000 + i))
                        store.segments(0)
                        store.continuous_run(1)
            except Exception as exc:  # pragma: no cover
                errors.append(exc)

        threads = [threading.Thread(target=worker, args=(w,)) for w in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=30)
        stop.set()
        sampler_thread.join(timeout=5)

        self.assertFalse(errors, errors)
        self.assertLessEqual(peak["pool"], 2)
        if peak["proc"] > 0:
            self.assertLessEqual(peak["proc"], 2,
                                 f"/proc saw {peak['proc']} wal fds > 2")
        pool.close_all()

    def test_unlimited_mode_never_evicts(self):
        pool = WalFdPool(self.tmp.name, SEG, max_open=0, wait_timeout=0.1)
        leases = []
        try:
            for name in ("u1", "u2", "u3", "u4"):
                lease = pool.lease(name)
                lease.__enter__()
                leases.append(lease)
            self.assertEqual(pool.summary()["open_fds"], 4)
            self.assertEqual(count_self_wal_fds(), 4)
        finally:
            for lease in leases:
                lease.__exit__(None, None, None)
            pool.close_all()


class MixGateTest(unittest.TestCase):
    def test_armed_gate_blocks_until_release(self):
        gate = MixGate()
        gate.arm("mix-session")
        done = threading.Event()

        def synthesize():
            gate.checkpoint("mix-session")
            done.set()

        thread = threading.Thread(target=synthesize)
        thread.start()
        deadline = time.monotonic() + 5
        while time.monotonic() < deadline and gate.state("mix-session")[
                "mix-session"]["waiting"] == 0:
            time.sleep(0.01)
        self.assertEqual(
            gate.state("mix-session")["mix-session"]["waiting"], 1)
        self.assertFalse(done.wait(timeout=0.2))  # still paused

        gate.release("mix-session")
        self.assertTrue(done.wait(timeout=5))
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())

    def test_unarmed_checkpoint_is_instant(self):
        gate = MixGate()
        start = time.monotonic()
        for _ in range(100):
            gate.checkpoint("untouched")
        self.assertLess(time.monotonic() - start, 1.0)


if __name__ == "__main__":
    unittest.main()
