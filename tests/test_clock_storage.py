"""Tests for the storage backend: quota, volume exclusion, receipts, crash."""
import unittest

from coordinator.clock import SlidingWindow
from coordinator.model import (
    ERR_NODE_DOWN,
    ERR_NODE_LOST,
    ERR_RATE_LIMITED,
    ERR_VOLUME_BUSY,
    ReceiptStatus,
    MountTaskSpec,
)
from coordinator.storage import FaultScript, MountBackend


def task_spec(task_id="mt-x", volume_id="vol-x", node_id="node-a",
              service_id="svc-x", replica_id="rep-x", seq=0):
    return MountTaskSpec(
        task_id=task_id, replica_id=replica_id, service_id=service_id,
        node_id=node_id, volume_id=volume_id, seq=seq,
    )


class SlidingWindowTests(unittest.TestCase):
    def test_limit_and_eviction(self):
        w = SlidingWindow(limit=2, window_seconds=60)
        self.assertTrue(w.try_acquire(0))
        self.assertTrue(w.try_acquire(1))
        self.assertFalse(w.try_acquire(2))
        self.assertEqual(w.count(30), 2)
        # Window is half-open (now-60, now]: at t=61 both t=0 and t=1 have
        # aged out (t=1 <= 61-60), so a new slot is available and the
        # window holds only the newly acquired t=61 event.
        self.assertTrue(w.try_acquire(61))
        self.assertEqual(w.count(61), 1)


class MountBackendTests(unittest.TestCase):
    def test_rate_quota_emits_real_rejection_receipt(self):
        backend = MountBackend(mounts_per_minute=2, mount_latency_seconds=100)
        r1 = backend.submit(task_spec("t1", "v1"), 1, 0)
        r2 = backend.submit(task_spec("t2", "v2"), 1, 0)
        r3 = backend.submit(task_spec("t3", "v3"), 1, 0)
        self.assertEqual(r1.status, ReceiptStatus.ACCEPTED)
        self.assertEqual(r2.status, ReceiptStatus.ACCEPTED)
        self.assertEqual(r3.status, ReceiptStatus.FAILED)
        self.assertEqual(r3.error_code, ERR_RATE_LIMITED)
        self.assertIsNotNone(r3.receipt_id)
        # rejected attempt creates no operation / lease
        self.assertEqual(len(backend.op_records), 2)

    def test_shared_volume_exclusion(self):
        backend = MountBackend(mounts_per_minute=100, mount_latency_seconds=5)
        r1 = backend.submit(task_spec("t1", "vol-shared"), 1, 0)
        r2 = backend.submit(task_spec("t2", "vol-shared"), 1, 0)
        self.assertEqual(r1.status, ReceiptStatus.ACCEPTED)
        self.assertEqual(r2.status, ReceiptStatus.FAILED)
        self.assertEqual(r2.error_code, ERR_VOLUME_BUSY)
        self.assertIn("t1", r2.detail)
        # first mount completes -> success receipt + lease released
        finals = backend.tick(5)
        self.assertEqual(len(finals), 1)
        self.assertEqual(finals[0].status, ReceiptStatus.SUCCEEDED)
        self.assertTrue(finals[0].mount_token)
        self.assertIsNone(backend.volume_holder("vol-shared"))
        # same volume may be remounted serially afterwards
        r3 = backend.submit(task_spec("t3", "vol-shared"), 1, 5)
        self.assertEqual(r3.status, ReceiptStatus.ACCEPTED)

    def test_crash_kills_inflight_but_keeps_prior_success(self):
        fault = FaultScript(
            crash_node="node-b", crash_at=10,
            latency_overrides={"mt-fast": 1, "mt-slow": 30},
        )
        backend = MountBackend(mounts_per_minute=100,
                               mount_latency_seconds=30, fault=fault)
        # fast mount on the crashing node commits before the crash
        fast = task_spec("mt-fast", "vol-fast", node_id="node-b")
        backend.submit(fast, 1, 0)
        done = backend.tick(1)
        self.assertEqual(done[0].status, ReceiptStatus.SUCCEEDED)
        # long mount still in flight at crash
        slow = task_spec("mt-slow", "vol-slow", node_id="node-b")
        backend.submit(slow, 1, 0)
        backend.tick(5)  # nothing due
        killed = backend.crash_node("node-b", 10)
        self.assertEqual(len(killed), 1)
        self.assertEqual(killed[0].error_code, ERR_NODE_LOST)
        self.assertEqual(killed[0].task_id, "mt-slow")
        self.assertIsNone(backend.volume_holder("vol-slow"))
        self.assertIn("node-b", backend.crashed_nodes)
        # prior success receipt survives the crash
        succ = backend.successful_receipts("mt-fast")
        self.assertEqual(len(succ), 1)
        # new submits to the dead node are rejected with NODE_DOWN
        r = backend.submit(task_spec("mt-new", "vol-new", node_id="node-b"), 1, 10)
        self.assertEqual(r.status, ReceiptStatus.FAILED)
        self.assertEqual(r.error_code, ERR_NODE_DOWN)

    def test_scripted_transient_failure_receipt(self):
        fault = FaultScript(transient_failures={("mt-flaky", 1): "STORAGE_BUSY"})
        backend = MountBackend(mounts_per_minute=100,
                               mount_latency_seconds=3, fault=fault)
        backend.submit(task_spec("mt-flaky", "vol-f"), 1, 0)
        finals = backend.tick(3)
        self.assertEqual(finals[0].status, ReceiptStatus.FAILED)
        self.assertEqual(finals[0].error_code, "STORAGE_BUSY")
        # attempt 2 is not scripted -> succeeds
        backend.submit(task_spec("mt-flaky", "vol-f"), 2, 4)
        finals2 = backend.tick(7)
        self.assertEqual(finals2[0].status, ReceiptStatus.SUCCEEDED)
        self.assertEqual(finals2[0].attempt, 2)


if __name__ == "__main__":
    unittest.main()
