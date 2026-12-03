"""Coordinator behavior: joint scheduling, retry, crash split, receipt injection."""
import unittest

from coordinator.coordinator import UpgradeCoordinator, run_simulation
from coordinator.model import DecisionKind, ReceiptStatus, TaskState, MountReceipt
from coordinator.queues import JointCoordinatedQueue
from coordinator.scenario import build_canonical_scenario
from coordinator.verify import verify_run


def run_joint():
    scenario = build_canonical_scenario()
    coord = run_simulation(scenario, JointCoordinatedQueue())
    report = verify_run(coord)
    return scenario, coord, report


class JointCoordinatorTests(unittest.TestCase):
    def test_all_invariants_pass_on_canonical_fault(self):
        scenario, coord, report = run_joint()
        failed = [c["name"] for c in report["checks"] if not c["ok"]]
        self.assertEqual(failed, [], f"failing checks: {failed}")
        m = report["metrics"]
        self.assertEqual(m["resume_count"], 3)
        self.assertEqual(m["withdraw_count"], 3)
        self.assertEqual(m["completed_tasks"], 16)   # 19 - 3 withdrawn
        self.assertEqual(m["failed_final_tasks"], 0)
        self.assertEqual(m["budget_violation_count"], 0)
        self.assertEqual(m["peak_service_gap"], 0)
        self.assertEqual(m["volume_busy_rejects"], 0)
        self.assertEqual(m["rate_limited_rejects"], 0)
        self.assertEqual(m["volume_overlap_count"], 0)
        self.assertEqual(m["rate_violation_count"], 0)
        self.assertEqual(m["crash_response_latency_seconds"], 0)
        # deterministic tuned timeline
        self.assertEqual(m["full_rollout_time"], 122)

    def test_crash_split_partition_and_receipt_grounding(self):
        scenario, coord, report = run_joint()
        crash_node = scenario.fault.crash_node
        node_task_ids = {t.task_id for t in scenario.tasks_for_node(crash_node)}
        resume_ids = {d.task_id for d in coord.resume_queue}
        withdraw_ids = {d.task_id for d in coord.withdraw_queue}
        self.assertEqual(resume_ids | withdraw_ids, node_task_ids)
        self.assertEqual(resume_ids & withdraw_ids, set())

        receipt_index = {r.receipt_id: r for r in coord.backend.receipts}
        for d in coord.resume_queue:
            r = receipt_index[d.receipt_id]
            self.assertEqual(r.status, ReceiptStatus.SUCCEEDED)
            self.assertEqual(r.task_id, d.task_id)
            self.assertEqual(coord.tasks[d.task_id].state, TaskState.RESUMED)
            self.assertIsNotNone(r.mount_token)
        for d in coord.withdraw_queue:
            task = coord.tasks[d.task_id]
            self.assertIsNone(task.success_receipt_id)
            self.assertEqual(task.state, TaskState.WITHDRAWN)

        reasons = {d.reason for d in coord.withdraw_queue}
        # Both required withdrawal flavors occur: still queued and lost in flight.
        self.assertIn("still_queued_before_mount_effective", reasons)
        self.assertIn("inflight_mount_lost_no_effective_receipt", reasons)

    def test_transient_failures_retry_and_recover(self):
        _, coord, report = run_joint()
        retry_decisions = [d for d in coord.decisions
                           if d.kind == DecisionKind.RETRY
                           and d.reason.startswith("transient_")]
        self.assertEqual(len(retry_decisions), 3)
        for task_id, final_state in (
            ("mt-cat-a", TaskState.MOUNTED),    # node-a, retried to success
            ("mt-srch-c", TaskState.MOUNTED),   # node-c, retried to success
            ("mt-gw-b", TaskState.RESUMED),     # node-b, retry succeeded before crash -> resume
        ):
            task = coord.tasks[task_id]
            self.assertEqual(task.state, final_state, task_id)
            self.assertEqual(task.attempts, 2)
            self.assertIsNotNone(task.success_receipt_id)

    def test_driver_rolling_order(self):
        _, coord, _ = run_joint()
        done = {e.message.split("node ")[1].split(" ")[0]: e.at
                for e in coord.events if e.kind == "driver_done"}
        self.assertEqual(done["node-a"], 6)
        self.assertEqual(done["node-b"], 12)
        self.assertEqual(done["node-c"], 18)
        self.assertEqual(done["node-d"], 24)
        self.assertEqual(done["node-e"], 30)

    def test_runs_are_deterministic(self):
        s1 = build_canonical_scenario()
        c1 = run_simulation(s1, JointCoordinatedQueue())
        s2 = build_canonical_scenario()
        c2 = run_simulation(s2, JointCoordinatedQueue())
        r1 = [r.to_dict() for r in c1.backend.receipts]
        r2 = [r.to_dict() for r in c2.backend.receipts]
        self.assertEqual(r1, r2)
        d1 = [d.to_dict() for d in c1.decisions]
        d2 = [d.to_dict() for d in c2.decisions]
        self.assertEqual(d1, d2)

    def test_external_receipt_injection_drives_coordinator(self):
        """A receipt injected through the public handle_receipt API is real
        enough to drive retry/effective state transitions."""
        scenario = build_canonical_scenario()
        coord = UpgradeCoordinator(scenario, JointCoordinatedQueue())

        def receipt(task_id, status, at, error=None, rid="rcp-test-1"):
            spec = scenario.task_by_id(task_id)
            return MountReceipt(
                receipt_id=rid, task_id=task_id, attempt=1, status=status,
                volume_id=spec.volume_id, node_id=spec.node_id,
                service_id=spec.service_id, replica_id=spec.replica_id,
                requested_at=at, emitted_at=at, error_code=error,
            )

        # Injected transient failure -> backoff decision (no backend involved).
        # In the real flow submit_task increments attempts before the receipt.
        coord.tasks["mt-pay-a"].attempts = 1
        coord.handle_receipt(receipt("mt-pay-a", ReceiptStatus.FAILED, 10,
                                     error="STORAGE_BUSY"))
        task = coord.tasks["mt-pay-a"]
        self.assertEqual(task.state, TaskState.BACKOFF)
        self.assertEqual(task.backoff_until, 12)  # base 2s after attempt 1
        self.assertTrue(any(d.kind == DecisionKind.RETRY for d in coord.decisions))

        # Injected success receipt -> effective.
        coord.handle_receipt(receipt("mt-pay-c", ReceiptStatus.SUCCEEDED, 11,
                                     rid="rcp-test-2"))
        self.assertEqual(coord.tasks["mt-pay-c"].state, TaskState.MOUNTED)
        self.assertEqual(coord.tasks["mt-pay-c"].success_receipt_id, "rcp-test-2")


if __name__ == "__main__":
    unittest.main()
