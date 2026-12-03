"""Two-queue comparison under the identical fault script."""
import json
import unittest

from coordinator.scenario import build_canonical_scenario
from coordinator.verify import compare_queues


class ComparisonTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.report = compare_queues(build_canonical_scenario())

    def test_report_is_json_serializable(self):
        text = json.dumps(self.report, ensure_ascii=False, default=str)
        self.assertIn("canonical-rollout-26.11", text)

    def test_same_fault_for_both_queues(self):
        fault = self.report["fault"]
        self.assertEqual(fault["crash_node"], "node-b")
        self.assertEqual(fault["crash_at"], 40)
        # Both queues replay the same scripted transient injections.
        self.assertIn("mt-cat-a#attempt1", fault["transient_failures"])
        self.assertIn("mt-srch-c#attempt1", fault["transient_failures"])
        self.assertIn("mt-gw-b#attempt1", fault["transient_failures"])
        for name in ("node_fifo", "joint"):
            self.assertEqual(
                self.report["runs"][name]["metrics"]["node_lost_receipts"], 1
            )

    def test_joint_queue_passes_every_invariant(self):
        joint = self.report["runs"]["joint"]
        self.assertTrue(self.report["joint_all_checks_passed"])
        self.assertTrue(joint["passed"])
        names = {c["name"]: c["ok"] for c in joint["checks"]}
        for required in (
            "volume_ownership_attribution",
            "volume_remount_intervals_serialized",
            "all_volume_leases_released_at_settlement",
            "mount_rate_quota_respected",
            "driver_rolling_order",
            "mounts_after_driver_ready",
            "crash_split_receipt_grounded",
            "service_budget_never_breached_at_admission",
            "service_gap_timeline_within_slo",
        ):
            self.assertTrue(names[required], f"joint check failed: {required}")

    def test_fifo_control_shows_coordination_defects(self):
        fifo = self.report["runs"]["node_fifo"]
        m = fifo["metrics"]
        # The control queue ignores joint gates: it wastes attempts on storage
        # rejections and breaches the per-service budget / SLO timeline.
        self.assertGreaterEqual(m["volume_busy_rejects"], 1)
        self.assertGreaterEqual(m["rate_limited_rejects"], 1)
        self.assertGreaterEqual(m["budget_violation_count"], 1)
        self.assertGreaterEqual(m["peak_service_gap"], 1)
        self.assertGreater(m["retry_decisions"],
                           self.report["runs"]["joint"]["metrics"]["retry_decisions"])
        self.assertFalse(fifo["passed"])

    def test_three_verification_dimensions_present(self):
        dims = {row["dimension"] for row in self.report["dimension_comparison"]}
        self.assertIn("卷归属 / 互斥", dims)
        self.assertIn("服务缺口", dims)
        self.assertIn("升级时间", dims)

    def test_joint_achieves_full_recoverable_rollout(self):
        mj = self.report["runs"]["joint"]["metrics"]
        self.assertEqual(mj["full_rollout_time"], 122)
        self.assertEqual(mj["completed_tasks"], 16)
        self.assertEqual(mj["unfinished_committed_tasks"], [])
        # The FIFO control never completes every committed task.
        mf = self.report["runs"]["node_fifo"]["metrics"]
        self.assertIsNone(mf["full_rollout_time"])


if __name__ == "__main__":
    unittest.main()
