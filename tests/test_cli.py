"""End-to-end CLI test: ``python -m coordinator.cli compare``."""
import json
import os
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


class CliTests(unittest.TestCase):
    def test_compare_command_writes_report_and_exits_zero(self):
        with tempfile.TemporaryDirectory() as tmp:
            out = Path(tmp) / "report.json"
            proc = subprocess.run(
                [sys.executable, "-m", "coordinator.cli", "compare",
                 "--out", str(out)],
                cwd=ROOT, capture_output=True, text=True, timeout=120,
            )
            self.assertEqual(proc.returncode, 0,
                             msg=f"stdout={proc.stdout}\nstderr={proc.stderr}")
            self.assertTrue(out.exists())
            report = json.loads(out.read_text(encoding="utf-8"))
            self.assertTrue(report["joint_all_checks_passed"])
            self.assertIn("卷归属", proc.stdout)
            self.assertIn("服务缺口", proc.stdout)
            self.assertIn("升级时间", proc.stdout)

    def test_demo_command_runs(self):
        proc = subprocess.run(
            [sys.executable, "-m", "coordinator.cli", "demo"],
            cwd=ROOT, capture_output=True, text=True, timeout=120,
        )
        self.assertEqual(proc.returncode, 0, msg=proc.stderr)
        self.assertIn("续跑 RESUME", proc.stdout)
        self.assertIn("撤回 WITHDRAW", proc.stdout)
        self.assertIn("receipt=", proc.stdout)


if __name__ == "__main__":
    unittest.main()
