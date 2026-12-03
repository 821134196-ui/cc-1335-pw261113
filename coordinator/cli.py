"""Command-line entry point:

    python -m coordinator.cli demo      # trace the joint coordinator run
    python -m coordinator.cli compare  # run both queues under the same fault
    python -m coordinator.cli check     # compare + fail loudly if joint fails

The compare command also writes a machine-readable report to
``report/upgrade_report.json``.
"""
from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any

from .coordinator import run_simulation
from .queues import JointCoordinatedQueue
from .scenario import build_canonical_scenario
from .verify import compare_queues, render_comparison, render_demo


def _write_report(report: dict[str, Any], out_path: str) -> str:
    os.makedirs(os.path.dirname(os.path.abspath(out_path)), exist_ok=True)
    with open(out_path, "w", encoding="utf-8") as fh:
        json.dump(report, fh, ensure_ascii=False, indent=2, default=str)
    return out_path


def cmd_demo(args: argparse.Namespace) -> int:
    scenario = build_canonical_scenario()
    coord = run_simulation(scenario, JointCoordinatedQueue())
    print(render_demo(coord))
    if args.json:
        from .verify import verify_run

        path = _write_report(verify_run(coord), args.json)
        print(f"\n[report written] {path}")
    return 0


def cmd_compare(args: argparse.Namespace) -> int:
    scenario = build_canonical_scenario()
    report = compare_queues(scenario)
    print(render_comparison(report))
    out_path = _write_report(report, args.out)
    print(f"\n[json report written] {out_path}")
    print(
        f"\n结论: 联合协调队列全部硬性检查 "
        f"{'通过 ✓' if report['joint_all_checks_passed'] else '未通过 ✗'}"
    )
    return 0 if report["joint_all_checks_passed"] else 1


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="coordinator",
        description="共享卷滚动驱动升级协调器仿真与核对",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    p_demo = sub.add_parser("demo", help="运行联合协调队列并打印完整事件轨迹")
    p_demo.add_argument("--json", default=None, help="optional JSON report path")
    p_demo.set_defaults(func=cmd_demo)

    p_cmp = sub.add_parser("compare", help="两种队列在相同故障下对照并核对三项指标")
    p_cmp.add_argument(
        "--out", default="report/upgrade_report.json",
        help="JSON report output path (default: report/upgrade_report.json)",
    )
    p_cmp.set_defaults(func=cmd_compare)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
