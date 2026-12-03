"""Verification and comparison for the upgrade coordinator.

Every check is computed from the append-only receipt log and the backend's
operation records -- never from the coordinator's self-reported state. The
three audited dimensions from the task are:

1. 卷归属 (volume ownership): receipt attribution, exclusive remount
   serialization, and resume/withdraw decisions grounded in receipts;
2. 服务缺口 (service gap): replay the available-instance budget at every
   accepted submit and sample the availability timeline;
3. 升级时间 (upgrade timing): driver rolling order, driver-ready gating,
   crash-response latency and end-to-end settlement time.

:func:`compare_queues` runs both queue policies on the same scenario with
the same deterministic fault script and returns a JSON-friendly report.
"""
from __future__ import annotations

from collections import Counter, defaultdict
from typing import Any, Optional

from .coordinator import UpgradeCoordinator, build_policy, run_simulation
from .model import DecisionKind, ReceiptStatus, TaskState
from .scenario import Scenario, build_canonical_scenario


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def _receipt_index(coord: UpgradeCoordinator) -> dict[str, Any]:
    return {r.receipt_id: r for r in coord.backend.receipts}


def _check(name: str, ok: bool, detail: str, **extra: Any) -> dict[str, Any]:
    return {"name": name, "ok": bool(ok), "detail": detail, **extra}


def _interval_overlap(a_start: int, a_end: int, b_start: int, b_end: int) -> bool:
    # Half-open intervals [start, end).
    return a_start < b_end and b_start < a_end


def _full_rollout_time(coord: UpgradeCoordinator) -> Optional[int]:
    """Time when every task not withdrawn by the crash split is effective.

    Returns None if any committed task ended failed or is still pending.
    """
    completion_times = []
    for task in coord.tasks.values():
        if task.state == TaskState.WITHDRAWN:
            continue
        if task.state in (TaskState.MOUNTED, TaskState.RESUMED):
            if task.mounted_at is None:
                return None
            completion_times.append(task.mounted_at)
        else:
            return None
    return max(completion_times) if completion_times else 0


# ---------------------------------------------------------------------------
# Per-run verification
# ---------------------------------------------------------------------------

def verify_run(coord: UpgradeCoordinator) -> dict[str, Any]:
    scenario = coord.scenario
    backend = coord.backend
    receipts = backend.receipts
    rindex = _receipt_index(coord)
    checks: list[dict[str, Any]] = []

    # -- 0. Receipt integrity --------------------------------------------
    ids = [r.receipt_id for r in receipts]
    unique_ids = len(ids) == len(set(ids))
    checks.append(_check(
        "receipt_ids_unique", unique_ids,
        f"{len(ids)} receipts, {len(set(ids))} unique ids",
    ))

    unknown_tasks = [r.receipt_id for r in receipts
                     if r.task_id not in coord.tasks]
    checks.append(_check(
        "receipt_task_refs_valid", not unknown_tasks,
        f"receipts with unknown task: {unknown_tasks or 'none'}",
    ))

    missing_identity = [r.receipt_id for r in receipts
                       if not r.service_id or not r.replica_id]
    checks.append(_check(
        "receipt_identity_complete", not missing_identity,
        f"receipts missing service/replica identity: "
        f"{missing_identity or 'none'}",
    ))

    # -- 1. 卷归属: attribution + exclusive serialization ---------------
    attribution_errors: list[str] = []
    for r in receipts:
        task_spec = scenario.task_by_id(r.task_id) if r.task_id in coord.tasks else None
        if task_spec is None:
            continue
        if (r.volume_id != task_spec.volume_id
                or r.node_id != task_spec.node_id
                or r.service_id != task_spec.service_id
                or r.replica_id != task_spec.replica_id):
            attribution_errors.append(r.receipt_id)
    checks.append(_check(
        "volume_ownership_attribution", not attribution_errors,
        "every receipt attributes volume/node/service/replica to its task"
        + (f"; mismatches: {attribution_errors}" if attribution_errors else ""),
    ))

    overlap_violations: list[dict[str, Any]] = []
    by_volume: dict[str, list[Any]] = defaultdict(list)
    for op in backend.op_records:
        by_volume[op.volume_id].append(op)
    for vol, ops in by_volume.items():
        ops_sorted = sorted(ops, key=lambda o: o.started_at)
        for i in range(len(ops_sorted)):
            for j in range(i + 1, len(ops_sorted)):
                a, b = ops_sorted[i], ops_sorted[j]
                a_end = a.finished_at if a.finished_at is not None else a.complete_at
                b_end = b.finished_at if b.finished_at is not None else b.complete_at
                if _interval_overlap(a.started_at, a_end, b.started_at, b_end):
                    overlap_violations.append({
                        "volume": vol,
                        "op_a": a.op_id, "task_a": a.task_id,
                        "op_b": b.op_id, "task_b": b.task_id,
                        "interval_a": [a.started_at, a_end],
                        "interval_b": [b.started_at, b_end],
                    })
    checks.append(_check(
        "volume_remount_intervals_serialized", not overlap_violations,
        f"accepted remount operations per volume never overlap; "
        f"checked {len(backend.op_records)} ops across {len(by_volume)} volumes",
        violations=overlap_violations,
    ))

    leases_left = [
        vol for vol in scenario.volumes
        if backend.volume_holder(vol) is not None
    ]
    checks.append(_check(
        "all_volume_leases_released_at_settlement", not leases_left,
        f"volumes still leased after run: {leases_left or 'none'}",
    ))

    # Ownership chain per volume (ground truth from SUCCEEDED receipts).
    ownership: dict[str, list[dict[str, Any]]] = {}
    for vol in sorted(scenario.volumes):
        chain = []
        for r in sorted(
            (x for x in receipts if x.volume_id == vol
             and x.status == ReceiptStatus.SUCCEEDED),
            key=lambda x: (x.emitted_at, x.receipt_id),
        ):
            chain.append({
                "at": r.emitted_at,
                "task_id": r.task_id,
                "node_id": r.node_id,
                "service_id": r.service_id,
                "replica_id": r.replica_id,
                "receipt_id": r.receipt_id,
                "mount_token": r.mount_token,
            })
        ownership[vol] = chain

    # -- 2. Rate limit (accepted operations only) ------------------------
    rate_violations: list[dict[str, Any]] = []
    starts = sorted(o.started_at for o in backend.op_records)
    for t in starts:
        in_window = [s for s in starts if t - 60 < s <= t]
        if len(in_window) > scenario.mounts_per_minute:
            rate_violations.append({
                "at": t, "count": len(in_window),
                "limit": scenario.mounts_per_minute,
                "window_start": t - 60 + 1,
            })
    checks.append(_check(
        "mount_rate_quota_respected", not rate_violations,
        f"accepted mounts never exceed {scenario.mounts_per_minute}/min "
        f"in any sliding 60s window",
        violations=rate_violations[:5],
    ))

    # -- 3. Driver rolling order / readiness gating ---------------------
    driver_done = {
        e.message.split("node ")[1].split(" ")[0]: e.at
        for e in coord.events if e.kind == "driver_done"
    }
    order_ok = True
    order_detail = []
    prev = -1
    for node in scenario.nodes:
        done_at = driver_done.get(node.node_id)
        expected = scenario.expected_driver_done_at(node.node_id)
        ok = done_at == expected and done_at > prev
        order_ok &= ok
        order_detail.append({
            "node": node.node_id, "driver_done_at": done_at,
            "expected": expected,
        })
        if done_at is not None:
            prev = done_at
    checks.append(_check(
        "driver_rolling_order", order_ok,
        "driver jobs roll node-by-node in declared order with fixed step",
        timeline=order_detail,
    ))

    premature = []
    for r in receipts:
        if r.status != ReceiptStatus.ACCEPTED:
            continue
        spec = coord.tasks[r.task_id].spec
        if r.emitted_at < scenario.expected_driver_done_at(spec.node_id):
            premature.append(r.receipt_id)
    checks.append(_check(
        "mounts_after_driver_ready", not premature,
        "no mount attempt is dispatched before its node driver upgrade finishes"
        + (f"; early: {premature}" if premature else ""),
    ))

    # -- 4. Crash split grounded in receipts -----------------------------
    split_ok = True
    split_detail: dict[str, Any] = {"resume": [], "withdraw": []}
    crash_node = scenario.fault.crash_node
    crash_at = scenario.fault.crash_at
    if crash_node is not None:
        node_task_ids = {t.task_id for t in scenario.tasks_for_node(crash_node)}
        for d in coord.resume_queue:
            r = rindex.get(d.receipt_id or "")
            ok = (
                d.kind == DecisionKind.RESUME
                and r is not None
                and r.status == ReceiptStatus.SUCCEEDED
                and r.task_id == d.task_id
                and coord.tasks[d.task_id].state == TaskState.RESUMED
            )
            split_ok &= ok
            split_detail["resume"].append({
                "task_id": d.task_id, "at": d.at,
                "receipt_id": d.receipt_id, "grounded": ok,
                "reason": d.reason,
            })
        for d in coord.withdraw_queue:
            task = coord.tasks[d.task_id]
            ok = (
                d.kind == DecisionKind.WITHDRAW
                and task.success_receipt_id is None
                and task.state == TaskState.WITHDRAWN
            )
            split_ok &= ok
            split_detail["withdraw"].append({
                "task_id": d.task_id, "at": d.at,
                "receipt_id": d.receipt_id, "grounded": ok,
                "reason": d.reason,
            })
        partition = {d.task_id for d in coord.resume_queue} | {
            d.task_id for d in coord.withdraw_queue
        }
        split_ok &= partition == node_task_ids
        response_latency = max(
            [d.at for d in coord.resume_queue + coord.withdraw_queue]
            + [crash_at or 0]
        ) - (crash_at or 0)
        checks.append(_check(
            "crash_split_receipt_grounded", split_ok,
            f"all {len(node_task_ids)} tasks on {crash_node} partitioned into "
            f"{len(coord.resume_queue)} resume / {len(coord.withdraw_queue)} "
            f"withdraw; every resume cites a SUCCEEDED receipt and every "
            f"withdraw lacks one; decision latency {response_latency}s",
            **split_detail,
            response_latency_seconds=response_latency,
        ))
    else:
        checks.append(_check(
            "crash_split_receipt_grounded", True, "no crash scheduled",
        ))

    # -- 5. Service availability budget replay --------------------------
    budget_violations: list[dict[str, Any]] = []
    crash_at_eff = scenario.fault.crash_at
    crashed_replicas_by_service: dict[str, int] = Counter(
        r.service_id
        for r in scenario.replicas
        if crash_node is not None and r.node_id == crash_node
    )
    for op in backend.op_records:
        t = op.started_at
        down = (
            crashed_replicas_by_service.get(op.service_id, 0)
            if crash_at_eff is not None and t >= crash_at_eff
            else 0
        )
        active = 0
        for other in backend.op_records:
            if other.service_id != op.service_id:
                continue
            end = other.finished_at if other.finished_at is not None else other.complete_at
            if other.started_at <= t < end:
                active += 1
        svc = scenario.services[op.service_id]
        available_after = svc.replicas - down - active
        if available_after < svc.min_available:
            budget_violations.append({
                "at": t, "task_id": op.task_id, "service": op.service_id,
                "available_after_submit": available_after,
                "min_available": svc.min_available,
                "active_remounts": active, "crash_loss": down,
            })
    checks.append(_check(
        "service_budget_never_breached_at_admission", not budget_violations,
        "replaying every accepted submit, available instances stay at/above "
        "min_available (crash losses included)"
        + (f"; {len(budget_violations)} breach(es)" if budget_violations else ""),
        violations=budget_violations[:10],
        violation_count=len(budget_violations),
    ))

    # -- 6. Service gap timeline -----------------------------------------
    gap_rows = []
    peak_gap = 0
    breach_ticks: list[dict[str, Any]] = []
    for sample in coord.samples:
        for sid, avail in sample["services"].items():
            min_avail = scenario.services[sid].min_available
            gap = max(0, min_avail - avail)
            peak_gap = max(peak_gap, gap)
            if gap > 0:
                breach_ticks.append({
                    "at": sample["at"], "service": sid,
                    "available": avail, "min_available": min_avail, "gap": gap,
                })
    for sid in scenario.services:
        series = [s["services"][sid] for s in coord.samples]
        gap_rows.append({
            "service": sid,
            "replicas": scenario.services[sid].replicas,
            "min_available": scenario.services[sid].min_available,
            "min_seen_available": min(series) if series else None,
            "peak_gap": max(0, scenario.services[sid].min_available - (min(series) if series else 0)),
        })
    checks.append(_check(
        "service_gap_timeline_within_slo", peak_gap == 0,
        f"sampled availability every second; peak SLO gap = {peak_gap} replica"
        + ("" if peak_gap == 1 else "s")
        + (f"; {len(breach_ticks)} breach samples" if breach_ticks else " (no gap)"),
        per_service=gap_rows,
        breach_samples=breach_ticks[:20],
        peak_gap=peak_gap,
    ))

    # -- 7. Timing / metrics ---------------------------------------------
    status_counts = Counter(r.status.value for r in receipts)
    error_counts = Counter(r.error_code for r in receipts if r.error_code)
    last_effective = max(
        (r.emitted_at for r in receipts if r.status == ReceiptStatus.SUCCEEDED),
        default=None,
    )
    metrics = {
        "policy": coord.policy.name,
        "policy_label": coord.policy.label,
        "settled_at": coord.settled_at,
        "total_receipts": len(receipts),
        "accepted_receipts": status_counts.get("accepted", 0),
        "succeeded_receipts": status_counts.get("succeeded", 0),
        "failed_receipts": status_counts.get("failed", 0),
        "error_counts": dict(error_counts),
        "accepted_mount_operations": len(backend.op_records),
        "retry_decisions": coord.retry_count,
        "gate_hold_counts": dict(coord.hold_counts),
        "resume_count": len(coord.resume_queue),
        "withdraw_count": len(coord.withdraw_queue),
        "completed_tasks": sum(
            1 for t in coord.tasks.values()
            if t.state in (TaskState.MOUNTED, TaskState.RESUMED)
        ),
        "failed_final_tasks": sum(
            1 for t in coord.tasks.values() if t.state == TaskState.FAILED_FINAL
        ),
        "unfinished_committed_tasks": [
            t.task_id for t in coord.tasks.values()
            if t.state not in (
                TaskState.MOUNTED, TaskState.RESUMED, TaskState.WITHDRAWN
            )
        ],
        "total_tasks": len(coord.tasks),
        "terminal_task_counts": coord.terminal_counts(),
        "last_mount_effective_at": last_effective,
        "full_rollout_time": _full_rollout_time(coord),
        "driver_done_at": driver_done,
        "crash_at": scenario.fault.crash_at,
        "crash_response_latency_seconds": (
            max([d.at for d in coord.resume_queue + coord.withdraw_queue],
                default=scenario.fault.crash_at or 0)
            - (scenario.fault.crash_at or 0)
        ) if scenario.fault.crash_at is not None else None,
        "volume_busy_rejects": error_counts.get("VOLUME_BUSY", 0),
        "rate_limited_rejects": error_counts.get("RATE_LIMITED", 0),
        "node_lost_receipts": error_counts.get("NODE_LOST", 0),
        "budget_violation_count": len(budget_violations),
        "peak_service_gap": peak_gap,
        "volume_overlap_count": len(overlap_violations),
        "rate_violation_count": len(rate_violations),
    }

    return {
        "policy": coord.policy.name,
        "policy_label": coord.policy.label,
        "scenario": scenario.name,
        "passed": all(c["ok"] for c in checks),
        "checks": checks,
        "metrics": metrics,
        "ownership": ownership,
        "decisions": [d.to_dict() for d in coord.decisions],
        "events": [e.to_dict() for e in coord.events],
        "samples": coord.samples,
    }


# ---------------------------------------------------------------------------
# Comparison of the two queues under the same fault
# ---------------------------------------------------------------------------

def compare_queues(scenario: Optional[Scenario] = None) -> dict[str, Any]:
    scenario = scenario or build_canonical_scenario()
    runs: dict[str, dict[str, Any]] = {}
    coordinators: dict[str, UpgradeCoordinator] = {}
    for name in ("node_fifo", "joint"):
        coord = run_simulation(scenario, build_policy(name))
        coordinators[name] = coord
        runs[name] = verify_run(coord)

    fifo, joint = runs["node_fifo"], runs["joint"]
    mf, mj = fifo["metrics"], joint["metrics"]

    dimension_rows = [
        {
            "dimension": "卷归属 / 互斥",
            "node_fifo": {
                "ownership_attribution": _check_ok(fifo, "volume_ownership_attribution"),
                "interval_serialized": _check_ok(fifo, "volume_remount_intervals_serialized"),
                "volume_busy_rejects": mf["volume_busy_rejects"],
                "lease_leak": not _check_ok(fifo, "all_volume_leases_released_at_settlement"),
                "crash_split_grounded": _check_ok(fifo, "crash_split_receipt_grounded"),
            },
            "joint": {
                "ownership_attribution": _check_ok(joint, "volume_ownership_attribution"),
                "interval_serialized": _check_ok(joint, "volume_remount_intervals_serialized"),
                "volume_busy_rejects": mj["volume_busy_rejects"],
                "lease_leak": not _check_ok(joint, "all_volume_leases_released_at_settlement"),
                "crash_split_grounded": _check_ok(joint, "crash_split_receipt_grounded"),
            },
        },
        {
            "dimension": "服务缺口",
            "node_fifo": {
                "budget_violations": mf["budget_violation_count"],
                "peak_gap": mf["peak_service_gap"],
                "slo_check": _check_ok(fifo, "service_gap_timeline_within_slo"),
            },
            "joint": {
                "budget_violations": mj["budget_violation_count"],
                "peak_gap": mj["peak_service_gap"],
                "slo_check": _check_ok(joint, "service_gap_timeline_within_slo"),
            },
        },
        {
            "dimension": "升级时间",
            "node_fifo": {
                "full_rollout_time": mf["full_rollout_time"]
                if mf["full_rollout_time"] is not None else "未达成",
                "settled_at": mf["settled_at"],
                "last_effective_at": mf["last_mount_effective_at"],
                "completed_tasks": f'{mf["completed_tasks"]}/{mf["total_tasks"]}',
                "failed_final": mf["failed_final_tasks"],
                "retry_decisions": mf["retry_decisions"],
                "rate_rejects": mf["rate_limited_rejects"],
                "resume": mf["resume_count"],
                "withdraw": mf["withdraw_count"],
                "crash_latency": mf["crash_response_latency_seconds"],
            },
            "joint": {
                "full_rollout_time": mj["full_rollout_time"]
                if mj["full_rollout_time"] is not None else "未达成",
                "settled_at": mj["settled_at"],
                "last_effective_at": mj["last_mount_effective_at"],
                "completed_tasks": f'{mj["completed_tasks"]}/{mj["total_tasks"]}',
                "failed_final": mj["failed_final_tasks"],
                "retry_decisions": mj["retry_decisions"],
                "rate_rejects": mj["rate_limited_rejects"],
                "resume": mj["resume_count"],
                "withdraw": mj["withdraw_count"],
                "crash_latency": mj["crash_response_latency_seconds"],
            },
        },
    ]

    return {
        "scenario": scenario.name,
        "fault": {
            "crash_node": scenario.fault.crash_node,
            "crash_at": scenario.fault.crash_at,
            "transient_failures": {
                f"{k[0]}#attempt{k[1]}": v
                for k, v in scenario.fault.transient_failures.items()
            },
            "mounts_per_minute": scenario.mounts_per_minute,
            "mount_latency_seconds": scenario.mount_latency_seconds,
        },
        "runs": runs,
        "dimension_comparison": dimension_rows,
        "joint_all_checks_passed": joint["passed"],
        "fifo_all_checks_passed": fifo["passed"],
    }


def _check_ok(report: dict[str, Any], name: str) -> bool:
    for c in report["checks"]:
        if c["name"] == name:
            return c["ok"]
    return False


# ---------------------------------------------------------------------------
# Text rendering
# ---------------------------------------------------------------------------

def render_comparison(report: dict[str, Any]) -> str:
    lines: list[str] = []
    lines.append("=" * 78)
    lines.append(f"升级队列对照验证  scenario={report['scenario']}")
    f = report["fault"]
    lines.append(
        f"相同故障: 节点 {f['crash_node']} 于 t={f['crash_at']}s 掉线; "
        f"存储配额 {f['mounts_per_minute']} 挂载/分钟; "
        f"挂载时延 {f['mount_latency_seconds']}s"
    )
    lines.append("=" * 78)

    for row in report["dimension_comparison"]:
        lines.append("")
        lines.append(f"【{row['dimension']}】")
        lines.append(f"  {'指标':<28}{'FIFO 对照队列':<22}{'联合协调队列':<22}")
        keys = list(row["node_fifo"].keys())
        labels = {
            "ownership_attribution": "卷归属核对",
            "interval_serialized": "同卷重挂串行",
            "volume_busy_rejects": "VOLUME_BUSY 回执",
            "lease_leak": "租约泄漏",
            "crash_split_grounded": "故障分流有据",
            "budget_violations": "预算违规次数",
            "peak_gap": "服务缺口峰值(实例)",
            "slo_check": "SLO 时间线",
            "full_rollout_time": "全量完成时刻 t(s)",
            "settled_at": "仿真收尾 t(s)",
            "last_effective_at": "末次生效 t(s)",
            "completed_tasks": "完成任务数",
            "failed_final": "重试耗尽",
            "retry_decisions": "重试决策数",
            "rate_rejects": "限流拒绝回执",
            "resume": "续跑任务数",
            "withdraw": "撤回任务数",
            "crash_latency": "故障响应时延(s)",
        }
        for k in keys:
            vf = row["node_fifo"][k]
            vj = row["joint"][k]
            lines.append(
                f"  {labels.get(k, k):<28}{str(vf):<22}{str(vj):<22}"
            )

    lines.append("")
    lines.append("-" * 78)
    for name in ("node_fifo", "joint"):
        run = report["runs"][name]
        tag = "PASS" if run["passed"] else "FAIL(预期中的对照缺陷)"
        lines.append(
            f"队列 {run['policy_label']}: 全部硬性检查 {tag}"
        )
        for c in run["checks"]:
            mark = "✓" if c["ok"] else "✗"
            lines.append(f"  [{mark}] {c['name']}: {c['detail']}")
    lines.append("=" * 78)
    return "\n".join(lines)


def render_gantt(coord: UpgradeCoordinator, width: int = 70) -> str:
    """ASCII Gantt of accepted mount operations per volume.

    ``#`` = operation ending in SUCCEEDED, ``x`` = failed/killed operation,
    ``!`` = node-crash instant. Intervals come from backend op records.
    """
    ops = coord.backend.op_records
    if not ops:
        return ""
    crash_at = coord.scenario.fault.crash_at
    t_max = max(
        o.finished_at if o.finished_at is not None else o.complete_at
        for o in ops
    )
    horizon = max(t_max, crash_at or 0, 1)
    scale = width / horizon
    lines = ["挂载操作时间线（# 成功区间  x 失败/被掉线终止  ! 节点掉线 t=%s）"
             % (crash_at if crash_at is not None else "-")]
    for vol in sorted(coord.scenario.volumes):
        vops = [o for o in ops if o.volume_id == vol]
        if not vops:
            continue
        bar = [" "] * width
        for o in vops:
            end = o.finished_at if o.finished_at is not None else o.complete_at
            s = max(0, int(round(o.started_at * scale)))
            e = max(s + 1, int(round(end * scale)))
            ch = "#" if o.outcome == ReceiptStatus.SUCCEEDED else "x"
            for i in range(s, min(width, e)):
                bar[i] = ch
        if crash_at is not None:
            ci = min(width - 1, int(round(crash_at * scale)))
            if bar[ci] == " ":
                bar[ci] = "!"
        shared = "共享" if coord.scenario.volumes[vol].shared else "独占"
        lines.append(f"  {vol[:20]:<20}({shared}) |{''.join(bar)}|")
    tick_step = max(10, int(round(horizon / 7 / 5)) * 5)
    ticks = []
    for t in range(0, horizon + 1, tick_step):
        pos = int(round(t * scale))
        ticks.append((min(pos, width - 1), str(t)))
    axis = [" "] * width
    for pos, label in ticks:
        if pos + len(label) > width:
            continue  # would overflow the ruler
        for j, ch in enumerate(label):
            axis[pos + j] = ch
    lines.append(f"  {'time(s)':<20}  {''.join(axis).rstrip()}")
    return "\n".join(lines)


def render_demo(coord: UpgradeCoordinator) -> str:
    """Verbose Chinese trace of one joint-coordinator run."""
    lines: list[str] = []
    lines.append("=" * 78)
    lines.append(f"联合升级协调器演示  scenario={coord.scenario.name} "
                 f"policy={coord.policy.label}")
    lines.append("=" * 78)
    for e in coord.events:
        lines.append(f"t={e.at:>3}  {e.kind:<22} {e.message}")
    lines.append("")
    lines.append("-" * 78)
    lines.append("故障分流决策：")
    for d in coord.resume_queue:
        lines.append(f"  [续跑 RESUME] {d.task_id:<12} t={d.at} "
                     f"receipt={d.receipt_id}  {d.detail}")
    for d in coord.withdraw_queue:
        lines.append(f"  [撤回 WITHDRAW] {d.task_id:<12} t={d.at} "
                     f"reason={d.reason}  receipt={d.receipt_id}")
    lines.append("")
    lines.append("-" * 78)
    lines.append(render_gantt(coord))
    lines.append("")
    lines.append("卷归属（成功挂载回执链）：")
    report = verify_run(coord)
    for vol, chain in report["ownership"].items():
        if not chain:
            continue
        shared = "共享卷" if coord.scenario.volumes[vol].shared else "独占卷"
        lines.append(f"  {vol} ({shared}):")
        for h in chain:
            lines.append(
                f"    t={h['at']:>3}  {h['task_id']:<12} -> "
                f"{h['node_id']:<7} {h['service_id']:<12} {h['replica_id']:<8} "
                f"receipt={h['receipt_id']} token={h['mount_token']}"
            )
    lines.append("=" * 78)
    return "\n".join(lines)
