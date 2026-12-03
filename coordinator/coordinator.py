"""Upgrade coordinator engine.

The engine is receipt-driven and time-stepped. Each virtual second it:

1. lets the storage backend complete due mount operations and drains the
   new receipts;
2. injects the scheduled node crash (backend emits NODE_LOST receipts for
   in-flight mounts) and runs the resume/withdraw split;
3. advances the sequential rolling driver-upgrade queue, promoting tasks
   whose node driver is ready;
4. promotes due retry timers;
5. asks the configured :class:`~coordinator.queues.QueuePolicy` to admit
   tasks; the joint policy's gates combine retry state, volume occupancy,
   the per-minute mount quota and per-service available instances.

The crash split is deliberately receipt-grounded:

* a task with a terminal SUCCEEDED receipt is **effective** ->
  :class:`DecisionKind.RESUME` (续跑): the upgrade step is preserved and the
  rollout continues past it;
* every other task on the crashed node (still queued, in backoff, or killed
  in flight with NODE_LOST) gets :class:`DecisionKind.WITHDRAW` (撤回): the
  pending intent is cancelled and its reservations are released by the
  backend receipt path.
"""
from __future__ import annotations

from collections import Counter
from dataclasses import dataclass, field
from typing import Optional

from .model import (
    NODE_FAILURES,
    Decision,
    DecisionKind,
    MountTask,
    ReceiptStatus,
    TaskState,
    TimelineEvent,
)
from .queues import JointCoordinatedQueue, NodeFifoQueue, QueuePolicy
from .scenario import Scenario
from .storage import MountBackend

TERMINAL_STATES = {
    TaskState.MOUNTED,
    TaskState.RESUMED,
    TaskState.WITHDRAWN,
    TaskState.FAILED_FINAL,
}


@dataclass
class DriverJob:
    node_id: str
    state: str = "pending"          # pending | running | done
    started_at: Optional[int] = None
    finished_at: Optional[int] = None


class UpgradeCoordinator:
    def __init__(
        self,
        scenario: Scenario,
        policy: Optional[QueuePolicy] = None,
        backend: Optional[MountBackend] = None,
    ) -> None:
        self.scenario = scenario
        self.policy: QueuePolicy = policy or JointCoordinatedQueue()
        self.backend = backend or MountBackend(
            mounts_per_minute=scenario.mounts_per_minute,
            mount_latency_seconds=scenario.mount_latency_seconds,
            fault=scenario.fault,
        )
        self.tasks: dict[str, MountTask] = {
            spec.task_id: MountTask(spec=spec) for spec in scenario.tasks
        }
        self.driver_jobs: list[DriverJob] = [
            DriverJob(node_id=n.node_id) for n in scenario.nodes
        ]
        self.crashed_nodes: set[str] = set()

        self.decisions: list[Decision] = []
        self.events: list[TimelineEvent] = []
        self.resume_queue: list[Decision] = []
        self.withdraw_queue: list[Decision] = []
        self.samples: list[dict] = []

        self.hold_counts: Counter[str] = Counter()
        self.retry_count = 0
        self.failure_receipt_count = 0
        self.crash_handled = False
        self.settled_at: Optional[int] = None
        self._last_hold_reason: dict[str, str] = {}

    # ------------------------------------------------------------------
    # Event log helpers
    # ------------------------------------------------------------------

    def _event(
        self,
        now: int,
        kind: str,
        message: str,
        task_id: Optional[str] = None,
        receipt_id: Optional[str] = None,
    ) -> None:
        self.events.append(
            TimelineEvent(
                at=now, kind=kind, message=message,
                task_id=task_id, receipt_id=receipt_id,
            )
        )

    # ------------------------------------------------------------------
    # Main loop
    # ------------------------------------------------------------------

    def run(self, until: Optional[int] = None) -> "UpgradeCoordinator":
        horizon = self.scenario.horizon if until is None else until
        for now in range(0, horizon + 1):
            self.tick(now)
            if self._is_settled(now):
                self.settled_at = now
                break
        if self.settled_at is None:
            self.settled_at = horizon
        return self

    def _is_settled(self, now: int) -> bool:
        if not all(j.state == "done" for j in self.driver_jobs):
            return False
        if self.scenario.fault.crash_at is not None and not self.crash_handled:
            return False
        return all(t.state in TERMINAL_STATES for t in self.tasks.values())

    def tick(self, now: int) -> None:
        # 1. Storage completions (includes scripted transient failures).
        for receipt in self.backend.tick(now):
            self._on_receipt(receipt, now)

        # 2. Scheduled node crash -> resume/withdraw split.
        crash = self.scenario.fault
        if (
            crash.crash_at is not None
            and crash.crash_node is not None
            and now == crash.crash_at
            and not self.crash_handled
        ):
            self.handle_node_crash(crash.crash_node, now)

        # 3. Rolling driver-upgrade queue.
        self._advance_drivers(now)

        # 4. Retry timers become ready.
        for task in self.tasks.values():
            if task.state == TaskState.BACKOFF and task.backoff_until <= now:
                task.state = TaskState.READY
                task.log(now, "backoff elapsed -> ready for retry")
                self._event(now, "retry_ready",
                            f"{task.task_id} backoff elapsed, re-queued",
                            task_id=task.task_id)

        # 5. Policy admission (joint gates live in gate_reason).
        self.policy.admit(now, self)

        # 6. Availability sample for the service-gap verification.
        self.samples.append(self._sample(now))

    # ------------------------------------------------------------------
    # Driver queue
    # ------------------------------------------------------------------

    def _advance_drivers(self, now: int) -> None:
        running = next((j for j in self.driver_jobs if j.state == "running"), None)
        if running is not None:
            node = self.scenario.node(running.node_id)
            assert running.started_at is not None
            if now - running.started_at >= node.driver_step_seconds:
                running.state = "done"
                running.finished_at = now
                self._event(
                    now, "driver_done",
                    f"node {running.node_id} driver upgraded "
                    f"{node.driver_from} -> {node.driver_to}",
                )
                for spec in self.scenario.tasks_for_node(running.node_id):
                    task = self.tasks[spec.task_id]
                    if task.state == TaskState.PENDING:
                        task.state = TaskState.READY
                        task.log(now, f"driver ready ({node.driver_to}) -> ready")
                # Chain the next rolling driver job in the same tick so the
                # rolling schedule is exactly order * step.
                running = None
        if running is None:
            nxt = next((j for j in self.driver_jobs if j.state == "pending"), None)
            if nxt is not None:
                nxt.state = "running"
                nxt.started_at = now
                node = self.scenario.node(nxt.node_id)
                self._event(
                    now, "driver_start",
                    f"node {nxt.node_id} driver upgrade started "
                    f"({node.driver_step_seconds}s rolling step)",
                )

    # ------------------------------------------------------------------
    # Receipt handling
    # ------------------------------------------------------------------

    def handle_receipt(self, receipt) -> None:  # pragma: no cover - thin API
        """Public entry point for externally injected receipts."""
        self._on_receipt(receipt, receipt.emitted_at)

    def _on_receipt(self, receipt, now: int) -> None:
        task = self.tasks.get(receipt.task_id)
        if task is None:
            self._event(now, "receipt_unknown",
                        f"receipt {receipt.receipt_id} for unknown task "
                        f"{receipt.task_id}",
                        receipt_id=receipt.receipt_id)
            return

        task.last_receipt_id = receipt.receipt_id

        if receipt.status == ReceiptStatus.ACCEPTED:
            task.acceptance_receipt_id = receipt.receipt_id
            task.state = TaskState.SUBMITTED
            task.submitted_at = receipt.emitted_at
            task.log(now, f"accepted attempt {receipt.attempt} "
                          f"receipt={receipt.receipt_id}")
            self._event(now, "mount_accepted",
                        f"{task.task_id} attempt {receipt.attempt} accepted "
                        f"on {receipt.node_id} vol {receipt.volume_id}",
                        task_id=task.task_id, receipt_id=receipt.receipt_id)
            return

        if receipt.status == ReceiptStatus.SUCCEEDED:
            task.success_receipt_id = receipt.receipt_id
            task.state = TaskState.MOUNTED
            task.mounted_at = receipt.emitted_at
            task.log(now, f"mount effective receipt={receipt.receipt_id} "
                          f"token={receipt.mount_token}")
            self._event(
                now, "mount_effective",
                f"{task.task_id} mount effective on {receipt.node_id} "
                f"vol {receipt.volume_id} receipt={receipt.receipt_id} "
                f"token={receipt.mount_token}",
                task_id=task.task_id, receipt_id=receipt.receipt_id,
            )
            return

        # FAILED terminal (or immediate rejection) receipt.
        self.failure_receipt_count += 1
        task.last_error = receipt.error_code
        task.log(now, f"attempt {receipt.attempt} failed: "
                      f"{receipt.error_code} receipt={receipt.receipt_id}")
        self._event(
            now, "mount_failed",
            f"{task.task_id} attempt {receipt.attempt} failed "
            f"{receipt.error_code}: {receipt.detail}",
            task_id=task.task_id, receipt_id=receipt.receipt_id,
        )

        if receipt.error_code in NODE_FAILURES:
            # The crash split owns this task; never blind-retry on a dead node.
            return

        if task.attempts >= self.scenario.max_attempts:
            task.state = TaskState.FAILED_FINAL
            self.decisions.append(Decision(
                kind=DecisionKind.RETRY,
                task_id=task.task_id,
                at=now,
                reason="max_attempts_exhausted",
                receipt_id=receipt.receipt_id,
                attempt=task.attempts,
                detail=f"gave up after {task.attempts} attempts "
                       f"(last error {receipt.error_code})",
            ))
            return

        delay = min(
            self.scenario.backoff_base_seconds * (2 ** (task.attempts - 1)),
            self.scenario.backoff_cap_seconds,
        )
        task.state = TaskState.BACKOFF
        task.backoff_until = now + delay
        self.retry_count += 1
        self.decisions.append(Decision(
            kind=DecisionKind.RETRY,
            task_id=task.task_id,
            at=now,
            reason=f"transient_{receipt.error_code}_retry_backoff",
            receipt_id=receipt.receipt_id,
            attempt=task.attempts,
            backoff_seconds=delay,
            detail=f"retry {task.attempts + 1} after {delay}s backoff",
        ))
        self._event(now, "retry_scheduled",
                    f"{task.task_id} retry #{task.attempts + 1} in {delay}s "
                    f"(error={receipt.error_code})",
                    task_id=task.task_id, receipt_id=receipt.receipt_id)

    # ------------------------------------------------------------------
    # Admission gates (joint judgment)
    # ------------------------------------------------------------------

    def service_inflight(self, service_id: str) -> int:
        """Remount operations currently live for a service (replica down)."""
        return sum(
            1
            for t in self.tasks.values()
            if t.spec.service_id == service_id
            and t.state == TaskState.SUBMITTED
        )

    def crashed_replica_count(self, service_id: str) -> int:
        return sum(
            1
            for r in self.scenario.replicas
            if r.service_id == service_id and r.node_id in self.crashed_nodes
        )

    def available_count(self, service_id: str) -> int:
        spec = self.scenario.services[service_id]
        down = self.crashed_replica_count(service_id)
        remounting = self.service_inflight(service_id)
        return spec.replicas - down - remounting

    def gate_reason(self, task: MountTask, now: int) -> Optional[str]:
        """Return a non-None reason if the joint coordinator must hold task."""
        if task.spec.node_id in self.crashed_nodes:
            return "target_node_crashed"

        # 1. Volume occupancy: the storage backend's exclusive lease is the
        #    ground truth and is released by terminal receipts/crash.
        if self.backend.volume_holder(task.spec.volume_id) is not None:
            return "volume_occupied"

        # 2. Storage-side mounts/minute quota.
        if self.backend.rate_remaining(now) <= 0:
            return "mount_rate_quota"

        # 3. Service available-instance budget, including crash losses.
        svc = self.scenario.services[task.spec.service_id]
        inflight = self.service_inflight(task.spec.service_id)
        down = self.crashed_replica_count(task.spec.service_id)
        if inflight + 1 + down > svc.max_unavailable:
            return "service_availability_budget"

        return None

    def record_hold(self, task: MountTask, now: int, reason: str) -> None:
        # Count a hold *episode* (reason transition) rather than every tick
        # the task is evaluated and deferred.
        if self._last_hold_reason.get(task.task_id) == reason:
            return
        self._last_hold_reason[task.task_id] = reason
        self.hold_counts[reason] += 1
        self.decisions.append(Decision(
            kind=DecisionKind.GATE_HOLD,
            task_id=task.task_id,
            at=now,
            reason=reason,
            detail=self._hold_detail(task, reason, now),
        ))

    def _hold_detail(self, task: MountTask, reason: str, now: int) -> str:
        if reason == "volume_occupied":
            holder = self.backend.volume_holder(task.spec.volume_id)
            return (f"volume {task.spec.volume_id} held by op {holder}; "
                    f"serialize remount")
        if reason == "mount_rate_quota":
            return (f"mount quota {self.scenario.mounts_per_minute}/min "
                    f"exhausted at t={now}; wait for sliding window")
        if reason == "service_availability_budget":
            svc = self.scenario.services[task.spec.service_id]
            return (f"{task.spec.service_id} available="
                    f"{self.available_count(task.spec.service_id)} "
                    f"min_available={svc.min_available} "
                    f"max_unavailable={svc.max_unavailable} "
                    f"(crashed_loss={self.crashed_replica_count(svc.service_id)}, "
                    f"inflight={self.service_inflight(svc.service_id)})")
        return reason

    def submit_task(self, task: MountTask, now: int) -> None:
        task.attempts += 1
        receipt = self.backend.submit(task.spec, task.attempts, now)
        self._on_receipt(receipt, now)

    # ------------------------------------------------------------------
    # Node crash: the resume / withdraw split
    # ------------------------------------------------------------------

    def handle_node_crash(self, node_id: str, now: int) -> None:
        if node_id in self.crashed_nodes:
            return
        self.crashed_nodes.add(node_id)
        self._event(
            now, "node_crash",
            f"node {node_id} went offline at t={now}; classifying its "
            f"{len(self.scenario.tasks_for_node(node_id))} upgrade tasks "
            f"by mount receipts",
            task_id=None,
        )

        # Backend terminates in-flight operations with NODE_LOST receipts and
        # releases their volume leases; already-completed mounts keep success.
        for receipt in self.backend.crash_node(node_id, now):
            self._on_receipt(receipt, now)

        for spec in self.scenario.tasks_for_node(node_id):
            task = self.tasks[spec.task_id]
            if task.state in (TaskState.RESUMED, TaskState.WITHDRAWN):
                continue

            if task.success_receipt_id is not None:
                # --- 续跑: a real SUCCEEDED receipt proves the mount is live.
                task.state = TaskState.RESUMED
                task.resume_receipt_id = task.success_receipt_id
                decision = Decision(
                    kind=DecisionKind.RESUME,
                    task_id=task.task_id,
                    at=now,
                    reason="effective_mount_receipt",
                    receipt_id=task.success_receipt_id,
                    attempt=task.attempts,
                    detail=(
                        f"mount already effective per receipt "
                        f"{task.success_receipt_id} (token "
                        f"{self._token_of(task.success_receipt_id)}); "
                        f"preserve progress and continue rollout"
                    ),
                )
                self.resume_queue.append(decision)
                self.decisions.append(decision)
                self._event(
                    now, "resume",
                    f"续跑 RESUME {task.task_id}: effective mount backed by "
                    f"receipt {task.success_receipt_id}; continue upgrade",
                    task_id=task.task_id,
                    receipt_id=task.success_receipt_id,
                )
            else:
                # --- 撤回: no effective receipt; cancel the pending intent.
                lost_receipt = (
                    task.last_receipt_id
                    if task.last_error in NODE_FAILURES
                    else None
                )
                if task.last_error == "NODE_LOST":
                    reason = "inflight_mount_lost_no_effective_receipt"
                elif task.state == TaskState.BACKOFF:
                    reason = "retry_pending_when_node_lost"
                elif task.state == TaskState.SUBMITTED:
                    reason = "mount_in_flight_without_completion_receipt"
                else:
                    reason = "still_queued_before_mount_effective"
                task.state = TaskState.WITHDRAWN
                task.withdraw_reason = reason
                decision = Decision(
                    kind=DecisionKind.WITHDRAW,
                    task_id=task.task_id,
                    at=now,
                    reason=reason,
                    receipt_id=lost_receipt,
                    attempt=task.attempts,
                    detail=(
                        f"withdraw upgrade intent for {task.task_id} on dead "
                        f"node {node_id}; no SUCCEEDED mount receipt; "
                        f"reason={reason}; reservations released"
                    ),
                )
                self.withdraw_queue.append(decision)
                self.decisions.append(decision)
                self._event(
                    now, "withdraw",
                    f"撤回 WITHDRAW {task.task_id}: {reason}; cancel queued "
                    f"mount and release reservations",
                    task_id=task.task_id,
                    receipt_id=lost_receipt,
                )

        self.crash_handled = True
        self._event(
            now, "crash_split_complete",
            f"crash split: {len(self.resume_queue)} resume, "
            f"{len(self.withdraw_queue)} withdraw decisions for {node_id}",
        )

    def _token_of(self, receipt_id: str) -> Optional[str]:
        for r in self.backend.receipts:
            if r.receipt_id == receipt_id:
                return r.mount_token
        return None

    # ------------------------------------------------------------------
    # Sampling / metrics
    # ------------------------------------------------------------------

    def _sample(self, now: int) -> dict:
        return {
            "at": now,
            "services": {
                sid: self.available_count(sid)
                for sid in self.scenario.services
            },
            "crashed_nodes": sorted(self.crashed_nodes),
            "submitted": sorted(
                t.task_id for t in self.tasks.values()
                if t.state == TaskState.SUBMITTED
            ),
        }

    def terminal_counts(self) -> dict[str, int]:
        counts: Counter[str] = Counter(t.state.value for t in self.tasks.values())
        return dict(counts)


def run_simulation(
    scenario: Scenario, policy: Optional[QueuePolicy] = None
) -> UpgradeCoordinator:
    """Convenience entry point: build a coordinator and run to settlement."""
    coord = UpgradeCoordinator(scenario, policy=policy)
    coord.run()
    return coord


def build_policy(name: str) -> QueuePolicy:
    if name == "joint":
        return JointCoordinatedQueue()
    if name == "node_fifo":
        return NodeFifoQueue()
    raise ValueError(f"unknown queue policy: {name!r}")
