"""Upgrade queue strategies.

Two scheduling queues are replayed under the *same* scenario and fault script:

* :class:`NodeFifoQueue` -- the conventional node-rolling FIFO queue. Tasks
  are ordered by rolling sequence and dispatched as soon as their node driver
  is ready. It does not pre-judge volume occupancy, the per-minute mount
  quota or service availability; the storage backend rejects overlapping or
  over-quota attempts with real failure receipts and the generic retry path
  handles them. This is the control queue.

* :class:`JointCoordinatedQueue` -- the requested upgrade coordinator queue.
  Before every dispatch it jointly checks volume exclusive occupancy, the
  storage mount-rate window and the per-service available-instance budget
  (including capacity lost to a crashed node). Blocked candidates are skipped
  so later feasible work is not head-of-line blocked; the engine records
  gate-hold decisions.
"""
from __future__ import annotations

from typing import TYPE_CHECKING

from .model import TaskState

if TYPE_CHECKING:
    from .coordinator import UpgradeCoordinator
    from .model import MountTask


class QueuePolicy:
    name = "base"
    label = "基础队列"

    def admit(self, now: int, coord: "UpgradeCoordinator") -> None:
        raise NotImplementedError


class NodeFifoQueue(QueuePolicy):
    """Control queue: strict rolling-sequence FIFO, no joint admission gates."""

    name = "node_fifo"
    label = "节点滚动 FIFO 队列（对照）"

    def admit(self, now: int, coord: "UpgradeCoordinator") -> None:
        ready = [t for t in coord.tasks.values() if t.state == TaskState.READY]
        ordered = sorted(ready, key=lambda t: t.spec.seq)
        cap = coord.scenario.max_concurrent_admits
        for task in ordered[:cap]:
            # The baseline trusts queue order; storage-side enforcement still
            # emits authoritative rejection receipts for conflicts/quota.
            coord.submit_task(task, now)


class JointCoordinatedQueue(QueuePolicy):
    """Coordinated queue: joint volume / rate / service-budget admission."""

    name = "joint"
    label = "联合协调队列（卷占用 + 限流 + 服务可用实例）"

    def admit(self, now: int, coord: "UpgradeCoordinator") -> None:
        ready = [t for t in coord.tasks.values() if t.state == TaskState.READY]
        ordered = sorted(
            ready,
            key=lambda t: (
                coord.scenario.services[t.spec.service_id].priority,
                0 if coord.scenario.volumes[t.spec.volume_id].shared else 1,
                t.spec.seq,
            ),
        )
        cap = coord.scenario.max_concurrent_admits
        dispatched = 0
        for task in ordered:
            if dispatched >= cap:
                break
            reason = coord.gate_reason(task, now)
            if reason is not None:
                coord.record_hold(task, now, reason)
                continue
            coord.submit_task(task, now)
            dispatched += 1
