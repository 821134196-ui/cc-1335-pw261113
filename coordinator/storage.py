"""Simulated storage/mount endpoint.

This is the *real* side of the contract for the coordinator:

* it enforces a sliding-window mount quota (mounts per minute);
* it enforces exclusive remount occupancy per volume (two remount operations
  for the same shared volume may not overlap);
* it generates immutable :class:`MountReceipt` objects with unique ids and
  lease/mount tokens;
* it can inject scripted transient failures and a node crash, in which
  in-flight mounts are terminated with ``NODE_LOST`` receipts while mounts
  that already completed keep their success receipts.

The coordinator never fakes a receipt: every effectiveness claim traces to
a receipt in :attr:`MountBackend.receipts`.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional

from .clock import IdGenerator, SlidingWindow
from .model import (
    ERR_NODE_DOWN,
    ERR_NODE_LOST,
    ERR_RATE_LIMITED,
    ERR_VOLUME_BUSY,
    MountReceipt,
    ReceiptStatus,
    MountTaskSpec,
)


@dataclass(frozen=True)
class FaultScript:
    """Deterministic fault injection shared by every queue under comparison."""

    crash_node: Optional[str] = None
    crash_at: Optional[int] = None
    # (task_id, attempt_number) -> error code for a failed completion
    transient_failures: dict[tuple[str, int], str] = field(default_factory=dict)
    latency_overrides: dict[str, int] = field(default_factory=dict)

    def failure_for(self, task_id: str, attempt: int) -> Optional[str]:
        return self.transient_failures.get((task_id, attempt))


@dataclass
class OpRecord:
    op_id: str
    task_id: str
    attempt: int
    volume_id: str
    node_id: str
    service_id: str
    replica_id: str
    started_at: int
    complete_at: int
    finished_at: Optional[int] = None
    outcome: Optional[ReceiptStatus] = None
    error_code: Optional[str] = None


class MountBackend:
    def __init__(
        self,
        mounts_per_minute: int = 10,
        mount_latency_seconds: int = 6,
        fault: Optional[FaultScript] = None,
        window_seconds: int = 60,
    ) -> None:
        self.mounts_per_minute = mounts_per_minute
        self.mount_latency_seconds = mount_latency_seconds
        self.fault = fault or FaultScript()
        self.rate_window = SlidingWindow(mounts_per_minute, window_seconds)
        self.receipts: list[MountReceipt] = []
        self.op_records: list[OpRecord] = []
        self.crashed_nodes: set[str] = set()
        self._receipt_ids = IdGenerator("rcp")
        self._op_ids = IdGenerator("op")
        self._token_ids = IdGenerator("mnt")
        # active op_id per volume (exclusive remount lease)
        self._volume_lease: dict[str, str] = {}
        self._active_ops: dict[str, OpRecord] = {}

    # ------------------------------------------------------------------
    # Receipt construction
    # ------------------------------------------------------------------

    def _emit(self, receipt: MountReceipt) -> MountReceipt:
        self.receipts.append(receipt)
        return receipt

    def _receipt(
        self,
        op_like: MountTaskSpec | OpRecord,
        attempt: int,
        status: ReceiptStatus,
        at: int,
        *,
        requested_at: Optional[int] = None,
        mount_token: Optional[str] = None,
        error_code: Optional[str] = None,
        detail: str = "",
    ) -> MountReceipt:
        return MountReceipt(
            receipt_id=self._receipt_ids.next(),
            task_id=op_like.task_id,
            attempt=attempt,
            status=status,
            volume_id=op_like.volume_id,
            node_id=op_like.node_id,
            service_id=op_like.service_id,
            replica_id=op_like.replica_id,
            requested_at=at if requested_at is None else requested_at,
            emitted_at=at,
            mount_token=mount_token,
            error_code=error_code,
            detail=detail,
        )

    def _latency_for(self, task_id: str) -> int:
        return self.fault.latency_overrides.get(
            task_id, self.mount_latency_seconds
        )

    # ------------------------------------------------------------------
    # Submission
    # ------------------------------------------------------------------

    def rate_remaining(self, now: int) -> int:
        return self.rate_window.remaining(now)

    def volume_holder(self, volume_id: str) -> Optional[str]:
        op_id = self._volume_lease.get(volume_id)
        if op_id is None:
            return None
        if op_id in self._active_ops:
            return op_id
        # stale lease (should not happen); clean defensively
        self._volume_lease.pop(volume_id, None)
        return None

    def submit(self, spec: MountTaskSpec, attempt: int, now: int) -> MountReceipt:
        """Accept or immediately reject one mount attempt.

        An accepted attempt creates an in-flight operation whose terminal
        receipt is produced by :meth:`tick` (or :meth:`crash_node`).
        """
        if spec.node_id in self.crashed_nodes:
            return self._emit(
                self._receipt(
                    spec,
                    attempt,
                    ReceiptStatus.FAILED,
                    now,
                    error_code=ERR_NODE_DOWN,
                    detail=f"node {spec.node_id} is crashed; mount rejected",
                )
            )

        if self.rate_window.remaining(now) <= 0:
            return self._emit(
                self._receipt(
                    spec,
                    attempt,
                    ReceiptStatus.FAILED,
                    now,
                    error_code=ERR_RATE_LIMITED,
                    detail=(
                        f"storage quota {self.mounts_per_minute} mounts/min "
                        f"exhausted at t={now}"
                    ),
                )
            )

        holder = self.volume_holder(spec.volume_id)
        if holder is not None:
            holder_op = self._active_ops[holder]
            return self._emit(
                self._receipt(
                    spec,
                    attempt,
                    ReceiptStatus.FAILED,
                    now,
                    error_code=ERR_VOLUME_BUSY,
                    detail=(
                        f"volume {spec.volume_id} remount already in flight "
                        f"(op {holder}, task {holder_op.task_id})"
                    ),
                )
            )

        # All storage-side gates pass: reserve quota and exclusive volume lease.
        self.rate_window.try_acquire(now)
        latency = self._latency_for(spec.task_id)
        op_id = self._op_ids.next()
        op = OpRecord(
            op_id=op_id,
            task_id=spec.task_id,
            attempt=attempt,
            volume_id=spec.volume_id,
            node_id=spec.node_id,
            service_id=spec.service_id,
            replica_id=spec.replica_id,
            started_at=now,
            complete_at=now + latency,
        )
        self._active_ops[op_id] = op
        self._volume_lease[spec.volume_id] = op_id
        self.op_records.append(op)

        return self._emit(
            self._receipt(
                spec,
                attempt,
                ReceiptStatus.ACCEPTED,
                now,
                detail=f"mount operation {op_id} accepted; latency={latency}s",
            )
        )

    # ------------------------------------------------------------------
    # Time advancement and fault injection
    # ------------------------------------------------------------------

    def _finalize(self, op: OpRecord, now: int, error_code: Optional[str]) -> MountReceipt:
        op.finished_at = now
        self._active_ops.pop(op.op_id, None)
        if self._volume_lease.get(op.volume_id) == op.op_id:
            self._volume_lease.pop(op.volume_id, None)

        if error_code is None:
            op.outcome = ReceiptStatus.SUCCEEDED
            token = self._token_ids.next()
            receipt = self._receipt(
                op,
                op.attempt,
                ReceiptStatus.SUCCEEDED,
                now,
                requested_at=op.started_at,
                mount_token=token,
                detail=f"mount effective (op {op.op_id}, token {token})",
            )
        else:
            op.outcome = ReceiptStatus.FAILED
            op.error_code = error_code
            receipt = self._receipt(
                op,
                op.attempt,
                ReceiptStatus.FAILED,
                now,
                requested_at=op.started_at,
                error_code=error_code,
                detail=f"mount failed (op {op.op_id}): {error_code}",
            )
        return self._emit(receipt)

    def tick(self, now: int) -> list[MountReceipt]:
        """Complete operations whose latency has elapsed."""
        finals: list[MountReceipt] = []
        due = [
            op
            for op in list(self._active_ops.values())
            if op.complete_at <= now
        ]
        for op in due:
            fail_code = self.fault.failure_for(op.task_id, op.attempt)
            finals.append(self._finalize(op, now, fail_code))
        return finals

    def crash_node(self, node_id: str, now: int) -> list[MountReceipt]:
        """Inject a node crash.

        Operations that already completed keep their SUCCEEDED receipts (they
        were emitted by :meth:`tick` earlier). Every still-active operation on
        the node is terminated with a ``NODE_LOST`` failed receipt and its
        volume lease is released.
        """
        self.crashed_nodes.add(node_id)
        killed: list[MountReceipt] = []
        for op in list(self._active_ops.values()):
            if op.node_id != node_id:
                continue
            killed.append(self._finalize(op, now, ERR_NODE_LOST))
        return killed

    # ------------------------------------------------------------------
    # Introspection for verification
    # ------------------------------------------------------------------

    def successful_receipts(self, task_id: Optional[str] = None) -> list[MountReceipt]:
        out = [r for r in self.receipts if r.status == ReceiptStatus.SUCCEEDED]
        if task_id is not None:
            out = [r for r in out if r.task_id == task_id]
        return out

    def receipts_for_task(self, task_id: str) -> list[MountReceipt]:
        return [r for r in self.receipts if r.task_id == task_id]

    def active_operations(self) -> list[OpRecord]:
        return list(self._active_ops.values())
