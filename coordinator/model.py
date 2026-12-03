"""Domain model for the rolling-driver upgrade coordinator.

All time values are integer virtual seconds so every run is deterministic.
The coordinator never invents success: every state transition that claims a
mount is effective must be backed by a :class:`MountReceipt` produced by the
storage backend.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Optional


# ---------------------------------------------------------------------------
# Enums
# ---------------------------------------------------------------------------

class NodeState(str, Enum):
    UP = "up"
    CRASHED = "crashed"
    RECOVERED = "recovered"


class TaskState(str, Enum):
    """Lifecycle of one (replica, volume) remount task."""

    PENDING = "pending"        # created, driver upgrade not finished yet
    READY = "ready"            # driver ready; waiting for an admission gate
    BACKOFF = "backoff"        # a failed attempt; waiting for retry timer
    SUBMITTED = "submitted"    # acceptance receipt seen; mount operation live
    MOUNTED = "mounted"        # terminal SUCCEEDED receipt seen (effective)
    RESUMED = "resumed"        # crash split: effective receipt -> continue
    WITHDRAWN = "withdrawn"    # crash split: no effective receipt -> withdraw
    FAILED_FINAL = "failed_final"  # retries exhausted


class ReceiptStatus(str, Enum):
    ACCEPTED = "accepted"      # storage accepted the mount request
    SUCCEEDED = "succeeded"    # mount is effective
    FAILED = "failed"          # mount attempt failed (see error_code)


# Failure codes produced by the (simulated) storage side.
ERR_STORAGE_BUSY = "STORAGE_BUSY"          # transient: retry
ERR_MOUNT_TIMEOUT = "MOUNT_TIMEOUT"        # transient: retry
ERR_VOLUME_BUSY = "VOLUME_BUSY"            # same-volume remount overlap
ERR_RATE_LIMITED = "RATE_LIMITED"          # mounts/min quota exhausted
ERR_NODE_LOST = "NODE_LOST"                # node crashed while mount in flight
ERR_NODE_DOWN = "NODE_DOWN"                # submit targeted a crashed node

TRANSIENT_ERRORS = {
    ERR_STORAGE_BUSY,
    ERR_MOUNT_TIMEOUT,
    ERR_VOLUME_BUSY,
    ERR_RATE_LIMITED,
}

# Errors that must never be retried blindly: the target node is gone and the
# crash-handling split owns the decision.
NODE_FAILURES = {ERR_NODE_LOST, ERR_NODE_DOWN}


class DecisionKind(str, Enum):
    RETRY = "retry"
    RESUME = "resume"        # 续跑: mount already effective
    WITHDRAW = "withdraw"    # 撤回: still queued / never effective
    GATE_HOLD = "gate_hold"  # admission deferred by a joint gate


# ---------------------------------------------------------------------------
# Topology
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class NodeSpec:
    node_id: str
    order: int                       # rolling order (0-based)
    driver_from: str = "driver-26.10"
    driver_to: str = "driver-26.11"
    driver_step_seconds: int = 6     # duration of the driver upgrade job


@dataclass(frozen=True)
class ServiceSpec:
    service_id: str
    priority: int                    # lower = more critical (scheduling rank)
    replicas: int
    min_available: int               # SLO floor; max_unavailable = replicas - min
    max_unavailable: int = 0         # derived when 0

    def __post_init__(self) -> None:
        if self.max_unavailable == 0:
            object.__setattr__(
                self, "max_unavailable", self.replicas - self.min_available
            )
        if self.max_unavailable < 1:
            # A service with no disruption budget still gets one in-flight
            # remount slot; the SLO floor is enforced against crash losses too.
            object.__setattr__(self, "max_unavailable", 1)


@dataclass(frozen=True)
class ReplicaSpec:
    replica_id: str
    service_id: str
    node_id: str


@dataclass(frozen=True)
class VolumeSpec:
    volume_id: str
    shared: bool = False             # used by >1 replica (possibly across nodes)


@dataclass(frozen=True)
class MountTaskSpec:
    """One required remount: one replica re-mounting one volume."""

    task_id: str
    replica_id: str
    service_id: str
    node_id: str
    volume_id: str
    seq: int                         # global deterministic ordering key


# ---------------------------------------------------------------------------
# Receipts and runtime state
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class MountReceipt:
    """A real receipt emitted by the mount backend for one attempt.

    The coordinator treats receipts as the only ground truth for whether a
    mount is effective. Receipt ids and lease tokens are unique and are used
    by the ownership verification.
    """

    receipt_id: str
    task_id: str
    attempt: int
    status: ReceiptStatus
    volume_id: str
    node_id: str
    service_id: str
    replica_id: str
    requested_at: int
    emitted_at: int                  # acceptance time or terminal completion time
    mount_token: Optional[str] = None
    error_code: Optional[str] = None
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        d = dict(self.__dict__)
        d["status"] = self.status.value
        return d


@dataclass
class MountTask:
    spec: MountTaskSpec
    state: TaskState = TaskState.PENDING
    attempts: int = 0
    acceptance_receipt_id: Optional[str] = None
    success_receipt_id: Optional[str] = None
    last_receipt_id: Optional[str] = None
    last_error: Optional[str] = None
    backoff_until: int = 0
    submitted_at: Optional[int] = None
    mounted_at: Optional[int] = None
    resume_receipt_id: Optional[str] = None
    withdraw_reason: Optional[str] = None
    history: list[str] = field(default_factory=list)

    @property
    def task_id(self) -> str:
        return self.spec.task_id

    def log(self, now: int, event: str) -> None:
        self.history.append(f"t={now} {event}")


@dataclass(frozen=True)
class Decision:
    """A coordinator decision recorded for the audit trail."""

    kind: DecisionKind
    task_id: str
    at: int
    reason: str
    receipt_id: Optional[str] = None
    attempt: Optional[int] = None
    backoff_seconds: Optional[int] = None
    detail: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "kind": self.kind.value,
            "task_id": self.task_id,
            "at": self.at,
            "reason": self.reason,
            "receipt_id": self.receipt_id,
            "attempt": self.attempt,
            "backoff_seconds": self.backoff_seconds,
            "detail": self.detail,
        }


@dataclass(frozen=True)
class TimelineEvent:
    at: int
    kind: str
    message: str
    task_id: Optional[str] = None
    receipt_id: Optional[str] = None

    def to_dict(self) -> dict[str, Any]:
        return dict(self.__dict__)
