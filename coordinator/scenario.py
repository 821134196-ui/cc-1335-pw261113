"""Canonical cluster scenario for the rolling-driver upgrade.

Topology (5 nodes, 4 services, 19 remount tasks, two shared volumes):

* ``vol-catalog-shared`` is consumed by catalog replicas on node-a/b/b2/c/e
  (two catalog replicas share the crashed node-b);
* ``vol-search-index`` is consumed by search replicas on node-b/b2/c/d/e;
* every service runs on the crashed node ``node-b``; catalog and search run
  *two* replicas there, so the crash consumes two instances of those services;
* storage quota is tight (mounts/min) and mount latency is deterministic, so
  scheduling order and the joint gates change the upgrade timeline.

The same :class:`FaultScript` is replayed by both queue policies, so the
comparison is made under identical faults and identical receipt generation.
"""
from __future__ import annotations

from dataclasses import dataclass

from .model import (
    MountTaskSpec,
    NodeSpec,
    ReplicaSpec,
    ServiceSpec,
    VolumeSpec,
)
from .storage import FaultScript


@dataclass
class Scenario:
    name: str
    nodes: list[NodeSpec]
    services: dict[str, ServiceSpec]
    replicas: list[ReplicaSpec]
    volumes: dict[str, VolumeSpec]
    tasks: list[MountTaskSpec]
    fault: FaultScript
    mounts_per_minute: int = 10
    mount_latency_seconds: int = 14
    horizon: int = 240
    max_attempts: int = 8
    backoff_base_seconds: int = 2
    backoff_cap_seconds: int = 16
    max_concurrent_admits: int = 6

    # -- lookups ---------------------------------------------------------
    def node(self, node_id: str) -> NodeSpec:
        return next(n for n in self.nodes if n.node_id == node_id)

    def tasks_for_node(self, node_id: str) -> list[MountTaskSpec]:
        return [t for t in self.tasks if t.node_id == node_id]

    def tasks_for_service(self, service_id: str) -> list[MountTaskSpec]:
        return [t for t in self.tasks if t.service_id == service_id]

    def replicas_on_node(self, node_id: str) -> list[ReplicaSpec]:
        return [r for r in self.replicas if r.node_id == node_id]

    def task_by_id(self, task_id: str) -> MountTaskSpec:
        return next(t for t in self.tasks if t.task_id == task_id)

    def expected_driver_done_at(self, node_id: str) -> int:
        """Sequential rolling driver jobs: job o completes at (o+1)*step."""
        node = self.node(node_id)
        return (node.order + 1) * node.driver_step_seconds


def build_canonical_scenario() -> Scenario:
    nodes = [
        NodeSpec("node-a", order=0, driver_step_seconds=6),
        NodeSpec("node-b", order=1, driver_step_seconds=6),
        NodeSpec("node-c", order=2, driver_step_seconds=6),
        NodeSpec("node-d", order=3, driver_step_seconds=6),
        NodeSpec("node-e", order=4, driver_step_seconds=6),
    ]

    # max_unavailable is derived as replicas - min_available; the headroom
    # is chosen so that losing node-b (1 replica for pay/gateway, 2 for
    # catalog/search) still leaves one coordinated remount slot per service.
    services = {
        "svc-pay": ServiceSpec("svc-pay", priority=0, replicas=5, min_available=3),
        "svc-catalog": ServiceSpec("svc-catalog", priority=1, replicas=5, min_available=2),
        "svc-search": ServiceSpec("svc-search", priority=2, replicas=5, min_available=2),
        "svc-gateway": ServiceSpec("svc-gateway", priority=3, replicas=4, min_available=2),
    }

    volumes = {
        "vol-pay-a": VolumeSpec("vol-pay-a"),
        "vol-pay-b": VolumeSpec("vol-pay-b"),
        "vol-pay-c": VolumeSpec("vol-pay-c"),
        "vol-pay-d": VolumeSpec("vol-pay-d"),
        "vol-pay-e": VolumeSpec("vol-pay-e"),
        "vol-catalog-shared": VolumeSpec("vol-catalog-shared", shared=True),
        "vol-search-index": VolumeSpec("vol-search-index", shared=True),
        "vol-gw-a": VolumeSpec("vol-gw-a"),
        "vol-gw-b": VolumeSpec("vol-gw-b"),
        "vol-gw-d": VolumeSpec("vol-gw-d"),
        "vol-gw-e": VolumeSpec("vol-gw-e"),
    }

    replicas = [
        ReplicaSpec("pay-a", "svc-pay", "node-a"),
        ReplicaSpec("pay-b", "svc-pay", "node-b"),
        ReplicaSpec("pay-c", "svc-pay", "node-c"),
        ReplicaSpec("pay-d", "svc-pay", "node-d"),
        ReplicaSpec("pay-e", "svc-pay", "node-e"),
        ReplicaSpec("cat-a", "svc-catalog", "node-a"),
        ReplicaSpec("cat-b", "svc-catalog", "node-b"),
        ReplicaSpec("cat-b2", "svc-catalog", "node-b"),
        ReplicaSpec("cat-c", "svc-catalog", "node-c"),
        ReplicaSpec("cat-e", "svc-catalog", "node-e"),
        ReplicaSpec("srch-b", "svc-search", "node-b"),
        ReplicaSpec("srch-b2", "svc-search", "node-b"),
        ReplicaSpec("srch-c", "svc-search", "node-c"),
        ReplicaSpec("srch-d", "svc-search", "node-d"),
        ReplicaSpec("srch-e", "svc-search", "node-e"),
        ReplicaSpec("gw-a", "svc-gateway", "node-a"),
        ReplicaSpec("gw-b", "svc-gateway", "node-b"),
        ReplicaSpec("gw-d", "svc-gateway", "node-d"),
        ReplicaSpec("gw-e", "svc-gateway", "node-e"),
    ]

    # Tasks enumerated in rolling order (node order, then service priority,
    # then replica id); this is exactly the FIFO order of the control queue.
    raw_tasks: list[tuple[str, str, str, str, str]] = [
        # node-a
        ("mt-pay-a", "pay-a", "svc-pay", "node-a", "vol-pay-a"),
        ("mt-cat-a", "cat-a", "svc-catalog", "node-a", "vol-catalog-shared"),
        ("mt-gw-a", "gw-a", "svc-gateway", "node-a", "vol-gw-a"),
        # node-b (crash node): six tasks, two per shared volume
        ("mt-pay-b", "pay-b", "svc-pay", "node-b", "vol-pay-b"),
        ("mt-cat-b", "cat-b", "svc-catalog", "node-b", "vol-catalog-shared"),
        ("mt-cat-b2", "cat-b2", "svc-catalog", "node-b", "vol-catalog-shared"),
        ("mt-srch-b", "srch-b", "svc-search", "node-b", "vol-search-index"),
        ("mt-srch-b2", "srch-b2", "svc-search", "node-b", "vol-search-index"),
        ("mt-gw-b", "gw-b", "svc-gateway", "node-b", "vol-gw-b"),
        # node-c
        ("mt-pay-c", "pay-c", "svc-pay", "node-c", "vol-pay-c"),
        ("mt-cat-c", "cat-c", "svc-catalog", "node-c", "vol-catalog-shared"),
        ("mt-srch-c", "srch-c", "svc-search", "node-c", "vol-search-index"),
        # node-d
        ("mt-pay-d", "pay-d", "svc-pay", "node-d", "vol-pay-d"),
        ("mt-srch-d", "srch-d", "svc-search", "node-d", "vol-search-index"),
        ("mt-gw-d", "gw-d", "svc-gateway", "node-d", "vol-gw-d"),
        # node-e
        ("mt-pay-e", "pay-e", "svc-pay", "node-e", "vol-pay-e"),
        ("mt-cat-e", "cat-e", "svc-catalog", "node-e", "vol-catalog-shared"),
        ("mt-srch-e", "srch-e", "svc-search", "node-e", "vol-search-index"),
        ("mt-gw-e", "gw-e", "svc-gateway", "node-e", "vol-gw-e"),
    ]
    tasks = [
        MountTaskSpec(
            task_id=tid,
            replica_id=rep,
            service_id=svc,
            node_id=node,
            volume_id=vol,
            seq=i,
        )
        for i, (tid, rep, svc, node, vol) in enumerate(raw_tasks)
    ]

    fault = FaultScript(
        crash_node="node-b",
        crash_at=40,
        # Identical scripted transient faults for both queues:
        #  - node-a catalog remount fails once then retries to success;
        #  - node-c search remount times out once then retries to success;
        #  - node-b gateway remount fails once then retries to success
        #    before the crash (becomes a RESUME item).
        transient_failures={
            ("mt-cat-a", 1): "STORAGE_BUSY",
            ("mt-srch-c", 1): "MOUNT_TIMEOUT",
            ("mt-gw-b", 1): "STORAGE_BUSY",
        },
        # The first node-b search mount is deliberately long: it is still in
        # flight when the crash lands -> real NODE_LOST receipt path.
        # The node-b gateway mount uses a short latency so its scripted
        # failure + retry can complete before the crash (a RESUME-after-retry).
        latency_overrides={
            "mt-srch-b": 30,
            "mt-gw-b": 4,
        },
    )

    return Scenario(
        name="canonical-rollout-26.11",
        nodes=nodes,
        services=services,
        replicas=replicas,
        volumes=volumes,
        tasks=tasks,
        fault=fault,
        mounts_per_minute=10,
        mount_latency_seconds=14,
        horizon=240,
        max_attempts=8,
        backoff_base_seconds=2,
        backoff_cap_seconds=16,
        max_concurrent_admits=6,
    )
