"""
Phase 2 discrete-event simulation for the Sharder project.

Scope
-----
- Main study: normal-case performance path only.
- This script compares:
   1) Baseline: traditional 2PC-based sharded blockchain with explicit
      cross-shard coordination slots;
   2) Relay: asynchronous external-relayer forwarding baseline;
   3) COE baseline: certify-order-execute abstraction with one ordering shard
      (the backward-compatible raw system key is ``arete``);
   4) Sharder: MVCC + lower-chain ordering + lock-free Burn & Claim.
- Out of scope in this script:
  abnormal block replacement, super committee intervention,
  Byzantine scheduling, forged proofs, and network partition scenarios.

Modeling choices
----------------
1) Upper-chain approximation:
   equivalent service-rate approximation. Each shard offers local inclusion
   opportunities with exponential waiting time and mean T_u / w seconds.
   Therefore w = 1 reduces to the chain-like case.

2) Lower-chain approximation for Sharder:
   periodic sequencer with interval T_l seconds and digest capacity
   floor(B_l / h) per lower-chain block. FIFO ordering is used.

3) Proof transfer model for Sharder:
   proof request + proof response + fixed local verification delay.

4) Baseline 2PC model:
   prepare, vote, commit, and acknowledgment are counted as four one-way
   inter-shard control messages on the normal path.

Outputs
-------
- One per-run raw metrics CSV under results/runs/
- One aggregated metrics CSV under results/runs/
- One JSON metadata file under results/runs/

Suggested run command from repository root:
    python scripts/sharder_simpy.py
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import math
import os
import random
import re
from collections import deque
from collections.abc import Sequence
from concurrent.futures import ProcessPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field, replace
from datetime import datetime
from pathlib import Path
from typing import Any

import numpy as np
import simpy

from revision_accounting import (
    BYTE_COMPONENTS,
    NormalizedWireSchema,
    normalized_resource_cost,
    validate_normalized_wire_schema,
)


REPO_ROOT = Path(__file__).resolve().parents[1]
RESULTS_RUNS_DIR = REPO_ROOT / "results" / "runs"
NORMALIZED_AGGREGATION_SCHEMA_VERSION = "2026-08-20.finite-counts.1"


# Two-sided 95% Student-t critical values t_(0.975, df).  The current
# experiment groups use df=4 or df=19; the complete 1--30 table keeps the
# aggregation helper useful for smaller diagnostic runs without adding SciPy.
STUDENT_T_975: dict[int, float] = {
    1: 12.7062047364,
    2: 4.3026527297,
    3: 3.1824463053,
    4: 2.7764451052,
    5: 2.5705818356,
    6: 2.4469118488,
    7: 2.3646242510,
    8: 2.3060041350,
    9: 2.2621571629,
    10: 2.2281388520,
    11: 2.2009851601,
    12: 2.1788128297,
    13: 2.1603686565,
    14: 2.1447866879,
    15: 2.1314495456,
    16: 2.1199052992,
    17: 2.1098155778,
    18: 2.1009220402,
    19: 2.0930240544,
    20: 2.0859634473,
    21: 2.0796138447,
    22: 2.0738730679,
    23: 2.0686576104,
    24: 2.0638985616,
    25: 2.0595385528,
    26: 2.0555294386,
    27: 2.0518305165,
    28: 2.0484071418,
    29: 2.0452296421,
    30: 2.0422724563,
}


def student_t_critical_95(degrees_of_freedom: int) -> float:
    """Return the two-sided 95% Student-t critical value."""

    if degrees_of_freedom < 1:
        raise ValueError("Student-t degrees of freedom must be positive.")
    if degrees_of_freedom in STUDENT_T_975:
        return STUDENT_T_975[degrees_of_freedom]

    # Cornish-Fisher expansion around the standard-normal 0.975 quantile.
    # It is accurate well beyond the exact lookup range used by this study.
    z = 1.959963984540054
    df = float(degrees_of_freedom)
    return (
        z
        + (z**3 + z) / (4.0 * df)
        + (5.0 * z**5 + 16.0 * z**3 + 3.0 * z) / (96.0 * df**2)
        + (3.0 * z**7 + 19.0 * z**5 + 17.0 * z**3 - 15.0 * z)
        / (384.0 * df**3)
    )


def binomial_tail_probability(
    n: int, threshold: int, independent_probability: float
) -> float:
    """Return Pr[X >= threshold] for X~Binomial(n, p)."""

    if n <= 0 or not 0 <= threshold <= n + 1:
        raise ValueError("invalid binomial tail dimensions")
    if not 0.0 <= independent_probability <= 1.0:
        raise ValueError("binomial probability must be in [0, 1]")
    if threshold > n:
        return 0.0
    return float(
        sum(
            math.comb(n, count)
            * independent_probability**count
            * (1.0 - independent_probability) ** (n - count)
            for count in range(threshold, n + 1)
        )
    )


@dataclass(frozen=True)
class SimulationParams:
    """
    Core DES parameters.

    Shared symbols:
    - N: number of shards
    - lambda_tx_per_sec: total transaction arrival rate, in tx/s
    - rho: cross-shard transaction ratio
    - T_u: mean upper-chain block interval, in seconds
    - T_l: mean lower-chain ordering interval, in seconds
    - w: effective Block-DAG concurrency width
    - mu_n: mean one-way network latency, in seconds
    - sigma_n: std. dev. of one-way network latency, in seconds

    Protocol-specific parameters:
    - c_lock: baseline cross-shard coordination slot capacity per shard
    - B_l: lower-chain digest space per lower-chain block, in bytes
    - h: bytes per ordered digest record
    - proof_verify_sec: deterministic local proof verification time
    """

    shard_counts: list[int] = field(default_factory=lambda: [4, 16, 64, 128, 256])
    arrival_rates: list[float] = field(default_factory=lambda: [20.0, 60.0, 120.0, 240.0, 480.0])
    w_values: list[int] = field(default_factory=lambda: [1, 4])
    seeds: list[int] = field(default_factory=lambda: [11, 22, 33, 44, 55])
    fixed_per_shard_seeds: list[int] = field(
        default_factory=lambda: [11 * index for index in range(1, 21)]
    )
    coordination_capacity_seeds: list[int] = field(
        default_factory=lambda: [11 * index for index in range(1, 21)]
    )
    rho: float = 0.3
    rho_sanity_values: list[float] = field(default_factory=lambda: [0.0])
    rho_sensitivity_values: list[float] = field(
        default_factory=lambda: [0.0, 0.1, 0.3, 0.5, 0.7, 0.9]
    )
    fixed_per_shard_load_values: list[float] = field(
        default_factory=lambda: [1.25, 2.5, 3.75]
    )
    T_u: float = 10.0
    T_l: float = 10.0
    T_l_sensitivity_values: list[float] = field(default_factory=lambda: [1.0, 5.0, 10.0, 20.0, 30.0])
    w_sensitivity_values: list[int] = field(default_factory=lambda: [1, 2, 4, 8, 16])
    mu_n: float = 0.050
    sigma_n: float = 0.010
    c_lock: int = 4
    B_l: int = 40_960
    B_l_sensitivity_values: list[int] = field(default_factory=lambda: [20_480, 10_240, 5_120])
    ordering_bottleneck_B_l_values: list[int] = field(
        default_factory=lambda: [5_120, 10_240, 20_480, 40_960, 81_920, 163_840]
    )
    h: int = 80
    proof_verify_sec: float = 0.005
    proof_verify_sensitivity_values: list[float] = field(
        default_factory=lambda: [0.020, 0.050, 0.100]
    )
    relay_interval_sec: float = 10.0
    relay_capacity_per_round: int = 384
    relay_capacity_sensitivity_values: list[int] = field(
        default_factory=lambda: [192, 384, 768, 1536]
    )
    arete_interval_sec: float = 10.0
    arete_capacity_per_round: int = 512
    arete_capacity_sensitivity_values: list[int] = field(
        default_factory=lambda: [256, 512, 1024, 2048]
    )
    c_lock_sensitivity_values: list[int] = field(
        default_factory=lambda: [2, 4, 8, 16]
    )
    warmup_sec: float = 20.0
    measure_sec: float = 120.0
    drain_sec: float = 60.0
    systems: list[str] = field(
        default_factory=lambda: ["baseline", "relay", "arete", "sharder"]
    )
    sanity_fixed_N: int = 16
    sanity_fixed_w: int = 4
    sanity_arrival_rates: list[float] = field(default_factory=lambda: [20.0, 60.0, 120.0, 240.0])
    sensitivity_arrival_rates: list[float] = field(default_factory=lambda: [60.0, 120.0, 240.0])
    ordering_bottleneck_arrival_rates: list[float] = field(
        default_factory=lambda: [60.0, 120.0, 240.0, 480.0]
    )
    coordination_capacity_arrival_rates: list[float] = field(
        default_factory=lambda: [60.0, 120.0, 240.0, 480.0]
    )
    # Equal-budget, fixed-per-shard comparison.  These parameters are used
    # only by the opt-in ``normalized_fixed_per_shard_comparison`` suite.
    normalized_seeds: list[int] = field(
        default_factory=lambda: [11 * index for index in range(1, 21)]
    )
    normalized_local_service_rate_per_shard: float = 6.0
    normalized_coordination_interval_sec: float = 1.0
    normalized_byte_budget_per_sec: float = 16_000_000.0
    normalized_signature_budget_per_sec: float = 15_000.0
    normalized_hash_budget_per_sec: float = 800_000.0
    normalized_service_budget_per_sec: float = 20_000.0
    normalized_digest_flush_interval_sec: float = 2.5
    normalized_digest_batch_cap: int = 64
    normalized_merkle_depth: int = 20
    normalized_budget_reference_shards: int = 64
    normalized_budget_multiplier_values: list[float] = field(
        default_factory=lambda: [0.5, 1.0, 2.0]
    )
    normalized_hot_destination_probability: float = 0.8
    normalized_node_byzantine_probability: float = 0.1


@dataclass(frozen=True)
class RunCase:
    experiment_suite: str
    system: str
    N: int
    lambda_tx_per_sec: float
    w: int
    seed: int
    rho: float
    T_u: float
    T_l: float
    mu_n: float
    sigma_n: float
    c_lock: int
    B_l: int
    h: int
    proof_verify_sec: float
    relay_interval_sec: float
    relay_capacity_per_round: int
    arete_interval_sec: float
    arete_capacity_per_round: int
    warmup_sec: float
    measure_sec: float
    drain_sec: float
    normalized_local_service_rate_per_shard: float = math.nan
    normalized_coordination_interval_sec: float = math.nan
    normalized_byte_budget_per_sec: float = math.nan
    normalized_signature_budget_per_sec: float = math.nan
    normalized_hash_budget_per_sec: float = math.nan
    normalized_service_budget_per_sec: float = math.nan
    normalized_digest_flush_interval_sec: float = math.nan
    normalized_digest_batch_cap: int = 0
    normalized_merkle_depth: int = 20
    normalized_fanout_mode: str = "destination_routed"
    normalized_routing_mode: str = "uniform"
    normalized_hot_destination_shard: int = 0
    normalized_hot_destination_probability: float = 0.8
    normalized_budget_multiplier: float = 1.0
    normalized_budget_envelope: str = "fixed_system_wide"
    normalized_budget_reference_shards: int = 64
    normalized_committee_n_validators: int = 16
    normalized_committee_f_byzantine: int = 5
    normalized_source_attesters: int = 16
    normalized_node_byzantine_probability: float = 0.1
    normalized_receipt_gc_enabled: bool = False
    normalized_sensitivity_dimension: str = "main"
    normalized_variant_label: str = "main"


@dataclass
class Transaction:
    tx_id: int
    created_at: float
    source_shard: int
    dest_shard: int
    cross_shard: bool
    measure: bool


@dataclass
class RunStats:
    generated_total: int = 0
    generated_measured: int = 0
    generated_cross_shard_measured: int = 0
    generated_intra_shard_measured: int = 0
    completed_total_during_measurement: int = 0
    completed_cross_shard_during_measurement: int = 0
    completed_intra_shard_during_measurement: int = 0
    completed_total_measured: int = 0
    completed_cross_shard: int = 0
    completed_intra_shard: int = 0
    failed_cross_shard: int = 0
    intershard_messages_total: int = 0
    duplicate_claim_rejections: int = 0
    ordered_digests_total: int = 0
    ordering_max_queue_length: int = 0
    ordering_queue_samples: list[int] = field(default_factory=list)
    relayed_packages_total: int = 0
    relay_max_queue_length: int = 0
    relay_queue_samples: list[int] = field(default_factory=list)
    arete_certified_total: int = 0
    arete_max_queue_length: int = 0
    arete_queue_samples: list[int] = field(default_factory=list)
    intra_shard_latencies: list[float] = field(default_factory=list)
    cross_shard_latencies: list[float] = field(default_factory=list)
    baseline_lock_waits: list[float] = field(default_factory=list)
    baseline_lock_holds: list[float] = field(default_factory=list)
    relay_waits: list[float] = field(default_factory=list)
    relay_delivery_times: list[float] = field(default_factory=list)
    arete_ordering_waits: list[float] = field(default_factory=list)
    sharder_src_inclusion: list[float] = field(default_factory=list)
    sharder_ordering_waits: list[float] = field(default_factory=list)
    sharder_proof_times: list[float] = field(default_factory=list)
    sharder_dst_inclusion: list[float] = field(default_factory=list)


class PeriodicReleaseQueue:
    """
    Generic periodic release queue used for ordering and relay abstractions.
    """

    def __init__(
        self,
        env: simpy.Environment,
        capacity_per_round: int,
        interval_sec: float,
        stats: RunStats,
        queue_samples_attr: str,
        queue_max_attr: str,
        completed_counter_attr: str,
        result_builder,
    ):
        self.env = env
        self.capacity_per_round = max(1, capacity_per_round)
        self.interval_sec = interval_sec
        self.stats = stats
        self.queue_samples_attr = queue_samples_attr
        self.queue_max_attr = queue_max_attr
        self.completed_counter_attr = completed_counter_attr
        self.result_builder = result_builder
        self.queue: deque[dict[str, Any]] = deque()
        self.process = env.process(self.run())

    def submit(self, payload: dict[str, Any]) -> simpy.Event:
        event = self.env.event()
        item = dict(payload)
        item["event"] = event
        self.queue.append(item)
        return event

    def run(self):
        while True:
            yield self.env.timeout(self.interval_sec)
            queue_len_before = len(self.queue)
            getattr(self.stats, self.queue_samples_attr).append(queue_len_before)
            setattr(
                self.stats,
                self.queue_max_attr,
                max(getattr(self.stats, self.queue_max_attr), queue_len_before),
            )
            release_count = min(self.capacity_per_round, len(self.queue))
            for _ in range(release_count):
                item = self.queue.popleft()
                item["event"].succeed(self.result_builder(item))
                setattr(
                    self.stats,
                    self.completed_counter_attr,
                    getattr(self.stats, self.completed_counter_attr) + 1,
                )


class LowerChainSequencer:
    """
    Computation-free lower-chain ordering process for Sharder.

    A digest becomes globally visible only after it is ordered by this sequencer.
    """

    def __init__(self, env: simpy.Environment, capacity_per_block: int, interval_sec: float, stats: RunStats):
        self.next_version = 1
        self.queue = PeriodicReleaseQueue(
            env=env,
            capacity_per_round=capacity_per_block,
            interval_sec=interval_sec,
            stats=stats,
            queue_samples_attr="ordering_queue_samples",
            queue_max_attr="ordering_max_queue_length",
            completed_counter_attr="ordered_digests_total",
            result_builder=self._build_result,
        )

    def _build_result(self, item: dict[str, Any]) -> dict[str, Any]:
        result = {
            "version": self.next_version,
            "ordered_at": self.queue.env.now,
            "source_shard": item["source_shard"],
            "tx_id": item["tx_id"],
        }
        self.next_version += 1
        return result

    def submit_digest(self, tx_id: int, source_shard: int, submitted_at: float) -> simpy.Event:
        return self.queue.submit(
            {
                "tx_id": tx_id,
                "source_shard": source_shard,
                "submitted_at": submitted_at,
            }
        )


class ExternalRelayer:
    """
    Periodic relay service for the Monoxide-style asynchronous relay baseline.
    """

    def __init__(self, env: simpy.Environment, capacity_per_round: int, interval_sec: float, stats: RunStats):
        self.queue = PeriodicReleaseQueue(
            env=env,
            capacity_per_round=capacity_per_round,
            interval_sec=interval_sec,
            stats=stats,
            queue_samples_attr="relay_queue_samples",
            queue_max_attr="relay_max_queue_length",
            completed_counter_attr="relayed_packages_total",
            result_builder=self._build_result,
        )

    def _build_result(self, item: dict[str, Any]) -> dict[str, Any]:
        return {
            "relayed_at": self.queue.env.now,
            "source_shard": item["source_shard"],
            "dest_shard": item["dest_shard"],
            "tx_id": item["tx_id"],
        }

    def submit_transfer(self, tx_id: int, source_shard: int, dest_shard: int, submitted_at: float) -> simpy.Event:
        return self.queue.submit(
            {
                "tx_id": tx_id,
                "source_shard": source_shard,
                "dest_shard": dest_shard,
                "submitted_at": submitted_at,
            }
        )


class AreteOrderer:
    """
    Periodic ordering-shard abstraction for the COE baseline.

    The class name is retained only for backward compatibility with existing
    raw result identifiers; it is not a faithful implementation of Arete.
    """

    def __init__(self, env: simpy.Environment, capacity_per_round: int, interval_sec: float, stats: RunStats):
        self.next_certificate = 1
        self.queue = PeriodicReleaseQueue(
            env=env,
            capacity_per_round=capacity_per_round,
            interval_sec=interval_sec,
            stats=stats,
            queue_samples_attr="arete_queue_samples",
            queue_max_attr="arete_max_queue_length",
            completed_counter_attr="arete_certified_total",
            result_builder=self._build_result,
        )

    def _build_result(self, item: dict[str, Any]) -> dict[str, Any]:
        result = {
            "certificate_id": self.next_certificate,
            "ordered_at": self.queue.env.now,
            "source_shard": item["source_shard"],
            "dest_shard": item["dest_shard"],
            "tx_id": item["tx_id"],
        }
        self.next_certificate += 1
        return result

    def submit_certificate_request(
        self,
        tx_id: int,
        source_shard: int,
        dest_shard: int,
        submitted_at: float,
    ) -> simpy.Event:
        return self.queue.submit(
            {
                "tx_id": tx_id,
                "source_shard": source_shard,
                "dest_shard": dest_shard,
                "submitted_at": submitted_at,
            }
        )


NORMALIZED_SUITE = "normalized_fixed_per_shard_comparison"
NORMALIZED_FOCUSED_SUITE = "normalized_focused_sensitivities"
NORMALIZED_SUITES = {NORMALIZED_SUITE, NORMALIZED_FOCUSED_SUITE}
NORMALIZED_REVIEWER_FOCUSED_FAMILIES = (
    "fanout_mode",
    "budget_multiplier",
    "budget_envelope",
)
NORMALIZED_ALL_FOCUSED_FAMILIES = (
    "hot_destination",
    *NORMALIZED_REVIEWER_FOCUSED_FAMILIES,
)


@dataclass
class NormalizedRunStats:
    """Run counters for the opt-in equal-resource comparison."""

    generated_total: int = 0
    generated_measured: int = 0
    generated_cross_shard_measured: int = 0
    generated_intra_shard_measured: int = 0
    measured_destination_counts: dict[int, int] = field(default_factory=dict)
    completed_total_during_measurement: int = 0
    completed_cross_shard_during_measurement: int = 0
    completed_intra_shard_during_measurement: int = 0
    completed_total_measured: int = 0
    completed_cross_shard_measured: int = 0
    completed_intra_shard_measured: int = 0
    measured_cross_created_at: dict[int, float] = field(default_factory=dict)
    measured_cross_completed_at: dict[int, float] = field(default_factory=dict)
    intra_shard_latencies: list[float] = field(default_factory=list)
    cross_shard_latencies: list[float] = field(default_factory=list)
    coordination_waits: list[float] = field(default_factory=list)
    local_waits_measured: list[float] = field(default_factory=list)
    local_queue_observations: list[int] = field(default_factory=list)
    local_queue_max: int = 0
    local_service_operations_total: int = 0
    physical_ingress_records_total: int = 0
    physical_ingress_records_measured: int = 0
    application_coordination_ingress_total: int = 0
    application_coordination_ingress_measured: int = 0
    application_coordination_ingress_measured_cohort: int = 0
    physical_records_served_total: int = 0
    application_records_served_total: int = 0
    physical_records_served_measured: int = 0
    application_records_served_measured: int = 0
    coordination_queue_application_samples: list[int] = field(default_factory=list)
    coordination_queue_physical_samples: list[int] = field(default_factory=list)
    coordination_queue_application_post_release_samples: list[int] = field(
        default_factory=list
    )
    coordination_queue_physical_post_release_samples: list[int] = field(
        default_factory=list
    )
    coordination_queue_application_max: int = 0
    coordination_queue_physical_max: int = 0
    coordination_rounds_total: int = 0
    coordination_release_rounds_total: int = 0
    coordination_release_rounds_measured: int = 0
    coordination_blocked_rounds_total: int = 0
    coordination_budget_limited_rounds_total: int = 0
    finalized_output_fanout_copies_total: int = 0
    finalized_output_fanout_copies_measured: int = 0
    finalized_output_fanout_samples_measured: list[int] = field(
        default_factory=list
    )
    normalized_cost_total: dict[str, float] = field(default_factory=dict)
    normalized_cost_measured: dict[str, float] = field(default_factory=dict)
    pair_lock_waits: list[float] = field(default_factory=list)
    pair_lock_holds: list[float] = field(default_factory=list)
    pair_lock_grants_total: int = 0
    digest_batch_sizes: list[int] = field(default_factory=list)


class AtomicPairLockManager:
    """Work-conserving manager that grants two shard slots atomically.

    No request can consume its first endpoint while waiting for the second;
    therefore the normalized 2PC path has no sequential-lock hold-and-wait
    artifact.  Requests retain FIFO priority when they conflict, while a later
    request on two free shards may bypass an unrelated blocked request.  This
    avoids adding a global head-of-line bottleneck that 2PC does not require.
    Locks are still held through the protocol's commit/ack path.
    """

    def __init__(self, env: simpy.Environment, shard_count: int, capacity: int):
        if shard_count < 2 or capacity <= 0:
            raise ValueError("atomic pair-lock dimensions must be positive")
        self.env = env
        self.capacity = capacity
        self.available = [capacity] * shard_count
        self.queue: deque[tuple[int, int, simpy.Event]] = deque()
        self.active_leases: set[tuple[int, int, int]] = set()
        self._lease_counter = 0

    def acquire(self, shard_a: int, shard_b: int) -> simpy.Event:
        if shard_a == shard_b:
            raise ValueError("pair lock requires two distinct shards")
        first, second = sorted((shard_a, shard_b))
        event = self.env.event()
        self.queue.append((first, second, event))
        self._try_grant()
        return event

    def _try_grant(self) -> None:
        remaining: deque[tuple[int, int, simpy.Event]] = deque()
        protected_endpoints: set[int] = set()
        while self.queue:
            first, second, event = self.queue.popleft()
            endpoints = {first, second}
            conflicts_with_earlier_waiter = bool(
                endpoints & protected_endpoints
            )
            resources_unavailable = (
                self.available[first] <= 0 or self.available[second] <= 0
            )
            if conflicts_with_earlier_waiter or resources_unavailable:
                remaining.append((first, second, event))
                # This waiter has priority over every later request sharing
                # either endpoint, even when it was itself blocked by an older
                # conflicting waiter.  Endpoint-disjoint pairs remain free to
                # bypass and keep the scheduler work-conserving.
                protected_endpoints.update(endpoints)
                continue
            self.available[first] -= 1
            self.available[second] -= 1
            self._lease_counter += 1
            lease = (first, second, self._lease_counter)
            self.active_leases.add(lease)
            event.succeed(lease)
        self.queue = remaining

    def release(self, lease: tuple[int, int, int]) -> None:
        if lease not in self.active_leases:
            raise ValueError("unknown or already released pair-lock lease")
        self.active_leases.remove(lease)
        first, second, _ = lease
        self.available[first] += 1
        self.available[second] += 1
        self._try_grant()


class BudgetedCoordinationQueue:
    """Periodic FIFO service constrained by four common resource budgets."""

    COST_FIELDS = (
        "total_bytes",
        "signature_generations",
        "source_candidate_signature_generations",
        "source_attestation_signature_generations",
        "lower_consensus_signature_generations",
        "claim_signature_generations",
        "signature_verifications",
        "hash_verifications",
        "service_units",
        "signed_record_bytes",
        "source_candidate_dissemination_bytes",
        "source_candidate_dissemination_signature_verifications",
        "source_candidate_dissemination_service_units",
        "source_attestation_collection_bytes",
        "source_attestation_collection_signature_verifications",
        "source_attestation_collection_service_units",
        "source_root_proposer_hash_operations",
        "source_root_attester_hash_verifications",
        "source_root_bundle_consumer_hash_verifications",
        "source_root_hash_operations",
        "lower_record_merkle_hash_verifications",
        "bundle_consumer_signature_verifications",
        "bundle_consumer_service_units",
        "claim_proof_signature_verifications",
        "claim_proof_hash_verifications",
        "claim_source_output_merkle_hash_verifications",
        "claim_lower_record_merkle_hash_verifications",
        "claim_proof_service_units",
        "retention_materialization_bytes",
        "retention_materialization_signature_verifications",
        "retention_materialization_hash_verifications",
        "retention_materialization_service_units",
        "bundle_source_locator_framing_bytes",
        "shared_committee_bytes",
        "fanout_bytes",
        "proof_bytes",
    )

    def __init__(
        self,
        env: simpy.Environment,
        case: RunCase,
        stats: NormalizedRunStats,
        end_of_measure: float,
        normalized_wire_schema: NormalizedWireSchema,
    ):
        self.env = env
        self.case = case
        self.stats = stats
        self.end_of_measure = end_of_measure
        self.normalized_wire_schema = normalized_wire_schema
        self.interval_sec = case.normalized_coordination_interval_sec
        self.budgets_per_round = {
            "total_bytes": case.normalized_byte_budget_per_sec * self.interval_sec,
            "signature_verifications": (
                case.normalized_signature_budget_per_sec * self.interval_sec
            ),
            "hash_verifications": (
                case.normalized_hash_budget_per_sec * self.interval_sec
            ),
            "service_units": (
                case.normalized_service_budget_per_sec * self.interval_sec
            ),
        }
        self.queue: deque[dict[str, Any]] = deque()
        self.process = env.process(self.run())

    def submit(
        self,
        *,
        physical_records: int,
        application_records: int,
        measured_application_records: int,
        destination_shards: set[int] | frozenset[int],
        submitted_at: float,
    ) -> simpy.Event:
        if not destination_shards:
            raise ValueError("coordination records require a destination shard")
        if (
            self.case.system in {"arete", "sharder"}
            and physical_records > self.normalized_wire_schema.lower_record_tree_capacity
        ):
            raise ValueError(
                "one release item exceeds the fixed lower ordered-record tree capacity"
            )
        event = self.env.event()
        self.queue.append(
            {
                "physical_records": physical_records,
                "application_records": application_records,
                "measured_application_records": measured_application_records,
                "destination_shards": frozenset(destination_shards),
                "submitted_at": submitted_at,
                "event": event,
            }
        )
        self.stats.physical_ingress_records_total += physical_records
        self.stats.application_coordination_ingress_total += application_records
        self.stats.application_coordination_ingress_measured_cohort += (
            measured_application_records
        )
        if self.case.warmup_sec <= submitted_at < self.end_of_measure:
            self.stats.physical_ingress_records_measured += physical_records
            self.stats.application_coordination_ingress_measured += (
                application_records
            )
        return event

    def _cost(
        self,
        physical_records: int,
        application_records: int,
        destination_shards: set[int],
    ):
        if self.case.system in {"arete", "sharder"}:
            if self.case.normalized_fanout_mode == "broadcast_all":
                fanout_copies = self.case.N
            elif self.case.normalized_fanout_mode == "destination_routed":
                fanout_copies = max(1, len(destination_shards))
            else:
                raise ValueError(
                    f"unsupported fanout mode: {self.case.normalized_fanout_mode}"
                )
        else:
            # Ignored by 2PC/Relay accounting, but AccountingConfig requires a
            # positive consumer-copy count.
            fanout_copies = 1
        return normalized_resource_cost(
            self.case.system,
            physical_records,
            application_records,
            self.case.N,
            merkle_depth=self.case.normalized_merkle_depth,
            fanout_copies=fanout_copies,
            normalized_schema=self.normalized_wire_schema,
        )

    def _fits(self, cost: Any) -> bool:
        return all(
            float(getattr(cost, field_name)) <= budget + 1e-9
            for field_name, budget in self.budgets_per_round.items()
        )

    def _record_cost(self, cost: Any, *, measurement_round: bool) -> None:
        for field_name in self.COST_FIELDS:
            value = float(getattr(cost, field_name))
            self.stats.normalized_cost_total[field_name] = (
                self.stats.normalized_cost_total.get(field_name, 0.0) + value
            )
            if measurement_round:
                self.stats.normalized_cost_measured[field_name] = (
                    self.stats.normalized_cost_measured.get(field_name, 0.0)
                    + value
                )

    def run(self):
        while True:
            yield self.env.timeout(self.interval_sec)
            self.stats.coordination_rounds_total += 1
            queued_applications = sum(
                int(item["application_records"]) for item in self.queue
            )
            queued_physical = sum(
                int(item["physical_records"]) for item in self.queue
            )
            if self.case.warmup_sec <= self.env.now < self.end_of_measure:
                self.stats.coordination_queue_application_samples.append(
                    queued_applications
                )
                self.stats.coordination_queue_physical_samples.append(queued_physical)
                self.stats.coordination_queue_application_max = max(
                    self.stats.coordination_queue_application_max,
                    queued_applications,
                )
                self.stats.coordination_queue_physical_max = max(
                    self.stats.coordination_queue_physical_max, queued_physical
                )

            selected_count = 0
            selected_physical = 0
            selected_applications = 0
            selected_destinations: set[int] = set()
            selected_cost = None
            for item in self.queue:
                candidate_physical = selected_physical + int(
                    item["physical_records"]
                )
                candidate_applications = selected_applications + int(
                    item["application_records"]
                )
                candidate_destinations = selected_destinations | set(
                    item["destination_shards"]
                )
                if (
                    self.case.system in {"arete", "sharder"}
                    and candidate_physical
                    > self.normalized_wire_schema.lower_record_tree_capacity
                ):
                    break
                candidate_cost = self._cost(
                    candidate_physical,
                    candidate_applications,
                    candidate_destinations,
                )
                if not self._fits(candidate_cost):
                    break
                selected_count += 1
                selected_physical = candidate_physical
                selected_applications = candidate_applications
                selected_destinations = candidate_destinations
                selected_cost = candidate_cost

            if selected_count == 0:
                if self.queue:
                    self.stats.coordination_blocked_rounds_total += 1
                    self.stats.coordination_budget_limited_rounds_total += 1
                if self.case.warmup_sec <= self.env.now < self.end_of_measure:
                    self.stats.coordination_queue_application_post_release_samples.append(
                        queued_applications
                    )
                    self.stats.coordination_queue_physical_post_release_samples.append(
                        queued_physical
                    )
                continue

            assert selected_cost is not None
            released_items = [self.queue.popleft() for _ in range(selected_count)]
            if self.queue:
                self.stats.coordination_budget_limited_rounds_total += 1
            if self.case.warmup_sec <= self.env.now < self.end_of_measure:
                self.stats.coordination_queue_application_post_release_samples.append(
                    sum(int(item["application_records"]) for item in self.queue)
                )
                self.stats.coordination_queue_physical_post_release_samples.append(
                    sum(int(item["physical_records"]) for item in self.queue)
                )
            measurement_round = (
                self.case.warmup_sec <= self.env.now < self.end_of_measure
            )
            self._record_cost(selected_cost, measurement_round=measurement_round)
            self.stats.physical_records_served_total += selected_physical
            self.stats.application_records_served_total += selected_applications
            if measurement_round:
                self.stats.physical_records_served_measured += selected_physical
                self.stats.application_records_served_measured += (
                    selected_applications
                )
            self.stats.coordination_release_rounds_total += 1
            charged_fanout_copies = 0
            if self.case.system in {"arete", "sharder"}:
                charged_fanout_copies = (
                    self.case.N
                    if self.case.normalized_fanout_mode == "broadcast_all"
                    else len(selected_destinations)
                )
                self.stats.finalized_output_fanout_copies_total += (
                    charged_fanout_copies
                )
                if measurement_round:
                    self.stats.finalized_output_fanout_copies_measured += (
                        charged_fanout_copies
                    )
                    self.stats.finalized_output_fanout_samples_measured.append(
                        charged_fanout_copies
                    )
            if measurement_round:
                self.stats.coordination_release_rounds_measured += 1
            result = {
                "released_at": self.env.now,
                "round_physical_records": selected_physical,
                "round_application_records": selected_applications,
                "round_distinct_destination_shards": len(selected_destinations),
                "round_charged_fanout_copies": charged_fanout_copies,
            }
            for item in released_items:
                item["event"].succeed(result)


class SourceDigestBatcher:
    """Per-source signed-digest builder with timeout-or-cap flushing."""

    def __init__(
        self,
        env: simpy.Environment,
        shard_id: int,
        shard_count: int,
        interval_sec: float,
        batch_cap: int,
        coordination_queue: BudgetedCoordinationQueue,
        stats: NormalizedRunStats,
    ):
        self.env = env
        self.shard_id = shard_id
        self.interval_sec = interval_sec
        self.batch_cap = batch_cap
        self.coordination_queue = coordination_queue
        self.stats = stats
        self.pending: deque[dict[str, Any]] = deque()
        # Deterministic phase offsets avoid an artificial all-shard burst.
        self.initial_offset = interval_sec * (shard_id + 1) / shard_count
        self.process = env.process(self.run())

    def submit(self, tx: Transaction) -> simpy.Event:
        event = self.env.event()
        self.pending.append({"tx": tx, "event": event})
        # The batching contract is ``interval OR cap``.  Dispatch a full
        # record synchronously when the cap-th item arrives; a timer is only
        # needed for a non-empty partial record.
        self._flush_full_batches()
        return event

    def _forward_batch(self, items: list[dict[str, Any]]):
        measured_count = sum(1 for item in items if item["tx"].measure)
        service_event = self.coordination_queue.submit(
            physical_records=1,
            application_records=len(items),
            measured_application_records=measured_count,
            destination_shards={item["tx"].dest_shard for item in items},
            submitted_at=self.env.now,
        )
        result = yield service_event
        for item in items:
            item["event"].succeed(result)

    def _dispatch_next_batch(self, count: int) -> None:
        if count <= 0 or count > len(self.pending):
            raise ValueError("invalid source-digest dispatch count")
        items = [self.pending.popleft() for _ in range(count)]
        self.stats.digest_batch_sizes.append(len(items))
        self.env.process(self._forward_batch(items))

    def _flush_full_batches(self) -> None:
        while len(self.pending) >= self.batch_cap:
            self._dispatch_next_batch(self.batch_cap)

    def flush(self) -> None:
        """Timer flush: dispatch every complete batch, then one partial batch."""

        self._flush_full_batches()
        if self.pending:
            self._dispatch_next_batch(len(self.pending))

    def run(self):
        yield self.env.timeout(self.initial_offset)
        while True:
            self.flush()
            yield self.env.timeout(self.interval_sec)


class NormalizedSimulationModel:
    """Fixed-per-shard DES with explicit local and shared resource queues."""

    def __init__(self, case: RunCase):
        if case.experiment_suite not in NORMALIZED_SUITES:
            raise ValueError("NormalizedSimulationModel requires a normalized suite")
        positive_fields = (
            "normalized_local_service_rate_per_shard",
            "normalized_coordination_interval_sec",
            "normalized_byte_budget_per_sec",
            "normalized_signature_budget_per_sec",
            "normalized_hash_budget_per_sec",
            "normalized_service_budget_per_sec",
            "normalized_digest_flush_interval_sec",
        )
        for field_name in positive_fields:
            if not math.isfinite(float(getattr(case, field_name))) or float(
                getattr(case, field_name)
            ) <= 0.0:
                raise ValueError(f"{field_name} must be finite and positive")
        if case.normalized_digest_batch_cap <= 0:
            raise ValueError("normalized_digest_batch_cap must be positive")
        if case.normalized_receipt_gc_enabled:
            raise ValueError(
                "receipt-based reclamation is not implemented in the normalized "
                "suite; enabling it would require charging destination receipt/proof "
                "delivery and verification outside the two-message completion path"
            )

        self.case = case
        self.env = simpy.Environment()
        self.stats = NormalizedRunStats()
        self.arrival_rng = random.Random(case.seed + 1101)
        self.routing_rng = random.Random(case.seed + 1202)
        self.network_rng = random.Random(case.seed + 1303)
        self.local_service_rng = random.Random(case.seed + 1404)
        self.end_of_measure = case.warmup_sec + case.measure_sec
        self.end_of_sim = self.end_of_measure + case.drain_sec
        self.tx_counter = 0

        self.local_resources = [
            simpy.Resource(self.env, capacity=1) for _ in range(case.N)
        ]
        self.pair_lock_manager = (
            AtomicPairLockManager(self.env, case.N, case.c_lock)
            if case.system == "baseline"
            else None
        )
        self.normalized_wire_schema = NormalizedWireSchema(
            committee_validators=case.normalized_committee_n_validators,
            f_byzantine=case.normalized_committee_f_byzantine,
            source_attesters=case.normalized_source_attesters,
            signer_bitmap_bytes=math.ceil(
                max(
                    case.normalized_committee_n_validators,
                    case.normalized_source_attesters,
                )
                / 8
            ),
        )
        validate_normalized_wire_schema(self.normalized_wire_schema)
        if (
            case.normalized_merkle_depth
            != self.normalized_wire_schema.source_burn_output_merkle_depth
        ):
            raise ValueError(
                "normalized source burn-output proofs require protocol-fixed "
                f"depth {self.normalized_wire_schema.source_burn_output_merkle_depth}"
            )
        self.coordination_queue = BudgetedCoordinationQueue(
            self.env,
            case,
            self.stats,
            self.end_of_measure,
            self.normalized_wire_schema,
        )
        self.digest_batchers: list[SourceDigestBatcher] = []
        if case.system == "sharder":
            self.digest_batchers = [
                SourceDigestBatcher(
                    self.env,
                    shard_id,
                    case.N,
                    case.normalized_digest_flush_interval_sec,
                    case.normalized_digest_batch_cap,
                    self.coordination_queue,
                    self.stats,
                )
                for shard_id in range(case.N)
            ]


    def sample_network_latency(self) -> float:
        while True:
            value = self.network_rng.gauss(self.case.mu_n, self.case.sigma_n)
            if value > 0.0:
                return value

    def next_interarrival(self) -> float:
        return self.arrival_rng.expovariate(self.case.lambda_tx_per_sec)

    def route_transaction(self) -> tuple[int, int, bool]:
        source = self.routing_rng.randrange(self.case.N)
        cross = self.routing_rng.random() < self.case.rho
        if not cross:
            return source, source, False
        if self.case.normalized_routing_mode == "uniform":
            dest = self.routing_rng.randrange(self.case.N - 1)
            if dest >= source:
                dest += 1
            return source, dest, True
        if self.case.normalized_routing_mode != "hot_destination":
            raise ValueError(
                f"unsupported routing mode: {self.case.normalized_routing_mode}"
            )
        hot = self.case.normalized_hot_destination_shard
        probability = self.case.normalized_hot_destination_probability
        if not 0 <= hot < self.case.N:
            raise ValueError("hot destination shard must be in [0, N)")
        if not 0.0 <= probability <= 1.0:
            raise ValueError("hot destination probability must be in [0, 1]")
        if source != hot and self.routing_rng.random() < probability:
            return source, hot, True
        candidates = [
            shard
            for shard in range(self.case.N)
            if shard != source and (source == hot or shard != hot)
        ]
        # N=2 with a non-hot source has no non-hot alternative.
        if not candidates:
            candidates = [shard for shard in range(self.case.N) if shard != source]
        return source, self.routing_rng.choice(candidates), True

    def generate_transactions(self):
        while True:
            yield self.env.timeout(self.next_interarrival())
            if self.env.now >= self.end_of_measure:
                break
            source, dest, cross = self.route_transaction()
            measure = self.env.now >= self.case.warmup_sec
            tx = Transaction(
                tx_id=self.tx_counter,
                created_at=self.env.now,
                source_shard=source,
                dest_shard=dest,
                cross_shard=cross,
                measure=measure,
            )
            self.tx_counter += 1
            self.stats.generated_total += 1
            if measure:
                self.stats.generated_measured += 1
                if cross:
                    self.stats.generated_cross_shard_measured += 1
                    self.stats.measured_cross_created_at[tx.tx_id] = tx.created_at
                    self.stats.measured_destination_counts[dest] = (
                        self.stats.measured_destination_counts.get(dest, 0) + 1
                    )
                else:
                    self.stats.generated_intra_shard_measured += 1
            self.env.process(self.process_transaction(tx))

    def local_service(self, shard_id: int, *, measured: bool):
        resource = self.local_resources[shard_id]
        request_at = self.env.now
        if self.case.warmup_sec <= request_at < self.end_of_measure:
            # Waiting jobs only; the job currently in service is not a queue.
            observed_queue = len(resource.queue)
            self.stats.local_queue_observations.append(observed_queue)
            self.stats.local_queue_max = max(
                self.stats.local_queue_max, observed_queue
            )
        request = resource.request()
        yield request
        acquired_at = self.env.now
        wait_time = acquired_at - request_at
        if measured:
            self.stats.local_waits_measured.append(wait_time)
        service_time = self.local_service_rng.expovariate(
            self.case.normalized_local_service_rate_per_shard
        )
        try:
            yield self.env.timeout(service_time)
        finally:
            resource.release(request)
        self.stats.local_service_operations_total += 1
        return wait_time, service_time

    def submit_single_coordination_record(self, tx: Transaction):
        submitted_at = self.env.now
        event = self.coordination_queue.submit(
            physical_records=1,
            application_records=1,
            measured_application_records=int(tx.measure),
            destination_shards={tx.dest_shard},
            submitted_at=submitted_at,
        )
        result = yield event
        wait_time = float(result["released_at"]) - submitted_at
        if tx.measure:
            self.stats.coordination_waits.append(wait_time)
        return result

    def record_completion(self, tx: Transaction, completed_at: float) -> None:
        if self.case.warmup_sec <= completed_at < self.end_of_measure:
            self.stats.completed_total_during_measurement += 1
            if tx.cross_shard:
                self.stats.completed_cross_shard_during_measurement += 1
            else:
                self.stats.completed_intra_shard_during_measurement += 1
        if not tx.measure:
            return
        latency = completed_at - tx.created_at
        self.stats.completed_total_measured += 1
        if tx.cross_shard:
            self.stats.completed_cross_shard_measured += 1
            self.stats.cross_shard_latencies.append(latency)
            self.stats.measured_cross_completed_at[tx.tx_id] = completed_at
        else:
            self.stats.completed_intra_shard_measured += 1
            self.stats.intra_shard_latencies.append(latency)

    def process_transaction(self, tx: Transaction):
        if not tx.cross_shard:
            yield from self.local_service(tx.source_shard, measured=tx.measure)
            self.record_completion(tx, self.env.now)
            return

        yield from self.local_service(tx.source_shard, measured=tx.measure)
        if self.case.system == "baseline":
            yield from self.process_normalized_2pc(tx)
        elif self.case.system == "relay":
            yield from self.process_normalized_relay(tx)
        elif self.case.system == "arete":
            yield from self.process_normalized_coe(tx)
        elif self.case.system == "sharder":
            yield from self.process_normalized_sharder(tx)
        else:
            raise ValueError(f"Unsupported normalized system: {self.case.system}")

    def process_normalized_2pc(self, tx: Transaction):
        assert self.pair_lock_manager is not None
        wait_start = self.env.now
        lease = yield self.pair_lock_manager.acquire(
            tx.source_shard, tx.dest_shard
        )
        acquired_at = self.env.now
        self.stats.pair_lock_grants_total += 1
        try:
            yield self.env.timeout(self.sample_network_latency())  # prepare
            yield from self.submit_single_coordination_record(tx)
            yield self.env.timeout(self.sample_network_latency())  # vote
            yield self.env.timeout(self.sample_network_latency())  # commit
            yield from self.local_service(tx.dest_shard, measured=tx.measure)
            yield self.env.timeout(self.sample_network_latency())  # ack
            completed_at = self.env.now
        finally:
            self.pair_lock_manager.release(lease)
        if tx.measure:
            self.stats.pair_lock_waits.append(acquired_at - wait_start)
            self.stats.pair_lock_holds.append(completed_at - acquired_at)
        self.record_completion(tx, completed_at)

    def process_normalized_relay(self, tx: Transaction):
        yield self.env.timeout(self.sample_network_latency())  # submit
        yield from self.submit_single_coordination_record(tx)
        yield self.env.timeout(self.sample_network_latency())  # forward
        yield from self.local_service(tx.dest_shard, measured=tx.measure)
        yield self.env.timeout(self.sample_network_latency())  # ack
        self.record_completion(tx, self.env.now)

    def process_normalized_coe(self, tx: Transaction):
        yield self.env.timeout(self.sample_network_latency())  # certificate request
        yield from self.submit_single_coordination_record(tx)
        yield self.env.timeout(self.sample_network_latency())  # certificate delivery
        yield from self.local_service(tx.dest_shard, measured=tx.measure)
        yield self.env.timeout(self.sample_network_latency())  # execution receipt
        self.record_completion(tx, self.env.now)

    def process_normalized_sharder(self, tx: Transaction):
        digest_submitted_at = self.env.now
        digest_event = self.digest_batchers[tx.source_shard].submit(tx)
        result = yield digest_event
        if tx.measure:
            self.stats.coordination_waits.append(
                float(result["released_at"]) - digest_submitted_at
            )
        yield self.env.timeout(self.sample_network_latency())  # proof request
        yield self.env.timeout(self.sample_network_latency())  # proof response
        yield self.env.timeout(self.case.proof_verify_sec)
        yield from self.local_service(tx.dest_shard, measured=tx.measure)
        self.record_completion(tx, self.env.now)

    def run(self) -> dict[str, Any]:
        self.env.process(self.generate_transactions())
        self.env.run(until=self.end_of_sim)
        return self.summarize_run()

    def summarize_run(self) -> dict[str, Any]:
        def safe_mean(values: list[float]) -> float:
            return float(np.mean(values)) if values else math.nan

        def safe_median(values: list[float]) -> float:
            return float(np.median(values)) if values else math.nan

        def safe_p95(values: list[float]) -> float:
            return float(np.percentile(values, 95)) if values else math.nan

        def cost(field_name: str, *, measured: bool = True) -> float:
            source = (
                self.stats.normalized_cost_measured
                if measured
                else self.stats.normalized_cost_total
            )
            return float(source.get(field_name, 0.0))

        generated_cross = self.stats.generated_cross_shard_measured
        completed_cross = self.stats.completed_cross_shard_measured
        completed_total = self.stats.completed_total_measured
        total_ratio = (
            completed_total / self.stats.generated_measured
            if self.stats.generated_measured
            else math.nan
        )
        cross_ratio = (
            completed_cross / generated_cross if generated_cross else math.nan
        )
        timeout_aware_latencies: list[float] = []
        for tx_id, created_at in self.stats.measured_cross_created_at.items():
            completed_at = self.stats.measured_cross_completed_at.get(tx_id)
            timeout_aware_latencies.append(
                (completed_at if completed_at is not None else self.end_of_sim)
                - created_at
            )
        timed_out_cross = generated_cross - completed_cross

        queue_app = self.stats.coordination_queue_application_samples
        queue_physical = self.stats.coordination_queue_physical_samples
        queue_app_post = (
            self.stats.coordination_queue_application_post_release_samples
        )
        queue_physical_post = (
            self.stats.coordination_queue_physical_post_release_samples
        )
        fanout_samples = self.stats.finalized_output_fanout_samples_measured
        local_queue = self.stats.local_queue_observations
        queue_end_app = sum(
            int(item["application_records"])
            for item in self.coordination_queue.queue
        )
        queue_end_physical = sum(
            int(item["physical_records"])
            for item in self.coordination_queue.queue
        )
        measurement_cross_goodput = (
            self.stats.completed_cross_shard_during_measurement
            / self.case.measure_sec
        )
        measurement_goodput = (
            self.stats.completed_total_during_measurement / self.case.measure_sec
        )
        completed_cross_window = self.stats.completed_cross_shard_during_measurement

        byte_utilization = cost("total_bytes") / (
            self.case.normalized_byte_budget_per_sec * self.case.measure_sec
        )
        signature_utilization = cost("signature_verifications") / (
            self.case.normalized_signature_budget_per_sec * self.case.measure_sec
        )
        hash_utilization = cost("hash_verifications") / (
            self.case.normalized_hash_budget_per_sec * self.case.measure_sec
        )
        service_utilization = cost("service_units") / (
            self.case.normalized_service_budget_per_sec * self.case.measure_sec
        )
        utilization_map = {
            "bytes": byte_utilization,
            "signature_verifications": signature_utilization,
            "hash_verifications": hash_utilization,
            "service_units": service_utilization,
        }
        bottleneck_resource = max(utilization_map, key=utilization_map.get)
        destination_total = sum(self.stats.measured_destination_counts.values())
        hot_destination_count = self.stats.measured_destination_counts.get(
            self.case.normalized_hot_destination_shard, 0
        )
        max_destination_count = max(
            self.stats.measured_destination_counts.values(), default=0
        )
        node_byzantine_probability = (
            self.case.normalized_node_byzantine_probability
        )
        committee_n = self.normalized_wire_schema.committee_validators
        committee_f = self.normalized_wire_schema.f_byzantine
        committee_q = self.normalized_wire_schema.quorum
        retention_applies = self.case.system == "sharder"
        retained_finalized_outputs = (
            self.stats.application_records_served_total
            if retention_applies
            else 0
        )
        retained_finalized_outputs_measured = (
            self.stats.application_records_served_measured
            if retention_applies
            else 0
        )
        retained_finalized_physical_records = (
            self.stats.physical_records_served_total
            if retention_applies
            else 0
        )
        retained_finalized_physical_records_measured = (
            self.stats.physical_records_served_measured
            if retention_applies
            else 0
        )
        retained_shared_material_bytes_per_record = (
            self.normalized_wire_schema.retention_shared_finality_material_bytes
            if retention_applies
            else 0
        )
        retained_output_witness_bytes_each = (
            self.normalized_wire_schema.retention_output_witness_bytes
            if retention_applies
            else 0
        )
        # Conservative physical-storage total: every q_s source signer keeps
        # request-independent shared finality material per physical record and
        # each source-local output/path witness.  The request-bound response
        # envelope and provider signature are created dynamically, not stored.
        retained_replication_factor = committee_q if retention_applies else 0
        retained_unique_bytes = (
            retained_finalized_physical_records
            * retained_shared_material_bytes_per_record
            + retained_finalized_outputs * retained_output_witness_bytes_each
        )
        retained_systemwide_bytes = (
            retained_unique_bytes * retained_replication_factor
        )

        return {
            "experiment_suite": self.case.experiment_suite,
            "normalization_schema_version": "2026-08-20.equal-budget.7",
            "system": self.case.system,
            "system_label": {
                "baseline": "2PC",
                "relay": "Relay",
                "arete": "COE",
                "sharder": "Sharder",
            }[self.case.system],
            "seed": self.case.seed,
            "N": self.case.N,
            "lambda_tx_per_sec": self.case.lambda_tx_per_sec,
            "offered_load_per_shard_tx_per_sec": (
                self.case.lambda_tx_per_sec / self.case.N
            ),
            "rho": self.case.rho,
            "routing_mode": self.case.normalized_routing_mode,
            "hot_destination_shard": (
                self.case.normalized_hot_destination_shard
            ),
            "configured_hot_destination_probability_if_source_eligible": (
                self.case.normalized_hot_destination_probability
            ),
            "observed_hot_destination_fraction_measured_cross_shard": (
                hot_destination_count / destination_total
                if destination_total
                else math.nan
            ),
            "observed_max_destination_fraction_measured_cross_shard": (
                max_destination_count / destination_total
                if destination_total
                else math.nan
            ),
            "w": self.case.w,
            "T_u_sec": self.case.T_u,
            "mu_n_sec": self.case.mu_n,
            "sigma_n_sec": self.case.sigma_n,
            "c_lock": self.case.c_lock,
            "proof_verify_sec": self.case.proof_verify_sec,
            "warmup_sec": self.case.warmup_sec,
            "measure_sec": self.case.measure_sec,
            "drain_sec": self.case.drain_sec,
            "local_service_rate_per_shard_tx_per_sec": (
                self.case.normalized_local_service_rate_per_shard
            ),
            "local_aggregate_service_rate_tx_per_sec": (
                self.case.N
                * self.case.normalized_local_service_rate_per_shard
            ),
            "coordination_interval_sec": (
                self.case.normalized_coordination_interval_sec
            ),
            "byte_budget_per_sec": self.case.normalized_byte_budget_per_sec,
            "signature_verification_budget_per_sec": (
                self.case.normalized_signature_budget_per_sec
            ),
            "hash_verification_budget_per_sec": (
                self.case.normalized_hash_budget_per_sec
            ),
            "service_unit_budget_per_sec": (
                self.case.normalized_service_budget_per_sec
            ),
            "budget_multiplier": self.case.normalized_budget_multiplier,
            "budget_envelope": self.case.normalized_budget_envelope,
            "budget_reference_shards": (
                self.case.normalized_budget_reference_shards
            ),
            "digest_flush_interval_sec": (
                self.case.normalized_digest_flush_interval_sec
            ),
            "digest_batch_cap": self.case.normalized_digest_batch_cap,
            "digest_flush_policy": "immediate_at_cap_or_periodic_timeout",
            "merkle_depth": self.case.normalized_merkle_depth,
            "source_burn_output_merkle_depth": (
                self.normalized_wire_schema.source_burn_output_merkle_depth
            ),
            "source_burn_output_tree_capacity": (
                self.normalized_wire_schema.source_burn_output_tree_capacity
            ),
            "source_tx_index_bound_bits": (
                self.normalized_wire_schema.source_tx_index_bound_bits
            ),
            "source_output_index_bound_bits": (
                self.normalized_wire_schema.source_output_index_bound_bits
            ),
            "source_outputs_per_transaction_J_max": (
                self.normalized_wire_schema.source_outputs_per_transaction
            ),
            "committee_n_validators": committee_n,
            "committee_f_byzantine": committee_f,
            "committee_quorum": committee_q,
            "source_attester_count": self.normalized_wire_schema.source_attesters,
            "committee_interpretation": "illustrative evaluated conditional committee; not a production-security claim",
            "independent_node_byzantine_probability": node_byzantine_probability,
            "committee_safety_violation_probability_iid": (
                binomial_tail_probability(
                    committee_n,
                    committee_f + 1,
                    node_byzantine_probability,
                )
            ),
            "committee_quorum_capture_probability_iid": (
                binomial_tail_probability(
                    committee_n, committee_q, node_byzantine_probability
                )
            ),
            "fanout_mode": self.case.normalized_fanout_mode,
            "configured_max_fanout_copies": self.case.N,
            "sensitivity_dimension": (
                self.case.normalized_sensitivity_dimension
            ),
            "variant_label": self.case.normalized_variant_label,
            "signed_source_record_bytes_each": (
                self.normalized_wire_schema.signed_source_record_bytes
            ),
            "source_candidate_message_bytes_each": (
                self.normalized_wire_schema.source_candidate_message_bytes
            ),
            "source_checkpoint_previous_hash_bytes_each": (
                self.normalized_wire_schema.previous_certified_checkpoint_hash_bytes
            ),
            "source_burn_output_merkle_root_bytes_each": (
                self.normalized_wire_schema.source_burn_output_merkle_root_bytes
            ),
            "source_checkpoint_ancestry_enforced": True,
            "source_checkpoint_scheduled_height_monotonicity_enforced": True,
            "source_attestation_vote_bytes_each": (
                self.normalized_wire_schema.source_attestation_vote_bytes
            ),
            "lower_finality_certificate_bytes_each": (
                self.normalized_wire_schema.lower_finality_certificate_bytes
            ),
            "lower_header_bytes_each": (
                self.normalized_wire_schema.lower_header_bytes
            ),
            "lower_header_ordered_records_root_bytes_each": (
                self.normalized_wire_schema.lower_header_ordered_records_root_bytes
            ),
            "lower_header_record_count_bytes_each": (
                self.normalized_wire_schema.lower_header_record_count_bytes
            ),
            "lower_header_start_global_version_bytes_each": (
                self.normalized_wire_schema.lower_header_start_global_version_bytes
            ),
            "lower_record_tree_capacity": (
                self.normalized_wire_schema.lower_record_tree_capacity
            ),
            "lower_record_merkle_depth": (
                self.normalized_wire_schema.lower_record_merkle_depth
            ),
            "lower_record_index_bytes_each": (
                self.normalized_wire_schema.lower_record_index_bytes
            ),
            "output_payload_bytes_each": (
                self.normalized_wire_schema.output_payload_bytes
            ),
            "application_transfer_payload_bytes_each": (
                self.normalized_wire_schema.application_transfer_payload_bytes
            ),
            "bundle_output_count_bytes_per_physical_record": (
                self.normalized_wire_schema.bundle_output_count_bytes
            ),
            "bundle_source_tx_index_bytes_per_application_record": (
                self.normalized_wire_schema.bundle_source_tx_index_bytes
            ),
            "bundle_output_count_max": (
                self.normalized_wire_schema.bundle_output_count_max
            ),
            "proof_request_fixed_bytes_each": (
                self.normalized_wire_schema.proof_request_fixed_bytes
            ),
            "proof_request_signed_total_bytes_each": (
                self.normalized_wire_schema.proof_request_signed_total_bytes
            ),
            "two_pc_coordination_bytes_per_transfer": (
                self.normalized_wire_schema.two_pc_prepare_bytes
                + self.normalized_wire_schema.two_pc_vote_bytes
                + self.normalized_wire_schema.two_pc_commit_bytes
                + self.normalized_wire_schema.application_ack_bytes
            ),
            "relay_coordination_bytes_per_transfer": (
                self.normalized_wire_schema.relay_submit_bytes
                + self.normalized_wire_schema.relay_forward_bytes
                + self.normalized_wire_schema.application_ack_bytes
            ),
            "proof_response_bytes_each": (
                self.normalized_wire_schema.proof_response_bytes()
            ),
            "proof_response_source_sibling_hash_count": (
                self.normalized_wire_schema.source_burn_output_merkle_depth
            ),
            "proof_response_source_leaf_count_bytes": 0,
            "proof_response_source_index_bytes": 0,
            "proof_response_source_direction_bytes": 0,
            "proof_response_request_binding": (
                "request_id=Trunc16(SHA256(domain||authenticated_signed_request_132))"
            ),
            "canonical_source_checkpoint_id_rule": (
                "H(domain_separator || encode(source_checkpoint_core_r))"
            ),
            "claim_global_version_rule": "start_global_version + lower_record_index",
            "epoch_end_control_record_bytes_each": (
                self.normalized_wire_schema.epoch_end_control_record_bytes
            ),
            "epoch_transition_payload_bytes_for_N": (
                self.normalized_wire_schema.transition_payload_bytes(self.case.N)
            ),
            "epoch_control_in_steady_state_des": False,
            "receipt_gc_enabled": self.case.normalized_receipt_gc_enabled,
            "source_retention_policy": (
                "no_receipt_gc_all_finalized_outputs_F_t"
                if retention_applies
                else "not_applicable"
            ),
            "retained_request_independent_shared_finality_material_bytes_per_physical_record": (
                retained_shared_material_bytes_per_record
            ),
            "retained_request_independent_output_witness_bytes_each": (
                retained_output_witness_bytes_each
            ),
            "dynamic_request_bound_proof_response_bytes_each": (
                self.normalized_wire_schema.proof_response_bytes()
            ),
            "retained_source_proof_replication_factor": (
                retained_replication_factor
            ),
            "generated_total": self.stats.generated_total,
            "generated_measured": self.stats.generated_measured,
            "generated_cross_shard_measured": generated_cross,
            "generated_intra_shard_measured": (
                self.stats.generated_intra_shard_measured
            ),
            "completed_total_during_measurement": (
                self.stats.completed_total_during_measurement
            ),
            "completed_cross_shard_during_measurement": (
                self.stats.completed_cross_shard_during_measurement
            ),
            "completed_intra_shard_during_measurement": (
                self.stats.completed_intra_shard_during_measurement
            ),
            "completed_total_measured": completed_total,
            "completed_cross_shard_measured": completed_cross,
            "completed_intra_shard_measured": (
                self.stats.completed_intra_shard_measured
            ),
            "total_completion_ratio_by_drain_end": total_ratio,
            "cross_shard_completion_ratio_by_drain_end": cross_ratio,
            "timed_out_cross_shard_by_drain_end": timed_out_cross,
            "timed_out_cross_shard_fraction": (
                timed_out_cross / generated_cross if generated_cross else math.nan
            ),
            "application_goodput_tps": measurement_goodput,
            "total_application_goodput_tps": measurement_goodput,
            "cross_shard_application_goodput_tps": measurement_cross_goodput,
            "primary_goodput_metric": "cross_shard_application_goodput_tps",
            "resource_accounting_scope": (
                "incremental cross-shard coordination only; identical local consensus excluded"
            ),
            "measurement_window_completion_throughput_tps": measurement_goodput,
            "measurement_window_cross_shard_completion_throughput_tps": (
                measurement_cross_goodput
            ),
            "cross_shard_latency_conditional_on_completion_mean_sec": safe_mean(
                self.stats.cross_shard_latencies
            ),
            "cross_shard_latency_conditional_on_completion_median_sec": safe_median(
                self.stats.cross_shard_latencies
            ),
            "cross_shard_latency_conditional_on_completion_p95_sec": safe_p95(
                self.stats.cross_shard_latencies
            ),
            "cross_shard_latency_conditional_on_completion_sample_count": len(
                self.stats.cross_shard_latencies
            ),
            # Incomplete observations are right-censored at the configured
            # drain end and included at their observed follow-up time.  This is
            # an explicit lower bound, not a claim that timeout equals latency.
            "cross_shard_latency_timeout_aware_lower_bound_mean_sec": safe_mean(
                timeout_aware_latencies
            ),
            "cross_shard_latency_timeout_aware_lower_bound_p95_sec": safe_p95(
                timeout_aware_latencies
            ),
            "cross_shard_latency_timeout_aware_sample_count": len(
                timeout_aware_latencies
            ),
            "intra_shard_latency_mean_sec": safe_mean(
                self.stats.intra_shard_latencies
            ),
            "intra_shard_latency_p95_sec": safe_p95(
                self.stats.intra_shard_latencies
            ),
            "physical_ingress_records_total": (
                self.stats.physical_ingress_records_total
            ),
            "physical_ingress_records_measured": (
                self.stats.physical_ingress_records_measured
            ),
            "physical_ingress_record_rate_per_sec": (
                self.stats.physical_ingress_records_measured
                / self.case.measure_sec
            ),
            "application_coordination_ingress_total": (
                self.stats.application_coordination_ingress_total
            ),
            "application_coordination_ingress_measured": (
                self.stats.application_coordination_ingress_measured
            ),
            "application_coordination_ingress_measured_cohort": (
                self.stats.application_coordination_ingress_measured_cohort
            ),
            "application_coordination_ingress_rate_per_sec": (
                self.stats.application_coordination_ingress_measured
                / self.case.measure_sec
            ),
            "application_records_per_physical_ingress_record": (
                self.stats.application_coordination_ingress_measured
                / self.stats.physical_ingress_records_measured
                if self.stats.physical_ingress_records_measured
                else math.nan
            ),
            "physical_ingress_records_per_completed_cross_shard": (
                self.stats.physical_ingress_records_measured
                / completed_cross_window
                if completed_cross_window
                else math.nan
            ),
            "coordination_wait_mean_sec": safe_mean(
                self.stats.coordination_waits
            ),
            "coordination_wait_p95_sec": safe_p95(
                self.stats.coordination_waits
            ),
            "coordination_queue_application_mean": safe_mean(queue_app),
            "coordination_queue_application_p95": safe_p95(queue_app),
            "coordination_queue_application_max": (
                self.stats.coordination_queue_application_max
            ),
            "coordination_queue_application_end": queue_end_app,
            "coordination_queue_application_post_release_mean": safe_mean(
                queue_app_post
            ),
            "coordination_queue_application_post_release_p95": safe_p95(
                queue_app_post
            ),
            "coordination_queue_physical_mean": safe_mean(queue_physical),
            "coordination_queue_physical_p95": safe_p95(queue_physical),
            "coordination_queue_physical_max": (
                self.stats.coordination_queue_physical_max
            ),
            "coordination_queue_physical_end": queue_end_physical,
            "coordination_queue_physical_post_release_mean": safe_mean(
                queue_physical_post
            ),
            "coordination_queue_physical_post_release_p95": safe_p95(
                queue_physical_post
            ),
            "coordination_rounds_total": self.stats.coordination_rounds_total,
            "coordination_release_rounds_total": (
                self.stats.coordination_release_rounds_total
            ),
            "coordination_release_rounds_measured": (
                self.stats.coordination_release_rounds_measured
            ),
            "coordination_blocked_rounds_total": (
                self.stats.coordination_blocked_rounds_total
            ),
            "coordination_budget_limited_rounds_total": (
                self.stats.coordination_budget_limited_rounds_total
            ),
            "actual_finalized_output_fanout_copies_measured": (
                self.stats.finalized_output_fanout_copies_measured
            ),
            "actual_finalized_output_fanout_copies_per_release_mean": safe_mean(
                fanout_samples
            ),
            "actual_finalized_output_fanout_copies_per_release_p95": safe_p95(
                fanout_samples
            ),
            "local_queue_observed_mean": safe_mean(local_queue),
            "local_queue_observed_p95": safe_p95(local_queue),
            "local_queue_observed_max": self.stats.local_queue_max,
            "local_queue_arrival_observed_mean": safe_mean(local_queue),
            "local_queue_arrival_observed_p95": safe_p95(local_queue),
            "local_queue_sampling_semantics": (
                "arrival-observed waiting jobs; not time-weighted"
            ),
            "local_wait_mean_sec": safe_mean(self.stats.local_waits_measured),
            "local_wait_p95_sec": safe_p95(self.stats.local_waits_measured),
            "local_service_operations_total": (
                self.stats.local_service_operations_total
            ),
            "atomic_pair_lock_wait_mean_sec": safe_mean(
                self.stats.pair_lock_waits
            ),
            "atomic_pair_lock_hold_mean_sec": safe_mean(
                self.stats.pair_lock_holds
            ),
            "atomic_pair_lock_grants_total": self.stats.pair_lock_grants_total,
            "sequential_lock_hold_and_wait_count": 0,
            "sharder_digest_batch_mean_application_records": safe_mean(
                self.stats.digest_batch_sizes
            ),
            "sharder_digest_batch_p95_application_records": safe_p95(
                self.stats.digest_batch_sizes
            ),
            "sharder_digest_batch_max_application_records": (
                max(self.stats.digest_batch_sizes)
                if self.stats.digest_batch_sizes
                else math.nan
            ),
            "physical_records_served_total": (
                self.stats.physical_records_served_total
            ),
            "application_records_served_total": (
                self.stats.application_records_served_total
            ),
            "physical_records_served_measured": (
                self.stats.physical_records_served_measured
            ),
            "application_records_served_measured": (
                self.stats.application_records_served_measured
            ),
            "retained_source_finalized_outputs_at_sim_end": (
                retained_finalized_outputs
            ),
            "retained_source_finalized_outputs_measured": (
                retained_finalized_outputs_measured
            ),
            "retained_source_physical_records_at_sim_end": (
                retained_finalized_physical_records
            ),
            "retained_source_physical_records_measured": (
                retained_finalized_physical_records_measured
            ),
            "retained_source_proof_bytes_logical_unique_at_sim_end": (
                retained_unique_bytes
            ),
            "retained_source_proof_bytes_systemwide_at_sim_end": (
                retained_systemwide_bytes
            ),
            "retained_source_proof_bytes": retained_systemwide_bytes,
            "retained_source_proof_bytes_systemwide_growth_per_sec_measured": (
                (
                    retained_finalized_physical_records_measured
                    * retained_shared_material_bytes_per_record
                    + retained_finalized_outputs_measured
                    * retained_output_witness_bytes_each
                )
                * retained_replication_factor
                / self.case.measure_sec
            ),
            "coordination_bytes_measured": cost("total_bytes"),
            "coordination_bytes_per_sec": (
                cost("total_bytes") / self.case.measure_sec
            ),
            "coordination_bytes_per_completed_cross_shard": (
                cost("total_bytes") / completed_cross_window
                if completed_cross_window
                else math.nan
            ),
            "signed_record_bytes_measured": cost("signed_record_bytes"),
            "source_candidate_dissemination_bytes_measured": cost(
                "source_candidate_dissemination_bytes"
            ),
            "source_candidate_dissemination_signature_verifications_measured": cost(
                "source_candidate_dissemination_signature_verifications"
            ),
            "source_candidate_dissemination_service_units_measured": cost(
                "source_candidate_dissemination_service_units"
            ),
            "source_attestation_collection_bytes_measured": cost(
                "source_attestation_collection_bytes"
            ),
            "source_attestation_collection_signature_verifications_measured": cost(
                "source_attestation_collection_signature_verifications"
            ),
            "source_attestation_collection_service_units_measured": cost(
                "source_attestation_collection_service_units"
            ),
            "source_root_proposer_hash_operations_measured": cost(
                "source_root_proposer_hash_operations"
            ),
            "source_root_attester_hash_verifications_measured": cost(
                "source_root_attester_hash_verifications"
            ),
            "source_root_bundle_consumer_hash_verifications_measured": cost(
                "source_root_bundle_consumer_hash_verifications"
            ),
            "source_root_hash_operations_measured": cost(
                "source_root_hash_operations"
            ),
            "source_attestation_signing_operations_accounted": cost(
                "source_attestation_signature_generations"
            ),
            "source_candidate_proposer_signing_operations_accounted": cost(
                "source_candidate_signature_generations"
            ),
            "lower_record_merkle_hash_verifications_measured": cost(
                "lower_record_merkle_hash_verifications"
            ),
            "bundle_consumer_signature_verifications_measured": cost(
                "bundle_consumer_signature_verifications"
            ),
            "bundle_consumer_service_units_measured": cost(
                "bundle_consumer_service_units"
            ),
            "claim_proof_signature_verifications_measured": cost(
                "claim_proof_signature_verifications"
            ),
            "claim_proof_hash_verifications_measured": cost(
                "claim_proof_hash_verifications"
            ),
            "claim_source_output_merkle_hash_verifications_measured": cost(
                "claim_source_output_merkle_hash_verifications"
            ),
            "claim_lower_record_merkle_hash_verifications_measured": cost(
                "claim_lower_record_merkle_hash_verifications"
            ),
            "claim_proof_service_units_measured": cost(
                "claim_proof_service_units"
            ),
            "retention_materialization_bytes_measured": cost(
                "retention_materialization_bytes"
            ),
            "retention_materialization_signature_verifications_measured": cost(
                "retention_materialization_signature_verifications"
            ),
            "retention_materialization_hash_verifications_measured": cost(
                "retention_materialization_hash_verifications"
            ),
            "retention_materialization_service_units_measured": cost(
                "retention_materialization_service_units"
            ),
            "signature_generations_measured": cost("signature_generations"),
            "source_candidate_signature_generations_measured": cost(
                "source_candidate_signature_generations"
            ),
            "source_attestation_signature_generations_measured": cost(
                "source_attestation_signature_generations"
            ),
            "lower_consensus_signature_generations_measured": cost(
                "lower_consensus_signature_generations"
            ),
            "claim_signature_generations_measured": cost(
                "claim_signature_generations"
            ),
            "signature_generation_is_binding_budget_dimension": False,
            "shared_committee_bytes_measured": cost("shared_committee_bytes"),
            "fanout_bytes_measured": cost("fanout_bytes"),
            "bundle_source_locator_framing_bytes_measured": cost(
                "bundle_source_locator_framing_bytes"
            ),
            "proof_bytes_measured": cost("proof_bytes"),
            "signature_verifications_measured": cost(
                "signature_verifications"
            ),
            "signature_verifications_per_sec": (
                cost("signature_verifications") / self.case.measure_sec
            ),
            "signature_verifications_per_completed_cross_shard": (
                cost("signature_verifications") / completed_cross_window
                if completed_cross_window
                else math.nan
            ),
            "hash_verifications_measured": cost("hash_verifications"),
            "hash_verifications_per_sec": (
                cost("hash_verifications") / self.case.measure_sec
            ),
            "hash_verifications_per_completed_cross_shard": (
                cost("hash_verifications") / completed_cross_window
                if completed_cross_window
                else math.nan
            ),
            "service_units_measured": cost("service_units"),
            "service_units_per_sec": (
                cost("service_units") / self.case.measure_sec
            ),
            "service_units_per_completed_cross_shard": (
                cost("service_units") / completed_cross_window
                if completed_cross_window
                else math.nan
            ),
            "byte_budget_utilization": byte_utilization,
            "signature_budget_utilization": signature_utilization,
            "hash_budget_utilization": hash_utilization,
            "service_budget_utilization": service_utilization,
            "bottleneck_resource": bottleneck_resource,
            "bottleneck_budget_utilization": utilization_map[
                bottleneck_resource
            ],
        }


class SimulationModel:
    def __init__(self, case: RunCase):
        self.case = case
        self.env = simpy.Environment()
        self.stats = RunStats()

        # Separate RNG streams to keep shared assumptions aligned as much as possible.
        self.arrival_rng = random.Random(case.seed + 101)
        self.routing_rng = random.Random(case.seed + 202)
        self.network_rng = random.Random(case.seed + 303)
        self.service_rng = random.Random(case.seed + 404)

        self.end_of_measure = case.warmup_sec + case.measure_sec
        self.end_of_sim = self.end_of_measure + case.drain_sec
        self.tx_counter = 0

        self.lock_resources = [
            simpy.Resource(self.env, capacity=case.c_lock) for _ in range(case.N)
        ]
        # Stable source-output identity. The ordered version is proof context,
        # not part of the consume-once key, so the same burn cannot be replayed
        # under a differently packaged proof.
        self.claimed_keys: set[tuple[int, int]] = set()
        self.capacity_per_lower_block = max(1, case.B_l // case.h)

        self.lower_chain = None
        self.external_relayer = None
        self.arete_orderer = None
        if case.system == "sharder":
            self.lower_chain = LowerChainSequencer(
                env=self.env,
                capacity_per_block=self.capacity_per_lower_block,
                interval_sec=case.T_l,
                stats=self.stats,
            )
        elif case.system == "relay":
            self.external_relayer = ExternalRelayer(
                env=self.env,
                capacity_per_round=case.relay_capacity_per_round,
                interval_sec=case.relay_interval_sec,
                stats=self.stats,
            )
        elif case.system == "arete":
            self.arete_orderer = AreteOrderer(
                env=self.env,
                capacity_per_round=case.arete_capacity_per_round,
                interval_sec=case.arete_interval_sec,
                stats=self.stats,
            )

    def sample_network_latency(self) -> float:
        while True:
            value = self.network_rng.gauss(self.case.mu_n, self.case.sigma_n)
            if value > 0.0:
                return value

    def sample_local_inclusion_delay(self) -> float:
        rate = self.case.w / self.case.T_u
        return self.service_rng.expovariate(rate)

    def next_interarrival(self) -> float:
        return self.arrival_rng.expovariate(self.case.lambda_tx_per_sec)

    def route_transaction(self) -> tuple[int, int, bool]:
        source = self.routing_rng.randrange(self.case.N)
        cross = self.routing_rng.random() < self.case.rho
        if not cross:
            return source, source, False
        dest = self.routing_rng.randrange(self.case.N - 1)
        if dest >= source:
            dest += 1
        return source, dest, True

    def generate_transactions(self):
        while True:
            interarrival = self.next_interarrival()
            yield self.env.timeout(interarrival)
            if self.env.now >= self.end_of_measure:
                break

            source, dest, cross = self.route_transaction()
            measure = self.env.now >= self.case.warmup_sec
            tx = Transaction(
                tx_id=self.tx_counter,
                created_at=self.env.now,
                source_shard=source,
                dest_shard=dest,
                cross_shard=cross,
                measure=measure,
            )
            self.tx_counter += 1
            self.stats.generated_total += 1
            if measure:
                self.stats.generated_measured += 1
                if cross:
                    self.stats.generated_cross_shard_measured += 1
                else:
                    self.stats.generated_intra_shard_measured += 1
            self.env.process(self.process_transaction(tx))

    def record_measurement_window_completion(
        self, completed_at: float, *, cross_shard: bool
    ) -> None:
        """Count completions whose completion event falls in the measurement window.

        This output-window counter is intentionally independent of the measured-arrival
        cohort used for drain-end completion ratios and conditional latency.
        """

        if self.case.warmup_sec <= completed_at < self.end_of_measure:
            self.stats.completed_total_during_measurement += 1
            if cross_shard:
                self.stats.completed_cross_shard_during_measurement += 1
            else:
                self.stats.completed_intra_shard_during_measurement += 1

    def process_transaction(self, tx: Transaction):
        if not tx.cross_shard:
            yield from self.process_intra_shard(tx)
            return
        if self.case.system == "baseline":
            yield from self.process_baseline_cross_shard(tx)
        elif self.case.system == "relay":
            yield from self.process_relay_cross_shard(tx)
        elif self.case.system == "arete":
            yield from self.process_arete_cross_shard(tx)
        elif self.case.system == "sharder":
            yield from self.process_sharder_cross_shard(tx)
        else:
            raise ValueError(f"Unsupported system: {self.case.system}")

    def process_intra_shard(self, tx: Transaction):
        inclusion_delay = self.sample_local_inclusion_delay()
        yield self.env.timeout(inclusion_delay)
        completed_at = self.env.now
        self.record_measurement_window_completion(
            completed_at, cross_shard=False
        )
        if tx.measure:
            self.stats.completed_total_measured += 1
            self.stats.completed_intra_shard += 1
            self.stats.intra_shard_latencies.append(completed_at - tx.created_at)

    def process_baseline_cross_shard(self, tx: Transaction):
        src_inclusion_delay = self.sample_local_inclusion_delay()
        yield self.env.timeout(src_inclusion_delay)

        prepare_start = self.env.now
        first_idx, second_idx = sorted((tx.source_shard, tx.dest_shard))

        first_req = self.lock_resources[first_idx].request()
        yield first_req
        hold_start = self.env.now

        second_req = self.lock_resources[second_idx].request()
        yield second_req
        both_acquired_at = self.env.now
        lock_wait_time = both_acquired_at - prepare_start

        try:
            prepare_delay = self.sample_network_latency()
            vote_delay = self.sample_network_latency()
            commit_delay = self.sample_network_latency()
            ack_delay = self.sample_network_latency()

            yield self.env.timeout(prepare_delay)
            yield self.env.timeout(vote_delay)
            yield self.env.timeout(commit_delay)

            dst_inclusion_delay = self.sample_local_inclusion_delay()
            yield self.env.timeout(dst_inclusion_delay)

            yield self.env.timeout(ack_delay)
            completed_at = self.env.now
        finally:
            self.lock_resources[second_idx].release(second_req)
            self.lock_resources[first_idx].release(first_req)

        lock_hold_time = completed_at - hold_start
        self.record_measurement_window_completion(
            completed_at, cross_shard=True
        )

        if tx.measure:
            self.stats.completed_total_measured += 1
            self.stats.completed_cross_shard += 1
            self.stats.intershard_messages_total += 4
            self.stats.cross_shard_latencies.append(completed_at - tx.created_at)
            self.stats.baseline_lock_waits.append(lock_wait_time)
            self.stats.baseline_lock_holds.append(lock_hold_time)

    def process_relay_cross_shard(self, tx: Transaction):
        assert self.external_relayer is not None

        src_inclusion_delay = self.sample_local_inclusion_delay()
        yield self.env.timeout(src_inclusion_delay)

        submit_delay = self.sample_network_latency()
        yield self.env.timeout(submit_delay)
        relay_submit_at = self.env.now

        relay_event = self.external_relayer.submit_transfer(
            tx_id=tx.tx_id,
            source_shard=tx.source_shard,
            dest_shard=tx.dest_shard,
            submitted_at=relay_submit_at,
        )
        relay_result = yield relay_event
        relayed_at = float(relay_result["relayed_at"])
        relay_wait_time = relayed_at - relay_submit_at

        forward_delay = self.sample_network_latency()
        yield self.env.timeout(forward_delay)

        dst_inclusion_delay = self.sample_local_inclusion_delay()
        yield self.env.timeout(dst_inclusion_delay)
        completed_at = self.env.now
        self.record_measurement_window_completion(
            completed_at, cross_shard=True
        )

        if tx.measure:
            self.stats.completed_total_measured += 1
            self.stats.completed_cross_shard += 1
            self.stats.intershard_messages_total += 3
            self.stats.cross_shard_latencies.append(completed_at - tx.created_at)
            self.stats.relay_waits.append(relay_wait_time)
            self.stats.relay_delivery_times.append(
                submit_delay + relay_wait_time + forward_delay
            )

    def process_arete_cross_shard(self, tx: Transaction):
        assert self.arete_orderer is not None

        src_inclusion_delay = self.sample_local_inclusion_delay()
        yield self.env.timeout(src_inclusion_delay)

        request_delay = self.sample_network_latency()
        yield self.env.timeout(request_delay)
        arete_submit_at = self.env.now

        order_event = self.arete_orderer.submit_certificate_request(
            tx_id=tx.tx_id,
            source_shard=tx.source_shard,
            dest_shard=tx.dest_shard,
            submitted_at=arete_submit_at,
        )
        order_result = yield order_event
        ordered_at = float(order_result["ordered_at"])
        ordering_wait_time = ordered_at - arete_submit_at

        certificate_delivery_delay = self.sample_network_latency()
        yield self.env.timeout(certificate_delivery_delay)

        dst_inclusion_delay = self.sample_local_inclusion_delay()
        yield self.env.timeout(dst_inclusion_delay)
        completed_at = self.env.now
        self.record_measurement_window_completion(
            completed_at, cross_shard=True
        )

        if tx.measure:
            self.stats.completed_total_measured += 1
            self.stats.completed_cross_shard += 1
            self.stats.intershard_messages_total += 3
            self.stats.cross_shard_latencies.append(completed_at - tx.created_at)
            self.stats.arete_ordering_waits.append(ordering_wait_time)

    def process_sharder_cross_shard(self, tx: Transaction):
        assert self.lower_chain is not None

        src_inclusion_delay = self.sample_local_inclusion_delay()
        yield self.env.timeout(src_inclusion_delay)
        burn_included_at = self.env.now

        order_event = self.lower_chain.submit_digest(
            tx_id=tx.tx_id,
            source_shard=tx.source_shard,
            submitted_at=burn_included_at,
        )
        order_result = yield order_event
        ordered_at = float(order_result["ordered_at"])
        ordered_version = int(order_result["version"])
        ordering_wait_time = ordered_at - burn_included_at

        proof_start = self.env.now
        proof_request_delay = self.sample_network_latency()
        yield self.env.timeout(proof_request_delay)
        proof_response_delay = self.sample_network_latency()
        yield self.env.timeout(proof_response_delay)
        yield self.env.timeout(self.case.proof_verify_sec)
        proof_time = self.env.now - proof_start

        claim_key = (tx.source_shard, tx.tx_id)
        if claim_key in self.claimed_keys:
            if tx.measure:
                self.stats.duplicate_claim_rejections += 1
            return
        self.claimed_keys.add(claim_key)

        dst_inclusion_delay = self.sample_local_inclusion_delay()
        yield self.env.timeout(dst_inclusion_delay)
        completed_at = self.env.now
        self.record_measurement_window_completion(
            completed_at, cross_shard=True
        )

        if tx.measure:
            self.stats.completed_total_measured += 1
            self.stats.completed_cross_shard += 1
            self.stats.intershard_messages_total += 2
            self.stats.cross_shard_latencies.append(completed_at - tx.created_at)
            self.stats.sharder_src_inclusion.append(src_inclusion_delay)
            self.stats.sharder_ordering_waits.append(ordering_wait_time)
            self.stats.sharder_proof_times.append(proof_time)
            self.stats.sharder_dst_inclusion.append(dst_inclusion_delay)

    def run(self) -> dict[str, Any]:
        self.env.process(self.generate_transactions())
        self.env.run(until=self.end_of_sim)
        return self.summarize_run()

    def summarize_run(self) -> dict[str, Any]:
        def safe_mean(values: list[float]) -> float:
            return float(np.mean(values)) if values else math.nan

        def safe_median(values: list[float]) -> float:
            return float(np.median(values)) if values else math.nan

        def safe_p95(values: list[float]) -> float:
            return float(np.percentile(values, 95)) if values else math.nan

        messages_per_cross = (
            self.stats.intershard_messages_total / self.stats.completed_cross_shard
            if self.stats.completed_cross_shard > 0
            else math.nan
        )
        total_completion_ratio_by_drain_end = (
            self.stats.completed_total_measured / self.stats.generated_measured
            if self.stats.generated_measured > 0
            else math.nan
        )
        cross_shard_completion_ratio_by_drain_end = (
            self.stats.completed_cross_shard
            / self.stats.generated_cross_shard_measured
            if self.stats.generated_cross_shard_measured > 0
            else math.nan
        )
        ordering_mean_queue = (
            float(np.mean(self.stats.ordering_queue_samples))
            if self.stats.ordering_queue_samples
            else 0.0
        )
        ordering_queue_p95 = (
            float(np.percentile(self.stats.ordering_queue_samples, 95))
            if self.stats.ordering_queue_samples
            else 0.0
        )
        ordering_rounds_total = len(self.stats.ordering_queue_samples)
        ordering_observation_duration_sec = self.end_of_sim
        ordering_scheduled_duration_sec = ordering_rounds_total * self.case.T_l
        ordering_queue_end = (
            len(self.lower_chain.queue.queue) if self.lower_chain is not None else 0
        )
        if self.lower_chain is not None:
            ordering_unit_kind = "effective_burn_unit"
            ordering_capacity_per_round = self.capacity_per_lower_block
            ordering_offered_load_rate = self.case.rho * self.case.lambda_tx_per_sec
            ordering_nominal_capacity_rate = (
                self.capacity_per_lower_block / self.case.T_l
                if self.case.T_l > 0.0
                else math.nan
            )
            ordering_offered_load_factor = (
                ordering_offered_load_rate / ordering_nominal_capacity_rate
                if ordering_nominal_capacity_rate > 0.0
                else math.nan
            )
            ordering_output_rate = (
                self.stats.ordered_digests_total / ordering_observation_duration_sec
                if ordering_observation_duration_sec > 0.0
                else math.nan
            )
            ordering_realized_scheduled_capacity_rate = (
                ordering_rounds_total
                * self.capacity_per_lower_block
                / ordering_observation_duration_sec
                if ordering_observation_duration_sec > 0.0
                else math.nan
            )
            ordering_realized_service_fraction = (
                self.stats.ordered_digests_total
                / (ordering_rounds_total * self.capacity_per_lower_block)
                if ordering_rounds_total > 0
                else math.nan
            )

            # Backward-compatible legacy rates retain their original denominator:
            # actual release rounds multiplied by the configured round interval.
            ordered_effective_burn_unit_rate = (
                self.stats.ordered_digests_total / ordering_scheduled_duration_sec
                if ordering_scheduled_duration_sec > 0.0
                else math.nan
            )
            ordering_capacity_effective_burn_unit_rate = ordering_nominal_capacity_rate
            ordering_utilization = ordering_realized_service_fraction
        else:
            ordering_unit_kind = "not_applicable"
            ordering_capacity_per_round = math.nan
            ordering_offered_load_rate = math.nan
            ordering_offered_load_factor = math.nan
            ordering_output_rate = math.nan
            ordering_nominal_capacity_rate = math.nan
            ordering_realized_scheduled_capacity_rate = math.nan
            ordering_realized_service_fraction = math.nan
            ordered_effective_burn_unit_rate = math.nan
            ordering_capacity_effective_burn_unit_rate = math.nan
            ordering_utilization = math.nan
        relay_mean_queue = (
            float(np.mean(self.stats.relay_queue_samples))
            if self.stats.relay_queue_samples
            else 0.0
        )
        arete_mean_queue = (
            float(np.mean(self.stats.arete_queue_samples))
            if self.stats.arete_queue_samples
            else 0.0
        )
        cross_shard_failure_rate = (
            self.stats.failed_cross_shard / self.stats.generated_cross_shard_measured
            if self.stats.generated_cross_shard_measured > 0
            else math.nan
        )

        return {
            "experiment_suite": self.case.experiment_suite,
            "system": self.case.system,
            "seed": self.case.seed,
            "N": self.case.N,
            "lambda_tx_per_sec": self.case.lambda_tx_per_sec,
            "rho": self.case.rho,
            "w": self.case.w,
            "T_u_sec": self.case.T_u,
            "T_l_sec": self.case.T_l,
            "mu_n_sec": self.case.mu_n,
            "sigma_n_sec": self.case.sigma_n,
            "c_lock": self.case.c_lock,
            "B_l_bytes": self.case.B_l,
            "h_bytes": self.case.h,
            "capacity_digests_per_lower_block": self.capacity_per_lower_block,
            "ordering_unit_kind": ordering_unit_kind,
            "proof_verify_sec": self.case.proof_verify_sec,
            "relay_interval_sec": self.case.relay_interval_sec,
            "relay_capacity_per_round": self.case.relay_capacity_per_round,
            "arete_interval_sec": self.case.arete_interval_sec,
            "arete_capacity_per_round": self.case.arete_capacity_per_round,
            "warmup_sec": self.case.warmup_sec,
            "measure_sec": self.case.measure_sec,
            "drain_sec": self.case.drain_sec,
            "generated_total": self.stats.generated_total,
            "generated_measured": self.stats.generated_measured,
            "generated_cross_shard_measured": self.stats.generated_cross_shard_measured,
            "generated_intra_shard_measured": self.stats.generated_intra_shard_measured,
            "completed_total_during_measurement": (
                self.stats.completed_total_during_measurement
            ),
            "completed_cross_shard_during_measurement": (
                self.stats.completed_cross_shard_during_measurement
            ),
            "completed_intra_shard_during_measurement": (
                self.stats.completed_intra_shard_during_measurement
            ),
            "completed_total_measured": self.stats.completed_total_measured,
            "completed_cross_shard": self.stats.completed_cross_shard,
            "completed_intra_shard": self.stats.completed_intra_shard,
            "failed_cross_shard": self.stats.failed_cross_shard,
            "cross_shard_failure_rate": cross_shard_failure_rate,
            "incomplete_measured": self.stats.generated_measured
            - self.stats.completed_total_measured,
            "incomplete_cross_shard_measured": (
                self.stats.generated_cross_shard_measured
                - self.stats.completed_cross_shard
            ),
            "total_completion_ratio_by_drain_end": (
                total_completion_ratio_by_drain_end
            ),
            "cross_shard_completion_ratio_by_drain_end": (
                cross_shard_completion_ratio_by_drain_end
            ),
            "total_completion_ratio": total_completion_ratio_by_drain_end,
            "cross_shard_completion_ratio": (
                cross_shard_completion_ratio_by_drain_end
            ),
            "measurement_window_completion_throughput_tps": (
                self.stats.completed_total_during_measurement / self.case.measure_sec
            ),
            "measurement_window_cross_shard_completion_throughput_tps": (
                self.stats.completed_cross_shard_during_measurement
                / self.case.measure_sec
            ),
            "measurement_window_intra_shard_completion_throughput_tps": (
                self.stats.completed_intra_shard_during_measurement
                / self.case.measure_sec
            ),
            # Backward-compatible aliases.  See the metadata for their legacy
            # cohort/window semantics.
            "completed_total_ratio": total_completion_ratio_by_drain_end,
            "completed_cross_shard_ratio": (
                cross_shard_completion_ratio_by_drain_end
            ),
            "throughput_tps": self.stats.completed_total_measured / self.case.measure_sec,
            "intra_shard_latency_mean_sec": safe_mean(self.stats.intra_shard_latencies),
            "intra_shard_latency_median_sec": safe_median(self.stats.intra_shard_latencies),
            "intra_shard_latency_p95_sec": safe_p95(self.stats.intra_shard_latencies),
            "cross_shard_latency_mean_sec": safe_mean(self.stats.cross_shard_latencies),
            "cross_shard_latency_median_sec": safe_median(self.stats.cross_shard_latencies),
            "cross_shard_latency_p95_sec": safe_p95(self.stats.cross_shard_latencies),
            "cross_shard_latency_conditional_on_completion_mean_sec": safe_mean(
                self.stats.cross_shard_latencies
            ),
            "cross_shard_latency_conditional_on_completion_median_sec": safe_median(
                self.stats.cross_shard_latencies
            ),
            "cross_shard_latency_conditional_on_completion_p95_sec": safe_p95(
                self.stats.cross_shard_latencies
            ),
            "cross_shard_latency_conditional_on_completion_sample_count": len(
                self.stats.cross_shard_latencies
            ),
            "intershard_messages_total": self.stats.intershard_messages_total,
            "intershard_messages_per_completed_cross_shard": messages_per_cross,
            "baseline_lock_wait_mean_sec": safe_mean(self.stats.baseline_lock_waits),
            "baseline_lock_hold_mean_sec": safe_mean(self.stats.baseline_lock_holds),
            "relay_wait_mean_sec": safe_mean(self.stats.relay_waits),
            "relay_delivery_mean_sec": safe_mean(self.stats.relay_delivery_times),
            "relayed_packages_total": self.stats.relayed_packages_total,
            "relay_mean_queue_length": relay_mean_queue,
            "relay_max_queue_length": self.stats.relay_max_queue_length,
            "arete_ordering_wait_mean_sec": safe_mean(self.stats.arete_ordering_waits),
            "arete_certified_total": self.stats.arete_certified_total,
            "arete_mean_queue_length": arete_mean_queue,
            "arete_max_queue_length": self.stats.arete_max_queue_length,
            "sharder_src_inclusion_mean_sec": safe_mean(self.stats.sharder_src_inclusion),
            "sharder_ordering_wait_mean_sec": safe_mean(self.stats.sharder_ordering_waits),
            "sharder_proof_time_mean_sec": safe_mean(self.stats.sharder_proof_times),
            "sharder_dst_inclusion_mean_sec": safe_mean(self.stats.sharder_dst_inclusion),
            "duplicate_claim_rejections": self.stats.duplicate_claim_rejections,
            "ordered_digests_total": self.stats.ordered_digests_total,
            "ordered_effective_burn_units_total": self.stats.ordered_digests_total,
            "ordered_effective_burn_unit_rate_per_sec": ordered_effective_burn_unit_rate,
            "ordering_capacity_effective_burn_unit_rate_per_sec": (
                ordering_capacity_effective_burn_unit_rate
            ),
            "ordering_offered_load_rate": ordering_offered_load_rate,
            "ordering_offered_load_factor": ordering_offered_load_factor,
            "ordering_output_rate": ordering_output_rate,
            "ordering_capacity_per_round": ordering_capacity_per_round,
            "ordering_nominal_capacity_rate": ordering_nominal_capacity_rate,
            "ordering_realized_scheduled_capacity_rate": (
                ordering_realized_scheduled_capacity_rate
            ),
            "ordering_realized_service_fraction": (
                ordering_realized_service_fraction
            ),
            "ordering_observation_duration_sec": ordering_observation_duration_sec,
            "ordering_scheduled_duration_sec": ordering_scheduled_duration_sec,
            "ordering_actual_rounds": ordering_rounds_total,
            "ordering_utilization": ordering_utilization,
            "ordering_rounds_total": ordering_rounds_total,
            "ordering_mean_queue_length": ordering_mean_queue,
            "ordering_queue_p95_length": ordering_queue_p95,
            "ordering_max_queue_length": self.stats.ordering_max_queue_length,
            "ordering_queue_end_length": ordering_queue_end,
        }


def ensure_output_dirs() -> None:
    RESULTS_RUNS_DIR.mkdir(parents=True, exist_ok=True)


def timestamp_now() -> str:
    return datetime.now().strftime("%Y%m%d_%H%M%S")


def build_cases(params: SimulationParams) -> list[RunCase]:
    cases: set[RunCase] = set()

    # Main comparison grid.
    for system in params.systems:
        for N in params.shard_counts:
            for lam in params.arrival_rates:
                for w in params.w_values:
                    for seed in params.seeds:
                        cases.add(
                            RunCase(
                                experiment_suite="main_comparison",
                                system=system,
                                N=N,
                                lambda_tx_per_sec=lam,
                                w=w,
                                seed=seed,
                                rho=params.rho,
                                T_u=params.T_u,
                                T_l=params.T_l,
                                mu_n=params.mu_n,
                                sigma_n=params.sigma_n,
                                c_lock=params.c_lock,
                                B_l=params.B_l,
                                h=params.h,
                                proof_verify_sec=params.proof_verify_sec,
                                relay_interval_sec=params.relay_interval_sec,
                                relay_capacity_per_round=params.relay_capacity_per_round,
                                arete_interval_sec=params.arete_interval_sec,
                                arete_capacity_per_round=params.arete_capacity_per_round,
                                warmup_sec=params.warmup_sec,
                                measure_sec=params.measure_sec,
                                drain_sec=params.drain_sec,
                            )
                        )

    # Sanity check: rho = 0 should make the systems closer.
    for rho_value in params.rho_sanity_values:
        for system in params.systems:
            for lam in params.sanity_arrival_rates:
                for seed in params.seeds:
                    cases.add(
                        RunCase(
                            experiment_suite="rho_zero_sanity",
                            system=system,
                            N=params.sanity_fixed_N,
                            lambda_tx_per_sec=lam,
                            w=params.sanity_fixed_w,
                            seed=seed,
                            rho=rho_value,
                            T_u=params.T_u,
                            T_l=params.T_l,
                            mu_n=params.mu_n,
                            sigma_n=params.sigma_n,
                            c_lock=params.c_lock,
                            B_l=params.B_l,
                            h=params.h,
                            proof_verify_sec=params.proof_verify_sec,
                            relay_interval_sec=params.relay_interval_sec,
                            relay_capacity_per_round=params.relay_capacity_per_round,
                            arete_interval_sec=params.arete_interval_sec,
                            arete_capacity_per_round=params.arete_capacity_per_round,
                            warmup_sec=params.warmup_sec,
                            measure_sec=params.measure_sec,
                            drain_sec=params.drain_sec,
                        )
                    )

    # Sensitivity: proof verification / retrieval cost in Sharder.
    for proof_value in params.proof_verify_sensitivity_values:
        for lam in [rate for rate in params.sanity_arrival_rates if rate >= 60.0]:
            for seed in params.seeds:
                cases.add(
                    RunCase(
                        experiment_suite="proof_sensitivity",
                        system="sharder",
                        N=params.sanity_fixed_N,
                        lambda_tx_per_sec=lam,
                        w=params.sanity_fixed_w,
                        seed=seed,
                        rho=params.rho,
                        T_u=params.T_u,
                        T_l=params.T_l,
                        mu_n=params.mu_n,
                        sigma_n=params.sigma_n,
                        c_lock=params.c_lock,
                        B_l=params.B_l,
                        h=params.h,
                        proof_verify_sec=proof_value,
                        relay_interval_sec=params.relay_interval_sec,
                        relay_capacity_per_round=params.relay_capacity_per_round,
                        arete_interval_sec=params.arete_interval_sec,
                        arete_capacity_per_round=params.arete_capacity_per_round,
                        warmup_sec=params.warmup_sec,
                        measure_sec=params.measure_sec,
                        drain_sec=params.drain_sec,
                    )
                )

    # Sensitivity: lower-chain digest capacity in Sharder.
    for b_l_value in params.B_l_sensitivity_values:
        for lam in [rate for rate in params.sanity_arrival_rates if rate >= 60.0]:
            for seed in params.seeds:
                cases.add(
                    RunCase(
                        experiment_suite="digest_capacity_sensitivity",
                        system="sharder",
                        N=params.sanity_fixed_N,
                        lambda_tx_per_sec=lam,
                        w=params.sanity_fixed_w,
                        seed=seed,
                        rho=params.rho,
                        T_u=params.T_u,
                        T_l=params.T_l,
                        mu_n=params.mu_n,
                        sigma_n=params.sigma_n,
                        c_lock=params.c_lock,
                        B_l=b_l_value,
                        h=params.h,
                        proof_verify_sec=params.proof_verify_sec,
                        relay_interval_sec=params.relay_interval_sec,
                        relay_capacity_per_round=params.relay_capacity_per_round,
                        arete_interval_sec=params.arete_interval_sec,
                        arete_capacity_per_round=params.arete_capacity_per_round,
                        warmup_sec=params.warmup_sec,
                        measure_sec=params.measure_sec,
                        drain_sec=params.drain_sec,
                        )
                )

    # Focused ordering-capacity study across all four systems.
    for system in params.systems:
        for b_l_value in params.ordering_bottleneck_B_l_values:
            matched_arete_capacity = max(1, b_l_value // params.h)
            for lam in params.ordering_bottleneck_arrival_rates:
                for seed in params.seeds:
                    cases.add(
                        RunCase(
                            experiment_suite="ordering_bottleneck_study",
                            system=system,
                            N=params.sanity_fixed_N,
                            lambda_tx_per_sec=lam,
                            w=params.sanity_fixed_w,
                            seed=seed,
                            rho=params.rho,
                            T_u=params.T_u,
                            T_l=params.T_l,
                            mu_n=params.mu_n,
                            sigma_n=params.sigma_n,
                            c_lock=params.c_lock,
                            B_l=b_l_value,
                            h=params.h,
                            proof_verify_sec=params.proof_verify_sec,
                            relay_interval_sec=params.relay_interval_sec,
                            relay_capacity_per_round=params.relay_capacity_per_round,
                            arete_interval_sec=params.arete_interval_sec,
                            arete_capacity_per_round=matched_arete_capacity,
                            warmup_sec=params.warmup_sec,
                            measure_sec=params.measure_sec,
                            drain_sec=params.drain_sec,
                        )
                    )

    # One-factor-at-a-time sensitivity of each baseline's native coordination
    # capacity.  The three native capacity units are intentionally kept
    # distinct rather than presented as equal hardware-resource budgets.
    coordination_capacity_sweeps = [
        ("baseline", "c_lock", params.c_lock_sensitivity_values),
        ("relay", "relay_capacity", params.relay_capacity_sensitivity_values),
        ("arete", "arete_capacity", params.arete_capacity_sensitivity_values),
    ]
    for system, capacity_kind, capacity_values in coordination_capacity_sweeps:
        for capacity_value in capacity_values:
            for lam in params.coordination_capacity_arrival_rates:
                for seed in params.coordination_capacity_seeds:
                    cases.add(
                        RunCase(
                            experiment_suite="coordination_capacity_sensitivity",
                            system=system,
                            N=params.sanity_fixed_N,
                            lambda_tx_per_sec=lam,
                            w=params.sanity_fixed_w,
                            seed=seed,
                            rho=params.rho,
                            T_u=params.T_u,
                            T_l=params.T_l,
                            mu_n=params.mu_n,
                            sigma_n=params.sigma_n,
                            c_lock=(
                                capacity_value
                                if capacity_kind == "c_lock"
                                else params.c_lock
                            ),
                            B_l=params.B_l,
                            h=params.h,
                            proof_verify_sec=params.proof_verify_sec,
                            relay_interval_sec=params.relay_interval_sec,
                            relay_capacity_per_round=(
                                capacity_value
                                if capacity_kind == "relay_capacity"
                                else params.relay_capacity_per_round
                            ),
                            arete_interval_sec=params.arete_interval_sec,
                            arete_capacity_per_round=(
                                capacity_value
                                if capacity_kind == "arete_capacity"
                                else params.arete_capacity_per_round
                            ),
                            warmup_sec=params.warmup_sec,
                            measure_sec=params.measure_sec,
                            drain_sec=params.drain_sec,
                        )
                    )

    # Sensitivity: cross-shard ratio in Sharder.
    for rho_value in params.rho_sensitivity_values:
        for lam in params.sensitivity_arrival_rates:
            for seed in params.seeds:
                cases.add(
                    RunCase(
                        experiment_suite="rho_sensitivity",
                        system="sharder",
                        N=params.sanity_fixed_N,
                        lambda_tx_per_sec=lam,
                        w=params.sanity_fixed_w,
                        seed=seed,
                        rho=rho_value,
                        T_u=params.T_u,
                        T_l=params.T_l,
                        mu_n=params.mu_n,
                        sigma_n=params.sigma_n,
                        c_lock=params.c_lock,
                        B_l=params.B_l,
                        h=params.h,
                        proof_verify_sec=params.proof_verify_sec,
                        relay_interval_sec=params.relay_interval_sec,
                        relay_capacity_per_round=params.relay_capacity_per_round,
                        arete_interval_sec=params.arete_interval_sec,
                        arete_capacity_per_round=params.arete_capacity_per_round,
                        warmup_sec=params.warmup_sec,
                        measure_sec=params.measure_sec,
                        drain_sec=params.drain_sec,
                    )
                )

    # Sensitivity: lower-chain interval in Sharder.
    for t_l_value in params.T_l_sensitivity_values:
        for lam in params.sensitivity_arrival_rates:
            for seed in params.seeds:
                cases.add(
                    RunCase(
                        experiment_suite="lower_chain_interval_sensitivity",
                        system="sharder",
                        N=params.sanity_fixed_N,
                        lambda_tx_per_sec=lam,
                        w=params.sanity_fixed_w,
                        seed=seed,
                        rho=params.rho,
                        T_u=params.T_u,
                        T_l=t_l_value,
                        mu_n=params.mu_n,
                        sigma_n=params.sigma_n,
                        c_lock=params.c_lock,
                        B_l=params.B_l,
                        h=params.h,
                        proof_verify_sec=params.proof_verify_sec,
                        relay_interval_sec=params.relay_interval_sec,
                        relay_capacity_per_round=params.relay_capacity_per_round,
                        arete_interval_sec=params.arete_interval_sec,
                        arete_capacity_per_round=params.arete_capacity_per_round,
                        warmup_sec=params.warmup_sec,
                        measure_sec=params.measure_sec,
                        drain_sec=params.drain_sec,
                    )
                )

    # Sensitivity: DAG width in Sharder.
    for w_value in params.w_sensitivity_values:
        for lam in params.sensitivity_arrival_rates:
            for seed in params.seeds:
                cases.add(
                    RunCase(
                        experiment_suite="dag_width_sensitivity",
                        system="sharder",
                        N=params.sanity_fixed_N,
                        lambda_tx_per_sec=lam,
                        w=w_value,
                        seed=seed,
                        rho=params.rho,
                        T_u=params.T_u,
                        T_l=params.T_l,
                        mu_n=params.mu_n,
                        sigma_n=params.sigma_n,
                        c_lock=params.c_lock,
                        B_l=params.B_l,
                        h=params.h,
                        proof_verify_sec=params.proof_verify_sec,
                        relay_interval_sec=params.relay_interval_sec,
                        relay_capacity_per_round=params.relay_capacity_per_round,
                        arete_interval_sec=params.arete_interval_sec,
                        arete_capacity_per_round=params.arete_capacity_per_round,
                        warmup_sec=params.warmup_sec,
                        measure_sec=params.measure_sec,
                        drain_sec=params.drain_sec,
                    )
                )

    # Scaling: shard-count sweep under fixed per-shard offered load in Sharder.
    for per_shard_load in params.fixed_per_shard_load_values:
        for N in params.shard_counts:
            for seed in params.fixed_per_shard_seeds:
                cases.add(
                    RunCase(
                        experiment_suite="fixed_per_shard_load_scaling",
                        system="sharder",
                        N=N,
                        lambda_tx_per_sec=per_shard_load * N,
                        w=params.sanity_fixed_w,
                        seed=seed,
                        rho=params.rho,
                        T_u=params.T_u,
                        T_l=params.T_l,
                        mu_n=params.mu_n,
                        sigma_n=params.sigma_n,
                        c_lock=params.c_lock,
                        B_l=params.B_l,
                        h=params.h,
                        proof_verify_sec=params.proof_verify_sec,
                        relay_interval_sec=params.relay_interval_sec,
                        relay_capacity_per_round=params.relay_capacity_per_round,
                        arete_interval_sec=params.arete_interval_sec,
                        arete_capacity_per_round=params.arete_capacity_per_round,
                        warmup_sec=params.warmup_sec,
                        measure_sec=params.measure_sec,
                        drain_sec=params.drain_sec,
                    )
                )

    return sorted(
        cases,
        key=lambda case: (
            case.experiment_suite,
            case.system,
            case.N,
            case.lambda_tx_per_sec,
            case.rho,
            case.w,
            case.T_l,
            case.B_l,
            case.proof_verify_sec,
            case.c_lock,
            case.relay_capacity_per_round,
            case.arete_capacity_per_round,
            case.seed,
        ),
    )


def make_normalized_case(
    params: SimulationParams,
    *,
    experiment_suite: str,
    system: str,
    shard_count: int,
    per_shard_load: float,
    seed: int,
    warmup_sec: float,
    measure_sec: float,
    drain_sec: float,
    **overrides: Any,
) -> RunCase:
    case = RunCase(
        experiment_suite=experiment_suite,
        system=system,
        N=shard_count,
        lambda_tx_per_sec=per_shard_load * shard_count,
        w=params.sanity_fixed_w,
        seed=seed,
        rho=params.rho,
        T_u=params.T_u,
        T_l=params.T_l,
        mu_n=params.mu_n,
        sigma_n=params.sigma_n,
        c_lock=params.c_lock,
        B_l=params.B_l,
        h=params.h,
        proof_verify_sec=params.proof_verify_sec,
        relay_interval_sec=params.relay_interval_sec,
        relay_capacity_per_round=params.relay_capacity_per_round,
        arete_interval_sec=params.arete_interval_sec,
        arete_capacity_per_round=params.arete_capacity_per_round,
        warmup_sec=warmup_sec,
        measure_sec=measure_sec,
        drain_sec=drain_sec,
        normalized_local_service_rate_per_shard=(
            params.normalized_local_service_rate_per_shard
        ),
        normalized_coordination_interval_sec=(
            params.normalized_coordination_interval_sec
        ),
        normalized_byte_budget_per_sec=params.normalized_byte_budget_per_sec,
        normalized_signature_budget_per_sec=(
            params.normalized_signature_budget_per_sec
        ),
        normalized_hash_budget_per_sec=params.normalized_hash_budget_per_sec,
        normalized_service_budget_per_sec=(
            params.normalized_service_budget_per_sec
        ),
        normalized_digest_flush_interval_sec=(
            params.normalized_digest_flush_interval_sec
        ),
        normalized_digest_batch_cap=params.normalized_digest_batch_cap,
        normalized_merkle_depth=params.normalized_merkle_depth,
        normalized_budget_reference_shards=(
            params.normalized_budget_reference_shards
        ),
        normalized_hot_destination_probability=(
            params.normalized_hot_destination_probability
        ),
        normalized_node_byzantine_probability=(
            params.normalized_node_byzantine_probability
        ),
    )
    return replace(case, **overrides)


def normalized_profile_dimensions(
    params: SimulationParams, profile: str, *, focused: bool = False
) -> tuple[list[int], float, float, float]:
    if profile not in {"smoke", "full"}:
        raise ValueError("normalized profile must be 'smoke' or 'full'")
    if profile == "smoke":
        seeds = params.normalized_seeds[:1] if focused else params.normalized_seeds[:2]
        return seeds, 5.0, 20.0, 10.0
    return params.normalized_seeds, params.warmup_sec, params.measure_sec, params.drain_sec


def build_normalized_cases(
    params: SimulationParams, profile: str = "full"
) -> list[RunCase]:
    """Build the opt-in equal-budget fixed-per-shard matrix.

    ``smoke`` covers the smallest, middle, and largest shard counts with two
    seeds and a short observation horizon.  ``full`` is the reproducible
    4-system x 5-N x 3-load x 20-seed matrix used for final analysis.
    """

    seeds, warmup_sec, measure_sec, drain_sec = normalized_profile_dimensions(
        params, profile
    )
    if profile == "smoke":
        shard_counts = [
            params.shard_counts[0],
            params.shard_counts[len(params.shard_counts) // 2],
            params.shard_counts[-1],
        ]
        per_shard_loads = [params.fixed_per_shard_load_values[1]]
    else:
        shard_counts = params.shard_counts
        per_shard_loads = params.fixed_per_shard_load_values

    cases: list[RunCase] = []
    for system in params.systems:
        for per_shard_load in per_shard_loads:
            for shard_count in shard_counts:
                for seed in seeds:
                    cases.append(
                        make_normalized_case(
                            params,
                            experiment_suite=NORMALIZED_SUITE,
                            system=system,
                            shard_count=shard_count,
                            per_shard_load=per_shard_load,
                            seed=seed,
                            warmup_sec=warmup_sec,
                            measure_sec=measure_sec,
                            drain_sec=drain_sec,
                        )
                    )
    return sorted(
        cases,
        key=lambda case: (
            case.system,
            case.N,
            case.lambda_tx_per_sec,
            case.seed,
        ),
    )


def normalized_effective_budget_scale(
    *,
    shard_count: int,
    multiplier: float,
    envelope: str,
    reference_shards: int,
) -> float:
    if multiplier <= 0.0 or reference_shards <= 0:
        raise ValueError("budget multiplier/reference must be positive")
    if envelope == "fixed_system_wide":
        return multiplier
    if envelope == "per_shard_scaled":
        return multiplier * shard_count / reference_shards
    raise ValueError(f"unsupported budget envelope: {envelope}")


def build_normalized_focused_cases(
    params: SimulationParams,
    profile: str = "full",
    families: Sequence[str] | None = None,
) -> list[RunCase]:
    """Focused reviewer-requested sensitivities, kept out of the main figure.

    The default formal set contains only dissemination, common-budget, and
    fixed-versus-N-scaled provisioning families.  ``hot_destination`` remains
    available for historical diagnostics when explicitly requested, but is not
    part of the reviewer-facing focused publication profile.
    """

    selected_families = tuple(
        NORMALIZED_REVIEWER_FOCUSED_FAMILIES if families is None else families
    )
    unknown_families = set(selected_families) - set(NORMALIZED_ALL_FOCUSED_FAMILIES)
    if unknown_families:
        raise ValueError(
            "unsupported normalized focused families: "
            + ", ".join(sorted(unknown_families))
        )

    seeds, warmup_sec, measure_sec, drain_sec = normalized_profile_dimensions(
        params, profile, focused=True
    )
    shard_counts = [16, 64, 256]
    per_shard_load = params.fixed_per_shard_load_values[1]
    cases: list[RunCase] = []

    def add_case(
        system: str,
        shard_count: int,
        seed: int,
        dimension: str,
        label: str,
        **overrides: Any,
    ) -> None:
        cases.append(
            make_normalized_case(
                params,
                experiment_suite=NORMALIZED_FOCUSED_SUITE,
                system=system,
                shard_count=shard_count,
                per_shard_load=per_shard_load,
                seed=seed,
                warmup_sec=warmup_sec,
                measure_sec=measure_sec,
                drain_sec=drain_sec,
                normalized_sensitivity_dimension=dimension,
                normalized_variant_label=label,
                **overrides,
            )
        )

    # Hot-destination skew: if source != shard 0, route to shard 0 with
    # probability 0.8; source=0 routes uniformly to a different shard.
    if "hot_destination" in selected_families:
        for system in params.systems:
            for shard_count in shard_counts:
                for routing_mode in ("uniform", "hot_destination"):
                    for seed in seeds:
                        add_case(
                            system,
                            shard_count,
                            seed,
                            "hot_destination",
                            routing_mode,
                            normalized_routing_mode=routing_mode,
                        )

    # Destination-routed dissemination is primary; broadcast-all-N is only a
    # sensitivity for systems producing finalized-output bundles.
    if "fanout_mode" in selected_families:
        for system in ("arete", "sharder"):
            for shard_count in shard_counts:
                for fanout_mode in ("destination_routed", "broadcast_all"):
                    for seed in seeds:
                        add_case(
                            system,
                            shard_count,
                            seed,
                            "fanout_mode",
                            fanout_mode,
                            normalized_fanout_mode=fanout_mode,
                        )

    # Multiplier sensitivity at the 64-shard calibration point.
    reference = params.normalized_budget_reference_shards
    if "budget_multiplier" in selected_families:
        for system in params.systems:
            for multiplier in params.normalized_budget_multiplier_values:
                scale = normalized_effective_budget_scale(
                    shard_count=reference,
                    multiplier=multiplier,
                    envelope="fixed_system_wide",
                    reference_shards=reference,
                )
                for seed in seeds:
                    add_case(
                        system,
                        reference,
                        seed,
                        "budget_multiplier",
                        f"{multiplier:g}x",
                        normalized_budget_multiplier=multiplier,
                        normalized_budget_envelope="fixed_system_wide",
                        normalized_byte_budget_per_sec=(
                            params.normalized_byte_budget_per_sec * scale
                        ),
                        normalized_signature_budget_per_sec=(
                            params.normalized_signature_budget_per_sec * scale
                        ),
                        normalized_hash_budget_per_sec=(
                            params.normalized_hash_budget_per_sec * scale
                        ),
                        normalized_service_budget_per_sec=(
                            params.normalized_service_budget_per_sec * scale
                        ),
                    )

    # Fixed system-wide versus N/64-scaled coordination provisioning.
    if "budget_envelope" in selected_families:
        for system in params.systems:
            for shard_count in shard_counts:
                for envelope in ("fixed_system_wide", "per_shard_scaled"):
                    scale = normalized_effective_budget_scale(
                        shard_count=shard_count,
                        multiplier=1.0,
                        envelope=envelope,
                        reference_shards=reference,
                    )
                    for seed in seeds:
                        add_case(
                            system,
                            shard_count,
                            seed,
                            "budget_envelope",
                            envelope,
                            normalized_budget_envelope=envelope,
                            normalized_byte_budget_per_sec=(
                                params.normalized_byte_budget_per_sec * scale
                            ),
                            normalized_signature_budget_per_sec=(
                                params.normalized_signature_budget_per_sec * scale
                            ),
                            normalized_hash_budget_per_sec=(
                                params.normalized_hash_budget_per_sec * scale
                            ),
                            normalized_service_budget_per_sec=(
                                params.normalized_service_budget_per_sec * scale
                            ),
                        )

    return sorted(
        cases,
        key=lambda case: (
            case.normalized_sensitivity_dimension,
            case.normalized_variant_label,
            case.system,
            case.N,
            case.seed,
        ),
    )


def normalized_max_item_fit_audit(cases: list[RunCase]) -> dict[str, Any]:
    """Audit the largest possible FIFO head item for every normalized case.

    COE/2PC/Relay queue items contain one application record.  A Sharder source
    digest may contain the configured cap.  Broadcast fanout is exactly N;
    destination-routed worst-case fanout is the number of distinct non-source
    destinations that the item can contain, ``min(A, N-1)``.
    """

    resources = {
        "total_bytes": "normalized_byte_budget_per_sec",
        "signature_verifications": "normalized_signature_budget_per_sec",
        "hash_verifications": "normalized_hash_budget_per_sec",
        "service_units": "normalized_service_budget_per_sec",
    }
    max_ratio = -math.inf
    max_ratio_case: dict[str, Any] | None = None
    violations: list[dict[str, Any]] = []
    configuration_worst: dict[tuple[Any, ...], dict[str, Any]] = {}
    for case in cases:
        schema = NormalizedWireSchema(
            committee_validators=case.normalized_committee_n_validators,
            f_byzantine=case.normalized_committee_f_byzantine,
            source_attesters=case.normalized_source_attesters,
            signer_bitmap_bytes=math.ceil(
                max(
                    case.normalized_committee_n_validators,
                    case.normalized_source_attesters,
                )
                / 8
            ),
        )
        application_records = (
            case.normalized_digest_batch_cap if case.system == "sharder" else 1
        )
        physical_records = 1
        if case.system in {"arete", "sharder"}:
            fanout_copies = (
                case.N
                if case.normalized_fanout_mode == "broadcast_all"
                else min(application_records, case.N - 1)
            )
        else:
            fanout_copies = 1
        cost = normalized_resource_cost(
            case.system,
            physical_records,
            application_records,
            case.N,
            normalized_schema=schema,
            merkle_depth=case.normalized_merkle_depth,
            fanout_copies=fanout_copies,
        )
        for resource, budget_field in resources.items():
            budget = float(getattr(case, budget_field)) * float(
                case.normalized_coordination_interval_sec
            )
            value = float(getattr(cost, resource))
            ratio = value / budget
            descriptor = {
                "suite": case.experiment_suite,
                "system": case.system,
                "N": case.N,
                "sensitivity_dimension": case.normalized_sensitivity_dimension,
                "variant_label": case.normalized_variant_label,
                "fanout_mode": case.normalized_fanout_mode,
                "budget_envelope": case.normalized_budget_envelope,
                "budget_multiplier": case.normalized_budget_multiplier,
                "application_records": application_records,
                "physical_records": physical_records,
                "fanout_copies": fanout_copies,
                "resource": resource,
                "cost": value,
                "one_interval_budget": budget,
                "ratio": ratio,
                "margin": budget - value,
                "relative_margin": 1.0 - ratio,
            }
            configuration_key = (
                case.experiment_suite,
                case.system,
                case.N,
                case.lambda_tx_per_sec / case.N,
                case.normalized_sensitivity_dimension,
                case.normalized_variant_label,
                case.normalized_routing_mode,
                case.normalized_fanout_mode,
                case.normalized_budget_envelope,
                case.normalized_budget_multiplier,
                case.normalized_byte_budget_per_sec,
                case.normalized_signature_budget_per_sec,
                case.normalized_hash_budget_per_sec,
                case.normalized_service_budget_per_sec,
                application_records,
                fanout_copies,
            )
            current_worst = configuration_worst.get(configuration_key)
            if current_worst is None or ratio > current_worst["ratio"]:
                configuration_worst[configuration_key] = {
                    **descriptor,
                    "offered_load_per_shard_tx_per_sec": (
                        case.lambda_tx_per_sec / case.N
                    ),
                    "routing_mode": case.normalized_routing_mode,
                }
            if ratio > max_ratio:
                max_ratio = ratio
                max_ratio_case = descriptor
            if value > budget + 1e-9:
                violations.append(descriptor)
    configuration_margins = sorted(
        configuration_worst.values(),
        key=lambda item: (
            item["suite"],
            item["sensitivity_dimension"],
            item["variant_label"],
            item["system"],
            item["N"],
            item["offered_load_per_shard_tx_per_sec"],
        ),
    )
    return {
        "case_count_checked": len(cases),
        "resource_checks": len(cases) * len(resources),
        "all_max_items_fit": not violations,
        "violation_count": len(violations),
        "violations": violations,
        "max_ratio": max_ratio,
        "max_ratio_case": max_ratio_case,
        "distinct_configuration_count": len(configuration_margins),
        "configuration_worst_resource_and_margin": configuration_margins,
        "item_rule": (
            "P=1; A=1 for 2PC/Relay/COE and A=digest_batch_cap for Sharder; "
            "F=N for broadcast_all, otherwise min(A,N-1) for finalized bundles"
        ),
    }


def run_case(case: RunCase) -> dict[str, Any]:
    if case.experiment_suite in NORMALIZED_SUITES:
        return NormalizedSimulationModel(case).run()
    model = SimulationModel(case)
    return model.run()


def write_csv(rows: list[dict[str, Any]], output_path: Path) -> None:
    if not rows:
        raise ValueError(f"No rows to write for {output_path}.")
    fieldnames = list(rows[0].keys())
    with output_path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)


def write_json(payload: dict[str, Any], output_path: Path) -> None:
    with output_path.open("w", encoding="utf-8") as handle:
        json.dump(payload, handle, indent=2, ensure_ascii=False)


def sha256_file(path: Path) -> str:
    """Return a reproducibility hash without mutating the source tree."""

    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


_CSV_INTEGER_PATTERN = re.compile(r"^[+-]?\d+$")


def parse_csv_scalar(value: str) -> Any:
    """Recover primitive scalar types from a raw metrics CSV cell."""

    stripped = value.strip()
    lowered = stripped.lower()
    if lowered == "true":
        return True
    if lowered == "false":
        return False
    if _CSV_INTEGER_PATTERN.fullmatch(stripped):
        return int(stripped)
    try:
        return float(stripped)
    except ValueError:
        return value


def load_raw_metrics_csv(input_path: Path) -> list[dict[str, Any]]:
    """Load a generated raw CSV without normalizing away NaN or infinity."""

    with input_path.open("r", newline="", encoding="utf-8") as handle:
        return [
            {field_name: parse_csv_scalar(value) for field_name, value in row.items()}
            for row in csv.DictReader(handle)
        ]


def aggregate_runs(raw_rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    group_fields = [
        "experiment_suite",
        "system",
        "N",
        "lambda_tx_per_sec",
        "rho",
        "w",
        "T_u_sec",
        "T_l_sec",
        "mu_n_sec",
        "sigma_n_sec",
        "c_lock",
        "B_l_bytes",
        "h_bytes",
        "capacity_digests_per_lower_block",
        "ordering_unit_kind",
        "proof_verify_sec",
        "relay_interval_sec",
        "relay_capacity_per_round",
        "arete_interval_sec",
        "arete_capacity_per_round",
        "warmup_sec",
        "measure_sec",
        "drain_sec",
    ]

    numeric_fields = [
        "generated_total",
        "generated_measured",
        "generated_cross_shard_measured",
        "generated_intra_shard_measured",
        "completed_total_during_measurement",
        "completed_cross_shard_during_measurement",
        "completed_intra_shard_during_measurement",
        "completed_total_measured",
        "completed_cross_shard",
        "completed_intra_shard",
        "failed_cross_shard",
        "cross_shard_failure_rate",
        "incomplete_measured",
        "incomplete_cross_shard_measured",
        "total_completion_ratio_by_drain_end",
        "cross_shard_completion_ratio_by_drain_end",
        "total_completion_ratio",
        "cross_shard_completion_ratio",
        "measurement_window_completion_throughput_tps",
        "measurement_window_cross_shard_completion_throughput_tps",
        "measurement_window_intra_shard_completion_throughput_tps",
        "completed_total_ratio",
        "completed_cross_shard_ratio",
        "throughput_tps",
        "intra_shard_latency_mean_sec",
        "intra_shard_latency_median_sec",
        "intra_shard_latency_p95_sec",
        "cross_shard_latency_mean_sec",
        "cross_shard_latency_median_sec",
        "cross_shard_latency_p95_sec",
        "cross_shard_latency_conditional_on_completion_mean_sec",
        "cross_shard_latency_conditional_on_completion_median_sec",
        "cross_shard_latency_conditional_on_completion_p95_sec",
        "cross_shard_latency_conditional_on_completion_sample_count",
        "intershard_messages_total",
        "intershard_messages_per_completed_cross_shard",
        "baseline_lock_wait_mean_sec",
        "baseline_lock_hold_mean_sec",
        "relay_wait_mean_sec",
        "relay_delivery_mean_sec",
        "relayed_packages_total",
        "relay_mean_queue_length",
        "relay_max_queue_length",
        "arete_ordering_wait_mean_sec",
        "arete_certified_total",
        "arete_mean_queue_length",
        "arete_max_queue_length",
        "sharder_src_inclusion_mean_sec",
        "sharder_ordering_wait_mean_sec",
        "sharder_proof_time_mean_sec",
        "sharder_dst_inclusion_mean_sec",
        "duplicate_claim_rejections",
        "ordered_digests_total",
        "ordered_effective_burn_units_total",
        "ordered_effective_burn_unit_rate_per_sec",
        "ordering_capacity_effective_burn_unit_rate_per_sec",
        "ordering_offered_load_rate",
        "ordering_offered_load_factor",
        "ordering_output_rate",
        "ordering_capacity_per_round",
        "ordering_nominal_capacity_rate",
        "ordering_realized_scheduled_capacity_rate",
        "ordering_realized_service_fraction",
        "ordering_observation_duration_sec",
        "ordering_scheduled_duration_sec",
        "ordering_actual_rounds",
        "ordering_utilization",
        "ordering_rounds_total",
        "ordering_mean_queue_length",
        "ordering_queue_p95_length",
        "ordering_max_queue_length",
        "ordering_queue_end_length",
    ]

    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in raw_rows:
        key = tuple(row[field] for field in group_fields)
        groups.setdefault(key, []).append(row)

    aggregated_rows: list[dict[str, Any]] = []
    for key, rows in sorted(groups.items(), key=lambda item: item[0]):
        aggregated: dict[str, Any] = {field: value for field, value in zip(group_fields, key)}
        aggregated["num_runs"] = len(rows)
        aggregated["seed_list"] = ",".join(str(int(row["seed"])) for row in rows)

        for field in numeric_fields:
            values = np.array([float(row[field]) for row in rows], dtype=float)
            finite_values = values[~np.isnan(values)]
            if finite_values.size == 0:
                aggregated[f"{field}_mean"] = math.nan
                aggregated[f"{field}_std"] = math.nan
                aggregated[f"{field}_ci95_halfwidth"] = math.nan
                aggregated[f"{field}_ci95_low"] = math.nan
                aggregated[f"{field}_ci95_high"] = math.nan
            else:
                mean_value = float(np.mean(finite_values))
                aggregated[f"{field}_mean"] = mean_value
                if finite_values.size < 2:
                    sample_std = math.nan
                    ci95_halfwidth = math.nan
                else:
                    sample_std = float(np.std(finite_values, ddof=1))
                    critical_value = student_t_critical_95(finite_values.size - 1)
                    ci95_halfwidth = (
                        critical_value * sample_std / math.sqrt(finite_values.size)
                    )
                aggregated[f"{field}_std"] = sample_std
                aggregated[f"{field}_ci95_halfwidth"] = ci95_halfwidth
                aggregated[f"{field}_ci95_low"] = mean_value - ci95_halfwidth
                aggregated[f"{field}_ci95_high"] = mean_value + ci95_halfwidth
        aggregated_rows.append(aggregated)

    return aggregated_rows


NORMALIZED_AGGREGATION_GROUP_FIELDS = (
        "experiment_suite",
        "normalization_schema_version",
        "system",
        "system_label",
        "N",
        "lambda_tx_per_sec",
        "offered_load_per_shard_tx_per_sec",
        "rho",
        "routing_mode",
        "hot_destination_shard",
        "configured_hot_destination_probability_if_source_eligible",
        "w",
        "T_u_sec",
        "mu_n_sec",
        "sigma_n_sec",
        "c_lock",
        "proof_verify_sec",
        "warmup_sec",
        "measure_sec",
        "drain_sec",
        "local_service_rate_per_shard_tx_per_sec",
        "local_aggregate_service_rate_tx_per_sec",
        "coordination_interval_sec",
        "byte_budget_per_sec",
        "signature_verification_budget_per_sec",
        "hash_verification_budget_per_sec",
        "service_unit_budget_per_sec",
        "budget_multiplier",
        "budget_envelope",
        "budget_reference_shards",
        "digest_flush_interval_sec",
        "digest_batch_cap",
        "digest_flush_policy",
        "merkle_depth",
        "source_burn_output_merkle_depth",
        "source_burn_output_tree_capacity",
        "source_tx_index_bound_bits",
        "source_output_index_bound_bits",
        "source_outputs_per_transaction_J_max",
        "committee_n_validators",
        "committee_f_byzantine",
        "committee_quorum",
        "source_attester_count",
        "committee_interpretation",
        "independent_node_byzantine_probability",
        "fanout_mode",
        "configured_max_fanout_copies",
        "sensitivity_dimension",
        "variant_label",
        "signed_source_record_bytes_each",
        "source_candidate_message_bytes_each",
        "source_checkpoint_previous_hash_bytes_each",
        "source_burn_output_merkle_root_bytes_each",
        "source_checkpoint_ancestry_enforced",
        "source_checkpoint_scheduled_height_monotonicity_enforced",
        "source_attestation_vote_bytes_each",
        "lower_finality_certificate_bytes_each",
        "lower_header_bytes_each",
        "lower_header_ordered_records_root_bytes_each",
        "lower_header_record_count_bytes_each",
        "lower_header_start_global_version_bytes_each",
        "lower_record_tree_capacity",
        "lower_record_merkle_depth",
        "lower_record_index_bytes_each",
        "output_payload_bytes_each",
        "application_transfer_payload_bytes_each",
        "bundle_output_count_bytes_per_physical_record",
        "bundle_source_tx_index_bytes_per_application_record",
        "bundle_output_count_max",
        "proof_request_fixed_bytes_each",
        "proof_request_signed_total_bytes_each",
        "two_pc_coordination_bytes_per_transfer",
        "relay_coordination_bytes_per_transfer",
        "proof_response_bytes_each",
        "proof_response_source_sibling_hash_count",
        "proof_response_source_leaf_count_bytes",
        "proof_response_source_index_bytes",
        "proof_response_source_direction_bytes",
        "proof_response_request_binding",
        "canonical_source_checkpoint_id_rule",
        "claim_global_version_rule",
        "epoch_end_control_record_bytes_each",
        "epoch_transition_payload_bytes_for_N",
        "epoch_control_in_steady_state_des",
        "signature_generation_is_binding_budget_dimension",
        "receipt_gc_enabled",
        "source_retention_policy",
        "retained_request_independent_shared_finality_material_bytes_per_physical_record",
        "retained_request_independent_output_witness_bytes_each",
        "dynamic_request_bound_proof_response_bytes_each",
        "retained_source_proof_replication_factor",
        "primary_goodput_metric",
        "resource_accounting_scope",
        "local_queue_sampling_semantics",
)


def aggregate_normalized_runs(
    raw_rows: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    """Aggregate normalized rows and disclose finite/nonfinite seed counts."""

    if not raw_rows:
        return []
    group_fields = NORMALIZED_AGGREGATION_GROUP_FIELDS
    numeric_fields = [
        field_name
        for field_name, value in raw_rows[0].items()
        if field_name not in group_fields
        and field_name != "seed"
        and isinstance(value, (int, float))
        and not isinstance(value, bool)
    ]
    groups: dict[tuple[Any, ...], list[dict[str, Any]]] = {}
    for row in raw_rows:
        key = tuple(row[field_name] for field_name in group_fields)
        groups.setdefault(key, []).append(row)

    aggregated_rows: list[dict[str, Any]] = []
    for key, rows in sorted(groups.items(), key=lambda item: item[0]):
        aggregated: dict[str, Any] = {
            field_name: value
            for field_name, value in zip(group_fields, key)
        }
        aggregated["num_runs"] = len(rows)
        aggregated["seed_list"] = ",".join(
            str(int(row["seed"])) for row in rows
        )
        bottleneck_counts: dict[str, int] = {}
        for row in rows:
            name = str(row["bottleneck_resource"])
            bottleneck_counts[name] = bottleneck_counts.get(name, 0) + 1
        aggregated["bottleneck_resource_mode"] = max(
            bottleneck_counts, key=bottleneck_counts.get
        )

        for field_name in numeric_fields:
            values = np.array(
                [float(row[field_name]) for row in rows], dtype=float
            )
            finite_values = values[np.isfinite(values)]
            finite_n = int(finite_values.size)
            nonfinite_n = int(values.size - finite_values.size)
            aggregated[f"{field_name}_finite_n"] = finite_n
            aggregated[f"{field_name}_nonfinite_n"] = nonfinite_n
            if finite_values.size == 0:
                mean_value = sample_std = ci95_halfwidth = math.nan
            else:
                mean_value = float(np.mean(finite_values))
                if finite_values.size < 2:
                    sample_std = ci95_halfwidth = math.nan
                else:
                    sample_std = float(np.std(finite_values, ddof=1))
                    ci95_halfwidth = (
                        student_t_critical_95(finite_values.size - 1)
                        * sample_std
                        / math.sqrt(finite_values.size)
                    )
            aggregated[f"{field_name}_mean"] = mean_value
            aggregated[f"{field_name}_std"] = sample_std
            aggregated[f"{field_name}_ci95_halfwidth"] = ci95_halfwidth
            aggregated[f"{field_name}_ci95_low"] = (
                mean_value - ci95_halfwidth
            )
            aggregated[f"{field_name}_ci95_high"] = (
                mean_value + ci95_halfwidth
            )
        aggregated_rows.append(aggregated)
    return aggregated_rows


def reaggregate_existing_normalized_raw(
    raw_csv_path: Path,
    output_tag: str | None = None,
) -> dict[str, Any]:
    """Reaggregate an immutable normalized raw CSV without rerunning the DES."""

    raw_csv_path = raw_csv_path.resolve()
    if not raw_csv_path.is_file():
        raise FileNotFoundError(raw_csv_path)
    tag = output_tag or f"{timestamp_now()}_finite_counts"
    if not tag or re.fullmatch(r"[A-Za-z0-9_.-]+", tag) is None:
        raise ValueError(
            "reaggregation tag must contain only letters, digits, '.', '_', or '-'"
        )

    raw_sha256_before = sha256_file(raw_csv_path)
    raw_rows = load_raw_metrics_csv(raw_csv_path)
    if not raw_rows:
        raise ValueError(f"No raw rows in {raw_csv_path}.")
    suites = {str(row.get("experiment_suite", "")) for row in raw_rows}
    if not suites or not suites.issubset(NORMALIZED_SUITES):
        raise ValueError(
            "--reaggregate-raw-csv accepts normalized-suite raw rows only; "
            f"found {sorted(suites)}"
        )
    aggregated_rows = aggregate_normalized_runs(raw_rows)
    aggregated_csv_path = RESULTS_RUNS_DIR / f"des_aggregated_metrics_{tag}.csv"
    metadata_json_path = RESULTS_RUNS_DIR / f"des_reaggregation_meta_{tag}.json"
    for output_path in (aggregated_csv_path, metadata_json_path):
        if output_path.exists():
            raise FileExistsError(
                f"Refusing to overwrite existing reaggregation output: {output_path}"
            )

    write_csv(aggregated_rows, aggregated_csv_path)
    raw_sha256_after = sha256_file(raw_csv_path)
    if raw_sha256_after != raw_sha256_before:
        raise RuntimeError("Raw CSV changed during read-only reaggregation.")

    original_metadata_path = raw_csv_path.with_name(
        raw_csv_path.name.replace("des_run_metrics_", "des_run_meta_", 1)
    ).with_suffix(".json")
    finite_metric_count = sum(
        field_name.endswith("_finite_n")
        for field_name in aggregated_rows[0]
    )
    metadata = {
        "script": "03_experiments/code/sharder_simpy.py",
        "operation": "read_only_normalized_raw_reaggregation",
        "generated_at_local": datetime.now().isoformat(timespec="seconds"),
        "aggregation_schema_version": NORMALIZED_AGGREGATION_SCHEMA_VERSION,
        "input": {
            "raw_csv": str(raw_csv_path.relative_to(REPO_ROOT)),
            "raw_sha256_before": raw_sha256_before,
            "raw_sha256_after": raw_sha256_after,
            "raw_unchanged": raw_sha256_before == raw_sha256_after,
            "raw_row_count": len(raw_rows),
            "experiment_suites": sorted(suites),
            "original_run_metadata_json": (
                str(original_metadata_path.relative_to(REPO_ROOT))
                if original_metadata_path.exists()
                else None
            ),
            "original_run_metadata_sha256": (
                sha256_file(original_metadata_path)
                if original_metadata_path.exists()
                else None
            ),
        },
        "aggregation": {
            "aggregate_row_count": len(aggregated_rows),
            "numeric_metric_count": finite_metric_count,
            "finite_value_rule": "numpy.isfinite(value)",
            "nonfinite_value_rule": "NaN, +Inf, and -Inf are nonfinite",
            "count_fields": (
                "Every numeric raw metric emits {metric}_finite_n and "
                "{metric}_nonfinite_n; their sum equals num_runs."
            ),
            "mean_std_ci_policy": (
                "Mean, sample standard deviation (ddof=1), and two-sided 95% "
                "Student-t confidence intervals use finite values only. The CI "
                "degrees of freedom and denominator are finite_n-1 and sqrt(finite_n)."
            ),
            "undefined_policy": (
                "With zero finite values, mean/std/CI are NaN; with one finite "
                "value, mean is reported and std/CI are NaN."
            ),
        },
        "output": {
            "aggregated_csv": str(aggregated_csv_path.relative_to(REPO_ROOT)),
            "aggregated_csv_sha256": sha256_file(aggregated_csv_path),
        },
        "source_sha256": {
            str(Path(__file__).resolve().relative_to(REPO_ROOT)): sha256_file(
                Path(__file__).resolve()
            )
        },
    }
    write_json(metadata, metadata_json_path)
    return {
        "aggregated_csv": aggregated_csv_path,
        "metadata_json": metadata_json_path,
        "raw_sha256": raw_sha256_after,
        "aggregated_sha256": metadata["output"]["aggregated_csv_sha256"],
        "raw_row_count": len(raw_rows),
        "aggregate_row_count": len(aggregated_rows),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Run Sharder DES with SimPy.",
        epilog=(
            "Canonical reporting fields use measurement_window_* for completion "
            "throughput, *_completion_ratio_by_drain_end for cohort completion, "
            "and *_conditional_on_completion_* for latency. Legacy fields remain "
            "in the CSV and are defined in the run metadata."
        ),
    )
    parser.add_argument(
        "--serial",
        action="store_true",
        help="Run cases serially for debugging.",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=None,
        help="Number of worker processes. Defaults to os.cpu_count() in parallel mode.",
    )
    parser.add_argument(
        "--suite",
        type=str,
        default=None,
        help=(
            "Run only this experiment suite (e.g. main_comparison, "
            "fixed_per_shard_load_scaling, coordination_capacity_sensitivity, "
            "normalized_fixed_per_shard_comparison)."
        ),
    )
    parser.add_argument(
        "--normalized-profile",
        choices=("smoke", "full"),
        default="smoke",
        help=(
            "Matrix size for a normalized suite. Main comparison: smoke=24, "
            "full=1200 (20 seeds). Default reviewer-focused sensitivities: "
            "smoke=48, full=960 (20 seeds); committee cost/security is a separate "
            "analytical table and figure."
        ),
    )
    parser.add_argument(
        "--normalized-focused-families",
        type=str,
        default=",".join(NORMALIZED_REVIEWER_FOCUSED_FAMILIES),
        help=(
            "Comma-separated focused families. Reviewer-facing default: "
            "fanout_mode,budget_multiplier,budget_envelope. The historical "
            "hot_destination family is opt-in and not publication-facing."
        ),
    )
    parser.add_argument(
        "--reaggregate-raw-csv",
        type=str,
        default=None,
        help=(
            "Reaggregate an existing normalized raw CSV and exit without running "
            "the DES or rewriting the raw file."
        ),
    )
    parser.add_argument(
        "--reaggregate-tag",
        type=str,
        default=None,
        help=(
            "Optional output tag for --reaggregate-raw-csv; defaults to a new "
            "timestamp plus '_finite_counts'."
        ),
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    ensure_output_dirs()
    if args.reaggregate_tag and not args.reaggregate_raw_csv:
        raise ValueError("--reaggregate-tag requires --reaggregate-raw-csv")
    if args.reaggregate_raw_csv:
        outputs = reaggregate_existing_normalized_raw(
            Path(args.reaggregate_raw_csv), args.reaggregate_tag
        )
        print("Reaggregated existing normalized raw CSV without a DES rerun.")
        print(f"Raw SHA-256 (unchanged): {outputs['raw_sha256']}")
        print(
            f"Rows: {outputs['raw_row_count']} raw -> "
            f"{outputs['aggregate_row_count']} aggregate"
        )
        print(f"Aggregated metrics CSV: {outputs['aggregated_csv']}")
        print(f"Reaggregation metadata JSON: {outputs['metadata_json']}")
        return
    timestamp = timestamp_now()
    params = SimulationParams()
    normalized_requested = args.suite in NORMALIZED_SUITES
    if args.suite == NORMALIZED_SUITE:
        cases = build_normalized_cases(params, args.normalized_profile)
        print(
            f"Built normalized main profile '{args.normalized_profile}': "
            f"{len(cases)} cases."
        )
    elif args.suite == NORMALIZED_FOCUSED_SUITE:
        focused_families = tuple(
            item.strip()
            for item in args.normalized_focused_families.split(",")
            if item.strip()
        )
        cases = build_normalized_focused_cases(
            params, args.normalized_profile, focused_families
        )
        print(
            f"Built normalized focused profile '{args.normalized_profile}': "
            f"{len(cases)} cases across {focused_families}."
        )
    else:
        cases = build_cases(params)
    if args.suite and not normalized_requested:
        cases = {c for c in cases if c.experiment_suite == args.suite}
        print(f"Filtered to suite '{args.suite}': {len(cases)} cases.")

    raw_rows: list[dict[str, Any]] = []
    if args.serial:
        for case in cases:
            raw_rows.append(run_case(case))
    else:
        workers = args.workers or os.cpu_count() or 1
        with ProcessPoolExecutor(max_workers=workers) as executor:
            future_map = {executor.submit(run_case, case): case for case in cases}
            for future in as_completed(future_map):
                raw_rows.append(future.result())

    if normalized_requested:
        raw_rows.sort(
            key=lambda row: (
                row["sensitivity_dimension"],
                row["variant_label"],
                row["system"],
                int(row["N"]),
                float(row["offered_load_per_shard_tx_per_sec"]),
                int(row["seed"]),
            )
        )
        aggregated_rows = aggregate_normalized_runs(raw_rows)
    else:
        raw_rows.sort(
            key=lambda row: (
                row["experiment_suite"],
                row["system"],
                int(row["N"]),
                float(row["lambda_tx_per_sec"]),
                float(row["rho"]),
                int(row["w"]),
                float(row["T_l_sec"]),
                int(row["B_l_bytes"]),
                float(row["proof_verify_sec"]),
                int(row["c_lock"]),
                int(row["relay_capacity_per_round"]),
                int(row["arete_capacity_per_round"]),
                int(row["seed"]),
            )
        )
        aggregated_rows = aggregate_runs(raw_rows)

    raw_csv_path = RESULTS_RUNS_DIR / f"des_run_metrics_{timestamp}.csv"
    aggregated_csv_path = RESULTS_RUNS_DIR / f"des_aggregated_metrics_{timestamp}.csv"
    metadata_json_path = RESULTS_RUNS_DIR / f"des_run_meta_{timestamp}.json"

    write_csv(raw_rows, raw_csv_path)
    write_csv(aggregated_rows, aggregated_csv_path)

    if normalized_requested:
        normalized_schema = NormalizedWireSchema()
        source_paths = [
            Path(__file__).resolve(),
            Path(__file__).resolve().with_name("revision_accounting.py"),
            Path(__file__).resolve().with_name("run_normalized_suite.py"),
            Path(__file__).resolve().parents[1]
            / "tests"
            / "source_burn_sparse_golden_v1.json",
        ]
        suite_command = str(args.suite)
        distinct_schema_configs = sorted(
            {
                (
                    case.normalized_committee_n_validators,
                    case.normalized_committee_f_byzantine,
                    case.normalized_source_attesters,
                )
                for case in cases
            }
        )
        max_item_fit_audit = normalized_max_item_fit_audit(cases)
        metadata = {
            "script": "03_experiments/code/sharder_simpy.py",
            "metrics_schema_version": "2026-08-20.equal-budget.7",
            "generated_at_local": datetime.now().isoformat(timespec="seconds"),
            "experiment_suite": suite_command,
            "profile": args.normalized_profile,
            "focused_families_in_run": sorted(
                {
                    case.normalized_sensitivity_dimension
                    for case in cases
                    if case.experiment_suite == NORMALIZED_FOCUSED_SUITE
                }
            ),
            "reviewer_focused_publication_families": list(
                NORMALIZED_REVIEWER_FOCUSED_FAMILIES
            ),
            "historical_hot_destination_status": (
                "opt-in diagnostic only; not requested by the reviewers and excluded "
                "from the reviewer-facing focused publication run"
            ),
            "publication_seed_policy": (
                "20 fixed seeds for every full-profile cell; smoke uses two "
                "seeds for the main suite and one seed for focused diagnostics"
            ),
            "study_scope": (
                "incremental normal-case cross-shard coordination under common "
                "byte, cryptographic-verification, logical-service, and local "
                "shard-service budgets"
            ),
            "excluded_common_work": (
                "identical local-shard consensus is excluded from incremental "
                "coordination accounting; each protocol still traverses the same "
                "explicit source/destination local-service queues. Source committee "
                "seats are sampled only from the source shard's full validators, so "
                "block-body/state-transition availability follows that identical "
                "excluded local-consensus path; the Sharder-specific authenticated "
                "candidate framing, signature checks, vote collection, and no-GC "
                "retention are included."
            ),
            "system_identifier_mapping": {
                "baseline": "2PC",
                "relay": "Relay",
                "arete": "COE baseline (backward-compatible raw key)",
                "sharder": "Sharder",
            },
            "fixed_per_shard_design": {
                "total_arrival_rate": "lambda = N * offered_load_per_shard",
                "local_service": (
                    "N independent single-server exponential queues at 6 tx/s/shard; "
                    "cross-shard transactions consume both source and destination service"
                ),
                "sharder_physical_ingress": (
                    "one signed digest per source-shard batch, flushed immediately "
                    "at 64 outputs or periodically after 2.5 seconds when partial; "
                    "application burns and physical records have separate counters"
                ),
                "other_physical_ingress": (
                    "one physical coordination record per cross-shard application transfer"
                ),
            },
            "common_coordination_budget": {
                "release_policy": (
                    "periodic FIFO; maximal FIFO prefix fitting all four dimensions; "
                    "unused budget is not carried between rounds"
                ),
                "base_fixed_system_wide_dimensions_per_sec": {
                    "logical_unicast_equivalent_bytes": params.normalized_byte_budget_per_sec,
                    "signature_verifications": params.normalized_signature_budget_per_sec,
                    "hash_verifications": params.normalized_hash_budget_per_sec,
                    "logical_service_units": params.normalized_service_budget_per_sec,
                },
                "calibration": (
                    "analytical comparison envelope calibrated at N=64 and "
                    "lambda/N=2.5 tx/s/shard to expose non-trivial saturation; "
                    "the 800k hash-op/s and 20k logical-service/s dimensions additionally "
                    "guarantee that a fixed-capacity depth-10 lower-list build and one "
                    "maximum 64-application Sharder digest remain individually "
                    "admissible across the declared focused grid, including "
                    "broadcast-all through N=256. This avoids an artificial permanent "
                    "FIFO-head block. These are not measurements of a named CPU, NIC, "
                    "or deployment"
                ),
                "max_fifo_head_item_fit_audit": max_item_fit_audit,
                "budget_multiplier_sensitivity": [0.5, 1.0, 2.0],
                "envelope_definitions": {
                    "fixed_system_wide": "base budget * multiplier, independent of N",
                    "per_shard_scaled": (
                        "base budget * multiplier * N/64; included only as a "
                        "focused provisioning sensitivity"
                    ),
                },
                "service_unit_definition": (
                    "logical non-cryptographic deliveries/parses; signing is not "
                    "a service unit. Signature generation counts are reported "
                    "separately without a CPU mapping; only verification is a binding "
                    "cryptographic budget dimension"
                ),
                "service_unit_formulas": {
                    "2PC": "4*A",
                    "Relay": "3*A",
                    "COE": "n_s*P + q_s*P + P + n*P + (n-1) + 2*n*(n-1) + (n-1) + F*(P+A+2)",
                    "Sharder": (
                        "COE + 2*A proof request/response operations + q_s*P "
                        "retention-materialization deliveries"
                    ),
                    "symbols": (
                        "A=application records, P=physical source records, "
                        "n_s=source attesters, q_s=source quorum, n=lower committee, "
                        "F=actual charged fanout"
                    ),
                },
                "signature_verification_formulas": {
                    "2PC": "4*A",
                    "Relay": "3*A",
                    "COE": "n_s*P + q_s*P + n*q_s*P + (n-1) + 2*n*(n-1) + F*(1+q+q*P)",
                    "Sharder": "COE + (2*q+3)*A + q_s*P*(2*q+1)",
                    "bundle_consumer_term": (
                        "per full-object bundle: one lower-header proposer signature, "
                        "q lower-FC signatures, and q signatures for each of P source records"
                    ),
                    "Sharder_claim_term": (
                        "per application proof: provider verifies request; destination "
                        "verifies response, q source-SC signatures, q lower-FC "
                        "signatures, and one header proposer signature"
                    ),
                    "Sharder_retention_materialization_term": (
                        "for every physical record and each q_s retained copy: q "
                        "source-SC signatures + one lower-header proposer signature "
                        "+ q lower-FC signatures = 2q+1 (23 by default)"
                    ),
                },
                "signature_generation_formulas_reported_nonbinding": {
                    "2PC": "4*A",
                    "Relay": "3*A",
                    "COE": "(1+q_s)*P + 1 + n + n",
                    "Sharder": "COE + 2*A",
                    "interpretation": (
                        "counts are reported in CSV but are not a fifth binding budget "
                        "and are not mapped to CPU time"
                    ),
                },
                "hash_operation_formulas": {
                    "base_COE": "2*n*P + (n-1) + F",
                    "lower_ordered_record_tree": "(n+F)*(P+M_L-1)",
                    "source_burn_output_roots_COE_and_Sharder": (
                        "(1+n_s+F)*(d_output+1)*A: one proposer construction, "
                        "n_s attester reconstructions, and F bundle-consumer "
                        "reconstructions"
                    ),
                    "Sharder_claim_additional": (
                        "A*(d_output+1) source path + A*(d_lower+1) lower path"
                    ),
                    "Sharder_retention_materialization_additional": (
                        "q_s*P*(d_lower+1)"
                    ),
                    "symbols": (
                        "M_L=1024 padded leaves, d_lower=10, d_output=20; "
                        "EMPTY levels are precomputed. Source builders update sorted "
                        "occupied slots and deliberately take no cross-insertion hash "
                        "reuse, exactly 21 hash operations/output/construction"
                    ),
                    "budget_field_note": (
                        "the backward-compatible CSV field is named hash_verifications, "
                        "but this envelope includes declared construction, reconstruction, "
                        "and verification hash operations"
                    ),
                },
                "byte_accounting_identity": {
                    "total_bytes": "sum of every named byte component",
                    "components": list(BYTE_COMPONENTS),
                    "retention_materialization_in_total": True,
                    "bundle_source_locator_framing_note": (
                        "2*P+4*A is a reported subtotal already contained in "
                        "ordered_output_delivery_bytes, not an extra additive component"
                    ),
                },
            },
            "source_checkpoint_collection": {
                "candidate_copies_per_physical_source_record": normalized_schema.source_attesters,
                "authenticated_candidate_bytes_each": normalized_schema.source_candidate_message_bytes,
                "candidate_bytes_definition": "16-byte message header + 116-byte source core + 64-byte proposer signature",
                "candidate_network_bytes_per_default_record": (
                    normalized_schema.source_attesters
                    * normalized_schema.source_candidate_message_bytes
                ),
                "candidate_proposer_signature_verifications_per_default_record": normalized_schema.source_attesters,
                "candidate_logical_delivery_service_units_per_default_record": normalized_schema.source_attesters,
                "source_root_hashing": {
                    "canonical_builder": (
                        "start from precomputed depth-20 EMPTY levels; insert occupied "
                        "slots in increasing order; recompute one leaf and all 20 "
                        "ancestors per insertion; no cross-insertion hash-reuse credit"
                    ),
                    "hashes_per_output_per_construction": 21,
                    "proposer_formula": "21*A",
                    "all_source_attesters_formula": "21*n_s*A",
                    "full_object_bundle_consumers_formula": "21*F*A",
                    "charged_to_common_hash_envelope": True,
                },
                "votes_per_physical_source_record": normalized_schema.quorum,
                "signed_vote_bytes_each": normalized_schema.source_attestation_vote_bytes,
                "vote_bytes_definition": "50-byte header/signer-id/core-hash fields + 64-byte Ed25519 signature",
                "network_bytes_per_default_record": (
                    normalized_schema.quorum
                    * normalized_schema.source_attestation_vote_bytes
                ),
                "collector_signature_verifications_per_default_record": normalized_schema.quorum,
                "logical_delivery_service_units_per_default_record": normalized_schema.quorum,
                "attester_signature_generations_reported": True,
                "candidate_proposer_signature_generations_reported": True,
                "signature_generation_budgeted": False,
                "data_availability_boundary": (
                    "source seats are sampled only among that shard's full validators; "
                    "block body and local state-transition data are already delivered "
                    "by the identical excluded local-consensus path. Candidate framing/"
                    "signature, sparse-root proposer/attester hashing, q_s vote "
                    "collection, bundle-consumer root reconstruction, and q_s-replicated "
                    "no-GC proof retention remain charged as protocol-specific "
                    "incremental work"
                ),
                "lower_validator_verification": (
                    "each lower validator verifies the q_s signatures carried by "
                    "each certified source record"
                ),
            },
            "cryptographic_wire_schema": {
                "default_interpretation": (
                    "illustrative evaluated conditional committee/cost baseline, "
                    "not a production-security target"
                ),
                "signature_scheme": "Ed25519 multisignature list (RFC 8032-sized 64-byte signatures)",
                "aggregate_or_dkg_assumed": False,
                "default_n_validators": normalized_schema.committee_validators,
                "default_n_source_attesters": normalized_schema.source_attesters,
                "default_f": normalized_schema.f_byzantine,
                "default_quorum": normalized_schema.quorum,
                "source_core_record_bytes": normalized_schema.source_core_record_bytes,
                "source_core_without_ancestry_bytes": normalized_schema.source_core_without_ancestry_bytes,
                "source_epoch_bytes": normalized_schema.source_epoch_bytes,
                "source_shard_id_bytes": normalized_schema.source_shard_id_bytes,
                "source_scheduled_height_bytes": normalized_schema.source_scheduled_height_bytes,
                "previous_certified_checkpoint_hash_bytes": normalized_schema.previous_certified_checkpoint_hash_bytes,
                "source_block_hash_bytes": normalized_schema.source_block_hash_bytes,
                "source_burn_output_merkle_root_bytes": (
                    normalized_schema.source_burn_output_merkle_root_bytes
                ),
                "source_burn_output_tree": {
                    "type": "fixed-depth sparse binary Merkle tree",
                    "hash": "SHA-256 over raw concatenation",
                    "delimiter_bytes": 0,
                    "depth": normalized_schema.source_burn_output_merkle_depth,
                    "capacity": normalized_schema.source_burn_output_tree_capacity,
                    "J_max": normalized_schema.source_outputs_per_transaction,
                    "source_tx_index_bound": "0 <= t < 2^16",
                    "output_index_bound": "0 <= j < 16",
                    "slot": "16*t+j; 0 <= slot < 2^20",
                    "empty_leaf_domain": "sharder/source-burn/empty-leaf/v1",
                    "output_leaf_domain": "sharder/source-burn/output-leaf/v1",
                    "internal_node_domain": "sharder/source-burn/internal-node/v1",
                    "empty_rule": (
                        "EMPTY_0=SHA256(empty_leaf_domain); "
                        "EMPTY_(l+1)=SHA256(internal_node_domain||EMPTY_l||EMPTY_l)"
                    ),
                    "occupied_leaf_rule": (
                        "SHA256(output_leaf_domain||exact_84_byte_output_payload)"
                    ),
                    "canonical_builder": (
                        "precompute EMPTY levels, then sparse-update occupied slots in "
                        "increasing order; exactly one leaf plus 20 ancestor hashes per "
                        "output, with no cross-insertion hash-reuse credit"
                    ),
                    "path_sibling_count": 20,
                    "path_order": "bottom-up",
                    "direction_rule": "level l direction is bit l of slot",
                    "source_path_leaf_count_bytes": 0,
                    "source_path_index_bytes": 0,
                    "source_path_direction_bytes": 0,
                    "locator_source": (
                        "authenticated proof request carries uint32 source_tx_index "
                        "and uint32 output_index; validity restricts them to 16/4 bits"
                    ),
                },
                "source_checkpoint_core_field_order": [
                    "epoch",
                    "source_shard",
                    "scheduled_height",
                    "previous_certified_checkpoint_hash",
                    "source_block_hash",
                    "burn_output_merkle_root",
                ],
                "source_checkpoint_signer_rule": (
                    "an honest source signer signs only a candidate that extends "
                    "the latest source-certified checkpoint and advances the "
                    "scheduled height monotonically, and whose burn-output Merkle "
                    "root matches the burn outputs derived from the source block; "
                    "certification may pipeline ahead of lower finality"
                ),
                "lower_validator_rule": (
                    "for each source shard accept only a contiguous prefix: the first "
                    "record extends the last finalized ordered checkpoint and each "
                    "subsequent record extends the prior accepted record; gaps, forks, "
                    "or non-monotone scheduled heights are rejected"
                ),
                "canonical_source_checkpoint_id_and_lower_leaf": (
                    "H(domain_separator || encode(source_checkpoint_core_r)); the "
                    "certificate bytes are not hashed into the canonical identifier"
                ),
                "default_signer_bitmap_bytes": normalized_schema.signer_bitmap_bytes,
                "signature_bytes": normalized_schema.signature_bytes,
                "default_signed_source_record_bytes": normalized_schema.signed_source_record_bytes,
                "default_lower_finality_certificate_bytes": normalized_schema.lower_finality_certificate_bytes,
                "default_proof_response_bytes": normalized_schema.proof_response_bytes(
                    params.normalized_merkle_depth
                ),
                "lower_header_bytes": normalized_schema.lower_header_bytes,
                "lower_header_breakdown_bytes": {
                    "epoch": normalized_schema.lower_header_epoch_bytes,
                    "height": normalized_schema.lower_header_height_bytes,
                    "round": normalized_schema.lower_header_round_bytes,
                    "parent_hash": normalized_schema.lower_header_parent_hash_bytes,
                    "validator_set_root": normalized_schema.lower_header_validator_set_root_bytes,
                    "seed": normalized_schema.lower_header_seed_bytes,
                    "proposer_public_key": normalized_schema.lower_header_proposer_public_key_bytes,
                    "timestamp": normalized_schema.lower_header_timestamp_bytes,
                    "vrf_proof": normalized_schema.lower_header_vrf_proof_bytes,
                    "proposer_signature": normalized_schema.lower_header_proposer_signature_bytes,
                    "ordered_records_root": normalized_schema.lower_header_ordered_records_root_bytes,
                    "record_count": normalized_schema.lower_header_record_count_bytes,
                    "start_global_version": normalized_schema.lower_header_start_global_version_bytes,
                },
                "lower_header_finality_binding": (
                    "the 706-byte lower finality certificate signs the entire 344-byte "
                    "header, including ordered_records_root, record_count, and "
                    "start_global_version"
                ),
                "lower_ordered_record_tree": {
                    "capacity_M_L": normalized_schema.lower_record_tree_capacity,
                    "depth": normalized_schema.lower_record_merkle_depth,
                    "padding": "fixed 1024-leaf typed-record tree with domain-separated empty leaves",
                    "ordinary_steady_state_leaf": "certified source-checkpoint core identifier",
                    "record_types": "ordinary source checkpoint, EOC, and transition records",
                    "claim_global_version": "start_global_version + lower_record_index",
                },
                "source_vote_fixed_bytes": normalized_schema.source_vote_fixed_without_signature_bytes,
                "source_vote_fixed_breakdown_bytes": {
                    "domain_and_type": normalized_schema.source_vote_domain_and_type_bytes,
                    "shard": normalized_schema.source_vote_shard_bytes,
                    "height": normalized_schema.source_vote_height_bytes,
                    "signer_seat": normalized_schema.source_vote_signer_seat_bytes,
                    "core_hash": normalized_schema.source_vote_core_hash_bytes,
                },
                "lower_vote_fixed_bytes": normalized_schema.lower_vote_fixed_without_signature_bytes,
                "lower_vote_fixed_breakdown_bytes": {
                    "domain": normalized_schema.lower_vote_domain_bytes,
                    "type": normalized_schema.lower_vote_type_bytes,
                    "epoch": normalized_schema.lower_vote_epoch_bytes,
                    "height": normalized_schema.lower_vote_height_bytes,
                    "round": normalized_schema.lower_vote_round_bytes,
                    "proposal_hash": normalized_schema.lower_vote_proposal_hash_bytes,
                    "signer_seat": normalized_schema.lower_vote_signer_seat_bytes,
                },
                "output_payload_bytes": normalized_schema.output_payload_bytes,
                "output_payload_breakdown_bytes": {
                    "source_shard": normalized_schema.output_source_shard_bytes,
                    "destination_shard": normalized_schema.output_destination_shard_bytes,
                    "tx_id": normalized_schema.output_tx_id_bytes,
                    "output_index": normalized_schema.output_index_bytes,
                    "receiver": normalized_schema.output_receiver_bytes,
                    "amount": normalized_schema.output_amount_bytes,
                },
                "logical_output_mapping": {
                    "integer_encoding": "u32/u64 big-endian",
                    "txid_encoding": "raw32; emulator integer txid maps by u256 big-endian",
                    "domain_concatenation": "raw bytes; no added delimiter",
                    "receiver_label_mapping": (
                        "SHA256('sharder/receiver-id/v1'||UTF8(receiver_label))"
                    ),
                    "claim_key_mapping": (
                        "SHA256('sharder/claim-key/v1'||u32 source_shard||txid32||u32 output_index)"
                    ),
                },
                "finalized_bundle_nested_output_layout": {
                    "outer_record_count": (
                        "P from the lower header; no duplicate outer count"
                    ),
                    "per_record": (
                        "signed SC 822 + global version 8 + output_count uint16; "
                        "then output_count entries"
                    ),
                    "per_output_entry": "source_tx_index uint32 + output payload 84",
                    "ordering": "strictly increasing (source_tx_index, output_index)",
                    "output_count_range": "0..64 (steady-state DES emits non-empty groups)",
                    "aggregate_constraint": "0 <= A <= 64*P",
                    "locator_grouping_increment": "2*P + 4*A bytes per bundle copy",
                    "consumer_check": (
                        "derive slot=16*t+j from serialized t and output j, reconstruct "
                        "each grouped root, and compare it with that group's certified SC"
                    ),
                },
                "application_transfer_payload_bytes": normalized_schema.application_transfer_payload_bytes,
                "application_transfer_payload_adds": {
                    "nonce": normalized_schema.application_nonce_bytes,
                },
                "normalized_application_message_bytes": {
                    "2pc_prepare": normalized_schema.two_pc_prepare_bytes,
                    "2pc_vote": normalized_schema.two_pc_vote_bytes,
                    "2pc_commit": normalized_schema.two_pc_commit_bytes,
                    "application_ack": normalized_schema.application_ack_bytes,
                    "2pc_total_per_transfer": (
                        normalized_schema.two_pc_prepare_bytes
                        + normalized_schema.two_pc_vote_bytes
                        + normalized_schema.two_pc_commit_bytes
                        + normalized_schema.application_ack_bytes
                    ),
                    "relay_submit": normalized_schema.relay_submit_bytes,
                    "relay_forward": normalized_schema.relay_forward_bytes,
                    "relay_total_per_transfer": (
                        normalized_schema.relay_submit_bytes
                        + normalized_schema.relay_forward_bytes
                        + normalized_schema.application_ack_bytes
                    ),
                },
                "proof_request_fixed_bytes": normalized_schema.proof_request_fixed_bytes,
                "proof_request_fixed_breakdown_bytes": {
                    "message_header": normalized_schema.message_header_bytes,
                    "source_shard": normalized_schema.output_source_shard_bytes,
                    "source_checkpoint_height": normalized_schema.proof_request_source_checkpoint_height_bytes,
                    "source_tx_index": normalized_schema.proof_request_source_tx_index_bytes,
                    "output_index": normalized_schema.output_index_bytes,
                    "claim_key": normalized_schema.proof_request_claim_key_bytes,
                },
                "proof_request_signature_bytes_separate": normalized_schema.signature_bytes,
                "proof_request_signed_total_bytes": normalized_schema.proof_request_signed_total_bytes,
                "proof_response_envelope_bytes": normalized_schema.proof_response_envelope_bytes,
                "proof_response_envelope_breakdown_bytes": {
                    "message_header": normalized_schema.message_header_bytes,
                    "request_id": normalized_schema.proof_response_request_id_bytes,
                    "schema_version": normalized_schema.proof_response_schema_version_bytes,
                    "status": normalized_schema.proof_response_status_bytes,
                    "payload_length": normalized_schema.proof_response_payload_length_bytes,
                    "provider_id": normalized_schema.proof_response_provider_id_bytes,
                },
                "proof_response_signature_bytes_separate": normalized_schema.signature_bytes,
                "proof_response_layout_bytes": normalized_schema.proof_response_layout_bytes(),
                "proof_response_exact_sum": (
                    "64 envelope + 822 signed source record + 344 lower header + "
                    "706 lower FC + 4 lower-record index + 10*32 lower inclusion "
                    "path + 84 output + 20*32 output path + 64 response signature"
                ),
                "proof_response_includes": [
                    "signed source record",
                    "lower header and lower finality certificate",
                    "lower-record index and depth-10 ordered-record inclusion path",
                    "output payload",
                    "depth-20 sibling path binding that output to the source-core "
                    "burn-output Merkle root",
                    "response signature",
                ],
                "application_trace": (
                    "pull only: one 132-byte signed proof request followed by one "
                    "3048-byte request-bound full-object proof response with no "
                    "certificate-cache dependency; no uncounted push or ack"
                ),
                "response_request_binding": (
                    "the 16-byte request_id is Trunc16(SHA256('sharder/proof-request-id/v1'"
                    "||authenticated_signed_request_132)); the verifier retains that "
                    "authenticated request locator. The response does not repeat a "
                    "source leaf count, source index, direction bitmap, or path length"
                ),
                "claim_proof_verification_per_application": {
                    "signature_verifications": 2 * normalized_schema.quorum + 3,
                    "hash_verifications": (
                        params.normalized_merkle_depth
                        + 1
                        + normalized_schema.lower_record_merkle_depth
                        + 1
                    ),
                    "hash_breakdown": (
                        "one source-output leaf hash + 20 path hashes + one canonical "
                        "lower typed-leaf hash + 10 lower inclusion-path hashes"
                    ),
                    "service_units": 2,
                },
                "schema_configs_in_this_run_n_f_ns": distinct_schema_configs,
                "security_sensitivity": (
                    "the separate committee sensitivity artifact reports independent-seat "
                    "binomial and without-replacement hypergeometric P_bad plus an "
                    "epoch-wide (N+1)-committee union bound"
                ),
            },
            "epoch_control_boundary": {
                "steady_state_des_injection": False,
                "reason": (
                    "epoch seal and committee transition are protocol-boundary control "
                    "traffic, reported analytically rather than mixed into steady-state "
                    "coordination releases"
                ),
                "eoc_core_bytes": normalized_schema.epoch_end_control_core_bytes,
                "eoc_certificate_bytes": normalized_schema.lower_finality_certificate_bytes,
                "eoc_certified_record_bytes": normalized_schema.epoch_end_control_record_bytes,
                "transition_payload_formula": "20 + 76*N bytes",
                "transition_payload_examples_bytes": {
                    str(n): normalized_schema.transition_payload_bytes(n)
                    for n in (16, 64, 256)
                },
                "typed_tree_capacity": normalized_schema.lower_record_tree_capacity,
            },
            "finalized_output_dissemination": {
                "primary": (
                    "destination_routed: one copy per distinct destination shard "
                    "represented in the actually released finalized batch"
                ),
                "sensitivity": "broadcast_all: exactly N copies",
                "bundle_formula": (
                    "message header + lower header + lower FC + P*(certified source "
                    "record + global version + uint16 output_count) + A*(uint32 "
                    "source_tx_index + 84-byte proof-bound output)"
                ),
                "delivery_interpretation": (
                    "conservative full-object delivery; Sharder proof responses "
                    "also carry the selected output as a request-bound full object; "
                    "neither path takes certificate-cache credit"
                ),
                "bundle_consumer_verification_per_copy": (
                    "1 lower-header proposer signature + q lower-FC signatures + "
                    "q*P source-record signatures; logical parse service is P+A+2"
                ),
                "reported_fields": [
                    "actual_finalized_output_fanout_copies_measured",
                    "actual_finalized_output_fanout_copies_per_release_mean",
                    "fanout_bytes_measured",
                ],
            },
            "source_proof_retention": {
                "receipt_gc_enabled": False,
                "default_policy": (
                    "no receipt-based reclamation: q_s Sharder source signers retain "
                    "request-independent finalized material for all finalized physical "
                    "records and output witnesses for the full simulated lifetime"
                ),
                "retained_count": (
                    "P(t) finalized physical records and A(t) finalized application "
                    "outputs; A(t) is not U(t), the currently unclaimed subset"
                ),
                "durable_request_independent_bytes": {
                    "shared_per_physical_record": (
                        normalized_schema.retention_shared_finality_material_bytes
                    ),
                    "shared_exact_sum": (
                        "SC822 + lower header344 + lower FC706 + lower record "
                        "index/path(4+320) = 2196; transport header is not stored"
                    ),
                    "output_witness_each": (
                        normalized_schema.retention_output_witness_bytes
                    ),
                    "output_witness_exact_sum": "output84 + 20*32 siblings = 724",
                    "logical_unique_formula": "2196*P + 724*A",
                    "systemwide_formula": "q_s*(2196*P + 724*A)",
                    "locator_index_source": (
                        "source_tx_index t comes from the signer's retained source-block "
                        "position and the authenticated request locator; the durable "
                        "quantity is not claimed to be a standalone self-indexing blob"
                    ),
                },
                "finality_materialization_delivery": {
                    "wire_bytes_per_physical_record_copy": (
                        normalized_schema.retention_materialization_wire_bytes_per_record_copy
                    ),
                    "wire_exact_sum": "message header16 + stored material2196 = 2212",
                    "copies": "q_s per finalized physical record",
                    "signature_verifications_per_copy": (
                        normalized_schema.retention_materialization_signature_verifications_per_record_copy
                    ),
                    "signature_exact_sum": "q source-SC + 1 proposer + q lower-FC = 23",
                    "hash_verifications_per_copy": (
                        normalized_schema.retention_materialization_hash_verifications_per_record_copy
                    ),
                    "hash_exact_sum": "one canonical lower leaf + ten siblings = 11",
                    "service_units_per_copy": 1,
                    "source_output_retransmission": (
                        "none: attesters already received and retained source block "
                        "outputs/witness inputs on the excluded identical local path"
                    ),
                },
                "dynamic_response_bytes_each": normalized_schema.proof_response_bytes(),
                "dynamic_response_storage_rule": (
                    "the 64-byte request-bound envelope and 64-byte provider signature "
                    "are created after a request and are not counted as durable storage"
                ),
                "systemwide_replication": (
                    "q_s source-signer copies; CSV also reports logical-unique bytes"
                ),
                "optional_receipt_gc": (
                    "not implemented. Any future sensitivity must charge destination "
                    "receipt/proof delivery plus verification bytes/work and keep "
                    "that asynchronous reclamation off the two-message critical "
                    "completion path"
                ),
                "reported_fields": [
                    "retained_source_finalized_outputs_at_sim_end",
                    "retained_source_physical_records_at_sim_end",
                    "retained_source_proof_bytes_logical_unique_at_sim_end",
                    "retained_source_proof_bytes_systemwide_at_sim_end",
                    "retained_source_proof_bytes_systemwide_growth_per_sec_measured",
                    "retention_materialization_bytes_measured",
                    "retention_materialization_signature_verifications_measured",
                    "retention_materialization_hash_verifications_measured",
                ],
            },
            "routing_sensitivity": {
                "uniform": "destination uniformly chosen from all non-source shards",
                "hot_destination": (
                    "if source is not shard 0, destination is shard 0 with probability "
                    "0.8; source shard 0 routes uniformly to another shard. Thus the "
                    "unconditional configured hot share is approximately (1-1/N)*0.8."
                ),
            },
            "two_pc_locking": {
                "policy": (
                    "atomic two-endpoint acquisition with endpoint-conflict FIFO: "
                    "a later pair bypasses only if endpoint-disjoint from all earlier "
                    "blocked requests"
                ),
                "partial_first_lock_while_waiting": False,
                "sequential_hold_and_wait_artifact": False,
                "global_head_of_line_blocking": False,
            },
            "metric_definitions": {
                "primary_goodput": (
                    "cross_shard_application_goodput_tps = cross-shard completion "
                    "events in the measurement window / measure_sec"
                ),
                "completion_ratio_by_drain_end": (
                    "measurement-arrival cohort completed by the configured drain end"
                ),
                "conditional_latency": (
                    "latency only for the measurement-arrival cohort completed by drain end"
                ),
                "timeout_aware_lower_bound_latency": (
                    "completed latency when observed; otherwise right-censored follow-up "
                    "to drain end; a lower bound, not timeout imputation"
                ),
                "physical_ingress_rate": (
                    "physical coordination records submitted during measurement / measure_sec"
                ),
                "resource_rates": (
                    "resource cost of releases occurring during measurement / measure_sec"
                ),
                "coordination_queue_sampling": (
                    "periodic samples immediately before and after release; the "
                    "post-release application queue is the backlog metric"
                ),
                "local_queue_sampling": (
                    "waiting jobs observed at local-service arrivals; not time-weighted"
                ),
                "coordination_blocked_round": (
                    "even the FIFO head cannot fit one budget interval"
                ),
            },
            "known_abstractions": [
                "analytical logical-unicast bytes and operation counts, not measured CPU/NIC traces",
                "one successful BFT round; failed views and retransmission excluded",
                "single-server exponential local shard service",
                "normal-case network delays without partitions or Byzantine scheduling",
                "committee security probabilities are conditional illustrations, not production claims",
            ],
            "aggregation": {
                "aggregation_schema_version": NORMALIZED_AGGREGATION_SCHEMA_VERSION,
                "seeds_full_profile": 20,
                "confidence_interval": (
                    "two-sided 95% Student-t interval across finite seed values; "
                    "degrees of freedom and denominator use finite_n-1 and "
                    "sqrt(finite_n), respectively"
                ),
                "finite_nonfinite_counts": (
                    "every numeric metric emits {metric}_finite_n and "
                    "{metric}_nonfinite_n alongside mean/std/CI; the counts sum "
                    "to num_runs and classify values with numpy.isfinite"
                ),
            },
            "reproduction": {
                "this_suite_smoke": (
                    f"python 03_experiments/code/sharder_simpy.py --suite "
                    f"{suite_command} --normalized-profile smoke --workers 4"
                ),
                "this_suite_full": (
                    f"python 03_experiments/code/sharder_simpy.py --suite "
                    f"{suite_command} --normalized-profile full --workers 4"
                ),
                "committee_cost_security": (
                    "python 03_experiments/code/normalized_committee_sensitivity.py"
                ),
            },
            "source_sha256": {
                str(path.relative_to(REPO_ROOT)): sha256_file(path)
                for path in source_paths
                if path.exists()
            },
            "shared_sparse_tree_golden_vector": {
                "path": "03_experiments/tests/source_burn_sparse_golden_v1.json",
                "hash_rule": "SHA-256 raw domain concatenation with no delimiter",
                "cross_module_use": "normalized accounting and prototype/emulator unit parity",
            },
            "parameters": asdict(params),
            "num_cases": len(cases),
            "parallel_mode": not args.serial,
            "workers_requested": args.workers,
            "output_files": {
                "raw_csv": str(raw_csv_path.relative_to(REPO_ROOT)),
                "aggregated_csv": str(aggregated_csv_path.relative_to(REPO_ROOT)),
                "metadata_json": str(metadata_json_path.relative_to(REPO_ROOT)),
            },
        }
        write_json(metadata, metadata_json_path)
        print("Generated normalized equal-budget DES outputs.")
        print(f"Raw run metrics CSV: {raw_csv_path}")
        print(f"Aggregated metrics CSV: {aggregated_csv_path}")
        print(f"Metadata JSON: {metadata_json_path}")
        return

    metadata = {
        "script": "scripts/sharder_simpy.py",
        "metrics_schema_version": "2026-08-19.1",
        "generated_at_local": datetime.now().isoformat(timespec="seconds"),
        "study_scope": "normal-case path only",
        "system_identifier_mapping": {
            "arete": "COE baseline (backward-compatible internal/raw key; not a faithful Arete implementation)"
        },
        "out_of_scope": [
            "abnormal block replacement",
            "super committee intervention",
            "Byzantine scheduling",
            "forged proofs",
            "network partition scenarios",
        ],
        "modeling_choices": {
            "upper_chain": "Equivalent service-rate approximation with exponential local inclusion delay and mean T_u / w.",
            "lower_chain": (
                "Periodic FIFO ordering with capacity floor(B_l / h) effective "
                "ordered-burn units per lower-chain block; the DES does not model "
                "physical upper-block digest batching."
            ),
            "baseline_2pc_messages": 4,
            "relay_messages": 3,
            "relay_model": "Monoxide-style asynchronous relay queue with periodic release and one external relayer.",
            "arete_messages": 3,
            "arete_model": "Certify-order-execute abstraction with one ordering shard and destination execution after certificate delivery.",
            "sharder_proof_messages": 2,
            "proof_model": "proof request + proof response + fixed local verification delay",
            "single_consumption_rule": "stable claim key = (source shard id, source tx id); ordered version is proof context only",
            "ordering_metrics": {
                "unit_kind": "effective_burn_unit for Sharder; not_applicable otherwise",
                "observation_scope": (
                    "configured warm-up + measurement + drain duration"
                ),
                "actual_rounds": (
                    "number of release events processed before the simulation stop"
                ),
                "offered_load_rate": "rho * lambda_tx_per_sec",
                "offered_load_factor": (
                    "ordering_offered_load_rate / ordering_nominal_capacity_rate"
                ),
                "output_rate": (
                    "ordered effective burn units / ordering_observation_duration_sec"
                ),
                "nominal_capacity_rate": (
                    "ordering_capacity_per_round / T_l_sec"
                ),
                "realized_scheduled_capacity_rate": (
                    "ordering_actual_rounds * ordering_capacity_per_round / "
                    "ordering_observation_duration_sec"
                ),
                "realized_service_fraction": (
                    "ordered effective burn units / "
                    "(ordering_actual_rounds * ordering_capacity_per_round)"
                ),
                "queue_sampling": "queue length immediately before each ordering release",
            },
        },
        "metric_definitions": {
            "measurement_window": "[warmup_sec, warmup_sec + measure_sec)",
            "completed_total_during_measurement": (
                "all completion events in the measurement window, irrespective of "
                "arrival cohort; used for measurement-window completion throughput"
            ),
            "completed_cross_shard_during_measurement": (
                "cross-shard completion events in the measurement window, irrespective "
                "of arrival cohort"
            ),
            "measurement_window_completion_throughput_tps": (
                "completed_total_during_measurement / measure_sec"
            ),
            "drain_end_completion_ratio": (
                "transactions arriving in the measurement window that complete by the "
                "configured drain end, divided by measurement-window arrivals"
            ),
            "conditional_cross_shard_latency": (
                "latency of cross-shard transactions arriving in the measurement "
                "window and completing by drain end; incomplete transactions are excluded"
            ),
        },
        "backward_compatible_metric_fields": {
            "completed_total_measured": (
                "measurement-arrival cohort completed by drain end"
            ),
            "completed_cross_shard": (
                "cross-shard measurement-arrival cohort completed by drain end"
            ),
            "completed_total_ratio": "alias of total_completion_ratio_by_drain_end",
            "completed_cross_shard_ratio": (
                "alias of cross_shard_completion_ratio_by_drain_end"
            ),
            "total_completion_ratio": "alias of total_completion_ratio_by_drain_end",
            "cross_shard_completion_ratio": (
                "alias of cross_shard_completion_ratio_by_drain_end"
            ),
            "throughput_tps": (
                "legacy field: completed_total_measured / measure_sec; use "
                "measurement_window_completion_throughput_tps for output-window throughput"
            ),
            "cross_shard_latency_mean_sec": (
                "alias of cross_shard_latency_conditional_on_completion_mean_sec"
            ),
            "cross_shard_latency_median_sec": (
                "alias of cross_shard_latency_conditional_on_completion_median_sec"
            ),
            "cross_shard_latency_p95_sec": (
                "alias of cross_shard_latency_conditional_on_completion_p95_sec"
            ),
            "ordered_effective_burn_unit_rate_per_sec": (
                "legacy scheduled-span rate: ordered units / "
                "ordering_scheduled_duration_sec"
            ),
            "ordering_capacity_effective_burn_unit_rate_per_sec": (
                "alias of ordering_nominal_capacity_rate"
            ),
            "ordering_utilization": (
                "alias of ordering_realized_service_fraction"
            ),
            "ordering_rounds_total": "alias of ordering_actual_rounds",
        },
        "experiment_suites": {
            "main_comparison": "Main 2PC-vs-Relay-vs-COE-baseline-vs-Sharder comparison at rho=0.3 over the standard N/lambda/w grid.",
            "rho_zero_sanity": "Sanity check with rho=0 at fixed N=16 and w=4 to verify that all systems become closer when cross-shard traffic disappears.",
            "proof_sensitivity": "Sharder-only sensitivity sweep over proof verification delay at fixed N=16 and w=4.",
            "digest_capacity_sensitivity": "Sharder-only sensitivity sweep over lower-chain digest capacity via B_l at fixed N=16 and w=4.",
            "ordering_bottleneck_study": "Focused ordering-capacity sweep across 2PC, Relay, the COE baseline, and Sharder at N=16, rho=0.3, w=4, and T_l=10 s.",
            "coordination_capacity_sensitivity": (
                "One-factor-at-a-time native-capacity sweeps for 2PC c_lock, "
                "Relay release capacity, and COE certificate-release capacity at "
                "N=16, rho=0.3, w=4, and 20 seeds. Native capacity units are not "
                "claimed to represent equal hardware-resource budgets."
            ),
            "rho_sensitivity": "Sharder-only sensitivity sweep over the cross-shard ratio rho at fixed N=16 and w=4.",
            "lower_chain_interval_sensitivity": "Sharder-only sensitivity sweep over the lower-chain interval T_l at fixed N=16 and w=4.",
            "dag_width_sensitivity": "Sharder-only sensitivity sweep over the Block-DAG width w at fixed N=16 and rho=0.3.",
            "fixed_per_shard_load_scaling": (
                "Sharder-only shard-count sweep at fixed per-shard offered loads "
                "using 20 seeds."
            ),
        },
        "aggregation": {
            "standard_deviation": "sample standard deviation across finite seed results (ddof=1)",
            "confidence_interval": (
                "two-sided 95% Student-t interval: mean +/- "
                "t_(0.975,n-1) * sample_std / sqrt(n)"
            ),
            "critical_values": (
                "embedded exact lookup for df=1..30; Cornish-Fisher expansion "
                "for larger df"
            ),
            "ci_fields": "*_ci95_halfwidth, *_ci95_low, *_ci95_high",
        },
        "parameters": asdict(params),
        "num_cases": len(cases),
        "parallel_mode": not args.serial,
        "workers_requested": args.workers,
        "output_files": {
            "raw_csv": str(raw_csv_path.relative_to(REPO_ROOT)),
            "aggregated_csv": str(aggregated_csv_path.relative_to(REPO_ROOT)),
            "metadata_json": str(metadata_json_path.relative_to(REPO_ROOT)),
        },
    }
    write_json(metadata, metadata_json_path)

    print("Generated Phase 2 DES outputs.")
    print(f"Raw run metrics CSV: {raw_csv_path}")
    print(f"Aggregated metrics CSV: {aggregated_csv_path}")
    print(f"Metadata JSON: {metadata_json_path}")


if __name__ == "__main__":
    main()
