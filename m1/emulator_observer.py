"""Observe four elapsed-time components on one matched, fully paced emulator workload."""

import argparse
from contextlib import ExitStack
import csv
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json
import math
from pathlib import Path
from statistics import mean
import struct
import sys
import threading
import time
from unittest.mock import patch


def identity(tx):
    return tx.source_shard, tx.tx_id, tx.output_index


def observe_case(em, case, proof_details=None):
    generated_hash = hashlib.sha256()
    published = {}
    destination_wait = {}
    completions = []
    thread = threading.local()

    # The generator is the only producer of new transactions. The digest is
    # over scheduled input, independently of the wall timing of either system.
    mark_generated = em.MetricsCollector.mark_generated
    def generated(metrics, tx):
        generated_hash.update(struct.pack(">QdII??", tx.tx_id, tx.created_sim,
                                          tx.source_shard, tx.dest_shard, tx.cross_shard, tx.measure))
        return mark_generated(metrics, tx)

    # A normal ordered_burn_block is enqueued AFTER the lower state commit.
    # Remember the first publication, even if its outbox later sends a copy.
    put = em.BoundedPriorityInbox.put
    def inbox_put(inbox, message):
        if message["kind"] == "ordered_burn_block":
            publication_time = time.monotonic()
            for tx in message["burn_txs"]:
                if tx.measure:
                    published.setdefault(identity(tx), publication_time)
        return put(inbox, message)

    # Tie the destination lock callback (which can be deferred) to the
    # transaction being handled on this shard thread.
    prepare = em.ShardNode.handle_2pc_prepare
    def handle_prepare(shard, message):
        thread.transaction = message["tx"]
        try:
            return prepare(shard, message)
        finally:
            del thread.transaction

    acquire = em.ShardNode.try_acquire_dst_lock
    def acquire_destination(shard, callback):
        tx = thread.transaction
        if not tx.measure:
            return acquire(shard, callback)
        requested_at = time.monotonic()
        def granted():
            destination_wait[identity(tx)] = time.monotonic() - requested_at
            return callback()
        return acquire(shard, granted)

    def record(metrics, tx, end):
        if not tx.measure or not metrics.completion_is_by_drain_end(tx, end):
            return
        start = tx.created_wall
        source = tx.burn_included_wall
        if case.system == "sharder":
            final = published[identity(tx)]
            verified = tx.proof_verified_wall
            intervals = [source - start, final - source, verified - final, end - verified]
            src_wait = dst_wait = 0.
        else:
            src_wait = tx.lock_acquired_wall - source
            dst_wait = destination_wait.pop(identity(tx))
            intervals = [source-start, src_wait+dst_wait, end-source-src_wait-dst_wait, 0.]
        elapsed = end-start
        if min(intervals) < 0 or not math.isclose(sum(intervals), elapsed, abs_tol=1e-8):
            raise ValueError(f"Invalid probe times for {identity(tx)}")
        source_s, coordination_s, exchange_s, destination_s = map(metrics.to_sim, intervals)
        row = dict(system=case.system, seed=case.seed, tx_id=tx.tx_id, source_shard=tx.source_shard,
                   destination_shard=tx.dest_shard, output_index=tx.output_index,
                   arrival_sim_s=tx.created_sim, source_s=source_s, coordination_s=coordination_s,
                   exchange_s=exchange_s, destination_s=destination_s, total_s=metrics.to_sim(elapsed),
                   source_slot_wait_s=metrics.to_sim(src_wait), destination_slot_wait_s=metrics.to_sim(dst_wait),
                   created_wall_monotonic_s=start, source_included_wall_monotonic_s=source,
                   lower_published_wall_monotonic_s=(final if case.system == "sharder" else ""),
                   proof_verified_wall_monotonic_s=(verified if case.system == "sharder" else ""),
                   completed_wall_monotonic_s=end)
        if proof_details is not None:
            row.update(proof_details(tx, final, verified, metrics))
        completions.append(row)

    # The completion timestamp is an argument supplied by the original
    # collector call site. Probe work occurs after the original sample.
    def at_completion(original):
        def marked(metrics, tx, end):
            result = original(metrics, tx, end)
            record(metrics, tx, end)
            return result
        return marked

    with ExitStack() as hooks:
        hooks.enter_context(patch.object(em.MetricsCollector, "mark_generated", generated))
        if case.system == "sharder":
            hooks.enter_context(patch.object(em.BoundedPriorityInbox, "put", inbox_put))
            name = "mark_cross_completed"
        else:
            hooks.enter_context(patch.object(em.ShardNode, "handle_2pc_prepare", handle_prepare))
            hooks.enter_context(patch.object(em.ShardNode, "try_acquire_dst_lock", acquire_destination))
            name = "mark_2pc_cross_completed"
        hooks.enter_context(patch.object(em.MetricsCollector, name, at_completion(getattr(em.MetricsCollector, name))))
        raw = em.run_case(case)
    if len(completions) != raw["completed_cross_shard"] or len({r["tx_id"] for r in completions}) != len(completions):
        raise ValueError("The probe sample differs from the completed arrival cohort")
    if not math.isclose(mean(r["total_s"] for r in completions), raw["cross_shard_latency_mean_sec"], abs_tol=1e-10):
        raise ValueError("Probe means differ from the original collector")
    for field, released_field in (("source_s","sharder_src_inclusion_mean_sec"),
                                  ("destination_s","sharder_dst_inclusion_mean_sec")):
        if case.system=="sharder" and not math.isclose(mean(r[field] for r in completions),
                                                      raw[released_field], abs_tol=1e-10):
            raise ValueError("Measured endpoints differ from the original collector")
    return completions, raw, generated_hash.hexdigest()

