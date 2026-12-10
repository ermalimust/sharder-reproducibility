"""Replay seed 11 with the four stage probes and timestamp the proof path."""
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
import sys
import threading
import time
from unittest.mock import patch

from emulator_observer import observe_case


def save_rows(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def observe_backend(em, case, backend):
    # Timestamps are the first occurrence per immutable key. Different phases
    # are added by single-producer shard threads; samples are read on completion.
    first_request, ordered_handler, proof_ready, scheduled, arrival, handle = {}, {}, {}, {}, {}, {}
    local = threading.local()
    put = em.BoundedPriorityInbox.put
    def inbox_put(inbox, message):
        if message["kind"] == "claim_request":
            first_request.setdefault(message["claim_key"], time.monotonic())
        elif message["kind"] == "proof_response":
            arrival.setdefault(message["proof"].claim_key, time.monotonic())
        return put(inbox, message)

    ordered = em.ShardNode.handle_ordered_burn_block
    def handle_ordered(shard, message):
        now = time.monotonic()
        for tx in message["burn_txs"]:
            if tx.measure:
                ordered_handler.setdefault(tx.burn_output().claim_key, now)
        return ordered(shard, message)

    waiters = em.ShardNode.serve_ready_claim_request_waiters
    def ready(shard, claim_keys=None):
        if claim_keys is not None:
            now = time.monotonic()
            for key in claim_keys:
                proof_ready.setdefault(key, now)
        return waiters(shard, claim_keys)

    serve = em.ShardNode.serve_claim_request
    def serving(shard, message):
        local.serving = message["claim_key"]
        try:
            return serve(shard, message)
        finally:
            del local.serving

    schedule = em.ShardNode.schedule_action
    def scheduling(shard, delay_sim_sec, callback, *args, **kwargs):
        if kwargs.get("action_kind") == "proof_response_delivery":
            scheduled.setdefault(local.serving, time.monotonic())
        return schedule(shard, delay_sim_sec, callback, *args, **kwargs)

    proof = em.ShardNode.handle_proof
    def handling(shard, message):
        handle.setdefault(message["proof"].claim_key, time.monotonic())
        return proof(shard, message)

    def detail(tx, lower_publication, verified, metrics):
        key = tx.claim_key
        request, source_begin, ready_at = first_request[key], ordered_handler[key], proof_ready[key]
        response, delivered, handling = scheduled[key], arrival[key], handle[key]
        # Request and materialization run independently. Only an outstanding
        # request after proof readiness adds to the post-publication critical path.
        eligible = max(request, ready_at)
        points = (lower_publication, source_begin, ready_at, eligible, response, delivered, handling, verified)
        labels = ("source_inbox_s", "source_materialization_s", "late_request_s", "source_response_s",
                  "response_delivery_s", "destination_inbox_s", "destination_check_s")
        components = {k:metrics.to_sim(end-start) for k,start,end in zip(labels, points, points[1:])}
        if min(components.values()) < 0 or not math.isclose(sum(components.values()),
                                                           metrics.to_sim(verified-lower_publication),
                                                           abs_tol=1e-8):
            raise ValueError(f"Invalid proof phases for {key}")
        return dict(components, request_after_lower_s=metrics.to_sim(request-lower_publication),
                    first_request_wall_monotonic_s=request, source_ordered_handler_wall_monotonic_s=source_begin,
                    proof_ready_wall_monotonic_s=ready_at, response_scheduled_wall_monotonic_s=response,
                    response_delivered_wall_monotonic_s=delivered, destination_handler_wall_monotonic_s=handling)

    original = em.PrototypeHarness
    def memory_harness(case, state_directory):
        return original(case, state_directory=None)

    with ExitStack() as hooks:
        if backend == "memory":
            hooks.enter_context(patch.object(em,"PrototypeHarness",memory_harness))
        for cls,method,observer in ((em.BoundedPriorityInbox,"put",inbox_put),
                                    (em.ShardNode,"handle_ordered_burn_block",handle_ordered),
                                    (em.ShardNode,"serve_ready_claim_request_waiters",ready),
                                    (em.ShardNode,"serve_claim_request",serving),
                                    (em.ShardNode,"schedule_action",scheduling),
                                    (em.ShardNode,"handle_proof",handling)):
            hooks.enter_context(patch.object(cls,method,observer))
        samples,raw,trace = observe_case(em,case,detail)
    count = raw["state_shard_persistence_call_count"]
    if (backend == "memory") != (count == 0):
        raise ValueError("Unexpected storage backend")
    return samples,raw,trace

