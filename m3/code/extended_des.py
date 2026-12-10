"""Controlled extensions of the frozen public normalized DES.

All preserves the released accounting exactly. Local changes only source-certificate
verification at destination bundle consumers. Pull-only removes destination full-
bundle push/reconstruction, retaining all lower consensus, source certification,
proof-retention materialization and no-cache per-claim proof charges. Batched COE
is an abstraction sensitivity with the same source timer/cap as Sharder, not Arete.
"""
from pathlib import Path
import sys
from dataclasses import replace

HERE=Path(__file__).resolve().parent
sys.dont_write_bytecode=True
sys.path.insert(0,str(HERE/'vendor'))
if (HERE.parent/'runtime_packages').is_dir():
    sys.path.insert(0,str(HERE.parent/'runtime_packages'))
import sharder_simpy as sim
import revision_accounting as accounting

VARIANTS={
    'sharder_all':('sharder','All',False),
    'coe_all':('arete','All',False),
    'sharder_local':('sharder','Local',False),
    'coe_local':('arete','Local',False),
    'sharder_pull_only':('sharder','Pull-only',False),
    'coe_batched_all':('arete','All',True),
    'coe_batched_local':('arete','Local',True),
}

def extended_cost(system,p,a,n,d,k,variant,schema=None):
    schema=schema or accounting.NormalizedWireSchema()
    base=accounting.normalized_resource_cost(system,p,a,n,fanout_copies=d,normalized_schema=schema)
    if not p:return base
    assert 0<k<=min(p*d,a)
    policy=VARIANTS[variant][1]
    if policy=='All':return base
    if policy=='Local':
        delta=schema.quorum*(p*d-k)
        return replace(base,signature_verifications=base.signature_verifications-delta,
                       bundle_consumer_signature_verifications=base.bundle_consumer_signature_verifications-delta)
    assert policy=='Pull-only' and system=='sharder'
    removed_root=base.source_root_bundle_consumer_hash_verifications
    removed_tree=d*(p+schema.lower_record_tree_capacity-1)
    components=dict(base.byte_components)
    assert components['ordered_output_delivery_bytes']==base.fanout_bytes
    components['ordered_output_delivery_bytes']=0
    return replace(base,
        total_bytes=base.total_bytes-base.fanout_bytes,byte_components=components,
        signature_verifications=base.signature_verifications-base.bundle_consumer_signature_verifications,
        hash_verifications=base.hash_verifications-d-removed_tree-removed_root,
        service_units=base.service_units-base.bundle_consumer_service_units,
        bundle_consumer_signature_verifications=0,bundle_consumer_service_units=0,
        source_root_bundle_consumer_hash_verifications=0,
        source_root_hash_operations=base.source_root_hash_operations-removed_root,
        lower_record_merkle_hash_verifications=base.lower_record_merkle_hash_verifications-removed_tree,
        bundle_source_locator_framing_bytes=0,fanout_bytes=0)

class ExtendedQueue(sim.BudgetedCoordinationQueue):
    """Original maximal FIFO-prefix policy with explicit record-destination incidence."""
    variant='sharder_all'
    def _cost(self,p,a,destinations,incidence=None):
        d=self.case.N if self.case.normalized_fanout_mode=='broadcast_all' else max(1,len(destinations))
        if incidence is None:
            # Direct diagnostic call only. Normal run accumulates the exact prefix K.
            incidence=sum(len(x['destination_shards']) for x in list(self.queue)[:p])
        return extended_cost(self.case.system,p,a,self.case.N,d,incidence,self.variant,self.normalized_wire_schema)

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
            selected_incidence = 0
            selected_destinations: set[int] = set()
            selected_cost = None
            for item in self.queue:
                candidate_physical = selected_physical + int(
                    item["physical_records"]
                )
                candidate_applications = selected_applications + int(
                    item["application_records"]
                )
                candidate_incidence = selected_incidence + len(item["destination_shards"])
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
                    candidate_incidence,
                )
                if not self._fits(candidate_cost):
                    break
                selected_count += 1
                selected_physical = candidate_physical
                selected_applications = candidate_applications
                selected_destinations = candidate_destinations
                selected_incidence = candidate_incidence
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
            if self.case.system in {"arete", "sharder"} and self.variant != "sharder_pull_only":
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

class ExtendedModel(sim.NormalizedSimulationModel):
    def __init__(self,case,variant):
        assert case.system==VARIANTS[variant][0]
        original=sim.BudgetedCoordinationQueue
        sim.BudgetedCoordinationQueue=ExtendedQueue
        try:super().__init__(case)
        finally:sim.BudgetedCoordinationQueue=original
        self.variant=variant;self.coordination_queue.variant=variant
        self.batched=VARIANTS[variant][2]
        if self.batched:
            self.digest_batchers=[sim.SourceDigestBatcher(self.env,i,case.N,
                case.normalized_digest_flush_interval_sec,case.normalized_digest_batch_cap,
                self.coordination_queue,self.stats) for i in range(case.N)]

    def process_normalized_coe(self,tx):
        if not self.batched:
            yield from super().process_normalized_coe(tx)
            return
        yield self.env.timeout(self.sample_network_latency())
        submitted=self.env.now
        result=yield self.digest_batchers[tx.source_shard].submit(tx)
        if tx.measure:self.stats.coordination_waits.append(float(result['released_at'])-submitted)
        yield self.env.timeout(self.sample_network_latency())
        yield from self.local_service(tx.dest_shard,measured=tx.measure)
        yield self.env.timeout(self.sample_network_latency())
        self.record_completion(tx,self.env.now)

    def summarize_run(self):
        out=super().summarize_run()
        out.update(variant=self.variant,validation_policy=VARIANTS[self.variant][1],
                   coe_source_batching=self.batched,
                   destination_bundle_push=self.variant!='sharder_pull_only')
        return out
