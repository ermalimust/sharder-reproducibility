"""Recompute seed-level estimates; never treat transactions as independent seeds."""
import argparse
import csv
import json
import math
from pathlib import Path
from statistics import mean, stdev

T19 = 2.093024054408263
STAGES = ("source_s", "coordination_s", "exchange_s", "destination_s", "total_s")
PHASES = ("source_inbox_s", "source_materialization_s", "late_request_s", "source_response_s",
          "response_delivery_s", "destination_inbox_s", "destination_check_s")


def rows(path):
    with path.open(encoding="utf-8-sig", newline="") as stream:
        return list(csv.DictReader(stream))


def estimate(values):
    assert len(values) == 20, "Final estimates require all 20 seeds"
    center = mean(values)
    half = T19 * stdev(values) / math.sqrt(len(values))
    return {"mean": center, "ci95": [center-half, center+half]}


def save(path, value):
    path.write_text(json.dumps(value, indent=2)+"\n", encoding="utf-8")


def windows(root):
    data = rows(root/"per_seed.csv")
    result = {}
    fields = ("offered_cross_per_sec", "measured_goodput_tps", "conditional_latency_s",
              "timeout_aware_lower_bound_s", "pair_queue_start", "pair_queue_end_measure",
              "active_pairs_time_mean", "pair_wait_mean_s", "pair_hold_mean_s")
    for slots, window in ((4,60),(4,120),(4,240),(16,120)):
        group = [r for r in data if int(r["slots_per_shard"]) == slots and float(r["measure_sec"]) == window]
        result[f"{slots}slots_{window}s"] = {"n":len(group),
            **{k:estimate([float(r[k]) for r in group]) for k in fields},
            **{k:sum(int(r[k]) for r in group) for k in ("offered", "completed_by_drain", "budget_limited_rounds")}}
    save(root/"summary.json", result)


def memory(root):
    data = rows(root/"per_seed.csv")
    assert len(data) == 20 and len({int(r['seed']) for r in data}) == 20
    result = {"n":20, "estimator":"equally weighted mean of seed means; two-sided Student t(19) 95% CI",
              "offered":sum(int(r['offered']) for r in data), "completed":sum(int(r['completed']) for r in data),
              **{k:estimate([float(r[k]) for r in data]) for k in STAGES+PHASES},
              **{k:estimate([float(r[k]) for r in data]) for k in ('request_after_lower_s','requests_before_lower_fraction','requests_after_ready_fraction','process_cpu_time_sec','elapsed_wall_s')}}
    assert math.isclose(sum(result[k]['mean'] for k in PHASES), result['exchange_s']['mean'],abs_tol=1e-9)
    assert math.isclose(sum(result[k]['mean'] for k in STAGES[:-1]),result['total_s']['mean'],abs_tol=1e-9)
    result['proof_phase_fraction_of_mean_exchange'] = {k:result[k]['mean']/result['exchange_s']['mean'] for k in PHASES}
    runtime=[json.loads((root/f"seed_{int(r['seed']):03d}"/'runtime.json').read_text()) for r in data]
    result['execution_checks']={
        'all_measured_cross_transfers_completed':all(int(r['offered'])==int(r['completed']) for r in data),
        'wall_seconds_min':min(float(r['elapsed_wall_s']) for r in data),
        'wall_seconds_max':max(float(r['elapsed_wall_s']) for r in data),
        'sum_per_seed_wall_seconds':sum(float(r['elapsed_wall_s']) for r in data),
        'interior_block_ticks_scheduled':sum(r['shard_block_interior_scheduled_count'] for r in runtime),
        'interior_block_ticks_executed':sum(r['shard_block_interior_executed_count'] for r in runtime),
        'interior_block_ticks_missing':sum(r['shard_block_interior_shortfall_count'] for r in runtime),
        'terminal_block_ticks_excess':sum(r['shard_block_terminal_excess_count'] for r in runtime),
        'state_persistence_calls':sum(r['state_shard_persistence_call_count'] for r in runtime),
        'state_persistence_bytes':sum(r['persistent_storage_bytes'] for r in runtime)}
    save(root/"summary.json", result)


def sensitivity(root):
    data = rows(root/'per_seed.csv')
    configs = sorted({r['configuration'] for r in data})
    grouped = {c:{int(r['seed']):r for r in data if r['configuration']==c} for c in configs}
    result = {'estimator':'equally weighted mean of seed means; paired differences by DES offered-workload seed; t(19) CI conditional on the fixed empirical donor dataset',
              'configurations':{},'paired_differences':{}}
    for c, by_seed in grouped.items():
        result['configurations'][c] = {**{k:estimate([float(r[k]) for r in by_seed.values()]) for k in STAGES},
            'offered':sum(int(r['offered']) for r in by_seed.values()),'completed':sum(int(r['completed']) for r in by_seed.values())}
    before,after = grouped['Sharder-10s-original-proof'], grouped['Sharder-10s-LOSO-memory-proof']
    assert before.keys()==after.keys()
    for seed in before:
        assert before[seed]['arrival_trace_sha256']==after[seed]['arrival_trace_sha256']
    for k in STAGES:
        result['paired_differences'][k] = estimate([float(after[s][k])-float(before[s][k]) for s in sorted(before)])
    save(root/'summary.json', result)


if __name__ == '__main__':
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('kind',choices=('windows','memory','sensitivity'))
    p.add_argument('directory',type=Path)
    a=p.parse_args()
    {'windows':windows,'memory':memory,'sensitivity':sensitivity}[a.kind](a.directory)
