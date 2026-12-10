"""LOSO substitution of the complete empirical post-publication proof interval.

Run only after all 20 fully paced emulator cases have finished. This is a
single-operating-point, same-host memory-path sensitivity, not a scalable
calibration of the DES's resource or thread-scheduling model.
"""
import argparse
import csv
from dataclasses import asdict, replace
import hashlib
import json
import math
from pathlib import Path
import random
from statistics import mean
import struct
import sys
sys.dont_write_bytecode=True

FIELDS=('source_s','coordination_s','exchange_s','destination_s','total_s')
PHASES=('source_inbox_s','source_materialization_s','late_request_s','source_response_s',
        'response_delivery_s','destination_inbox_s','destination_check_s')


def read(path):
    with path.open(encoding='utf-8-sig',newline='') as f:
        return list(csv.DictReader(f))


def write(path,rows):
    with path.open('w',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,list(rows[0]));w.writeheader();w.writerows(rows)


def save(path,value):
    path.write_text(json.dumps(value,indent=2)+'\n',encoding='utf-8')


def observe(sim,case,donors=None):
    model=sim.NormalizedSimulationModel(case)
    original_process=model.process_transaction
    original_local=model.local_service
    original_complete=model.record_completion
    active={}
    tx_data={}
    completed=[]
    trace=hashlib.sha256()
    sampler=random.Random(8_361_900+case.seed)
    donor_seeds=sorted(donors) if donors else []

    def process(tx):
        trace.update(struct.pack('>QdII??',tx.tx_id,tx.created_at,tx.source_shard,tx.dest_shard,tx.cross_shard,tx.measure))
        if not tx.cross_shard:
            yield from original_process(tx)
            return
        key=model.env.active_process
        active[key]=tx
        tx_data[tx.tx_id]={'tx_id':tx.tx_id,'source_shard':tx.source_shard,'destination_shard':tx.dest_shard,
            'created_sim_s':tx.created_at,'measured':tx.measure,'source_end_sim_s':'','lower_release_sim_s':'',
            'proof_verified_sim_s':'','completed_sim_s':'','donor_seed':'','donor_tx_id':'','sampled_exchange_s':''}
        yield from original_process(tx)
        del active[key]

    def local(shard,*,measured):
        tx=active.get(model.env.active_process)
        row=tx_data[tx.tx_id] if tx else None
        if tx and shard==tx.dest_shard:
            row['proof_verified_sim_s']=model.env.now
        result=yield from original_local(shard,measured=measured)
        if tx and shard==tx.source_shard:
            row['source_end_sim_s']=model.env.now
        return result

    def submit_observer(original):
        def submit(tx):
            event=original(tx)
            row=tx_data[tx.tx_id]
            def released(_): row['lower_release_sim_s']=model.env.now
            event.callbacks.append(released)
            return event
        return submit

    def substituted_proof(tx):
        # Exactly the original pre-release and post-proof logic. Only the
        # interval between these boundaries is substituted.
        submitted=model.env.now
        result=yield model.digest_batchers[tx.source_shard].submit(tx)
        if tx.measure:
            model.stats.coordination_waits.append(float(result['released_at'])-submitted)
        row=tx_data[tx.tx_id]
        donor_seed=donor_seeds[sampler.randrange(len(donor_seeds))]
        donor_rows=donors[donor_seed]
        donor=donor_rows[sampler.randrange(len(donor_rows))]
        delay=float(donor['exchange_s'])
        assert delay>=0 and donor_seed!=case.seed
        row.update(donor_seed=donor_seed,donor_tx_id=int(donor['tx_id']),sampled_exchange_s=delay)
        for field in PHASES: row['donor_'+field]=float(donor[field])
        # Consume the original number of network variates, but do not add
        # their elapsed time or the old verification timer. Substitution
        # changes event ordering, so network variates are not paired by tx.
        model.sample_network_latency()
        model.sample_network_latency()
        yield model.env.timeout(delay)
        yield from model.local_service(tx.dest_shard,measured=tx.measure)
        model.record_completion(tx,model.env.now)

    def finish(tx,end):
        if tx.cross_shard:
            row=tx_data[tx.tx_id]
            row['completed_sim_s']=end
            if tx.measure:
                stages={'source_s':row['source_end_sim_s']-tx.created_at,
                    'coordination_s':row['lower_release_sim_s']-row['source_end_sim_s'],
                    'exchange_s':row['proof_verified_sim_s']-row['lower_release_sim_s'],
                    'destination_s':end-row['proof_verified_sim_s'],'total_s':end-tx.created_at}
                assert min(stages.values())>=0
                assert math.isclose(sum(stages[k] for k in FIELDS[:-1]),stages['total_s'],abs_tol=1e-9)
                row.update(stages)
                completed.append(row)
        return original_complete(tx,end)

    model.process_transaction=process
    model.local_service=local
    model.record_completion=finish
    for batcher in model.digest_batchers: batcher.submit=submit_observer(batcher.submit)
    if donors: model.process_normalized_sharder=substituted_proof
    metrics=model.run()
    assert len(completed)==metrics['completed_cross_shard_measured']
    stages={k:mean(float(r[k]) for r in completed) for k in FIELDS}
    assert math.isclose(stages['total_s'],metrics['cross_shard_latency_conditional_on_completion_mean_sec'],abs_tol=1e-10)
    return metrics,trace.hexdigest(),stages,completed


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--release',type=Path,required=True)
    p.add_argument('--memory-results',type=Path,required=True)
    p.add_argument('--old-stage-results',type=Path,required=True)
    p.add_argument('--packages',type=Path)
    p.add_argument('--out',type=Path,required=True)
    a=p.parse_args()
    if a.packages: sys.path.insert(0,str(a.packages.resolve()))
    code=a.release.resolve()/'03_experiments/code'
    sys.path.insert(0,str(code))
    import sharder_simpy as sim
    import simpy
    summary=read(a.memory_results/'per_seed.csv')
    assert len(summary)==20 and len({int(x['seed']) for x in summary})==20
    assert all(int(x['offered'])==int(x['completed']) for x in summary), 'Empirical donor distribution would be censored'
    data={int(r['seed']):read(a.memory_results/f"seed_{int(r['seed']):03d}"/'transactions.csv') for r in summary}
    base=[replace(c,normalized_coordination_interval_sec=10.) for c in sim.build_normalized_cases(sim.SimulationParams(),'full')
        if c.system=='sharder' and c.N==16 and c.lambda_tx_per_sec==60 and c.rho==.3]
    assert len(base)==20 and {c.seed for c in base}==set(data)
    old={int(r['seed']):r for r in read(a.old_stage_results) if r['configuration']=='Sharder-10s'}
    a.out.mkdir(parents=True,exist_ok=False)
    save(a.out/'config.json',{'cases':[asdict(c) for c in base],'python':sys.version,'simpy':simpy.__version__,
        'source_sha256':hashlib.sha256((code/'sharder_simpy.py').read_bytes()).hexdigest(),
        'script_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        'donor_sha256':{str(seed):hashlib.sha256((a.memory_results/f'seed_{seed:03d}'/'transactions.csv').read_bytes()).hexdigest() for seed in data},
        'method':'For target seed s, select donor seed uniformly from the other 19 seeds and then a completed measured transaction uniformly from that seed. Replace the entire lower-release-to-proof-verification interval with its measured counterpart; do not add old network/timer delays. Independent random.Random(8361900+s).',
        'scope':'same-host memory-path sensitivity at N16,total60tx/s,10s lower cadence; not a general calibration',
        'limitations':['Independent empirical durations do not reproduce within-round correlations, per-shard thread contention, or duration-load dependence.','Protocol accounting and all four resource ceilings remain unchanged.','DES and emulator have different offered workloads and implementation timing; no paired cross-layer confidence interval is claimed.']})
    rows=[]
    for c in base:
        paired_trace=None
        for name,donors in [('Sharder-10s-original-proof',None),('Sharder-10s-LOSO-memory-proof',{s:r for s,r in data.items() if s!=c.seed})]:
            metrics,trace,stages,txs=observe(sim,c,donors)
            if paired_trace is None: paired_trace=trace
            assert paired_trace==trace
            if donors is None:
                for field in FIELDS: assert math.isclose(stages[field],float(old[c.seed][field]),abs_tol=1e-10)
                assert trace==old[c.seed]['arrival_trace_sha256']
            folder=a.out/f'{name}_seed{c.seed:03d}'
            folder.mkdir()
            save(folder/'metrics.json',metrics)
            write(folder/'transactions.csv',txs)
            rows.append({'configuration':name,'seed':c.seed,'arrival_trace_sha256':trace,
                'offered':metrics['generated_cross_shard_measured'],'completed':metrics['completed_cross_shard_measured'],**stages})
            write(a.out/'per_seed.csv',rows)
        print(json.dumps({'completed_seed':c.seed}),flush=True)


if __name__=='__main__': main()
