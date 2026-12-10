"""Observe finite-window 2PC backlog without changing the frozen DES scheduler."""
import argparse,csv,json,hashlib,math,sys,time
from dataclasses import asdict,replace
from pathlib import Path
from statistics import mean
sys.dont_write_bytecode=True

def write_csv(p,rows):
    with p.open('w',newline='',encoding='utf-8') as f:
        wr=csv.DictWriter(f,list(rows[0]));wr.writeheader();wr.writerows(rows)

def observe(sim,case):
    m=sim.NormalizedSimulationModel(case);locks=m.pair_lock_manager
    events=[(0.,0,0)];grants=[];arrivals=[];finished=[];active={};tx_rows={}
    process=m.process_transaction;acquire=locks.acquire;release=locks.release;complete=m.record_completion
    def state():events.append((m.env.now,len(locks.queue),len(locks.active_leases)))
    def wrapped(tx):
        if tx.cross_shard:
            p=m.env.active_process;active[p]=tx
            arrivals.append((tx.created_at,tx.tx_id,tx.measure))
            tx_rows[tx.tx_id]={'tx_id':tx.tx_id,'source_shard':tx.source_shard,'destination_shard':tx.dest_shard,'created_sim_s':tx.created_at,'measured':tx.measure,'pair_request_sim_s':'','pair_grant_sim_s':'','completed_sim_s':''}
            yield from process(tx)
            del active[p]
        else:yield from process(tx)
    def observed_acquire(a,b):
        tx=active[m.env.active_process];tx_rows[tx.tx_id]['pair_request_sim_s']=m.env.now
        ev=acquire(a,b);state()
        def granted(_):
            grants.append((m.env.now,tx.tx_id));tx_rows[tx.tx_id]['pair_grant_sim_s']=m.env.now
        ev.callbacks.append(granted)
        return ev
    def observed_release(lease):
        ans=release(lease);state();return ans
    def completion(tx,end):
        if tx.cross_shard:
            tx_rows[tx.tx_id]['completed_sim_s']=end;finished.append((end,tx.tx_id,tx.measure))
        return complete(tx,end)
    m.process_transaction=wrapped;locks.acquire=observed_acquire;locks.release=observed_release;m.record_completion=completion
    result=m.run();state()
    def at(t):
        answer=(0.,0,0)
        for e in events:
            if e[0]>=t:break
            answer=e
        return answer
    def integral(lo,hi,index):
        val=at(lo)[index];t=lo;area=0.
        for event in events:
            if event[0]<lo:continue
            if event[0]>=hi:break
            area+=(event[0]-t)*val;t=event[0];val=event[index]
        return (area+(hi-t)*val)/(hi-lo)
    warm=case.warmup_sec;end=warm+case.measure_sec
    slices=[]
    for start in range(int(warm),int(end),10):
        stop=min(start+10,end);q=at(stop)
        slices.append({'start_sim_s':start,'end_sim_s':stop,'cross_arrivals':sum(start<=t<stop for t,_,_ in arrivals),'pair_grants':sum(start<=t<stop for t,_ in grants),'cross_completions':sum(start<=t<stop for t,_,_ in finished),'pair_queue_before_end':q[1],'active_pairs_before_end':q[2],'pair_queue_time_mean':integral(start,stop,1),'active_pairs_time_mean':integral(start,stop,2)})
    summary={'seed':case.seed,'slots_per_shard':case.c_lock,'measure_sec':case.measure_sec,'drain_sec':case.drain_sec,'offered_cross_per_sec':result['generated_cross_shard_measured']/case.measure_sec,'measured_goodput_tps':result['cross_shard_application_goodput_tps'],'conditional_latency_s':result['cross_shard_latency_conditional_on_completion_mean_sec'],'timeout_aware_lower_bound_s':result['cross_shard_latency_timeout_aware_lower_bound_mean_sec'],'offered':result['generated_cross_shard_measured'],'completed_by_drain':result['completed_cross_shard_measured'],'pair_queue_start':at(warm)[1],'pair_queue_end_measure':at(end)[1],'active_pairs_time_mean':integral(warm,end,2),'pair_queue_time_mean':integral(warm,end,1),'pair_wait_mean_s':result['atomic_pair_lock_wait_mean_sec'],'pair_hold_mean_s':result['atomic_pair_lock_hold_mean_sec'],'budget_limited_rounds':result['coordination_budget_limited_rounds_total']}
    return summary,slices,list(tx_rows.values()),result

def main():
    ap=argparse.ArgumentParser(description=__doc__);ap.add_argument('--release',type=Path,required=True);ap.add_argument('--out',type=Path,required=True);ap.add_argument('--packages',type=Path);args=ap.parse_args()
    if args.packages:sys.path.insert(0,str(args.packages.resolve()))
    code=args.release.resolve()/'03_experiments/code';sys.path.insert(0,str(code));import sharder_simpy as sim
    base=[c for c in sim.build_normalized_cases(sim.SimulationParams(),'full') if c.N==16 and c.lambda_tx_per_sec==60 and c.rho==.3 and c.system=='baseline']
    assert len(base)==20
    args.out.mkdir(exist_ok=True,parents=True)
    config={'source_sha256':hashlib.sha256((code/'sharder_simpy.py').read_bytes()).hexdigest(),'base_cases':[asdict(c) for c in base],'interventions':[{'slots':4,'measure_sec':x} for x in [60,120,240]]+[{'slots':16,'measure_sec':120}],'note':'warm-up20s and drain60s fixed; different horizons share the generator prefix, not identical full cohorts; no M/M/1 inference'}
    (args.out/'config.json').write_text(json.dumps(config,indent=2),encoding='utf-8')
    rows=[]
    for slots,window in [(4,60),(4,120),(4,240),(16,120)]:
        for c in base:
            name=f'slots{slots}_window{window}_seed{c.seed:03d}';p=args.out/name
            if (p/'summary.json').exists():rows.append(json.loads((p/'summary.json').read_text()));continue
            p.mkdir(exist_ok=True);start=time.monotonic();summary,slices,txs,result=observe(sim,replace(c,c_lock=slots,measure_sec=float(window)))
            (p/'summary.json').write_text(json.dumps(summary,indent=2),encoding='utf-8');(p/'metrics.json').write_text(json.dumps(result,indent=2),encoding='utf-8')
            write_csv(p/'ten_second_intervals.csv',slices);write_csv(p/'transactions.csv',txs);rows.append(summary);write_csv(args.out/'per_seed.csv',rows)
            print(json.dumps({'case':name,'wall_s':time.monotonic()-start,'goodput':summary['measured_goodput_tps'],'latency':summary['conditional_latency_s'],'queue_end':summary['pair_queue_end_measure']}),flush=True)

if __name__=='__main__':main()
