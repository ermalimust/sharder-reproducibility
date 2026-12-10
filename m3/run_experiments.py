"""Run matched end-to-end Local, pull-only and batching sensitivities.

Example: python -B run_experiments.py --release PATH_TO_ARTIFACT --out results --workers 4
Output directories are resumable; existing results are reused only when their code
fingerprint and complete case/configuration match. No original release file changes.
"""
from pathlib import Path
import sys,csv,json,hashlib,math,struct,time,platform,os,argparse
from concurrent.futures import ProcessPoolExecutor,as_completed
from dataclasses import asdict
from importlib.metadata import version

HERE=Path(__file__).resolve().parent
sys.dont_write_bytecode=True
sys.path.insert(0,str(HERE/'code'))
from extended_des import ExtendedModel,VARIANTS,sim

def fingerprint():
    files=[Path(__file__),HERE/'code/extended_des.py',HERE/'code/vendor/sharder_simpy.py',HERE/'code/vendor/revision_accounting.py']
    return {p.relative_to(HERE).as_posix():hashlib.sha256(p.read_bytes()).hexdigest() for p in files}

def equal_value(x,y):
    try:
        a,b=float(x),float(y)
        return (math.isnan(a) and math.isnan(b)) or math.isclose(a,b,rel_tol=1e-11,abs_tol=1e-11)
    except (TypeError,ValueError):return str(x)==str(y)

def run_job(job):
    case,variant,archived,outdir,code_sha=job
    key=f'{variant}_n{case.N}_seed{case.seed}'
    path=Path(outdir)/'runs'/f'{key}.json'
    if path.exists():
        prior=json.loads(path.read_text(encoding='utf-8'))
        assert prior['code_sha256']==code_sha and prior['case']==asdict(case)
        return prior
    start=time.perf_counter();model=ExtendedModel(case,variant);digest=hashlib.sha256()
    original=model.process_transaction
    def observe(tx):
        digest.update(struct.pack('>QdII??',tx.tx_id,tx.created_at,tx.source_shard,tx.dest_shard,tx.cross_shard,tx.measure))
        return original(tx)
    model.process_transaction=observe
    metrics=model.run()
    checked=[]
    if variant.endswith('_all') and not variant.startswith('coe_batched'):
        for field,value in archived.items():
            if field not in metrics or field=='run_id':continue
            if not equal_value(metrics[field],value):
                raise AssertionError((key,field,metrics[field],value))
            checked.append(field)
    result={'case':asdict(case),'variant':variant,'code_sha256':code_sha,
            'elapsed_wall_seconds':time.perf_counter()-start,'arrival_trace_sha256':digest.hexdigest(),
            'archive_matched_fields':checked,'metrics':metrics}
    path.write_text(json.dumps(result,indent=2),encoding='utf-8')
    return result

def write_rows(results,path):
    rows=[]
    for result in results:
        row=dict(result['metrics']);row.update(elapsed_wall_seconds=result['elapsed_wall_seconds'],
            arrival_trace_sha256=result['arrival_trace_sha256'],archive_matched_field_count=len(result['archive_matched_fields']))
        rows.append(row)
    fields=sorted(set().union(*(r.keys() for r in rows)))
    with path.open('w',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,fieldnames=fields);w.writeheader();w.writerows(sorted(rows,key=lambda r:(r['variant'],int(r['N']),int(r['seed']))))

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--release',required=True,type=Path)
    p.add_argument('--out',required=True,type=Path)
    p.add_argument('--workers',type=int,default=4)
    p.add_argument('--variants',nargs='+',choices=list(VARIANTS),default=list(VARIANTS))
    p.add_argument('--shards',nargs='+',type=int,default=[4,16,64,128,256])
    p.add_argument('--seeds',nargs='+',type=int,default=[11*i for i in range(1,21)])
    args=p.parse_args();out=args.out.resolve();(out/'runs').mkdir(parents=True,exist_ok=True)
    raw=args.release/'03_experiments/results/runs/des_run_metrics_20260820_154753.csv'
    with raw.open(encoding='utf-8-sig',newline='') as f:
        archive={(r['system'],int(r['N']),int(r['seed'])):r for r in csv.DictReader(f)
                 if float(r['offered_load_per_shard_tx_per_sec'])==2.5 and r['system'] in ('arete','sharder')}
    cases={(c.system,c.N,c.seed):c for c in sim.build_normalized_cases(sim.SimulationParams(),profile='full')
           if math.isclose(c.lambda_tx_per_sec/c.N,2.5) and c.system in ('arete','sharder')}
    assert len(cases)==len(archive)==200
    code_sha=fingerprint();jobs=[]
    for variant in args.variants:
        for n in args.shards:
            for seed in args.seeds:
                key=(VARIANTS[variant][0],n,seed)
                jobs.append((cases[key],variant,archive[key],out,code_sha))
    runinfo={'created_utc':time.strftime('%Y-%m-%dT%H:%M:%SZ',time.gmtime()),
        'python':platform.python_version(),'numpy':version('numpy'),'simpy':version('simpy'),
        'matplotlib':version('matplotlib'),'os':platform.platform(),'processor':platform.processor(),
        'logical_cpu_count':os.cpu_count(),'workers':args.workers,'job_count':len(jobs),
        'lambda_s':2.5,'shards':args.shards,'seeds':args.seeds,'variants':args.variants,
        'original_run_id':'20260820_154753','original_raw_sha256':hashlib.sha256(raw.read_bytes()).hexdigest(),
        'code_sha256':code_sha,'protocol_notes':{
        'Local':'Only destination source-certificate checks change from q*P*D to q*K; full-bundle byte/hash/service costs retained.',
        'Pull-only':'Remove destination full-object bundle push and reconstruction; preserve all certification, consensus, source proof-retention materialization and per-claim no-cache pull costs.',
        'Batched COE':'Same 2.5-second source timer and 64-output cap as Sharder; keep COE request/delivery/receipt path and all per-output metadata/hash work. Sensitivity of the declared abstraction, not an Arete reproduction.'}}
    (out/'run.json').write_text(json.dumps(runinfo,indent=2),encoding='utf-8')
    selected=[archive[k] for k in sorted(archive)]
    with (out/'reference_slice.csv').open('w',encoding='utf-8',newline='') as f:
        wr=csv.DictWriter(f,fieldnames=list(selected[0]));wr.writeheader();wr.writerows(selected)
    results=[];start=time.perf_counter()
    with ProcessPoolExecutor(max_workers=args.workers) as pool:
        pending={pool.submit(run_job,j):j for j in jobs}
        for future in as_completed(pending):
            result=future.result();results.append(result)
            c=result['case']
            print(f'{len(results)}/{len(jobs)} {result["variant"]} N={c["N"]} seed={c["seed"]} {result["elapsed_wall_seconds"]:.3f}s total={time.perf_counter()-start:.1f}s',flush=True)
            if len(results)%20==0:write_rows(results,out/'runs_partial.csv')
    write_rows(results,out/'runs.csv')
    grouped={}
    for result in results:
        key=(result['case']['N'],result['case']['seed'])
        grouped.setdefault(key,set()).add(result['arrival_trace_sha256'])
    assert all(len(v)==1 for v in grouped.values()),'Unmatched offered workload'
    runinfo.update(completed_jobs=len(results),elapsed_wall_seconds=time.perf_counter()-start,matched_arrival_groups=len(grouped),
                   all_controls_checked=sum(bool(r['archive_matched_fields']) for r in results))
    (out/'run.json').write_text(json.dumps(runinfo,indent=2),encoding='utf-8')
    print(json.dumps({k:runinfo[k] for k in ['completed_jobs','elapsed_wall_seconds','matched_arrival_groups','all_controls_checked']}))

if __name__=='__main__':main()
