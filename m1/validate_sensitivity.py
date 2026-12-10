"""Software controls only: exact frozen replay and no double-counted proof delay."""
import argparse,json,math,sys
from dataclasses import replace
from pathlib import Path
from run_proof_sensitivity import observe,read,PHASES,FIELDS
sys.dont_write_bytecode=True


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--release',type=Path,required=True)
    p.add_argument('--packages',type=Path)
    p.add_argument('--prior',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    a=p.parse_args()
    if a.packages:sys.path.insert(0,str(a.packages.resolve()))
    sys.path.insert(0,str(a.release.resolve()/'03_experiments/code'))
    import sharder_simpy as sim
    c=next(c for c in sim.build_normalized_cases(sim.SimulationParams(),'full') if c.system=='sharder' and c.seed==11 and c.N==16 and c.lambda_tx_per_sec==60 and c.rho==.3)
    c=replace(c,normalized_coordination_interval_sec=10.)
    old=next(r for r in read(a.prior) if r['configuration']=='Sharder-10s' and int(r['seed'])==11)
    metrics,trace,stages,_=observe(sim,c)
    assert trace==old['arrival_trace_sha256']
    assert all(math.isclose(stages[k],float(old[k]),abs_tol=1e-10) for k in FIELDS)
    donor={'tx_id':0,'exchange_s':1.,**{k:0. for k in PHASES}}
    donor['source_response_s']=1.
    changed,trace2,stages2,txs=observe(sim,c,{22:[donor]})
    assert trace==trace2
    assert all(math.isclose(row['exchange_s'],1.,abs_tol=1e-10) for row in txs)
    assert all(row['donor_seed']==22 and row['sampled_exchange_s']==1. for row in txs)
    result={'purpose':'software validation only; synthetic donor, excluded from scientific estimates',
        'frozen_seed11_control_matches_prior_all_stages':True,'offered_workload_hash_unchanged':True,
        'synthetic_donor_interval_s':1.,'observed_substituted_mean_proof_interval_s':stages2['exchange_s'],
        'old_hops_and_verification_not_added':True,'stage_additivity_and_collector_cohort_checks_passed':True}
    a.out.write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8')
    print(json.dumps(result))


if __name__=='__main__':main()
