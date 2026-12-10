"""Describe new timing against prior memory measurements without causal attribution."""
import argparse,csv,json,math
from pathlib import Path
from statistics import mean,stdev


def read(p):
    with p.open(encoding='utf-8-sig',newline='') as f:
        return {int(r['seed']):r for r in csv.DictReader(f)}


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--current',type=Path,required=True)
    p.add_argument('--prior',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    a=p.parse_args();current=read(a.current);prior=read(a.prior)
    assert len(current)==len(prior)==20 and current.keys()==prior.keys()
    old_fields={'source_s':'sharder_src_inclusion_mean_sec','destination_s':'sharder_dst_inclusion_mean_sec',
        'total_s':'cross_shard_latency_conditional_on_completion_mean_sec','process_cpu_time_sec':'process_cpu_time_sec'}
    result={'note':'Identical declared workload seeds and generator parameters; same recorded processor model/Python/NumPy, newer Windows build and additional observers. Differences are descriptive across runs, not isolated effects of any single cause.',
        'seeds':sorted(current),'offered_counts_match':all(int(current[s]['offered'])==int(prior[s]['generated_cross_shard_measured']) for s in current),'metrics':{}}
    assert result['offered_counts_match']
    for field,old_field in old_fields.items():
        old=[float(prior[s][old_field]) for s in sorted(current)]
        new=[float(current[s][field]) for s in sorted(current)]
        result['metrics'][field]={'prior_mean':mean(old),'current_mean':mean(new),
            'current_minus_prior_mean':mean(y-x for x,y in zip(old,new))}
    a.out.write_text(json.dumps(result,indent=2)+'\n',encoding='utf-8')


if __name__=='__main__':main()
