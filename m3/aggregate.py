"""Recompute equal-weight seed means and two-sided paired/unpaired 95% t intervals."""
from pathlib import Path
from collections import defaultdict
import csv,json,math,statistics,argparse

T19=2.093024054408263
METRICS=[
 'cross_shard_application_goodput_tps',
 'cross_shard_completion_ratio_by_drain_end',
 'cross_shard_latency_conditional_on_completion_mean_sec',
 'cross_shard_latency_timeout_aware_lower_bound_mean_sec',
 'coordination_queue_application_post_release_mean',
 'coordination_queue_physical_post_release_mean',
 'coordination_queue_application_end',
 'bottleneck_budget_utilization',
 'physical_ingress_record_rate_per_sec',
 'signature_verifications_per_sec',
 'hash_verifications_per_sec',
]
def stats(xs):
    xs=list(xs);assert len(xs)==20 and all(math.isfinite(v) for v in xs)
    m=statistics.mean(xs);se=statistics.stdev(xs)/math.sqrt(len(xs));h=T19*se
    return {'n':20,'mean':m,'sd':statistics.stdev(xs),'ci95_low':m-h,'ci95_high':m+h,'ci95_half_width':h}

def main():
    p=argparse.ArgumentParser(description=__doc__);p.add_argument('results',type=Path,nargs='?',default=Path(__file__).resolve().parent/'results');args=p.parse_args()
    with (args.results/'runs.csv').open(encoding='utf-8',newline='') as f:rows=list(csv.DictReader(f))
    assert len(rows)==700
    groups=defaultdict(list)
    for row in rows:groups[(row['variant'],int(row['N']))].append(row)
    summaries=[]
    for (variant,n),grp in sorted(groups.items()):
        assert len(grp)==20 and len({r['seed'] for r in grp})==20
        d={'variant':variant,'N':n,'offered_cross_shard_tps':0.75*n}
        d['metrics']={metric:stats(float(r[metric]) for r in grp) for metric in METRICS}
        d['all_20_cohorts_completed']=all(float(r['cross_shard_completion_ratio_by_drain_end'])==1 for r in grp)
        d['bottleneck_counts']={name:sum(r['bottleneck_resource']==name for r in grp) for name in sorted({r['bottleneck_resource'] for r in grp})}
        summaries.append(d)
    paired=[]
    comparisons=[('sharder_local','sharder_all'),('coe_local','coe_all'),('sharder_pull_only','sharder_all'),('sharder_pull_only','sharder_local'),('coe_batched_all','coe_all'),('coe_batched_local','coe_local'),('sharder_local','coe_local'),('sharder_all','coe_batched_all'),('sharder_local','coe_batched_local')]
    for left,right in comparisons:
        for n in [4,16,64,128,256]:
            l={int(r['seed']):r for r in groups[(left,n)]};r={int(x['seed']):x for x in groups[(right,n)]}
            paired.append({'left':left,'right':right,'N':n,'definition':'within-seed left minus right',
              'metrics':{m:stats(float(l[seed][m])-float(r[seed][m]) for seed in sorted(l)) for m in METRICS}})
    out={'aggregation':'20 equal-weight seed observations per cell; two-sided t(19) intervals; no across-transaction pseudo-replication',
         'cell_count':len(summaries),'run_count':len(rows),'summaries':summaries,'paired_comparisons':paired}
    (args.results/'summary.json').write_text(json.dumps(out,indent=2),encoding='utf-8')
    flat=[]
    for d in summaries:
        r={k:v for k,v in d.items() if k not in ('metrics','bottleneck_counts')}
        for metric,v in d['metrics'].items():
            for k,val in v.items():r[metric+'_'+k]=val
        flat.append(r)
    with (args.results/'summary.csv').open('w',encoding='utf-8',newline='') as f:
        w=csv.DictWriter(f,fieldnames=list(flat[0]));w.writeheader();w.writerows(flat)
    lines=['| Variant | N | Offered cross/s | Goodput/s [95% CI] | Drain completion | Latency lower bound/s | Post-release application queue |','|---|---:|---:|---|---:|---:|---:|']
    for d in summaries:
        m=d['metrics'];g=m['cross_shard_application_goodput_tps']
        lines.append(f"| {d['variant']} | {d['N']} | {d['offered_cross_shard_tps']:.1f} | {g['mean']:.3f} [{g['ci95_low']:.3f}, {g['ci95_high']:.3f}] | {100*m['cross_shard_completion_ratio_by_drain_end']['mean']:.2f}% | {m['cross_shard_latency_timeout_aware_lower_bound_mean_sec']['mean']:.3f} | {m['coordination_queue_application_post_release_mean']['mean']:.3f} |")
    (args.results/'summary.md').write_text('\n'.join(lines)+'\n',encoding='utf-8')
    print('\n'.join(lines))

if __name__=='__main__':main()
