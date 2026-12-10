"""Generate the final M1 JSON and LaTeX chapter only after all 20 seeds finish."""
import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
from statistics import mean,stdev

STAGES=(('source_s','Source inclusion'),('coordination_s','Ordering'),
        ('exchange_s','Proof exchange'),('destination_s','Destination inclusion'),('total_s','Total'))
PHASES=(('source_inbox_s','Lower publication to source handler'),
        ('source_materialization_s','Source handler to proof ready'),
        ('late_request_s','Residual wait for the first request'),
        ('source_response_s','Ready/request satisfied to reply scheduling'),
        ('response_delivery_s','Reply scheduling to destination inbox'),
        ('destination_inbox_s','Destination inbox to proof handler'),
        ('destination_check_s','Proof handler to verification'))


def read_json(p):return json.loads(p.read_text(encoding='utf-8-sig'))
def read_csv(p):
    with p.open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))
def pm(v,digits=3):
    return f"${v['mean']:.{digits}f}\\pm{(v['ci95'][1]-v['ci95'][0])/2:.{digits}f}$"
def estimate(v):
    assert len(v)==20
    m=mean(v);h=2.093024054408263*stdev(v)/math.sqrt(20)
    return {'mean':m,'ci95':[m-h,m+h]}
def table(header,rows,spec,caption,label):
    return ('\\begin{table}[H]\\centering\\small\n'
        +'\\caption{'+caption+'}\\label{'+label+'}\n'
        +'\\begin{tabular*}{\\textwidth}{@{\\extracolsep{\\fill}}'+spec+'@{}}\\toprule\n'
        +' & '.join(header)+r' \\'+ '\n\\midrule\n'
        +'\n'.join(' & '.join(r)+r' \\' for r in rows)
        +'\n\\bottomrule\\end{tabular*}\\end{table}\n')


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--evidence',type=Path,default=Path(__file__).resolve().parent)
    p.add_argument('--out-dir',type=Path,required=True)
    a=p.parse_args();e=a.evidence
    memory=read_json(e/'memory_stages/summary.json')
    sensitivity=read_json(e/'proof_sensitivity/summary.json')
    windows=read_json(e/'window_runs/summary.json')
    cases=read_csv(e/'memory_stages/per_seed.csv')
    assert len(cases)==memory['n']==20 and memory['execution_checks']['all_measured_cross_transfers_completed']
    input_checks=read_json(e/'memory_stages/workload_verification.json')['checks']
    assert len(input_checks)==20 and all(r['matches_paced_run'] for r in input_checks)
    execution=memory['execution_checks']
    assert execution['interior_block_ticks_scheduled']==execution['interior_block_ticks_executed']
    assert execution['interior_block_ticks_missing']==execution['state_persistence_calls']==execution['state_persistence_bytes']==0
    control=sensitivity['configurations']['Sharder-10s-original-proof']
    replacement=sensitivity['configurations']['Sharder-10s-LOSO-memory-proof']
    delta=sensitivity['paired_differences']
    prior=read_csv(e/'reference_inputs/prior_memory_rows.csv')
    historical={k:estimate([float(r[v]) for r in prior]) for k,v in {
        'source_s':'sharder_src_inclusion_mean_sec','destination_s':'sharder_dst_inclusion_mean_sec',
        'total_s':'cross_shard_latency_conditional_on_completion_mean_sec'}.items()}
    historical['joint_ordering_and_exchange_s']=estimate([float(r['cross_shard_latency_conditional_on_completion_mean_sec'])-float(r['sharder_src_inclusion_mean_sec'])-float(r['sharder_dst_inclusion_mean_sec']) for r in prior])
    historical['note']='Prior memory batch (Windows build 26200); no per-transfer lower-publication timestamp, so its middle interval cannot be split retrospectively. Its original CPU measurements remain the basis of matched-backend CPU comparisons.'
    historical['offered']=sum(int(r['generated_cross_shard_measured']) for r in prior)
    assert historical['offered']==memory['offered']
    environment=read_json(e/'memory_stages/run_config.json')['environment']
    prior_probes=read_csv(e/'reference_inputs/prior_seed11_stage_means.csv')
    memory_probe=read_csv(e/'reference_inputs/prior_seed11_proof_means.csv')[0]
    primary_proof_waits={k:{'label':name,**memory[k]} for k,name in PHASES if k in ('late_request_s','source_response_s')}
    old_stage_rows=read_csv(e/'reference_inputs/prior_stage_per_seed.csv')
    main_rows=[]
    for layer,configuration in [('DES','2PC-4'),('DES','2PC-16'),('DES','Sharder-1s'),('DES','Sharder-10s')]:
        group=[r for r in old_stage_rows if r['layer']==layer and r['configuration']==configuration]
        main_rows.append({'configuration':configuration,'origin':'archived DES replay','n_seeds':len(group),
            'offered':sum(int(r['offered']) for r in group),'completed':sum(int(r['completed']) for r in group),
            **{k:estimate([float(r[k]) for r in group]) for k,_ in STAGES}})
    main_rows.append({'configuration':'Sharder-10s-LOSO-memory-proof','origin':'new DES sensitivity',
        'n_seeds':20,**replacement})
    for configuration,label in [('baseline','Archived emulator 2PC'),('sharder','Archived durable emulator Sharder')]:
        group=[r for r in old_stage_rows if r['layer']=='emulator' and r['configuration']==configuration]
        main_rows.append({'configuration':label,'origin':'archived emulator collector','n_seeds':len(group),
            'offered':sum(int(r['offered']) for r in group),'completed':sum(int(r['completed']) for r in group),
            **{k:(estimate([float(r[k]) for r in group]) if all(r[k] for r in group) else None) for k,_ in STAGES},
            'joint_middle_s':estimate([float(r['joint_middle_s']) for r in group])})
    main_rows.append({'configuration':'New timestamped memory emulator Sharder','origin':'new fully paced 20-seed run',
        'n_seeds':20,'offered':memory['offered'],'completed':memory['completed'],**{k:memory[k] for k,_ in STAGES}})
    summary={'status':'complete_20_seeds','time_unit':'simulated seconds unless field explicitly says wall/CPU',
        'seed_unit':'20 equally weighted workload-seed means, t(19) 95% CI',
        'memory_timestamped':memory,'memory_prior_batch':historical,
        'primary_proof_waits':primary_proof_waits,
        'main_stage_table_rows':main_rows,
        'historical_seed11_probes':{'stage_probes':prior_probes,'memory_proof_probe':memory_probe,
            'note':'Single-trace historical probes; no seed-level confidence interval. These are not the original 20-seed memory batch or the new 20-seed timestamped batch.'},
        'memory_batch_comparison':read_json(e/'memory_batch_comparison.json'),
        'des_proof_sensitivity':sensitivity,'finite_window_2pc':windows,
        'new_environment':environment,
        'new_vs_prior_environment_note':'Same recorded processor/Python/NumPy, Windows build 26300 versus 26200 and additional timing hooks. Do not attribute timing/CPU differences to a protocol change.',
        'cpu_table_instruction':'Retain original matched-backend CPU results; new instrumented CPU values are execution diagnostics only.',
        'reproducibility':{'scheduled_workloads_verified':True,'source_provenance':read_json(e/'source_provenance.json'),
            'between_seed_pause':read_json(e/'between_seed_pause.json')}}
    a.out_dir.mkdir(parents=True,exist_ok=True)
    (a.out_dir/'m1_final_summary.json').write_text(json.dumps(summary,indent=2)+'\n',encoding='utf-8')

    mem_rows=[[name,pm(memory[k])] for k,name in STAGES]
    proof_rows=[[name,pm(memory[k]),f"{100*memory['proof_phase_fraction_of_mean_exchange'][k]:.1f}"] for k,name in PHASES]
    des_rows=[[name,pm(control[k]),pm(replacement[k]),pm(delta[k])] for k,name in STAGES]
    window_rows=[]
    for slots,window in ((4,60),(4,120),(4,240),(16,120)):
        r=windows[f'{slots}slots_{window}s']
        window_rows.append([str(slots),str(window),f"{r['offered_cross_per_sec']['mean']:.3f}",
            f"{r['measured_goodput_tps']['mean']:.3f}",f"{r['conditional_latency_s']['mean']:.3f}",
            f"{r['timeout_aware_lower_bound_s']['mean']:.3f}",f"{r['pair_queue_end_measure']['mean']:.2f}",
            f"{r['completed_by_drain']:,}/{r['offered']:,}"])
    model_rows=[
        ['Slots','One shared four-slot pool per shard for either endpoint role.','Separate four-slot source and four-slot destination pools per shard.'],
        ['Acquisition','Acquire both endpoints atomically; endpoint-disjoint requests may bypass an earlier waiting pair.','Acquire source first; acquire destination on PREPARE. Source remains held while destination admission waits.'],
        ['Source','Finite-rate shard service before admission.','Source-block inclusion before source-slot admission.'],
        ['Coordination','PREPARE, common-budget coordination release, VOTE, COMMIT.','PREPARE/VOTE/COMMIT handlers with scheduled network actions; no normalized common-budget release queue.'],
        ['Destination / ACK','Destination shard service, then ACK; release both endpoints after ACK.','COMMIT stamps inclusion, releases the destination slot and schedules ACK without a destination-block wait. Release source on ACK.']]
    text=r'''% Append this chapter before the parent document's \end{document}; no preamble.
\clearpage
\section*{Twenty-seed executable-path timing and proof sensitivity}
The timestamped memory experiment replays the original 20 scheduled workloads
($11,22,\ldots,220$) at $N=16$, 60 total transactions/s, and cross-shard fraction
$\rho=0.3$. Each case preserves the original 20-s warm-up, 120-s measurement,
60-s drain, 10-s lower cadence, and time scale of 2.5 wall seconds per simulated
second. Cases run sequentially for 500 actual wall-clock seconds each.
No protocol handler, timer, offered arrival, or completion rule is changed.
The memory backend follows the prior memory experiment; new hooks retain raw
timestamps and add no simulated events or RNG draws.

The four intervals use the original source-inclusion stamp, lower publication,
destination proof verification, and destination inclusion/completion boundaries.
The source stamp is assigned from the original block-time variable, not a newly
sampled source-state commit completion time. Work after that stamp and before
lower publication therefore belongs to the ordering interval. Lower publication
is observed at the ordered-notification enqueue call after the lower state
commit. These are additive elapsed-time intervals, not independent CPU demands.
'''
    text+=f"\nAll {memory['offered']:,} measured cross-shard transfers complete. The original\ncollector and the timestamp sums agree per transaction and per seed. The\n{memory['execution_checks']['interior_block_ticks_scheduled']:,} scheduled interior shard-block ticks all execute, and the memory\nbackend records zero state-persistence calls or bytes. The immutable scheduled\ninput hashes also match independent replay of the original generator.\n"
    text+=table(['Elapsed interval','Timestamped memory (s)'],mem_rows,'lr',
        'Twenty-seed memory-path means $\\pm$ 95\\% confidence intervals. Each seed has equal weight; intervals use Student $t_{19}$.','tab:m1-memory-stages')
    text+=f"\nThe prior uninstrumented memory batch has mean latency {historical['total_s']['mean']:.3f}~s;\nthe new timestamped batch has mean {memory['total_s']['mean']:.3f}~s. These are different\nexecutions of the same declared workloads, not recovered timestamps from the\nold run. The recorded processor, CPython 3.14.5 and NumPy 2.5.1 match, while\nWindows changes from build 26200 to 26300 and the new run includes observation\nwork. Timing and CPU differences cannot be assigned to a protocol effect.\nThe manuscript's CPU comparison retains the original matched-backend measurements.\n"
    text+=r'''
\subsection*{Where the executable proof interval is spent}
The seven nonnegative subintervals below telescope to the proof interval for
every completed transfer. The residual request wait is
$\max(0,t_{\mathrm{first\ request}}-t_{\mathrm{proof\ ready}})$; response scheduling
starts after both proof readiness and the first request. Thus requests that
arrive before lower publication are retained with signed offsets, rather than
being counted as a new full post-publication request path.
'''
    text+=table(['Proof subinterval','Mean $\\pm$ 95\\% CI (s)','Share (\\%)'],proof_rows,'p{91mm}rr',
        'Additive proof-path decomposition. Shares are ratios of the corresponding seed-mean averages to mean proof exchange, not CPU-utilization fractions.','tab:m1-proof-phases')
    text+=f"\nAcross seed means, {100*memory['requests_before_lower_fraction']['mean']:.1f}\\% of first requests arrive by\nlower publication, and {100*memory['requests_after_ready_fraction']['mean']:.1f}\\% arrive after proof readiness.\nThe implementation retries unresolved locators/requests at a nominal 10-s\ninterval and schedules control batching with a 2.5-s window or a 64-item cap.\nThread and inbox scheduling can extend actual elapsed delay beyond these\nnominal timers.\n"
    text+=r'''
\clearpage
\subsection*{Substituting the measured proof interval in the DES}
The frozen DES proof stage contains two sampled network hops and a 0.005-s
verification timer. It is optimistic for this executable path: it omits the
measured source notification/materialization, residual request, control-batch,
and inbox scheduling delays. To test their latency effect without double
counting, the 10-s-cadence DES replaces its entire lower-release-to-proof-
verification interval with an empirical memory-path duration. For target seed
$s$, a donor seed is selected uniformly from the other 19 seeds and then a
measured transfer uniformly within that donor. Donor identities and all raw
intervals are retained. The old network-hop and verification durations are
not added. Source service, lower cadence, destination service, protocol
accounting, and all four resource ceilings remain unchanged.
'''
    text+=table(['Interval','DES control (s)','DES substitution (s)','Paired change (s)'],des_rows,'lrrr',
        'Leave-one-seed-out proof sensitivity, mean $\\pm$ 95\\% CI over 20 DES workloads. Changes pair the same offered DES trace and are conditional on the fixed empirical donor dataset.','tab:m1-proof-sensitivity')
    text+=f"\nThe control and substituted paths complete {control['completed']:,} and\n{replacement['completed']:,} of {control['offered']:,} measured arrivals, respectively.\nThe empirical proof duration is fed through the destination queue, so changes\nin source and destination elapsed times are retained rather than predicting\ntotal latency by simply adding a constant.\n"
    text+=r'''
This is a same-host memory-path sensitivity at one operating point, not a
general deployment calibration. Independent empirical durations do not
reproduce within-round correlations, load-dependent contention, or every
emulator scheduling rule. DES and emulator use different offered-workload
generators; no paired cross-layer confidence interval is claimed. This
experiment shows how an executable stage measurement can refine the
framework's latency interpretation while leaving the resource accounting
explicit.

\subsection*{Historical single-trace probes}
The earlier seed-11 probes are retained below as historical diagnostic traces,
not as twenty-seed estimates. Each follows the same 2,192 measured cross-shard
transfers and has complete drainage. The memory probe's 13.400-s mean is also
distinct from both the original twenty-seed memory mean and the new
twenty-seed timestamped batch. A single workload has no seed-level confidence
interval. In the 2PC row, coordination denotes source/destination admission
waiting, exchange denotes the remaining post-source control path, and the
destination block-wait interval is zero under its immediate-ACK completion rule.
'''
    historical_rows=[]
    for row in prior_probes:
        name='2PC, archived probe' if row['system']=='baseline' else 'Sharder durable, archived probe'
        historical_rows.append([name]+[f"{float(row[k]):.3f}" for k,_ in STAGES])
    historical_rows.append(['Sharder memory, archived probe']+[f"{float(memory_probe[k]):.3f}" for k,_ in STAGES])
    text+=table(['Seed-11 probe','Source','Coord.','Exchange','Dest.','Total'],historical_rows,'lrrrrr',
        'Historical seed-11 elapsed intervals (simulated seconds), retained separately from the new twenty-seed evidence.','tab:m1-old-probes')
    text+=r'''

\subsection*{Finite-window endpoint admission}
The four-slot DES setting has offered cross-shard load near 18 transactions/s
but goodput near 12.1 transactions/s, with an increasing pair-admission queue.
The window experiment fixes warm-up at 20~s and drain at 60~s while changing
the measurement window. Horizons share generator prefixes, not identical full
arrival cohorts. The 120-s four-slot result matches the original 20-seed data.
'''
    text+=table(['Slots','Window (s)','Offered/s','Goodput/s','Latency (s)','LB (s)','End queue','Complete/offered'],window_rows,'rrrrrrrr',
        'Finite-window 2PC evidence. Entries are seed means except the pooled cohort counts. Latency conditions on completion by drain; LB is its timeout-aware lower bound. Goodput counts completions during measurement, including eligible warm-up arrivals. Full confidence intervals and raw transactions are in the machine-readable evidence.','tab:m1-window')
    text+=r'''
The four-slot queue already averages 99.65 transfers after warm-up. Its
growth, approximately constant below-load goodput, and increasing latency
identify overload directly, without an M/M/1 inference. The 35.846-s value
is a finite-window completion-conditioned mean, not a steady-state latency.
Longer windows also create more censoring under the fixed drain. No
common-envelope budget-limited rounds occur in these cases. Increasing the
pool to sixteen slots yields an empty admission queue at the end of
measurement and completes the full measured cohort.

\clearpage
\subsection*{The two endpoint-service models and reproduction}
'''
    text+=table(['Component','Normalized DES','Threaded emulator'],model_rows,'p{23mm}p{69mm}p{69mm}',
        'Endpoint-service differences prevent treating DES and emulator 2PC latency as interchangeable implementations of one model.','tab:m1-models')
    text+=r'''
In the original artifact, the DES pair manager and path are in
\path{sharder_simpy.py}, lines 618 and 1279; its local service is at line 1201.
The emulator's independent pools are at \path{sharder_prototype.py}, lines
5823--5825, acquisition at 6046 and 6060, COMMIT handling at 6253, and ACK
completion at 6266. The frozen DES proof path starts at line 1318.

The evidence contains every per-seed configuration, collector output, raw
transaction timestamp, scheduled-input digest, environment record, and
source hash. Cases run serially and fully paced on the recorded Windows host.
A 168.116-s interval between seeds 22 and 33 is excluded from per-case runtimes.
Per-case process CPU and block-tick records cover every seed; the host-utilization
log begins partway through seed 22. The source code and \path{README.md} specify portable commands
against the original v1.0.0 artifact. \path{summarize.py} and
\path{generate_report.py} reproduce all tables from the retained raw summaries.
'''
    (a.out_dir/'Supplementary_Results_M1.tex').write_text(text,encoding='utf-8')
    files=['memory_stages/summary.json','memory_stages/per_seed.csv','memory_stages/run_config.json',
        'memory_stages/workload_verification.json','proof_sensitivity/summary.json',
        'window_runs/summary.json','source_provenance.json','between_seed_pause.json','memory_batch_comparison.json',
        'reference_inputs/prior_stage_per_seed.csv','reference_inputs/prior_memory_rows.csv',
        'reference_inputs/prior_seed11_stage_means.csv','reference_inputs/prior_seed11_proof_means.csv']
    (a.out_dir/'m1_supplement_generation.json').write_text(json.dumps({
        'script_sha256':hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        'input_sha256':{f:hashlib.sha256((e/f).read_bytes()).hexdigest() for f in files},
        'outputs':['Supplementary_Results_M1.tex','m1_final_summary.json'],'seeds':20},indent=2)+'\n',encoding='utf-8')


if __name__=='__main__':main()
