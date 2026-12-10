"""Freeze a complete, portable M1 evidence allowlist after all timed work stops."""
import argparse
import csv
from datetime import datetime,timezone
import hashlib
import json
from pathlib import Path


def rows(p):
    with p.open(encoding='utf-8-sig',newline='') as f:return list(csv.DictReader(f))
def read(p):return json.loads(p.read_text(encoding='utf-8-sig'))
def digest(p):return hashlib.sha256(p.read_bytes()).hexdigest()


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--evidence',type=Path,default=Path(__file__).resolve().parent)
    a=p.parse_args();root=a.evidence
    seeds=set(range(11,221,11))
    memory=rows(root/'memory_stages/per_seed.csv')
    window=rows(root/'window_runs/per_seed.csv')
    proof=rows(root/'proof_sensitivity/per_seed.csv')
    assert len(memory)==20 and {int(r['seed']) for r in memory}==seeds
    assert all(int(r['offered'])==int(r['completed']) for r in memory)
    assert len(window)==80
    for slots,horizon in ((4,60),(4,120),(4,240),(16,120)):
        group=[r for r in window if int(r['slots_per_shard'])==slots and float(r['measure_sec'])==horizon]
        assert len(group)==20 and {int(r['seed']) for r in group}==seeds
    assert len(proof)==40
    for configuration in ('Sharder-10s-original-proof','Sharder-10s-LOSO-memory-proof'):
        group=[r for r in proof if r['configuration']==configuration]
        assert len(group)==20 and {int(r['seed']) for r in group}==seeds
    progress=read(root/'memory_stages/progress.json')
    assert set(progress['completed_seeds'])==set(progress['planned_seeds'])==seeds
    workload=read(root/'memory_stages/workload_verification.json')
    assert len(workload['checks'])==20 and all(r['matches_paced_run'] for r in workload['checks'])
    assert read(root/'memory_stages/summary.json')['execution_checks']['all_measured_cross_transfers_completed']
    for name,sha in read(root/'memory_stages/run_config.json')['observer_files_sha256'].items():
        assert digest(root/name)==sha, f'Frozen observer changed: {name}'
    load=rows(root/'host_cpu_intervals.csv')
    assert datetime.fromisoformat(load[-1]['end_utc'])>=datetime.fromisoformat(progress['last_finished_utc']), 'Wait for the host monitor to stop before freezing'
    assert not (root/'PAUSE_REQUESTED').exists()
    excluded={'manifest.json','SHA256SUMS.txt'}
    files=[]
    for f in sorted(root.rglob('*')):
        if not f.is_file() or f.name in excluded:continue
        assert '__pycache__' not in f.parts and f.suffix not in ('.pyc','.writing'), f'Unexpected transient: {f.name}'
        files.append({'relative_path':f.relative_to(root).as_posix(),'bytes':f.stat().st_size,'sha256':digest(f)})
    value={'schema':'fgcs-m1-evidence-v1','status':'complete','created_utc':datetime.now(timezone.utc).isoformat(),
        'analysis_unit':'20 workload seeds; actual serial emulator wall-clock runs',
        'counts':{'memory_seed_rows':20,'window_seed_rows':80,'proof_sensitivity_seed_rows':40,
            'memory_measured_cross_offered':sum(int(r['offered']) for r in memory),
            'memory_measured_cross_completed':sum(int(r['completed']) for r in memory)},
        'files':files}
    manifest=root/'manifest.json'
    manifest.write_text(json.dumps(value,indent=2)+'\n',encoding='utf-8')
    checksum=''.join(f"{r['sha256']}  {r['relative_path']}\n" for r in files)
    checksum+=f'{digest(manifest)}  manifest.json\n'
    (root/'SHA256SUMS.txt').write_text(checksum,encoding='utf-8')
    print(json.dumps({'status':'complete','files':len(files),'bytes':sum(r['bytes'] for r in files),'manifest_sha256':digest(manifest)}))


if __name__=='__main__':main()
