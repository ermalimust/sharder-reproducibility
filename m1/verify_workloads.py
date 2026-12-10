"""Replay only the original scheduled generator, without threads or timers, for input digests."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import struct
import sys
sys.dont_write_bytecode=True


class Sink:
    def put(self, message):
        pass


class Collector:
    def __init__(self):
        self.digest=hashlib.sha256()
        self.offered=0
        self.generated=0
    def mark_generated(self, tx):
        self.digest.update(struct.pack('>QdII??',tx.tx_id,tx.created_sim,tx.source_shard,tx.dest_shard,tx.cross_shard,tx.measure))
        self.generated+=1
        self.offered+=int(tx.cross_shard and tx.measure)


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--release',type=Path,required=True)
    p.add_argument('--memory-results',type=Path,required=True)
    a=p.parse_args()
    r=a.release.resolve()/'03_experiments'
    sys.path.insert(0,str(r/'code'))
    import sharder_prototype as em
    meta=json.loads((r/'results/prototype/prototype_run_meta_20260822_112955.json').read_text())
    cases=[c for c in em.build_cases(em.PrototypeParams(**meta['parameters'])) if c.N==16 and c.system=='sharder']
    with (a.memory_results/'per_seed.csv').open(newline='') as f:
        observed={int(x['seed']):x for x in csv.DictReader(f)}
    assert len(observed)==len(cases)==20
    checks=[]
    for c in cases:
        metrics=Collector()
        # A start time of zero is in the distant monotonic past: the unchanged
        # generator's catch-up branch emits each scheduled tick without waits.
        em.TxGeneratorThread(c,{i:Sink() for i in range(c.N)},metrics,0.).run_impl()
        actual=observed[c.seed]
        assert metrics.digest.hexdigest()==actual['arrival_trace_sha256']
        assert metrics.offered==int(actual['offered'])
        checks.append({'seed':c.seed,'scheduled_trace_sha256':metrics.digest.hexdigest(),'generated':metrics.generated,'offered_measured_cross':metrics.offered,'matches_paced_run':True})
    (a.memory_results/'workload_verification.json').write_text(json.dumps({'method':'unchanged original TxGeneratorThread.run_impl, catch-up without wall-clock waits; no protocol simulation','checks':checks},indent=2)+'\n',encoding='utf-8')


if __name__=='__main__': main()
