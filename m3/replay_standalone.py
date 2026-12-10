"""Replay the packaged 200-row control slice without downloading the old archive.

python -B replay_standalone.py --out replay --workers 4

The supplied reference slice is a lossless row subset of public run
20260820_154753. The original and extended programs are already in code/.
"""
from pathlib import Path
import argparse,shutil,subprocess,sys

def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--out',required=True,type=Path)
    p.add_argument('--workers',type=int,default=4)
    args=p.parse_args();here=Path(__file__).resolve().parent
    if args.out.exists():p.error('--out must be a new directory')
    refdir=args.out/'frozen_input/03_experiments/results/runs'
    refdir.mkdir(parents=True)
    shutil.copy2(here/'results/reference_slice.csv',refdir/'des_run_metrics_20260820_154753.csv')
    subprocess.run([sys.executable,'-B',str(here/'run_experiments.py'),'--release',str(args.out/'frozen_input'),
                    '--out',str(args.out/'results'),'--workers',str(args.workers)],check=True)
    subprocess.run([sys.executable,'-B',str(here/'aggregate.py'),str(args.out/'results')],check=True)

if __name__=='__main__':main()
