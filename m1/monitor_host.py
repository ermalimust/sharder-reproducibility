"""Low-frequency aggregate Windows CPU observation; no process names or private data."""
import argparse,csv,ctypes,json,time
from ctypes import wintypes
from datetime import datetime,timezone
from pathlib import Path


def cpu_times():
    values=[wintypes.FILETIME() for _ in range(3)]
    if not ctypes.windll.kernel32.GetSystemTimes(*(ctypes.byref(v) for v in values)):
        raise ctypes.WinError()
    idle,kernel,user=[((v.dwHighDateTime<<32)|v.dwLowDateTime)*1e-7 for v in values]
    return idle,kernel+user


def main():
    p=argparse.ArgumentParser(description=__doc__)
    p.add_argument('--progress',type=Path,required=True)
    p.add_argument('--out',type=Path,required=True)
    a=p.parse_args()
    previous=cpu_times();start=time.monotonic();utc=datetime.now(timezone.utc).isoformat()
    with a.out.open('x',newline='',encoding='utf-8') as f:
        writer=csv.DictWriter(f,['begin_utc','end_utc','elapsed_wall_s','total_cpu_s','busy_cpu_s','machine_busy_percent'])
        writer.writeheader();f.flush()
        while True:
            time.sleep(60)
            current=cpu_times();end=time.monotonic();finished=datetime.now(timezone.utc).isoformat()
            total=current[1]-previous[1];busy=total-(current[0]-previous[0])
            writer.writerow(dict(begin_utc=utc,end_utc=finished,elapsed_wall_s=end-start,total_cpu_s=total,busy_cpu_s=busy,machine_busy_percent=100*busy/total))
            f.flush();previous=current;start=end;utc=finished
            if a.progress.exists():
                progress=json.loads(a.progress.read_text())
                if len(progress['completed_seeds'])==len(progress['planned_seeds'])==20:break


if __name__=='__main__':main()
