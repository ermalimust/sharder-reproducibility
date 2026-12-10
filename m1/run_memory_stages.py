"""Serial 20-seed memory-backed replay with additive stage/proof timestamps.

Protocol source, workload generator, pacing, queues, timers, and completion rule
remain those of the frozen original artifact. Hooks only record timestamps.
"""
import argparse
import csv
from dataclasses import asdict
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
from statistics import mean
import sys
import time

sys.dont_write_bytecode = True
from proof_observer import observe_backend

STAGES = ("source_s", "coordination_s", "exchange_s", "destination_s", "total_s")
PHASES = ("source_inbox_s", "source_materialization_s", "late_request_s",
          "source_response_s", "response_delivery_s", "destination_inbox_s", "destination_check_s")


def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def write_json(p, value):
    p.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def write_csv(p, rows):
    temp = p.with_suffix(".writing")
    with temp.open("w", newline="", encoding="utf-8") as f:
        wr = csv.DictWriter(f, list(rows[0]))
        wr.writeheader()
        wr.writerows(rows)
    os.replace(temp, p)


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--release", type=Path, required=True)
    ap.add_argument("--out", type=Path, required=True)
    ap.add_argument("--seeds", nargs="+", type=int)
    ap.add_argument("--pause-file", type=Path,
                    help="If present, pause before the next seed until removed; never interrupts an active seed.")
    args = ap.parse_args()
    root = args.release.resolve() / "03_experiments"
    meta = json.loads((root/"results/prototype/prototype_run_meta_20260822_112955.json").read_text())
    code = root/"code"
    source_hash = digest(code/"sharder_prototype.py")
    if source_hash != meta["script_sha256"]:
        raise ValueError("Frozen emulator source does not match original release metadata")
    sys.path.insert(0, str(code))
    import sharder_prototype as em
    cases = [c for c in em.build_cases(em.PrototypeParams(**meta["parameters"]))
             if c.N == 16 and c.system == "sharder"]
    if args.seeds is not None:
        wanted = set(args.seeds)
        cases = [c for c in cases if c.seed in wanted]
        if len(cases) != len(wanted):
            raise ValueError("Only original recorded workload seeds are allowed")
    assert all(c.time_scale == 2.5 and c.warmup_sec == 20 and c.measure_sec == 120 and c.drain_sec == 60 for c in cases)
    env = em.environment_metadata()
    env["host"].pop("hostname", None)
    env["python"]["executable"] = Path(sys.executable).name
    here = Path(__file__).parent
    observers = {p.name:digest(p) for p in [Path(__file__),here/"emulator_observer.py",here/"proof_observer.py"]}
    run_config = {"original_emulator_sha256":source_hash, "original_run_id":"20260822_112955",
                  "backend":"memory", "case_workers":1, "environment":env,
                  "observer_files_sha256":observers, "cases":[asdict(c) for c in cases],
                  "measurement":"actual paced wall-clock execution; timestamps are monotonic seconds",
                  "controls_unchanged":["workload generator", "protocol handlers", "event timers", "pacing", "completion collector"]}
    args.out.mkdir(parents=True, exist_ok=True)
    config = args.out/"run_config.json"
    if config.exists():
        if json.loads(config.read_text(encoding="utf-8")) != run_config:
            raise ValueError("Cannot resume after changing source, observer, cases or environment")
    else:
        write_json(config, run_config)
    rows = []
    for case in cases:
        directory = args.out/f"seed_{case.seed:03d}"
        if (directory/"summary.json").exists():
            rows.append(json.loads((directory/"summary.json").read_text()))
            continue
        if args.pause_file:
            waiting = False
            while args.pause_file.exists():
                if not waiting:
                    print(json.dumps({"event":"paused_between_seeds","next_seed":case.seed,"utc":datetime.now(timezone.utc).isoformat()}),flush=True)
                    waiting = True
                time.sleep(1)
        directory.mkdir(exist_ok=False)
        begin = datetime.now(timezone.utc).isoformat()
        start_monotonic = time.monotonic()
        write_json(directory/"case.json", {"case":asdict(case),"started_utc":begin,"started_monotonic_s":start_monotonic})
        print(json.dumps({"event":"started","seed":case.seed,"utc":begin}), flush=True)
        samples, raw, trace_hash = observe_backend(em, case, "memory")
        finish = datetime.now(timezone.utc).isoformat()
        elapsed = time.monotonic() - start_monotonic
        write_csv(directory/"transactions.csv", sorted(samples,key=lambda x:x["tx_id"]))
        write_json(directory/"collector.json", raw)
        runtime_keys = ("process_cpu_time_sec", "resource_wall_time_sec", "shard_block_interior_scheduled_count",
                        "shard_block_interior_executed_count", "shard_block_interior_shortfall_count",
                        "shard_block_terminal_excess_count", "incomplete_cross_shard_measured",
                        "state_shard_persistence_call_count", "persistent_storage_bytes")
        runtime = {k:raw[k] for k in runtime_keys}
        runtime.update(started_utc=begin,finished_utc=finish,elapsed_wall_s=elapsed)
        write_json(directory/"runtime.json", runtime)
        summary = dict(seed=case.seed, arrival_trace_sha256=trace_hash,
                       offered=raw["generated_cross_shard_measured"],completed=len(samples),
                       **{k:mean(x[k] for x in samples) for k in STAGES+PHASES},
                       request_after_lower_s=mean(x["request_after_lower_s"] for x in samples),
                       requests_before_lower_fraction=mean(x["request_after_lower_s"]<=0 for x in samples),
                       requests_after_ready_fraction=mean(x["late_request_s"]>0 for x in samples),
                       process_cpu_time_sec=raw["process_cpu_time_sec"], elapsed_wall_s=elapsed,
                       started_utc=begin, finished_utc=finish)
        if raw["persistent_storage_bytes"] or raw["state_shard_persistence_call_count"]:
            raise ValueError("Memory backend recorded disk-state writes")
        if len(samples) != raw["completed_cross_shard"]:
            raise ValueError("Observer and original completion collector disagree")
        write_json(directory/"summary.json", summary)
        rows.append(summary)
        write_csv(args.out/"per_seed.csv", rows)
        write_json(args.out/"progress.json", {"completed_seeds":[x["seed"] for x in rows],"planned_seeds":[c.seed for c in cases],"last_finished_utc":finish})
        print(json.dumps({"event":"completed","seed":case.seed,"completed":len(samples),"offered":summary["offered"],"elapsed_wall_s":elapsed,"total_s":summary["total_s"],"exchange_s":summary["exchange_s"]}),flush=True)
    print(json.dumps({"event":"finished_all","seeds":len(rows)}),flush=True)


if __name__ == "__main__":
    main()
