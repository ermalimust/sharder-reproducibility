# Execution record

The measurement session used CPython 3.14.5 (`python.exe`; private installation path omitted). The original artifact was read from `archive/03_experiments/github_public_20260903/artifact` and outputs were written under `.review_revision_20261210/evidence/m1`. These are workspace-relative paths; no source files in the original artifact were edited.

The window study completed before the timed memory session. The other 700-run DES study also finished before the memory session began. The memory runner uses `case_workers=1`; each case retains 20 s warm-up, 120 s measurement, 60 s drain, and `time_scale=2.5`, i.e. 500 actual wall-clock seconds.

Commands from the workspace root:

```text
python -B .review_revision_20261210/evidence/m1/run_2pc_windows.py --release archive/03_experiments/github_public_20260903/artifact --packages .review_revision_20261210/evidence/m3/runtime_packages --out .review_revision_20261210/evidence/m1/window_runs
python -B .review_revision_20261210/evidence/m1/run_memory_stages.py --release archive/03_experiments/github_public_20260903/artifact --out .review_revision_20261210/evidence/m1/memory_stages --pause-file .review_revision_20261210/evidence/m1/PAUSE_REQUESTED
python -B .review_revision_20261210/evidence/m1/monitor_host.py --progress .review_revision_20261210/evidence/m1/memory_stages/progress.json --out .review_revision_20261210/evidence/m1/host_cpu_intervals.csv
```

The isolated `--packages` directory supplies SimPy 4.1.1 only; the system interpreter supplies NumPy 2.5.1. Public reproduction need not recreate this directory structure: install `requirements.txt` and omit `--packages`, as shown in README.md.

The memory session began at 2026-12-10 09:39:45.326040 UTC (17:39:45 Macau). Seed 11 and seed 22 ran consecutively. A requested manuscript compile, page raster check, and document export occurred only after the runner reported its between-seed pause at 09:56:25.789777 UTC. Seed 33 started at 09:59:13.905807 UTC. This 168.116030 s pause is outside every recorded per-seed elapsed time. See `between_seed_pause.json` and each `seed_*/runtime.json`.

The proof-sensitivity software control was checked during that same pause: the unchanged seed-11 10 s DES replay matched all prior stage means, and substitution of a synthetic 1.000 s donor yielded exactly 1.000 s for every proof stage, confirming that the old hops and verification timer were not added. This control is not an empirical result.

Other task work during active memory cases was limited to small text/code edits, reading existing files, and lightweight table calculations. The computer remained a normal interactive Windows host, not a dedicated isolated machine. Aggregate host CPU observation begins at 09:52:47.620666 UTC, partway through seed 22, and uses one counter read per minute. No host-load claim is made for the preceding portion. Run-specific process CPU time and block-tick counts remain available for every seed.

The prior memory run used Windows build 26200, whereas this run uses build 26300, with the same recorded processor model, CPython, and NumPy versions. New observations are a new execution of the matched scheduled workloads, not recovery of missing timestamps from historical runs. Additional timing hooks can affect threaded execution; differences from prior timing are not attributed to a single cause.
