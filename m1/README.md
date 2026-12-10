# M1: stage timing, proof sensitivity, and endpoint admission

This supplement preserves the frozen original protocol and workload code. New observers record event boundaries; the memory replay changes only the state backend from the original durable Sharder run, following the previously published memory-backend sensitivity. No original artifacts are edited.

## Reproduction prerequisites

Extract the named **FGCS_reproducibility_public_v1.0.0.zip** asset from [v1.0.0](https://github.com/ermalimust/sharder-reproducibility/releases/tag/v1.0.0). The `--release` argument must point to its `artifact` directory, containing `03_experiments/code`. GitHub's automatic source-code archive is not the experimental artifact.

Recorded runtime: CPython 3.14.5, NumPy 2.5.1, SimPy 4.1.1, Windows 11. Install the packages in `requirements.txt`. The emulator's exact wall-clock behavior depends on the host and OS scheduler; a different machine is expected to preserve scheduled inputs and invariants, not identical latency decimals. Full environment metadata is in `memory_stages/run_config.json`. Hostname and private executable paths are omitted.

Run the following from this `m1` directory, replacing `PATH_TO_ORIGINAL_ARTIFACT`. Each output directory must be new, except the emulator and window runners can resume completed cases after verifying the stated constraints.

```text
python -B run_2pc_windows.py --release PATH_TO_ORIGINAL_ARTIFACT --out new_window_runs
python -B summarize.py windows new_window_runs
python -B run_memory_stages.py --release PATH_TO_ORIGINAL_ARTIFACT --out new_memory_stages --pause-file PAUSE_REQUESTED
python -B verify_workloads.py --release PATH_TO_ORIGINAL_ARTIFACT --memory-results new_memory_stages
python -B summarize.py memory new_memory_stages
python -B compare_memory.py --current new_memory_stages/per_seed.csv --prior reference_inputs/prior_memory_rows.csv --out new_memory_comparison.json
python -B run_proof_sensitivity.py --release PATH_TO_ORIGINAL_ARTIFACT --memory-results new_memory_stages --old-stage-results reference_inputs/prior_stage_per_seed.csv --out new_proof_sensitivity
python -B summarize.py sensitivity new_proof_sensitivity
```

The optional `--packages` argument on DES scripts adds an isolated Python package directory to `sys.path`; it is unnecessary after installing requirements in the chosen environment. It does not change the simulation. Production measurements were serial; `run_memory_stages.py` performs 20 actual paced 500 s executions, not virtual-time approximations. Creating `PAUSE_REQUESTED` pauses only between seeds, so a running seed is not disturbed. Delete this file to resume. Avoid other sustained CPU/disk workloads during each timed execution. Expected total elapsed time is about 10,000 s, plus startup and checkpoint writing.

## Stage definitions and raw records

The four emulator intervals telescope per transaction:

1. **Source:** scheduled client arrival to the original source-inclusion stamp (`tx.burn_included_wall`). The original block handler assigns this stamp from its block-time `now_wall`; it is not a newly sampled source-state commit completion timestamp.
2. **Ordering:** source burn inclusion to the first lower-finality publication to the source shard. The timestamp is taken when the original lower node enqueues its ordered notification, after its state commit.
3. **Proof exchange:** lower publication to destination proof verification. This includes the executable path's scheduling and service delays.
4. **Destination:** proof verification to destination claim inclusion/completion.

These are additive elapsed-time intervals, not independent CPU service demands. In particular, work after the original source-inclusion stamp and before lower publication is included in the ordering interval. This preserves the original collector's source/destination boundaries rather than silently changing them during instrumentation.

`transactions.csv` stores 11 raw monotonic timestamps, transaction identity, scheduled arrival time, four stages, and seven additive proof subintervals. Divide raw wall-clock differences by the original `time_scale=2.5` to obtain simulated seconds. The seven proof intervals are lower-publication-to-source-handler, source-handler-to-proof-ready, any residual wait for the first request after proof readiness, response preparation/scheduling, response delivery, destination inbox wait, and destination verification handling. First-request arrival relative to lower publication is also recorded, retaining negative values for requests that arrived earlier.

The probes add no events, protocol transitions, network delays, or RNG draws. They do execute timestamp/dictionary operations on real threads, so instrumented wall-clock measurements are not claimed to be identical to an uninstrumented run. All code hashes, per-seed configurations, original collector values, process CPU time, block-tick counts, state-persistence counts, and completion counts are retained. Each per-transaction stage sum is checked against the original completion timestamp, and seed means are checked against the original collector. Memory runs must record zero state-persistence calls and bytes. Scheduled input hashes are independently verified by running the unchanged generator's catch-up path with no threads or elapsed waits.

`reference_inputs` freezes the prior 20-seed stage table, prior 20-seed memory collector output and environment, and the earlier seed-11 proof decomposition. These are comparison inputs, not reruns or newly generated observations. The old memory environment reports Windows build 26200; the new run reports build 26300 with the same recorded processor model, CPython, and NumPy versions. Cross-run changes must therefore not be attributed solely to the probes or to protocol effects.

## Statistical unit and proof sensitivity

The statistical unit is a seed, with equal weight for each of the 20 seed means. Intervals use Student t(19), rather than treating the thousands of transactions as independent runs. DES paired differences use identical offered DES workload hashes. Sensitivity intervals are conditional on the fixed empirical donor dataset; they do not include uncertainty from collecting a new set of emulator donors. DES and emulator use different generators, so no transaction-paired or seed-paired cross-layer confidence interval is asserted.

For each target DES seed, the empirical proof sensitivity selects a donor seed uniformly from the other 19 emulator seeds, then a measured transaction uniformly within that donor. It replaces the **entire** DES post-release proof interval with the empirical lower-publication-to-verification duration. It does not add that duration on top of the old two hops and 0.005 s verification timer. Source service, lower cadence (10 s), destination service, protocol accounting, and resource ceilings remain unchanged. Donor identity and duration are retained per DES transaction. The original number of network RNG calls is retained but their delays are not added; event reordering means these network variates are not transaction-paired across configurations.

This is a same-host memory-path sensitivity at N=16 and 60 total transactions/s. Independent empirical durations do not reproduce intra-round correlations, shard contention, or load-dependent scheduling. It is not a general calibrated emulator or evidence about large-N deployment latency.

## Finite-window 2PC evidence

`window_runs` contains 20 matched seeds at each of three measurement windows (60/120/240 s), retaining 20 s warm-up and 60 s drain, plus the 16-slot 120 s control. Transaction records include actual pair request/grant and completion times. Ten-second slices retain arrival, grant, and completion counts, pair-queue length, and time-weighted active pairs. The published 120 s/four-slot result is reproduced; longer horizons demonstrate growth in admission backlog and completion-conditioned latency under the observed overload. No M/M/1 service-rate inference is used. A fixed drain causes more censoring at longer windows; both completed-transfer mean and timeout-aware lower bound are reported.

`observer_smoke.json` is an accelerated instrumentation smoke check, explicitly excluded from scientific estimates. It verifies field availability and additivity only. The scientifically timed data are exclusively in `memory_stages`.

`validate_sensitivity.py` checks exact reproduction of the frozen seed-11 10 s DES control and uses a synthetic 1.000 s donor interval to verify that the replacement remains 1.000 s (the original hops/timer are not added). Its output `sensitivity_validation.json` is a software test, not an empirical result.

`host_cpu_intervals.csv` contains aggregate Windows CPU counters sampled once per minute from seed 22 onward. It records no process names, usernames, or private paths. These are system-wide intervals, not the emulator's own CPU time; they can overlap between-seed pauses. `between_seed_pause.json` records the explicitly coordinated manuscript-build pause after seed 22 and before seed 33. The pause is outside every per-seed wall-clock measurement. Earlier portions of the run have no aggregate host-load observations.

`python -B audit_finished_runs.py` rechecks all retained timestamp boundaries, the donor identifiers and substituted intervals, original DES control agreement, and the seed-level estimates without replaying a simulation. The retained `final_raw_validation.json` summarizes the checks on the archived runs.
