# Sharder reproducibility: v1.4.0 source snapshot

This source tree accompanies *Where Cross-Shard Coordination Becomes a Bottleneck:
Cost Decomposition and a Coordination-Lock-Free Architecture for Sharded Blockchains*.
It contains the executable follow-up programs, frozen original protocol sources,
configurations, small control inputs, and M3 summaries. Complete measured records
and the readable supplementary results are supplied in the named release assets.

The M1 evidence contains all 20 completed memory seeds, 80 finite-window cases,
and 40 paired proof-sensitivity runs. Source, configuration, validation and
small final summaries are included below; all raw transactions are in S2.

## Clone and install

After v1.4.0 is published, use the tagged source tree:

```text
git clone --branch v1.4.0 --single-branch https://github.com/ermalimust/sharder-reproducibility.git
cd sharder-reproducibility
python -m venv .venv
```

Activate `.venv` using `.venv\Scripts\Activate.ps1` in PowerShell, or
`source .venv/bin/activate` on POSIX, then run:

```text
python -m pip install -r requirements.txt
```

The recorded environment is CPython 3.14.5, NumPy 2.5.1, SimPy 4.1.1 and
Matplotlib 3.11.1. The threaded emulator was measured on Windows 11; its latency
depends on host scheduling. The deterministic DES retains its original workload
and accounting definitions. Paths in commands below are relative to the clone.

## Reproduce the complete M3 slice from Git sources

```text
python -B m3/check_accounting.py
python -B m3/replay_standalone.py --out reproduced_m3 --workers 4
```

This reruns all 700 cases: seven configurations, five shard counts, and 20 seeds
at 2.5 transactions/s/shard. The included 200-row historical control slice lets
the runner verify the two original All profiles without downloading the old raw
archive. Results and equal-weight seed statistics are written to
`reproduced_m3/results/`. The output directory must be new. Frozen published cell
and paired summaries are in `m3/results/summary.json` and `summary.csv`; full
700-row results and per-seed JSON are in S2's `m3/results/`.

Local, pull-only and batched COE change the explicitly documented cost paths in
`m3/README.md`. Batched COE is an abstraction sensitivity, not an Arete
implementation. These are fixed-load, fixed-envelope results, not a deployment
benchmark or a cross-load Local crossover study.

## Reproduce M1 without retrieving protocol sources separately

`original_artifact/` contains the byte-identical original simulator, accounting,
threaded emulator and original emulator case metadata needed by the new runners.
The historical metadata is a preserved part of the already-public original
artifact; new measurement metadata omits private executable paths and hostnames.

```text
python -B m1/run_2pc_windows.py --release original_artifact --out reproduced_m1_windows
python -B m1/summarize.py windows reproduced_m1_windows
python -B m1/run_memory_stages.py --release original_artifact --out reproduced_m1_memory
python -B m1/verify_workloads.py --release original_artifact --memory-results reproduced_m1_memory
python -B m1/summarize.py memory reproduced_m1_memory
python -B m1/compare_memory.py --current reproduced_m1_memory/per_seed.csv --prior m1/reference_inputs/prior_memory_rows.csv --out reproduced_m1_comparison.json
python -B m1/run_proof_sensitivity.py --release original_artifact --memory-results reproduced_m1_memory --old-stage-results m1/reference_inputs/prior_stage_per_seed.csv --out reproduced_m1_proof
python -B m1/summarize.py sensitivity reproduced_m1_proof
```

The memory runner performs 20 serial, actually paced 500-second executions;
reserve approximately 10,000 seconds plus overhead, with no concurrent heavy
workload. Run the empirical proof sensitivity after all 20 memory seeds finish.
Use new output directories. See `m1/README.md` for event boundaries, statistical
units, resume checks, optional between-seed pausing, and timing interpretation.
The prior small `reference_inputs/` files are preserved comparison inputs, not
new observations. The optional `monitor_host.py` is Windows-specific and is not
required for replay.

## Five release assets

Extract each archive separately. A GitHub automatic source-code ZIP is this
program tree, not a substitute for the named data assets.

| Asset | Release | Contents |
|---|---|---|
| `FGCS_reproducibility_public_v1.0.0.zip` | [v1.2.0](https://github.com/ermalimust/sharder-reproducibility/releases/tag/v1.2.0) | Original DES, emulator, runs, and tests |
| `FGCS_R2_evidence_v1.2.0.zip` | [v1.2.0](https://github.com/ermalimust/sharder-reproducibility/releases/tag/v1.2.0) | Initial round-two capacity, calibration, recovery, persistence, and cryptography evidence |
| `FGCS_R2_followup_v1.2.0.zip` | [v1.2.0](https://github.com/ermalimust/sharder-reproducibility/releases/tag/v1.2.0) | First policy replay, stage/proof observations, and lower-chain interruption |
| `FGCS_R2_policy_role_evidence_20261206.zip` | [v1.3.0](https://github.com/ermalimust/sharder-reproducibility/releases/tag/v1.3.0) | Supplementary Material S1: COE policy replay and role accounting |
| `FGCS_R2_extended_evidence_20261210.zip` | [v1.4.0](https://github.com/ermalimust/sharder-reproducibility/releases/tag/v1.4.0) | Supplementary Material S2: complete end-to-end policy/batching results, stage/proof follow-up, readable supplement, raw rows and replay instructions |

Archive SHA-256 checksums:

```text
ef9479aa93943342f511f2ba2c8118ad3d91a4cca5e2e4298c6736828f2c43c4  FGCS_reproducibility_public_v1.0.0.zip
53121b0e68745ca3ce8955314a9bdcf0107850d8b27e90689013d3c03195cbbf  FGCS_R2_evidence_v1.2.0.zip
75982ca45576dc440f3511c955347385265e928acc047f863e3dce0874a97fb2  FGCS_R2_followup_v1.2.0.zip
a010200d42a2ed0444afe3e0df3807a4c8b367a5adf2932ba4d254b7d0e95254  FGCS_R2_policy_role_evidence_20261206.zip
bb5e97ef3bc756c0547263ca57f8d2a7c07feb2eba5bcd14a74a233c9488f779  FGCS_R2_extended_evidence_20261210.zip
```

`RELEASE_ASSETS.json` supplies the same file names, sizes, URLs and checksums in
machine-readable form. S1 covers capacity-policy replay and per-role work; S2
contains the complete new M1/M3 raw data and readable results. The original three
archives retain the earlier complete experimental evidence and restart tests.

## Source provenance

`SOURCE_SNAPSHOT.json` lists each copied file's original workspace-relative source,
size and SHA-256, with the copy time and final M1 completeness status. These provenance
paths identify the source of the snapshot; execution uses only repository-relative
paths and explicit CLI arguments. `SHA256SUMS.txt` checks every other file in this
source snapshot. No large raw datasets, compiled figures, manuscript, response
letter, package cache or environment is included in Git.
