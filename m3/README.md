# End-to-end recipient-policy and batching sensitivities

This evidence answers the policy/batching issues at the fixed offered-load slice
`lambda_s = 2.5 transactions/s/shard`, using all five original shard counts
`4, 16, 64, 128, 256` and all 20 original seeds `11, 22, ..., 220`.

The original protocols, source/destination service, arrival and routing streams,
one-second maximal-prefix release, budgets, warmup, measurement and drain remain
the original normalized DES. Seven profiles produce 700 independent runs.

## What changed

| Profile | Source records | Destination delivery and verification |
|---|---|---|
| Sharder All | Original 2.5 s / 64-output source batcher | Full bundles; every recipient verifies every source certificate |
| COE All | Original one certificate record per transfer | Same All bundle rule |
| Sharder Local | Original source batcher | Full bundle bytes, parsing and root reconstruction unchanged; source-certificate checks only for that recipient's records |
| COE Local | Original one record per transfer | Same Local rule |
| Sharder pull-only | Original source batcher | No destination full-bundle push; keep complete, uncached proof request/response validation |
| Batched COE All | Same 2.5 s timer and 64-output cap as Sharder | COE request, delivery and execution-receipt path retained; All rule |
| Batched COE Local | Same source timer/cap | Same COE path; Local rule |

`K` is the sum, over selected physical records, of the number of destination
shards touched by that record. Local changes only the source-certificate part of
recipient verification from `11*P*D` to `11*K`. The new queue explicitly
accumulates `K` while choosing the same maximal FIFO prefix. It is not approximated
by a global destination count. For unbatched COE, `K=P`.

Pull-only removes the destination full-object bundle's bytes, signature checks,
root reconstruction and parsing. It retains every source-candidate and
attestation cost, all lower-chain consensus, the materialization of the finality
record at eleven source signers, and the complete 25-check no-cache claim proof.
It takes no proof-cache credit. The finality header and both Merkle paths remain
in the pull response. This is an accounting/delivery ablation of the existing
DES path: it retains the same modeled finality trigger and 0.105 s mean proof
exchange/verification stage, rather than introducing a calibrated notification,
retry, or physical-network implementation.

Batched COE preserves per-output metadata and hash work. A record's source-root
certificate is amortized across outputs, while the delivered object still
contains 88 bytes per output and source-root work remains proportional to the
number of outputs. It also preserves the three original COE network-delay legs
and destination inclusion. The certificate-request delay occurs before the COE
source batcher, whereas Sharder initiates proof retrieval after finality. This is
a sensitivity of the declared shared-schema COE abstraction, **not an Arete
implementation**: Arete orders certificate blocks that contain execution-block
digests and cross-transaction metadata, and has additional voting semantics.

## Independent accounting checks

For a nonempty release let `P` be physical records, `A` application outputs, `D`
destination bundle recipients, and `K` record-recipient incidences. The four
resources are bytes, signature verifications, hash operations and logical service.

Sharder core (without destination bundle push):

```text
bytes  = 76710 + 41890*P + 3180*A
verify =   495 +   456*P +   25*A
hash   = 16383 +   169*P +  389*A
service=   510 +    55*P +    2*A
```

COE core under the same physical schema:

```text
bytes  = 76710 + 17558*P
verify =   495 +   203*P
hash   = 16383 +    48*P + 357*A
service=   510 +    44*P
```

Both full-bundle profiles add:

```text
bytes  += D*(1066 + 832*P + 88*A)
verify += 12*D + 11*(P*D for All, K for Local)
hash   += D*(1024 + P + 21*A)
service+= D*(2 + P + A)
```

`check_accounting.py` checks these independently written expressions for 500
random valid release shapes across all seven profiles (3,500 profile checks,
14,000 resource comparisons). It also checks that Local changes no non-signature
cost, and that pull-only preserves every certification/consensus/retention/proof
component listed above. The result is `accounting_audit.json`.

## Results and validation

- `results/runs/*.json`: 700 raw per-run result records, complete configurations,
  program hashes, offered-arrival trace hashes and elapsed execution times.
- `results/runs.csv`: combined per-run metrics.
- `results/reference_slice.csv`: the 200 unmodified All control rows from public
  run `20260820_154753` at this offered-load slice.
- `results/summary.csv`, `summary.json`, `summary.md`: 35 cell summaries and 45
  paired profile comparisons. Intervals are two-sided Student-t intervals across
  20 equally weighted seed means; individual transactions are not treated as
  independent replications.
- `results/run.json`: environment, protocol definitions, code hashes, original
  raw CSV hash, measured total runtime and validation counts.
- `code/vendor/`: byte-identical copies of the released DES and wire-accounting
  code. `code/extended_des.py` contains only the added cost/policy/batching paths.

All 200 All-control reruns match 237 shared fields per run against the archived
results at numerical tolerance `1e-11`. All seven profiles share the same offered
arrival hash for each of the 100 shard-count/seed combinations. The complete
700-run job took 103.816 wall seconds on the recorded host with four workers;
this is directly measured and is not inferred from historical run identifiers.

At 64 shards, Local Sharder and Local COE achieve 47.914 and 47.913 cross-shard
transfers/s and complete every measured cohort by drain end. Their mean
completion latencies are 2.608 and 1.401 simulated seconds. Thus the All-policy
saturation at this operating point does not persist under Local. At 128 and 256
shards, Local COE exceeds Local Sharder in measurement-window goodput. Pull-only
improves Sharder relative to full-bundle All, but retains source-retention and
proof costs and does not eliminate the fixed-envelope limit at larger shard
counts. Batched COE reverses the All-policy goodput advantage over the unbatched
COE abstraction. See the complete table and intervals before interpreting the
individual rounded values.

These are end-to-end results at one offered-load slice, not a cross-load Local
crossover study, deployment measurements, or steady-state latency estimates for
overloaded cells. Goodput uses the original 120 s measurement interval; cohort
completion includes the original 60 s drain. These two metrics answer different
questions.

## Reproduction

Python 3.14.5 was used, with the versions in `requirements.txt`. In an isolated
environment, install those dependencies. Matplotlib is required by the unchanged
imported accounting module even for numeric runs.

To recompute the existing summary using the standard library only:

```text
python -B aggregate.py results
```

To check the independent cost expressions:

```text
python -B check_accounting.py
```

To rerun all 700 cases from the included reference slice and vendored programs:

```text
python -B replay_standalone.py --out reproduced --workers 4
```

The new output directory must not exist. The wrapper copies the packaged
reference slice into a named `frozen_input` subdirectory and preserves it; no
original input is overwritten or deleted. The replay records the checksum of
this subset rather than that of the full historical CSV.

Alternatively, with the original public archive extracted as `artifact/`:

```text
python -B run_experiments.py --release PATH_TO_ARTIFACT --out reproduced --workers 4
python -B aggregate.py reproduced
```

`run_experiments.py --help` also supports individual profiles, shard counts and
seeds for debugging. Publication summaries require all 20 original seeds. The
original archive is `FGCS_reproducibility_public_v1.0.0.zip` from
https://github.com/ermalimust/sharder-reproducibility/releases/tag/v1.2.0 .
