"""Verify the retained M1 raw rows, monitored runs, and seed-level estimates."""
import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
from statistics import fmean, stdev


SEEDS = tuple(range(11, 221, 11))
STAGES = ('source_s', 'coordination_s', 'exchange_s', 'destination_s', 'total_s')
PHASES = ('source_inbox_s', 'source_materialization_s', 'late_request_s',
          'source_response_s', 'response_delivery_s', 'destination_inbox_s',
          'destination_check_s')
CONTROL = 'Sharder-10s-original-proof'
REPLACEMENT = 'Sharder-10s-LOSO-memory-proof'


def read_csv(path):
    with path.open(encoding='utf-8-sig', newline='') as stream:
        return list(csv.DictReader(stream))


def read_json(path):
    return json.loads(path.read_text(encoding='utf-8-sig'))


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def check_close(observed, expected):
    assert math.isclose(float(observed), float(expected), rel_tol=1e-11, abs_tol=1e-9), (observed, expected)
    return abs(float(observed) - float(expected))


def check_estimate(values, estimate):
    assert len(values) == len(SEEDS)
    mean = fmean(values)
    margin = 2.093024054408263 * stdev(values) / math.sqrt(len(values))
    check_close(estimate['mean'], mean)
    for expected, observed in zip((mean - margin, mean + margin), estimate['ci95']):
        check_close(observed, expected)


def memory(root):
    directory = root / 'memory_stages'
    per_seed = {int(row['seed']): row for row in read_csv(directory / 'per_seed.csv')}
    prior = {int(row['seed']): row for row in read_csv(root / 'reference_inputs/prior_memory_rows.csv')}
    summary = read_json(directory / 'summary.json')
    workload = {int(row['seed']): row for row in read_json(directory / 'workload_verification.json')['checks']}
    assert set(per_seed) == set(prior) == set(workload) == set(SEEDS)
    donor_rows = {}
    stage_error = proof_error = wall_error = 0.0
    ticks = 0
    config = read_json(directory / 'run_config.json')
    assert config['case_workers'] == 1
    assert all(case['time_scale'] == 2.5 for case in config['cases'])
    for seed in SEEDS:
        folder = directory / f'seed_{seed:03d}'
        source_rows = read_csv(folder / 'transactions.csv')
        donor_rows[seed] = {int(row['tx_id']): row for row in source_rows}
        collector = read_json(folder / 'collector.json')
        runtime = read_json(folder / 'runtime.json')
        seed_row = per_seed[seed]
        assert workload[seed]['matches_paced_run']
        assert len(source_rows) == len(donor_rows[seed]) == int(seed_row['completed']) == int(seed_row['offered'])
        assert len(source_rows) == collector['completed_cross_shard'] == collector['generated_cross_shard_measured']
        assert len(source_rows) == int(prior[seed]['generated_cross_shard_measured']) == int(prior[seed]['completed_cross_shard'])
        assert runtime['elapsed_wall_s'] >= 500
        assert runtime['shard_block_interior_scheduled_count'] == runtime['shard_block_interior_executed_count'] == 1264
        ticks += runtime['shard_block_interior_executed_count']
        for key in ('shard_block_interior_shortfall_count', 'shard_block_terminal_excess_count',
                    'incomplete_cross_shard_measured', 'state_shard_persistence_call_count',
                    'persistent_storage_bytes'):
            assert runtime[key] == 0
        for row in source_rows:
            def stamp(name):
                return float(row[name + '_wall_monotonic_s'])

            start, source, release, verified, end = [stamp(name) for name in
                    ('created', 'source_included', 'lower_published', 'proof_verified', 'completed')]
            pairs = ((start, source), (source, release), (release, verified), (verified, end), (start, end))
            for field, (left, right) in zip(STAGES, pairs):
                assert right >= left
                wall_error = max(wall_error, check_close(row[field], (right - left) / 2.5))
            ready = stamp('proof_ready')
            first_request = stamp('first_request')
            points = (release, stamp('source_ordered_handler'), ready, max(ready, first_request),
                      stamp('response_scheduled'), stamp('response_delivered'), stamp('destination_handler'), verified)
            for field, left, right in zip(PHASES, points, points[1:]):
                assert right >= left
                wall_error = max(wall_error, check_close(row[field], (right - left) / 2.5))
            check_close(row['request_after_lower_s'], (first_request - release) / 2.5)
            stage_error = max(stage_error, check_close(row['total_s'], sum(float(row[k]) for k in STAGES[:-1])))
            proof_error = max(proof_error, check_close(row['exchange_s'], sum(float(row[k]) for k in PHASES)))
            assert 20 <= float(row['arrival_sim_s']) < 140
            assert float(row['arrival_sim_s']) + float(row['total_s']) < 200
        for field in STAGES + PHASES:
            check_close(seed_row[field], fmean(float(row[field]) for row in source_rows))
        check_close(seed_row['total_s'], collector['cross_shard_latency_mean_sec'])
        check_close(seed_row['source_s'], collector['sharder_src_inclusion_mean_sec'])
        check_close(seed_row['destination_s'], collector['sharder_dst_inclusion_mean_sec'])
    for field in STAGES + PHASES:
        check_estimate([float(per_seed[seed][field]) for seed in SEEDS], summary[field])
    return donor_rows, {'seeds': len(SEEDS), 'measured_transactions': sum(map(len, donor_rows.values())),
                        'interior_block_ticks': ticks, 'wall_seconds_range': [summary['execution_checks']['wall_seconds_min'], summary['execution_checks']['wall_seconds_max']],
                        'max_stage_sum_error_s': stage_error, 'max_proof_sum_error_s': proof_error,
                        'max_wall_timestamp_recomputation_error_s': wall_error}


def proof(root, donor_rows):
    directory = root / 'proof_sensitivity'
    config = read_json(directory / 'config.json')
    summary = read_json(directory / 'summary.json')
    per_seed = {(row['configuration'], int(row['seed'])): row for row in read_csv(directory / 'per_seed.csv')}
    old = {int(row['seed']): row for row in read_csv(root / 'reference_inputs/prior_stage_per_seed.csv')
           if row['configuration'] == 'Sharder-10s'}
    assert set(per_seed) == {(label, seed) for label in (CONTROL, REPLACEMENT) for seed in SEEDS}
    assert config['script_sha256'] == sha(root / 'run_proof_sensitivity.py')
    for seed in SEEDS:
        assert config['donor_sha256'][str(seed)] == sha(root / f'memory_stages/seed_{seed:03d}/transactions.csv')
    samples = {label: 0 for label in (CONTROL, REPLACEMENT)}
    stage_error = replacement_error = 0.0
    for seed in SEEDS:
        left = per_seed[CONTROL, seed]
        right = per_seed[REPLACEMENT, seed]
        assert left['arrival_trace_sha256'] == right['arrival_trace_sha256'] == old[seed]['arrival_trace_sha256']
        for field in STAGES:
            check_close(left[field], old[seed][field])
        measured_inputs = []
        for label in (CONTROL, REPLACEMENT):
            seed_row = per_seed[label, seed]
            folder = directory / f'{label}_seed{seed:03d}'
            rows = read_csv(folder / 'transactions.csv')
            metrics = read_json(folder / 'metrics.json')
            assert len(rows) == len({row['tx_id'] for row in rows}) == int(seed_row['offered']) == int(seed_row['completed'])
            assert len(rows) == metrics['generated_cross_shard_measured'] == metrics['completed_cross_shard_measured']
            measured_inputs.append({(row['tx_id'], row['source_shard'], row['destination_shard'], row['created_sim_s']) for row in rows})
            samples[label] += len(rows)
            for row in rows:
                assert row['measured'] == 'True'
                points = [float(row[k]) for k in ('created_sim_s', 'source_end_sim_s', 'lower_release_sim_s', 'proof_verified_sim_s', 'completed_sim_s')]
                assert 20 <= points[0] < 140 and points[-1] < 200
                for field, start, end in zip(STAGES[:-1], points, points[1:]):
                    assert start <= end
                    stage_error = max(stage_error, check_close(row[field], end - start))
                check_close(row['total_s'], points[-1] - points[0])
                if label == CONTROL:
                    assert all(not row[k] for k in ('donor_seed', 'donor_tx_id', 'sampled_exchange_s'))
                else:
                    donor_seed = int(row['donor_seed'])
                    assert donor_seed != seed
                    donor = donor_rows[donor_seed][int(row['donor_tx_id'])]
                    assert float(row['sampled_exchange_s']) == float(donor['exchange_s'])
                    replacement_error = max(replacement_error, check_close(row['exchange_s'], donor['exchange_s']))
                    for field in PHASES:
                        assert float(row['donor_' + field]) == float(donor[field])
            for field in STAGES:
                check_close(seed_row[field], fmean(float(row[field]) for row in rows))
        assert measured_inputs[0] == measured_inputs[1]
    for field in STAGES:
        for label in (CONTROL, REPLACEMENT):
            values = [float(per_seed[label, seed][field]) for seed in SEEDS]
            check_estimate(values, summary['configurations'][label][field])
        paired = [float(per_seed[REPLACEMENT, seed][field]) - float(per_seed[CONTROL, seed][field]) for seed in SEEDS]
        check_estimate(paired, summary['paired_differences'][field])
    return {'paired_workload_seeds': len(SEEDS), 'measured_transactions_by_configuration': samples,
            'max_event_boundary_recomputation_error_s': stage_error,
            'max_substituted_interval_error_s': replacement_error,
            'all_donor_ids_distinct_from_target_and_match_retained_samples': True,
            'all_control_seeds_agree_with_archived_outcomes': True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence', type=Path, default=Path(__file__).resolve().parent)
    args = parser.parse_args()
    donor_rows, memory_report = memory(args.evidence)
    proof_report = proof(args.evidence, donor_rows)
    report = {'status': 'passed', 'memory': memory_report, 'proof_sensitivity': proof_report}
    (args.evidence / 'final_raw_validation.json').write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8')
    print(json.dumps(report, indent=2))


if __name__ == '__main__':
    main()
