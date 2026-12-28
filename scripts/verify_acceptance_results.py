#!/usr/bin/env python3
"""Recheck raw logs against reported results; never turns a missing result into PASS."""
import argparse
import csv
import hashlib
import json
import math
from pathlib import Path
import re
import tarfile

LIMIT = 512 * 1024**2


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


def metrics(text):
    result = {}
    for token in text.split():
        if '=' not in token:
            continue
        key, value = token.split('=', 1)
        try:
            value = float(value)
        except ValueError:
            continue
        require(key not in result, 'duplicate metric: ' + key)
        require(math.isfinite(value), 'nonfinite metric: ' + key)
        result[key] = value
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('results', type=Path)
    args = parser.parse_args()
    root = args.results.resolve()
    data = json.loads((root / 'results.json').read_text())
    require(data['status'] == 'pass' and len(data['records']) == 8, 'suite incomplete or failed')
    rows = {r['label']: r for r in data['records']}
    require(len(rows) == 8, 'duplicate stage')
    batch_points = int(data.get('batch_points', rows['uniform-seed']['metrics']['batch_points']))
    require(batch_points in (16000, 32000, 100000), 'unsupported batch configuration')
    report = {'batch_points': batch_points, 'course_100m_status': 'pass', 'nonempty_wal_supplement_status': 'pending_separate_audit', 'physical_ssd': 'not_independently_verified', 'cases': {}}
    for label, row in rows.items():
        require(row['status'] == 'pass' and row['returncode'] == 0, label + ' failed')
        require((root / (label + '.exit')).read_text().strip() == '0', label + ' exit mismatch')
        lines = (root / (label + '.log')).read_text().splitlines()
        require(json.loads(lines[0].removeprefix('COMMAND ')) == row['command'], label + ' command mismatch')
        require(row['command'][:3] == ['taskset', '-c', '0-3'], label + ' CPU command mismatch')
        require(metrics(' '.join(lines[1:])) == row['metrics'], label + ' raw metrics mismatch')
        require(all(row.get('checks', {}).values()), label + ' recorded check failed')
        if 'os_peak_rss_bytes' in row:
            text = (root / (label + '-os-resources.log')).read_text()
            peak_match = re.search(r'Maximum resident set size \(kbytes\):\s*(\d+)', text)
            require(peak_match is not None, label + ' OS RSS missing')
            require(int(peak_match.group(1)) * 1024 == row['os_peak_rss_bytes'] <= LIMIT and row['os_peak_rss_bytes'] > 0, label + ' full-process OS RSS mismatch or excess')
        affinity_samples = 0
        for line in (root / (label + '-resources.jsonl')).read_text().splitlines():
            sample = json.loads(line)
            status = sample.get('proc_status', '')
            fields = dict(line.split(':', 1) for line in status.splitlines() if ':' in line)
            # Popen can sample taskset itself before it applies affinity and execs the engine.
            if not fields.get('Name', '').strip().startswith('tsdb_'):
                continue
            for field in status.splitlines():
                if field.startswith('Cpus_allowed_list:'):
                    affinity_samples += 1
                    require(field.split(':')[1].strip() == '0-3', label + ' CPU escaped affinity')
        require(affinity_samples > 0, label + ' no CPU evidence')
    for case in ('uniform', 'hot'):
        seed, mixed, recovery = [rows[case + '-' + suffix]['metrics'] for suffix in ('seed', 'mixed', 'recovery')]
        require(math.isclose(seed['throughput'], seed['points'] / seed['seconds'], rel_tol=1e-4), case + ' ingest throughput inconsistent')
        require(math.isclose(seed['seconds'], seed['write_seconds'] + seed['drain_seconds'], rel_tol=1e-4), case + ' ingest timing inconsistent')
        require(math.isclose(mixed['write_throughput'], mixed['written'] / mixed['seconds'], rel_tol=1e-4), case + ' mixed write throughput inconsistent')
        require(math.isclose(mixed['scan_throughput'], mixed['scans'] / mixed['seconds'], rel_tol=1e-4), case + ' mixed scan throughput inconsistent')
        require(mixed['visible_version'] == math.ceil(100000000 / batch_points) + mixed['commits'], case + ' visible version mismatch')
        require(seed['batch_points'] == batch_points, case + ' batch mismatch')
        crash = rows[case + '-crash']['metrics']
        require(crash.get('crash') == 1 and crash.get('points') == 100000000, case + ' crash preparation invalid')
        require(seed['points'] == seed['recovered_points'] == 100000000 and 0 < seed['seconds'] <= 3600, case + ' seed invalid')
        require(0 < seed['rss_bytes'] <= LIMIT, case + ' seed RSS exceeded')
        require(mixed['initial_points'] == 100000000 and mixed['seconds'] >= 3600, case + ' duration/capacity invalid')
        require(mixed['writers'] == 4 and mixed['readers'] == 16, case + ' concurrency invalid')
        require(all(mixed[k] == 0 for k in ('write_errors', 'scan_errors', 'expire_errors')), case + ' errors')
        require(59 <= mixed['expire_calls'] <= 60, case + ' cleanup schedule not exercised')
        require(mixed['expired_points'] == (10008 if case == 'hot' else 10000) * mixed['final_cutoff'], case + ' expiration count mismatch')
        require(mixed['commits'] == mixed['written'] / 100 + mixed['expire_calls'], case + ' commit accounting mismatch')
        require(mixed['verified_final_points'] == 100000000 + mixed['written'] - mixed['expired_points'] >= 100000000, case + ' final count mismatch')
        require(mixed['flush_count'] > 0 and mixed['compaction_count'] > 0 and 0 < mixed['rss_bytes'] <= LIMIT, case + ' maintenance/RSS invalid')
        samples = list(csv.DictReader((root / (case + '-samples.csv')).open()))
        require(float(samples[-1]['elapsed_seconds']) >= 3600, case + ' sampling incomplete')
        require(max(int(s['peak_rss_bytes']) for s in samples) <= mixed['rss_bytes'], case + ' sampled RSS exceeds report')
        require(recovery['recovered_points'] == 100000000 and 0 < recovery['open_seconds'] <= 60 and 0 < recovery['total_seconds'] <= 60, case + ' recovery invalid')
        require(recovery['wal_bytes'] == recovery['wal_bytes_replayed'] >= 0, case + ' WAL accounting invalid')
        require(0 < recovery['rss_bytes'] <= LIMIT, case + ' recovery RSS exceeded')
        oracle = metrics((root / 'mixed-audit' / (case + '.log')).read_text().split('\n', 1)[1])
        require((root / 'mixed-audit' / (case + '.exit')).read_text().strip() == '0', case + ' value audit failed')
        require(oracle['verified_points'] == mixed['verified_final_points'] and oracle['verified_appended_points'] == mixed['written'], case + ' value audit count mismatch')
        writer_points = [oracle['writer' + str(i) + '_points'] for i in range(4)]
        require(min(writer_points) > 0 and sum(writer_points) == mixed['written'], case + ' writer progress mismatch')
        cross = root / 'resource-crosscheck' / case
        extra = {}
        for stage in ('crash', 'recovery'):
            require((cross / (stage + '.exit')).read_text().strip() == '0', case + ' cross-check failed')
            text = (cross / (stage + '-resources.log')).read_text()
            match = re.search(r'Maximum resident set size \(kbytes\):\s*(\d+)', text)
            require(match is not None, case + ' missing OS RSS')
            peak = int(match.group(1)) * 1024
            require(0 < peak <= LIMIT, case + ' cross-check RSS exceeded')
            extra[stage + '_rss_bytes'] = peak
        repeated = metrics((cross / 'recovery.log').read_text())
        require(repeated['recovered_points'] == 100000000 and 0 < repeated['open_seconds'] <= 60 and 0 < repeated['total_seconds'] <= 60, case + ' repeated recovery invalid')
        require(repeated['wal_bytes'] == repeated['wal_bytes_replayed'] >= 0, case + ' repeated WAL invalid')
        require(seed['unlocked_flush'] == 1 and mixed['unlocked_flush'] == 0, case + ' profile mismatch')
        report['cases'][case] = {'seed': seed, 'mixed': mixed, 'recovery': recovery, 'repeated_recovery': repeated, 'nonempty_wal_primary_exercised': recovery['wal_bytes'] > 0, 'nonempty_wal_repeat_exercised': repeated['wal_bytes'] > 0, 'os_rss': extra, 'value_audit': oracle}
    for directory in ('evidence',):
        exit_file = 'ctest-final.exit' if directory == 'evidence' else 'ctest.exit'
        log_file = 'ctest-final.log' if directory == 'evidence' else 'ctest.log'
        require((root / directory / exit_file).read_text().strip() == '0', directory + ' CTest failed')
        text = (root / directory / log_file).read_text()
        # Older archives have 77 cases. Require the new page-span regression
        # to have actually run when checking the expanded suite.
        covered = '[77/77]' in text or ('[78/78]' in text and 'scan_page_span ... ok' in text)
        require('0 tests failed out of 13' in text and covered, directory + ' test coverage mismatch')
        require('static_fault_injections=50 real_process_crashes=180 fault_injections=230' in text, directory + ' fault coverage mismatch')
    audit = root / 'capacity-audit'
    require((audit / 'audit.exit').read_text().strip() == '0', 'capacity audit failed')
    lines = (audit / 'audit.log').read_text().splitlines()
    queries = [line.split() for line in lines if line.startswith('QUERY ')]
    require(len(queries) == 100 and [int(q[1]) for q in queries] == list(range(1, 101)), 'query samples missing')
    require(all(int(q[3]) == 10000000 for q in queries), 'capacity query count mismatch')
    times = sorted(float(q[2]) for q in queries)
    require(all(math.isfinite(t) and t > 0 for t in times), 'invalid query duration')
    result = metrics(next(line for line in lines if line.startswith('RESULT ')))
    require(result['verified_points'] == 1200000000, 'capacity full oracle count mismatch')
    for p in (50, 95, 99):
        require(result['query_p' + str(p) + '_us'] == times[math.ceil(p / 100 * len(times)) - 1], 'quantile mismatch')
    resource_text = (audit / 'resources.log').read_text()
    peak_match = re.search(r'Maximum resident set size \(kbytes\):\s*(\d+)', resource_text)
    require(peak_match is not None, 'capacity OS peak RSS missing')
    report['capacity_os_peak_rss_bytes'] = int(peak_match.group(1)) * 1024
    report['capacity_1p2b_512MiB_status'] = 'pass' if report['capacity_os_peak_rss_bytes'] <= LIMIT else 'fail'
    report['capacity_1p2b_data_status'] = 'pass'
    report['capacity_1p2b_open_within_60s'] = result['open_seconds'] <= 60
    report['recovery_60s_course_scope'] = '100M points; 1.2B open time is separately reported'
    capacity_run = root / 'capacity-run'
    if capacity_run.exists():
        capacity_rc = int((capacity_run / 'exit.status').read_text())
        long_run = metrics((capacity_run / 'candidate.log').read_text())
        require(long_run['initial_points'] == 800000000 and long_run['growth_points'] == 400000000 and long_run['total_points'] == 1200000000, 'capacity write counts mismatch')
        require(long_run.get('capacity_driver_version') == 3, 'missing common observable capacity driver version')
        require(long_run['bulk_unlocked_flush'] == 1, 'capacity profile mismatch')
        timing_ok = 7199.5 <= long_run['growth_seconds'] <= 7200.5
        require(long_run['growth_within_requested_duration'] == int(timing_ok), 'duration gate flag mismatch')
        require(capacity_rc == (0 if timing_ok else 2), 'duration gate/process exit mismatch')
        require(long_run['query_points'] == 10000000 and long_run['query_repeats'] == 100, 'capacity query mismatch')
        report['capacity_growth_duration_status'] = 'pass' if timing_ok else 'fail'
        report['capacity_program_exit'] = capacity_rc
        report['capacity_growth_requested_seconds'] = 7200
        report['capacity_growth_actual_seconds'] = long_run['growth_seconds']
        text = (capacity_run / 'resources.log').read_text()
        peak = re.search(r'Maximum resident set size \(kbytes\):\s*(\d+)', text)
        require(peak is not None, 'capacity write OS RSS missing')
        require(math.isclose(long_run['initial_points_per_second'], long_run['initial_points'] / long_run['initial_seconds'], rel_tol=1e-4), 'capacity initial throughput inconsistent')
        require(math.isclose(long_run['growth_points_per_second'], long_run['growth_points'] / long_run['growth_seconds'], rel_tol=1e-4), 'capacity growth throughput inconsistent')
        report['capacity_write_run'] = long_run
        report['capacity_write_os_peak_rss_bytes'] = int(peak.group(1)) * 1024
        report['capacity_write_512MiB_status'] = 'pass' if report['capacity_write_os_peak_rss_bytes'] <= LIMIT else 'fail'
        require((root / 'pipeline.exit').read_text().strip() == ('0' if timing_ok else '1'), 'pipeline exit does not match unchanged duration gate')
    report['capacity_audit'] = result
    report['capacity_query_min_us'] = times[0]
    report['capacity_query_max_us'] = times[-1]
    hashes = [line.split('  ', 1) for line in (root / 'sha256.txt').read_text().splitlines()]
    with tarfile.open(root / 'evidence' / 'source.tar.gz') as archive:
        for relative in ('src/tsdb.cpp', 'include/tsdb.h', 'benchmarks/ingest.cpp', 'benchmarks/mixed.cpp', 'benchmarks/recover.cpp'):
            expected = [digest for digest, path in hashes if path.endswith('/' + relative)]
            require(len(expected) == 1, 'ambiguous source hash: ' + relative)
            member = archive.extractfile(relative)
            require(member is not None and hashlib.sha256(member.read()).hexdigest() == expected[0], 'source snapshot mismatch: ' + relative)
    report['measured_source_snapshot_verified'] = True
    report['source_hash_evidence'] = hashlib.sha256((root / 'sha256.txt').read_bytes()).hexdigest()
    (root / 'verified-summary.json').write_text(json.dumps(report, indent=2))
    print('CONSISTENT: raw metrics, exits, unchanged timing gate, full value audits, RSS, CTests and100queries agree. Acceptance gate statuses are reported separately.')


if __name__ == '__main__':
    main()
