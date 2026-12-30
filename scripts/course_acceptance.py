#!/usr/bin/env python3
"""Run the candidate course workloads serially on a Linux SSD filesystem."""
import argparse
import hashlib
import json
import math
import os
import re
from pathlib import Path
import shutil
import subprocess
import time

LIMIT = 512 * 1024 * 1024
POINTS = 100_000_000


def metrics(output):
    result = {}
    for token in output.split():
        if '=' not in token:
            continue
        key, value = token.split('=', 1)
        if key in result:
            raise ValueError('duplicate metric ' + key)
        try:
            number = float(value)
        except ValueError:
            continue
        if not math.isfinite(number):
            raise ValueError('nonfinite metric ' + key)
        result[key] = number
    return result


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary-dir', type=Path, required=True)
    parser.add_argument('--source', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('--batch-points', type=int, choices=(16000, 32000, 100000), default=32000)
    args = parser.parse_args()
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    binary = args.binary_dir.resolve()
    source = args.source.resolve()
    results = {'status': 'running', 'points': POINTS, 'cpu_affinity': '0-3',
               'seconds': 3600, 'expire_interval': 60, 'batch_points': args.batch_points, 'records': []}
    def save():
        temporary = out / 'results.tmp'
        temporary.write_text(json.dumps(results, indent=2))
        temporary.replace(out / 'results.json')
    save()
    environment = subprocess.run(['bash', '-c',
        'date -Is; uname -a; lscpu; free -b; df -h .; lsblk -o NAME,TYPE,ROTA,MODEL,MOUNTPOINT; '
        'cat /sys/fs/cgroup/cpu.max 2>/dev/null'], cwd=out,
        capture_output=True, text=True)
    (out / 'environment.txt').write_text(environment.stdout + environment.stderr)
    files = sorted(p for p in source.rglob('*') if p.is_file() and p.suffix in ('.cpp', '.h'))
    files += [binary / name for name in ('tsdb_bench', 'tsdb_mixed_bench', 'tsdb_recover')]
    (out / 'sha256.txt').write_text(''.join(hashlib.sha256(p.read_bytes()).hexdigest() + '  ' + str(p) + '\n' for p in files))

    def stage(label, command, timeout):
        command = ['taskset', '-c', '0-3'] + [str(x) for x in command]
        row = {'label': label, 'command': command, 'status': 'running'}
        results['records'].append(row)
        save()
        started = time.monotonic()
        with (out / (label + '.log')).open('x') as log, (out / (label + '-resources.jsonl')).open('x') as resources:
            log.write('COMMAND ' + json.dumps(command) + '\n')
            log.flush()
            measured_command = ['/usr/bin/time', '-v', '-o', str(out / (label + '-os-resources.log'))] + command
            row['measurement_command'] = measured_command
            proc = subprocess.Popen(measured_command, stdout=log, stderr=subprocess.STDOUT)
            row['pid'] = proc.pid
            save()
            while proc.poll() is None:
                sample = {'elapsed': time.monotonic() - started,
                          'free_bytes': shutil.disk_usage(out).free}
                try:
                    children = Path(f'/proc/{proc.pid}/task/{proc.pid}/children').read_text().split()
                    if children:
                        sample['engine_pid'] = int(children[0])
                        sample['proc_status'] = Path(f'/proc/{children[0]}/status').read_text()
                except FileNotFoundError:
                    pass
                resources.write(json.dumps(sample) + '\n')
                resources.flush()
                if sample['free_bytes'] < 1024**3 or sample['elapsed'] > timeout:
                    row['abort_reason'] = 'low_disk' if sample['free_bytes'] < 1024**3 else 'timeout'
                    if sample.get('engine_pid'):
                        try:
                            os.kill(sample['engine_pid'], 9)
                        except ProcessLookupError:
                            pass
                    proc.kill()
                    break
                time.sleep(5)
            row['returncode'] = proc.wait()
        row['wall_seconds'] = time.monotonic() - started
        os_log = out / (label + '-os-resources.log')
        match = re.search(r'Maximum resident set size \(kbytes\):\s*(\d+)', os_log.read_text()) if os_log.exists() else None
        row['os_peak_rss_bytes'] = int(match.group(1)) * 1024 if match else None
        payload = (out / (label + '.log')).read_text().splitlines()[1:]
        try:
            row['metrics'] = metrics(' '.join(payload))
            row['status'] = 'pass' if row['returncode'] == 0 and not row.get('abort_reason') and row['os_peak_rss_bytes'] is not None and row['os_peak_rss_bytes'] <= LIMIT else 'fail'
        except ValueError as error:
            row.update(status='fail', error=str(error), metrics={})
        (out / (label + '.exit')).write_text(str(row['returncode']) + '\n')
        save()
        return row

    def check(row, conditions):
        row['checks'] = conditions
        if not all(conditions.values()):
            row['status'] = 'fail'
        save()

    try:
        for case in ('uniform', 'hot'):
            if shutil.disk_usage(out).free < 4 * 1024**3:
                raise RuntimeError('less than 4 GiB free before ' + case)
            db = out / (case + '-db')
            hot = ['--hot-series', 8, '--hot-fraction', 0.5] if case == 'hot' else []
            seed = stage(case + '-seed', [binary / 'tsdb_bench', POINTS, '--series', 10000,
                         '--batch-points', args.batch_points, '--path', db] + hot, 1800)
            m = seed['metrics']
            check(seed, {'exit_zero': seed['returncode'] == 0,
                         'exact_points': m.get('points') == m.get('recovered_points') == POINTS,
                         'within_60_minutes': 0 < m.get('seconds', 0) <= 3600,
                         'rss_within_limit': 0 < m.get('rss_bytes', 0) <= LIMIT})
            if seed['status'] != 'pass':
                continue
            mixed = stage(case + '-mixed', [binary / 'tsdb_mixed_bench', 3600,
                          '--writers', 4, '--readers', 16, '--series', 10000,
                          '--path', db, '--keep', '--expected-points', POINTS,
                          '--expire-interval', 60, '--sample-interval', 10,
                          '--sample-csv', out / (case + '-samples.csv')] + (['--hot'] if hot else []), 4500)
            m = mixed['metrics']
            check(mixed, {'exit_zero': mixed['returncode'] == 0,
                         'duration_at_least_hour': m.get('seconds', 0) >= 3600,
                         'initial_points': m.get('initial_points') == POINTS,
                         'four_writers_sixteen_readers': m.get('writers') == 4 and m.get('readers') == 16,
                         'reads_and_writes': m.get('written', 0) > 0 and m.get('scans', 0) > 0 and m.get('historical_read_points', 0) > 0,
                         'no_errors': all(m.get(k) == 0 for k in ('scan_errors', 'write_errors', 'expire_errors')),
                         'expiration_exercised': m.get('expire_calls', 0) > 0 and m.get('expired_points', 0) > 0,
                         'flush_and_compaction': m.get('flush_count', 0) > 0 and m.get('compaction_count', 0) > 0,
                         'exact_final_points': m.get('verified_final_points', -1) == POINTS + m.get('written', 0) - m.get('expired_points', 0),
                         'valid_capacity': m.get('verified_final_points', 0) >= POINTS,
                         'rss_within_limit': 0 < m.get('rss_bytes', 0) <= LIMIT})
            # Preserve mixed data. Use a fresh crash database for an exact known count.
            crashdb = out / (case + '-crash-db')
            crash = stage(case + '-crash', [binary / 'tsdb_bench', POINTS, '--series', 10000,
                          '--batch-points', args.batch_points, '--crash', '--path', crashdb] + hot, 1800)
            if crash['status'] != 'pass':
                continue
            recovery = stage(case + '-recovery', [binary / 'tsdb_recover', crashdb,
                             '--series', 10000, '--hot-series', 8 if hot else 0,
                             '--expected-points', POINTS], 300)
            m = recovery['metrics']
            check(recovery, {'exit_zero': recovery['returncode'] == 0,
                             'exact_points': m.get('recovered_points') == POINTS,
                             'service_within_60_seconds': 0 < m.get('open_seconds', 0) <= 60,
                             'full_verification_within_60_seconds': 0 < m.get('total_seconds', 0) <= 60,
                             'wal_reported': m.get('wal_bytes', -1) >= 0,
                             'rss_within_limit': 0 < m.get('rss_bytes', 0) <= LIMIT})
        results['status'] = 'pass' if len(results['records']) == 8 and all(r['status'] == 'pass' for r in results['records']) else 'fail'
    except Exception as error:
        results.update(status='fail', error=str(error))
        raise
    finally:
        save()
    if results['status'] != 'pass':
        raise SystemExit(1)


if __name__ == '__main__':
    main()
