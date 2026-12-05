#!/usr/bin/env python3
"""Validate the retained mixed databases with a separately generated value oracle."""
import argparse
import json
from pathlib import Path
import subprocess


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--binary-dir', type=Path, required=True)
    parser.add_argument('--suite', type=Path, required=True)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    suite = args.suite.resolve()
    data = json.loads((suite / 'results.json').read_text())
    if data['status'] == 'running':
        raise RuntimeError('wait until the performance suite has finished')
    out = args.output.resolve()
    out.mkdir(parents=True, exist_ok=False)
    rows = []
    def save():
        (out / 'results.json').write_text(json.dumps({'records': rows,
            'status': 'pass' if len(rows) == 2 and all(r['status'] == 'pass' for r in rows) else 'fail'}, indent=2))
    for case in ('uniform', 'hot'):
        row = {'case': case, 'status': 'fail'}
        rows.append(row)
        try:
            original = next(r for r in data['records'] if r['label'] == case + '-mixed')
            m = original['metrics']
            command = original['command']
            series = int(command[command.index('--series') + 1])
            command = ['taskset', '-c', '0-3', str(args.binary_dir.resolve() / 'tsdb_mixed_audit'),
                       str(suite / (case + '-db')), str(int(case == 'hot')),
                       str(int(m['initial_points'])), str(series), str(int(m['final_cutoff'])),
                       str(int(m['write_start_timestamp'])), str(int(m['written'])),
                       str(int(m['verified_final_points']))]
            row['command'] = command
            proc = subprocess.run(['/usr/bin/time', '-v', '-o', str(out / (case + '-resources.log'))] + command,
                                  capture_output=True, text=True, timeout=900)
            row['returncode'] = proc.returncode
            (out / (case + '.log')).write_text('COMMAND ' + json.dumps(command) + '\n' + proc.stdout + proc.stderr)
            (out / (case + '.exit')).write_text(str(proc.returncode) + '\n')
            row['status'] = 'pass' if proc.returncode == 0 else 'fail'
        except Exception as error:
            row['error'] = str(error)
        save()
    if any(r['status'] != 'pass' for r in rows):
        raise SystemExit(1)


if __name__ == '__main__':
    main()
