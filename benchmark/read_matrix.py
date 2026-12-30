#!/usr/bin/env python3
"""Linux read A/B and import sensitivity. Run only after both official standard gates pass."""
import argparse
import hashlib
import json
import math
import os
import platform
import statistics
import subprocess
import tempfile
from pathlib import Path


def digest(p):
    return hashlib.sha256(p.read_bytes()).hexdigest()


def gate(path):
    report = json.loads(path.read_text())['summary']
    if not (report['profile'] == 'standard' and report['overall_passed'] is True and
            report['passed_cases'] == report['total_cases'] == 21 and report['failed_cases'] == 0):
        raise ValueError(f'not a passing full official gate: {path}')
    return dict(path=str(path), sha256=digest(path), summary=report)


def metrics(line):
    result = {}
    for token in line.split():
        if '=' not in token:
            continue
        key, value = token.split('=', 1)
        try:
            x = float(value)
        except ValueError:
            result[key] = value
        else:
            if not math.isfinite(x):
                raise ValueError(f'invalid numeric field: {token}')
            result[key] = int(value) if value.isdigit() else x
    return result


def summarize(runs):
    # Each round carries equal weight, not each query. Percentiles based on
    # fewer than 100 observations are not promoted to scan p99 estimates.
    groups = {}
    keys = {'write': ['loop_seconds','total_seconds_including_drain','write_samples','write_p99_us','rss_bytes'],
            'verify': ['open_seconds','verification_seconds'], 'scan': ['first_us','total_us','rss_bytes','live_sst'],
            'aggregate': ['median_seconds','rss_bytes'], 'mixed': ['scan_throughput','scan_p99_us','write_throughput','write_p99_us'],
            'seed': ['seconds','write_p99_us']}
    for record in runs:
        case = record['case']
        for line in record['output'].splitlines():
            values = metrics(line)
            if not all(k in values for k in keys[case]):
                continue
            shape = dict(case=case,version=record['version'])
            shape.update({k:record[k] for k in ('batch','hot','window') if k in record})
            shape.update({k:values[k] for k in ('ids','wide','early','operation') if k in values})
            by_round = groups.setdefault(tuple(sorted(shape.items())), {})
            by_round.setdefault(record['round'], []).append(values)
    rows = []
    for group, rounds in groups.items():
        shape = dict(group)
        values = {k:[statistics.median(x[k] for x in rounds[r]) for r in sorted(rounds)] for k in keys[shape['case']]}
        rows.append(dict(**shape,round_medians=values,median={k:statistics.median(v) for k,v in values.items()}))
    return rows


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for k in ('baseline', 'candidate', 'baseline-gate', 'candidate-gate', 'output', 'scratch'):
        p.add_argument('--' + k, type=Path, required=True)
    p.add_argument('--rounds', type=int, default=3)
    p.add_argument('--points', type=int, default=1000003)
    p.add_argument('--batches', type=int, nargs='+', default=[16000, 32000, 100000])
    p.add_argument('--samples', type=int, default=3, help='timed repetitions per scan shape after one warm-up')
    p.add_argument('--mixed-seconds', type=int, default=10)
    p.add_argument('--hot-recheck', action='store_true', help='only seed + hot mixed, for longer tail-latency confirmation')
    a = p.parse_args()
    if not (40000 <= a.points <= 1200000000 and 1 <= min(a.batches) <= max(a.batches) <= 100000 and
            len(set(a.batches)) == len(a.batches) and min(a.rounds, a.samples, a.mixed_seconds) > 0):
        p.error('invalid workload size, duplicate batch, or zero repeats')
    bins = {'baseline': a.baseline.resolve(), 'candidate': a.candidate.resolve()}
    programs = ('tsdb_bulk_bench', 'tsdb_read_shapes', 'tsdb_aggregate_bench', 'tsdb_mixed_bench', 'tsdb_bench')
    report = dict(status='running', platform=platform.platform(), cpu=sorted(os.sched_getaffinity(0)),
                  params={k:str(v) if isinstance(v, Path) else v for k,v in vars(a).items()},
                  gates=[gate(a.baseline_gate), gate(a.candidate_gate)],
                  hashes={v:{b:digest(path/b) for b in programs} for v,path in bins.items()}, runs=[])
    a.output.mkdir(parents=True, exist_ok=False)
    def save():
        tmp = a.output/'partial.json'
        tmp.write_text(json.dumps(report, indent=2)+'\n'); tmp.replace(a.output/'results.json')
    def run(v, prog, args, **tags):
        cmd = list(map(str, [bins[v]/prog, *args]))
        row = dict(version=v, program=prog, cmd=cmd, **tags)
        report['runs'].append(row)
        proc = subprocess.run(cmd, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=3600)
        row.update(exit=proc.returncode, output=proc.stdout)
        if proc.returncode:
            raise RuntimeError(f'{prog} exit {proc.returncode}: {proc.stdout[-300:]}')
        rows = [metrics(l) for l in proc.stdout.splitlines() if '=' in l]
        if not rows:
            raise ValueError('missing workload metrics')
        return rows
    save()
    try:
        for r in range(a.rounds):
            order = list(bins) if r%2 == 0 else list(reversed(bins))
            for j in range(0 if a.hot_recheck else len(a.batches)):
                batch = a.batches[(r+j)%len(a.batches)]
                with tempfile.TemporaryDirectory(dir=a.scratch) as tmp:
                    db = Path(tmp)/'db'; tags = dict(round=r+1, batch=batch)
                    def bulk(mode):
                        return run('candidate','tsdb_bulk_bench',[mode,db,a.points,batch],case=mode,**tags)[-1]
                    wr = bulk('write')
                    if wr['points'] != a.points or wr['write_samples'] != math.ceil(a.points/batch):
                        raise ValueError('wrong import workload')
                    samples = Path(str(db)+'.write-samples.csv')
                    (a.output/f'write-r{r+1}-b{batch}.csv').write_bytes(samples.read_bytes())
                    if bulk('verify')['verified_points'] != a.points:
                        raise ValueError('incomplete persisted dataset')
                    for v in order:
                        rows = run(v,'tsdb_read_shapes',[db,a.points,a.samples],case='scan',**tags)
                        if len(rows) != 12*a.samples or any(x['rows'] < 1 for x in rows):
                            raise ValueError('incomplete scan matrix')
                save()
            for v in order:
                for width in (() if a.hot_recheck else (1,100)):
                    rows = run(v,'tsdb_aggregate_bench',[4000,100,width,3],case='aggregate',round=r+1,window=width)
                    if {x['operation'] for x in rows} != {'sum','min','max','count','avg'}:
                        raise ValueError('incomplete aggregate workload')
                for hot in ((True,) if a.hot_recheck else (False,True)):
                    with tempfile.TemporaryDirectory(dir=a.scratch) as tmp:
                        db = Path(tmp)/'db'; tags = dict(round=r+1,hot=hot,seed_batch=16000)
                        seed = run(v,'tsdb_bench',[a.points,'--series',10000,'--batch-points',16000,'--path',db] +
                                   (['--hot-series',8,'--hot-fraction',0.5] if hot else []),case='seed',**tags)[-1]
                        if seed['recovered_points'] != a.points:
                            raise ValueError('seed count mismatch')
                        mix = run(v,'tsdb_mixed_bench',[a.mixed_seconds,'--path',db,'--keep','--series',10000,
                                  '--writers',4,'--readers',16,'--expected-points',a.points] + (['--hot'] if hot else []),
                                  case='mixed',**tags)[-1]
                        if mix['initial_points'] != a.points or min(mix['scans'],mix['written'],mix['historical_read_points']) <= 0 or mix['scan_errors'] or mix['write_errors']:
                            raise ValueError('invalid mixed workload')
                save()
        (a.output/'summary.json').write_text(json.dumps(summarize(report['runs']), indent=2)+'\n')
        report['status']='pass'
    except BaseException as exc:
        report.update(status='fail', error=str(exc)); raise
    finally:
        save()


if __name__ == '__main__':
    main()
