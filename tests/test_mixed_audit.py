"""Exercise the post-run value oracle on both distributions and wrong inputs."""
import argparse
import subprocess
import tempfile
from pathlib import Path


def execute(command, good=True):
    p = subprocess.run([str(x) for x in command], capture_output=True, text=True, timeout=120)
    if (p.returncode == 0) != good:
        raise RuntimeError(f'{command}: exit={p.returncode}\n{p.stdout}\n{p.stderr}')
    return p.stdout


def main():
    parser = argparse.ArgumentParser()
    for name in ('seed-binary', 'mixed-binary', 'audit-binary'):
        parser.add_argument('--' + name, required=True)
    parser.add_argument('--seed-audit-binary')
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='tsdb-mixed-oracle-') as root:
        for hot in (False, True):
            db = Path(root) / ('hot' if hot else 'uniform')
            execute([args.seed_binary, 1000000, '--series', 1000, '--batch-points', 32000,
                     '--path', db] + (['--hot-series', 8, '--hot-fraction', .5] if hot else []))
            if not hot and args.seed_audit_binary:
                seed_check = [args.seed_audit_binary, db, 1000000, 1000]
                result = execute(seed_check)
                fields = dict(t.split('=', 1) for t in result.split() if '=' in t)
                if fields.get('verified_points') != '1000000' or fields.get('engine_expiration_cutoff') != str(-(1 << 63)):
                    raise RuntimeError('fresh seed model or initial expiration boundary mismatch')
                execute([args.seed_audit_binary, db, 1000001, 1000], good=False)
                print('fresh seed value oracle and wrong-count rejection: PASS')
            output = execute([args.mixed_binary, 3, '--series', 1000, '--path', db, '--keep',
                              '--expected-points', 1000000, '--expire-interval', 1] + (['--hot'] if hot else []))
            m = dict(t.split('=', 1) for t in output.split() if '=' in t)
            command = [args.audit_binary, db, int(hot), 1000000, 1000, m['final_cutoff'],
                       m['write_start_timestamp'], m['written'], m['verified_final_points']]
            print(execute(command).strip())
            wrong_count = command[:-1] + [int(m['verified_final_points']) + 1]
            execute(wrong_count, good=False)
            wrong_cutoff = command.copy()
            wrong_cutoff[5] = int(m['final_cutoff']) + 1
            execute(wrong_cutoff, good=False)
    print('mixed value oracle integration: PASS')


if __name__ == '__main__':
    main()
