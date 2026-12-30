"""Integration check for the expiration workload; requires server binaries."""
import argparse
import subprocess
import tempfile
from pathlib import Path


def run(command, ok=True):
    result = subprocess.run([str(x) for x in command], capture_output=True, text=True, timeout=120)
    if (result.returncode == 0) != ok:
        raise RuntimeError(f'{command}: {result.returncode}\n{result.stdout}\n{result.stderr}')
    return result.stdout


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--seed-binary', required=True)
    parser.add_argument('--mixed-binary', required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix='tsdb-expiration-smoke-') as root:
        db = Path(root) / 'db'
        run([args.mixed_binary, 3, '--expire-interval', 1, '--path', db], ok=False)
        run([args.seed_binary, 100000, '--series', 100, '--path', db])
        output = run([args.mixed_binary, 3, '--expire-interval', 1, '--writers', 4,
                      '--readers', 16, '--series-per-writer', 2, '--series', 100,
                      '--path', db, '--keep', '--expected-points', 100000])
        values = dict(token.split('=', 1) for token in output.split() if '=' in token)
        for field in ('expire_errors', 'write_errors', 'scan_errors'):
            assert int(values[field]) == 0, output
        assert int(values['expire_calls']) >= 1, output
        assert int(values['expired_points']) == int(values['final_cutoff']) * 100, output
        expected = 100000 + int(values['written']) - int(values['expired_points'])
        assert int(values['verified_final_points']) == expected >= 100000, output
        print(output.strip())
        print('expiration integration: PASS')


if __name__ == '__main__':
    main()
