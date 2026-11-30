#!/usr/bin/env python3
"""Verify installed Agent CLI lifecycle; does not prove model execution."""
import argparse
import json
from pathlib import Path
import subprocess
import sys
import time


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if not sys.flags.isolated:
        parser.error('use installed candidate Python with -I')
    import dispatcher_sdk
    package = Path(dispatcher_sdk.__file__).resolve()
    if not package.is_relative_to(Path(sys.prefix).resolve()):
        parser.error('SDK must be installed in this interpreter environment')
    root = args.output.absolute()
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    state = root / 'state'
    config = root / 'agents.yaml'
    config.write_text('schema_version: 1\nagents:\n  worker:\n    lifetime: service\n    trigger:\n      mode: call\n    runtime:\n      model: local/unused-no-model-call\n', encoding='utf-8')
    report = {'status': 'failed', 'sdk_import': str(package), 'commands': [],
              'scope': 'real CLI subprocess and idle host lifecycle; no model invocation'}
    base = [sys.executable, '-I', '-m', 'dispatcher_sdk.agents']
    process = None
    def command(*arguments):
        result = subprocess.run(base + list(arguments), capture_output=True, text=True,
                                cwd=root, timeout=20)
        report['commands'].append({'arguments': list(arguments), 'exit_code': result.returncode,
                                   'stdout': result.stdout, 'stderr': result.stderr})
        if result.returncode:
            raise AssertionError('CLI command failed: ' + arguments[0])
        return result.stdout
    try:
        command('validate', str(config))
        effective = json.loads(command('config', 'show', str(config), '--effective'))
        from dispatcher_sdk.agents import ApplicationSpec
        assert effective == ApplicationSpec.from_yaml(config).to_dict()
        with (root / 'serve.log').open('w') as log:
            process = subprocess.Popen(base + ['serve', str(config), '--state-dir', str(state)],
                                       cwd=root, stdout=log, stderr=subprocess.STDOUT)
            report['host_pid'] = process.pid
            # Descriptor availability is only startup placement, never acceptance.
            deadline = time.monotonic() + 20
            while not (state / 'agent-host.json').exists():
                if process.poll() is not None:
                    raise AssertionError('host exited before publishing endpoint')
                if time.monotonic() >= deadline:
                    raise TimeoutError('host endpoint not published')
                time.sleep(.05)
            host_args = ('--state-dir', str(state))
            command('status', *host_args)
            assert json.loads(command('resume', *host_args, '--agent', 'worker'))['accepting'] is True
            assert json.loads(command('status', *host_args, '--agent', 'worker'))['worker']['accepting'] is True
            assert json.loads(command('stop', *host_args, '--agent', 'worker'))['accepting'] is False
            assert json.loads(command('status', *host_args, '--agent', 'worker'))['worker']['accepting'] is False
            assert json.loads(command('resume', *host_args, '--agent', 'worker'))['accepting'] is True
            assert json.loads(command('status', *host_args, '--agent', 'worker'))['worker']['accepting'] is True
            command('stop', *host_args, '--triggers')
            assert json.loads(command('status', *host_args, '--triggers'))['paused'] is True
            command('resume', *host_args, '--triggers')
            assert json.loads(command('status', *host_args, '--triggers'))['paused'] is False
            assert process.poll() is None
            assert json.loads(command('stop', *host_args))['stopping'] is True
            report['host_exit_code'] = process.wait(timeout=20)
            assert report['host_exit_code'] == 0
            assert not (state / 'agent-host.json').exists()
            report['status'] = 'passed'
    except Exception as exc:
        report['exception_type'] = type(exc).__name__
        report['exception_message'] = str(exc)
    finally:
        if process is not None and process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=15)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)
            report['fallback_cleanup_used'] = True
        (root / 'report.json').write_text(json.dumps(report, indent=2), encoding='utf-8')
    print(report['status'])
    return 0 if report['status'] == 'passed' else 1


if __name__ == '__main__':
    raise SystemExit(main())
