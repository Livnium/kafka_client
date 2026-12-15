#!/usr/bin/env python3
"""Run one Linux native release gate against disposable Kafka 4.0.2 fixtures."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import re
import signal
import socket
import subprocess
import sys
import tempfile

from kafka_distribution import selected_distribution

ROOT = Path(__file__).resolve().parents[1]
VERSION = '4.0.2'
CLIENT_SHA256 = '90ef3a38696ee29e4f8dec2b2910bd31d8da0e69cb53a62a231a7d05fea32ad9'
SECONDS = 1800
RSS = 768 * 1024 ** 2

# Default commands in both shell fixtures run independent Java consume-back.
# Passing a custom command to either would bypass that check.
PROFILES = {
    'smoke': ('plain', 'secure'),
    'checkpoints': ('manual', 'secure_manual'),
    'runtime': ('example', 'mtls'),
    'offsets': ('transaction', 'migration'),
    'failover': ('cluster', 'secure_cluster'),
    'faults': ('network_fault', 'tls_network_fault', 'combined'),
    'soak': ('soak',),
    'subscription': ('subscription',),
}
# Runner, environment prefix for its run root, expected passes per Dart invocation.
FIXTURES = {
    'plain': ('run_broker_integration.sh', 'TEST', [4]),
    'secure': ('run_secure_broker_integration.sh', 'SECURE', [11]),
    'manual': ('run_operational_integration.py', 'OPERATIONAL', [13]),
    'secure_manual': ('run_secure_broker_integration.sh', 'SECURE', [20]),
    'example': ('run_secure_broker_integration.sh', 'SECURE', [10]),
    'mtls': ('run_mtls_broker_integration.sh', 'SECURE', [10]),
    'cluster': ('run_cluster_integration.py', 'CLUSTER', [1]),
    'secure_cluster': ('run_secure_cluster_integration.py', 'SECURE_CLUSTER', [1, 1]),
    'network_fault': ('run_network_fault_integration.py', 'NETWORK_FAULT', [4]),
    'tls_network_fault': ('run_tls_network_fault_integration.py', 'TLS_FAULT', [4, 4]),
    'combined': ('run_combined_secure_fault_integration.py', 'COMBINED', [1, 1]),
    'transaction': ('run_transaction_offset_integration.py', 'TRANSACTION', [12]),
    'migration': ('run_stable_offsets_migration_integration.py', 'COMBINED', [1, 1]),
    'soak': ('run_guarded_soak.py', 'OPERATIONAL', [5]),
    'subscription': ('run_guarded_soak.py', 'OPERATIONAL', [1]),
}
SUITES = {
    'combined': 'topic_subscription_combined_fault',
    'migration': 'group_stable_offsets_migration',
    'transaction': 'group_stable_offsets_transaction',
    'soak': 'operational',
    'subscription': 'topic_subscription_endurance',
}
PORT_COUNTS = {'manual': 2, 'cluster': 7, 'secure_cluster': 13, 'network_fault': 3,
               'tls_network_fault': 6, 'combined': 18, 'migration': 18, 'soak': 2, 'subscription': 2}


class GateError(Exception):
    """Only fixed, non-sensitive messages are suitable for CI output."""


def require(condition, message):
    if not condition:
        raise GateError(message)


def check_fields(record, **expected):
    for key, value in expected.items():
        require(key in record and type(record[key]) is type(value) and record[key] == value,
                f'Missing or invalid evidence for {key}')


def single(paths):
    paths = list(paths)
    require(len(paths) == 1, 'Expected one fresh fixture receipt')
    return paths[0]


def summary(text, label):
    records = [line[len(label) + 1:] for line in text.splitlines() if line.startswith(label + ' ')]
    return json.loads(single(records))


def check_tests(name, text):
    # package:test's expanded reporter adds ~N or -N for skips/failures.
    lines = re.sub(r'\x1b\[[0-9;]*m', '', text)
    require(not re.search(r'^\d+:\d+ \+\d+ [~-]\d+', lines, re.M),
            'Dart tests skipped or failed')
    expected = FIXTURES[name][2]
    rounds = re.split(r'^\d+:\d+ \+(\d+): All tests passed!$', lines, flags=re.M)
    require([int(n) for n in rounds[1::2]] == expected, 'Wrong or missing test totals')
    if len(expected) == 2:
        for mode, output in zip(('tls', 'sasl'), rounds[::2]):
            label = mode + (' owned Kafka TLS transport faults' if name == 'tls_network_fault' else ': ')
            require(label in output, 'Missing secured test mode')
            if name == 'migration':
                check_migration(mode, output)
    if name == 'secure':
        require('test/checkpoint_security_integration_test.dart' in lines,
                'Missing secure checkpoint suite')
    if name == 'manual':
        require(lines.splitlines().count('Java and Dart verified both committed offsets after restart') == 1,
                'Missing cross-client offset verification after restart')
    if name in ('manual', 'secure_manual'):
        for path in manual_suites(name):
            require(path in lines, 'Missing subscription or manual offset suite')
    return sum(expected)


def check_migration(mode, output):
    read = summary(output, 'STABLE_OFFSET_MIGRATION_READ')
    replacement = summary(output, 'STABLE_OFFSET_MANAGED_REPLACEMENT')
    check_fields(read, mode=mode, coverage='GAP_EXERCISED', gap_exercised=True,
                 require_stable=True, stable_error=None, stable_result=read['expected'])
    check_fields(replacement, mode=mode, group=read['group'], topic=read['topic'],
                 direct_gap_exercised=True, require_stable_offsets=True,
                 generations_started=2, stored_before_release=read['expected'],
                 consumer_reason='cancelled', cleanup_errors=[])


def check_transaction(root):
    # The transaction fixture independently decodes the v7 frames, verifies
    # broker error 88 and checks the exact 12-case matrix before issuing receipts.
    directory = single(root.glob('run-*'))
    result = json.loads((directory / 'result.json').read_text())
    check_fields(result, exit_code=0, test_exit_code=0, resource_floor_breach=None,
                 owned_runner_stopped=True, owned_processes_remaining=[],
                 private_fixture_removed=True)
    require(not list(directory.glob('private.*')), 'Private transaction fixture remains')
    receipt = json.loads((directory / 'verified-receipts.json').read_text())
    text = (directory / 'sanitized-runner-output.txt').read_text()
    count = check_tests('transaction', text)
    require(len(receipt['cases']) == count and all(case['operation88Responses'] >= 2
            for case in receipt['cases']), 'Incomplete unstable offset evidence')
    return count


def secure_report(root, text):
    report = single(root.glob('result-private.*.txt')).read_text()
    require(not list(root.glob('private.*')) and
            'Secure Kafka stopped; ephemeral keys/credentials removed' in text,
            'Secure runtime cleanup incomplete')
    return report


def check_runtime(name, root, text):
    report = secure_report(root, text)
    count, = FIXTURES[name][2]
    if name == 'mtls':
        require(report.startswith(f'Kafka {VERSION} mTLS fixture: stage=complete, exit=0\n') and
                f'tests=passed; passed_cases={count}' in report.splitlines(),
                'Incomplete required-client-certificate matrix')
    else:
        require(report.startswith(f'Kafka {VERSION} security fixture: stage=complete, exit=0, mtls=0\n'),
                'Secure example incomplete')
        rows = [json.loads(line) for line in report.splitlines() if line.startswith('{')]
        require(len(rows) == count + 1, 'Unexpected secure example count')
        check_fields(rows.pop(), secure_example_matrix=True, passed=True, cases=count)
        expected = {(runtime, case) for runtime in ('source', 'native')
                    for case in ('tls', 'sasl_tls', 'wrong_ca', 'wrong_hostname', 'bad_password')}
        for row in rows:
            check_fields(row, output_contract=True, secret_detected=False, timeout=False)
            case = (row['runtime'], row['case'])
            require(case in expected, 'Unexpected or repeated example case')
            expected.remove(case)
        require(not expected, 'Missing secure example cases')
    return count


def check_smoke(name, root, text):
    if name == 'plain':
        directory = single(root.glob('run.*'))
        require('Kafka fixture stopped; diagnostics:' in text and not (directory / 'data').exists(),
                'Plain broker cleanup incomplete')
        require('Kafka version: 4.0.2 ' in (directory / 'server.log').read_text(),
                'Unexpected broker runtime')
        oracle = 'Official Java consumer verified Dart-produced record'
        ports = [19092, 19093]
    else:
        result = secure_report(root, text)
        require(result.startswith('Kafka 4.0.2 security fixture: stage=complete, exit=0, mtls=0\n'),
                'Secure broker incomplete')
        if name == 'secure_manual':
            return [19192, 19193, 19194, 19195, 19196]
        oracle = 'Official Java SASL_SSL consumer verified Dart-produced record'
        ports = [19192, 19193, 19194, 19195, 19196]
    require(text.splitlines().count(oracle) == 1, 'Missing Java consume-back evidence')
    return ports


def check_cleanup(name, result):
    check_fields(result, kafka_version=VERSION, exit_code=0, cleanup_errors=[])
    generations = {'manual': 3, 'soak': 4, 'subscription': 1}
    if name in generations:
        check_fields(result, owned_process_stopped=True, data_removed=True,
                     control_removed=True, broker_generations=generations[name])
    else:
        check_fields(result, test_exit_code=0)
        if name in ('cluster', 'network_fault'):
            check_fields(result, data_removed=True, control_removed=True)
        else:
            check_fields(result, stage='complete', failure=None, test_process_stopped=True,
                         private_fixture_removed=True, retained_output_secret_scan_passed=True)
        if name in ('cluster', 'secure_cluster', 'combined', 'migration'):
            check_fields(result, owned_processes_stopped=True)
            generations = result['generations']
            require(set(generations) == {'1', '2', '3'} and
                    all(type(n) is int and n > 0 for n in generations.values()) and
                    sum(generations.values()) >= 3 + len(FIXTURES[name][2]),
                    'Missing three-node restart evidence')
        else:
            check_fields(result, owned_process_stopped=True)
        if name in ('network_fault', 'tls_network_fault', 'combined', 'migration'):
            check_fields(result, test_process_stopped=True, proxy_stopped=True, ports_reusable=True)
            if name != 'network_fault':
                check_fields(result, controls_stopped=True)
    if name in ('combined', 'migration'):
        check_fields(result, requested_modes=['tls', 'sasl'])
        for mode in ('tls', 'sasl'):
            check_fields(result['mode_results'][mode], completed=True, exit_code=0)
        check_fields(result['guard'], reason=None, host_reason=None, stopped=True)
        require(0 < result['guard']['peak_test_rss_bytes'] <= RSS, 'Invalid combined guard RSS')
    ports = result['ports']
    require(isinstance(ports, list) and len(ports) == PORT_COUNTS[name]
            and all(type(port) is int and 1024 <= port <= 65535 for port in ports)
            and len(set(ports)) == len(ports), 'Missing fixture ports')
    return ports


def check_endurance(name, text):
    guard = summary(text, 'SOAK_GUARD_RESULT')
    check_fields(guard, reason=None, exit_code=0)
    metrics = guard['last_metrics']
    require(metrics['disk_free_bytes'] >= 2 * 1024 ** 3 and metrics['mem_available_bytes'] >= 1024 ** 3,
            'Host resource guard failed')
    if name == 'soak':
        sample = summary(text, 'SOAK')
        progress = [json.loads(line.removeprefix('SOAK_PROGRESS ')) for line in text.splitlines()
                    if line.startswith('SOAK_PROGRESS ')]
        require(progress, 'Missing four-worker RSS guard evidence')
        for point in progress:
            check_fields(point, rss_limit_bytes=RSS, health_failure=None)
        check_fields(sample, workers=4, payload_bytes_per_record=512, records=sample['batches'] * 8)
        seconds, records = sample['seconds'], sample['records']
    else:
        sample = summary(text, 'SUBSCRIPTION_ENDURANCE_RESULT')
        seconds, records = sample['elapsed_seconds'], sample['verified_records']
        check_fields(sample, requested_seconds=SECONDS, produce_calls=sample['batches'],
                     acknowledged_records=records, delivered_records=records,
                     verified_records=sample['batches'] * 4, next_offset_checkpoint=sample['first_offset'] + records,
                     verified_content_bytes=sample['acknowledged_content_bytes'], verified_payload_bytes=records * 512,
                     subscription_restarts=29, verified_subscription_restarts=29,
                     expected_subscription_restarts=29, outstanding_records=0,
                     active_subscriptions=0, connections=0, rss_limit_bytes=RSS)
        require(sample['verified_content_bytes'] > 0, 'Missing verified subscription bytes')
    check_fields(sample, pending_requests=0, admitted_requests=0, queued_bytes=0, buffered_bytes=0)
    peak = sample['sampled_peak_rss_bytes']
    require(type(seconds) in (float, int) and math.isfinite(seconds) and seconds >= SECONDS
            and type(peak) is int and 0 < peak <= RSS and type(records) is int and records > 0,
            'Incomplete sustained workload or RSS violation')
    return dict(seconds=seconds, records=records, peak_rss_bytes=peak,
                disk_free_bytes=int(metrics['disk_free_bytes']),
                mem_available_bytes=int(metrics['mem_available_bytes']))


def validate(name, root, text):
    evidence = dict(fixture=name)
    if name == 'transaction':
        evidence['passed'] = check_transaction(root)
        ports = [19192, 19193, 19194, 19195, 19196]
    elif name in ('example', 'mtls'):
        evidence['passed'] = check_runtime(name, root, text)
        ports = [19192, 19193, 19194, 19195, 19196]
    else:
        evidence['passed'] = check_tests(name, text)
        if name in ('plain', 'secure', 'secure_manual'):
            ports = check_smoke(name, root, text)
            if name != 'secure_manual':
                evidence['java_consume_back'] = True
        else:
            receipt = single(root.glob('**/result*.json'))
            require(not list(root.glob('private.*')), 'Private fixture remains')
            ports = check_cleanup(name, json.loads(receipt.read_text()))
            if name == 'manual':
                evidence['java_offset_roundtrip_after_restart'] = True
    # Verify port reuse independently, even for fixtures without a port check.
    for port in ports:
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            probe.bind(('127.0.0.1', port))
            probe.listen()
    evidence['cleanup_verified'] = True
    if name in ('soak', 'subscription'):
        evidence.update(check_endurance(name, text))
    return evidence


def manual_suites(name):
    suffix = '_security' if name == 'secure_manual' else ''
    return [f'test/{suite}{suffix}_integration_test.dart'
            for suite in ('group_offsets', 'topic_subscription')]


def fixture_command(name, root, env, runner):
    script, prefix, _ = FIXTURES[name]
    env[f'KAFKA_{prefix}_RUN_ROOT'] = str(root)
    if name == 'transaction':
        require(bool(env.get('JAVA_HOME')), 'Set JAVA_HOME to the JDK 21 directory')
        env.pop('PYTHONOPTIMIZE', None)
    if name == 'secure':
        env['KAFKA_SECURE_CHECKPOINT_TESTS'] = '1'
    if name in ('manual', 'secure_manual'):
        if name == 'manual':
            classes = root / 'oracle'
            classes.mkdir()
            jars = str(Path(env['KAFKA_HOME']) / 'libs' / '*')
            subprocess.run(['javac', '-proc:none', '-cp', jars, '-d', str(classes),
                            'tool/GroupOffsetOracle.java'], cwd=ROOT, env=env, check=True)
            env.update(KAFKA_GROUP_ORACLE_CLASSPATH=str(classes) + os.pathsep + jars,
                       KAFKA_OPERATIONAL_PORT='29292', KAFKA_OPERATIONAL_CONTROLLER_PORT='29293')
            command = [sys.executable, 'tool/' + script, '--']
        else:
            command = ['bash', 'tool/' + script]
        return [*command, *runner, *manual_suites(name), '--concurrency=1', '--reporter', 'expanded']
    if name in ('soak', 'subscription'):
        env.update(KAFKA_SOAK_MAX_RSS_BYTES=str(RSS), KAFKA_SOAK_SECONDS=str(SECONDS),
                   KAFKA_SUBSCRIPTION_ENDURANCE_SECONDS=str(SECONDS))
    if name == 'example':
        dart = env['DART']
        entry = 'example/kafka_client_secure_example.dart'
        packages = '--packages=.dart_tool/package_config.json'
        binary = root / 'secure-example'
        subprocess.run([dart, 'compile', 'exe', packages, entry, '-o', str(binary)],
                       cwd=ROOT, env=env, check=True, stdout=subprocess.DEVNULL)
        manifest = root / 'runtimes.json'
        manifest.write_text(json.dumps([
            dict(label='source', cwd=str(ROOT), command=[dart, '--disable-dart-dev', packages, entry]),
            dict(label='native', cwd=str(ROOT), command=[str(binary)]),
        ]))
        return ['bash', 'tool/' + script, sys.executable, 'tool/check_secure_example.py', str(manifest)]
    if script.endswith('.sh'):
        return ['bash', 'tool/' + script]
    suite = SUITES.get(name, name)
    return [sys.executable, 'tool/' + script, '--', *runner,
            f'test/{suite}_integration_test.dart', '--concurrency=1', '--reporter', 'expanded']


def run_fixture(name, env, runner):
    print(f'Running {name}', flush=True)
    with tempfile.TemporaryDirectory(dir=ROOT / '.dart_tool', prefix='qualify-') as path:
        root = Path(path)
        command = fixture_command(name, root, env, runner)
        # No raw logs, credentials, arbitrary Dart stdout or paths reach Actions.
        with tempfile.TemporaryFile(dir=root) as log:
            process = subprocess.Popen(command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT)
            try:
                for minute in range(1, 41):
                    try:
                        status = process.wait(timeout=60)
                        break
                    except subprocess.TimeoutExpired:
                        print(f'{name} running for {minute} min', flush=True)
                else:
                    raise GateError(f'{name} fixture timed out')
            finally:
                if process.poll() is None:
                    # Fixture signal handlers own their brokers and cleanup.
                    process.terminate()
                    process.wait(timeout=120)
            require(status == 0, f'{name} fixture exited with {status}')
            log.seek(0)
            return validate(name, root, log.read().decode(errors='replace'))


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def prepare_runner(env, report):
    # Resolve the pinned test runner before the fixture starts sampling the
    # test VM's RSS. Dart still compiles the candidate and test file afresh.
    dart = env['DART']
    subprocess.run([dart, 'test', '--help'], cwd=ROOT, env=env, check=True,
                   stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    snapshot = ROOT / f'.dart_tool/pub/bin/test/test.dart-{report["dart"]}.snapshot'
    require(snapshot.is_file(), 'Missing SDK-specific test runner')
    report['runner_sha256'] = digest(snapshot)
    return [dart, '--disable-dart-dev', '--packages=.dart_tool/package_config.json', str(snapshot)]


def runtime():
    home, version = selected_distribution()
    require(version == VERSION and digest(home / 'libs/kafka-clients-4.0.2.jar') == CLIENT_SHA256,
            'Expected the independently verified Kafka 4.0.2 distribution')
    require(sys.platform == 'linux' and platform.machine() == 'x86_64', 'Expected Linux x64')
    dart = os.environ.get('DART', 'dart')
    sdk = subprocess.check_output([dart, '--version'], stderr=subprocess.STDOUT, text=True)
    match = re.search(r'Dart SDK version: (3\.2\.6|3\.12\.0) ', sdk)
    require(match, 'Expected Dart 3.2.6 or 3.12.0')
    sdk = match[1]
    java = subprocess.check_output(['java', '-version'], stderr=subprocess.STDOUT, text=True)
    match = re.search(r'openjdk version "(21(?:\.\d+)*)"', java)
    require(match, 'Expected OpenJDK 21')
    lock = digest(ROOT / f'.github/ci/dependencies/dart-{sdk}.lock')
    require(digest(ROOT / 'pubspec.lock') == lock, 'Resolve the SDK-specific CI lock first')
    env = {k: v for k, v in os.environ.items() if not k.startswith('KAFKA_')}
    env.update(DART=dart, KAFKA_VERSION=VERSION, KAFKA_HOME=str(home))
    metadata = dict(dart=sdk, lock_sha256=lock, java=match[1], kafka=VERSION,
                    clients_jar_sha256=CLIENT_SHA256, target='linux-x64')
    if os.environ.get('GITHUB_ACTIONS') == 'true':
        sha = subprocess.check_output(['git', 'rev-parse', 'HEAD'], cwd=ROOT, text=True).strip()
        require(re.fullmatch('[0-9a-f]{40}', sha) and sha == os.environ.get('GITHUB_SHA'),
                'Unexpected source revision')
        metadata['commit'] = sha
    return env, metadata


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('profile', choices=PROFILES)
    parser.add_argument('--output', type=Path, help='New JSON receipt, written only on success')
    args = parser.parse_args()
    os.umask(0o077)

    def interrupted(_signal, _frame):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, interrupted)
    try:
        require(not args.output or not args.output.exists(), 'Choose a fresh output path')
        env, report = runtime()
        report['profile'] = args.profile
        runner = prepare_runner(env, report) if args.profile not in ('smoke', 'runtime') else []
        report['results'] = [run_fixture(name, env.copy(), runner) for name in PROFILES[args.profile]]
        require(digest(ROOT / 'pubspec.lock') == report['lock_sha256'], 'Dependency lock changed')
        payload = json.dumps(report, indent=2, allow_nan=False) + '\n'
        if args.output:
            with args.output.open('x') as output:
                output.write(payload)
        print(payload, end='')
    except GateError as error:
        sys.exit(str(error))
    except KeyboardInterrupt:
        sys.exit('Qualification interrupted')
    except Exception as error:
        sys.exit(f'Qualification failed ({type(error).__name__}). Check prerequisites and fixture evidence.')


if __name__ == '__main__':
    main()
