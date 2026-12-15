"""Offline contract tests for the real-broker workflow. No broker is started."""

import json
from pathlib import Path
import re
import tempfile
import unittest
from unittest.mock import patch

import run_native_qualification as gate


def line(label, fields):
    return f'{label} {json.dumps(fields)}\n'


class QualificationTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)

    def test_pins_correspond_to_verified_distribution_receipt(self):
        receipt = json.loads((gate.ROOT / 'doc/graceful_stop_qualification.json').read_text())['broker']
        workflow = (gate.ROOT / '.github/workflows/native-qualification.yml').read_text()
        self.assertIn(receipt['archive_sha512'] + '  kafka.tgz', workflow)
        self.assertEqual(receipt['clients_jar_sha256'], gate.CLIENT_SHA256)
        self.assertEqual(receipt['kafka'], gate.VERSION)
        self.assertLess(workflow.index('sha512sum --check'), workflow.index('tar -xzf'))
        for action in re.findall(r'uses: (\S+)', workflow):
            self.assertRegex(action, r'@[0-9a-f]{40}$')

    def test_smoke_keeps_both_java_oracles(self):
        for fixture in ('plain', 'secure'):
            env = {}
            command = gate.fixture_command(fixture, self.root, env, [])
            self.assertEqual(command, ['bash', 'tool/' + gate.FIXTURES[fixture][0]])
            if fixture == 'secure':
                self.assertEqual(env['KAFKA_SECURE_CHECKPOINT_TESTS'], '1')

    def test_secure_runtime_requires_each_source_and_binary_case(self):
        result = self.root / 'result-private.1.txt'
        header = 'Kafka 4.0.2 security fixture: stage=complete, exit=0, mtls=0\n'
        cleanup = 'Secure Kafka stopped; ephemeral keys/credentials removed'
        rows = [dict(runtime=runtime, case=case, output_contract=True, secret_detected=False,
                     timeout=False) for runtime in ('source', 'native')
                for case in ('tls', 'sasl_tls', 'wrong_ca', 'wrong_hostname', 'bad_password')]
        summary = dict(secure_example_matrix=True, passed=True, cases=10)

        def check(cases):
            result.write_text(header + '\n'.join(map(json.dumps, [*cases, summary])))
            return gate.check_runtime('example', self.root, cleanup)

        self.assertEqual(check(rows), 10)
        for invalid in [rows[1:], [rows[0], *rows[:-1]],
                        [rows[0] | {'secret_detected': True}, *rows[1:]]]:
            with self.assertRaises(gate.GateError):
                check(invalid)

    def test_mtls_requires_full_summary_and_private_cleanup(self):
        result = self.root / 'result-private.1.txt'
        cleanup = 'Secure Kafka stopped; ephemeral keys/credentials removed'
        header = 'Kafka 4.0.2 mTLS fixture: stage=complete, exit=0\n'
        result.write_text(header + 'tests=passed; passed_cases=9\n')
        with self.assertRaises(gate.GateError):
            gate.check_runtime('mtls', self.root, cleanup)
        result.write_text(header + 'tests=passed; passed_cases=10\n')
        self.assertEqual(gate.check_runtime('mtls', self.root, cleanup), 10)
        (self.root / 'private.leak').mkdir()
        with self.assertRaises(gate.GateError):
            gate.check_runtime('mtls', self.root, cleanup)

    def test_suites_and_guard_durations(self):
        for name in gate.PORT_COUNTS.keys() - {'manual'}:
            env = {'DART': '/sdk/bin/dart', 'KAFKA_SOAK_MAX_RSS_BYTES': '0'}
            runner = [env['DART'], '--disable-dart-dev', 'test.snapshot']
            command = gate.fixture_command(name, self.root, env, runner)
            self.assertEqual(command[2:6], ['--', *runner])
            self.assertTrue((gate.ROOT / command[6]).is_file(), command[6])
            if name in ('soak', 'subscription'):
                self.assertEqual(env['KAFKA_SOAK_SECONDS'], '1800')
                self.assertEqual(env['KAFKA_SUBSCRIPTION_ENDURANCE_SECONDS'], '1800')
                self.assertEqual(env['KAFKA_SOAK_MAX_RSS_BYTES'], '805306368')

    def test_manual_and_secure_suites_require_java_offsets_and_real_restarts(self):
        env = {'KAFKA_HOME': '/kafka'}
        with patch.object(gate.subprocess, 'run') as compiler:
            command = gate.fixture_command('manual', self.root, env, ['dart'])
            compiler.assert_called_once()
            self.assertIn('tool/GroupOffsetOracle.java', compiler.call_args.args[0])
        self.assertIn('/kafka/libs/*', env['KAFKA_GROUP_ORACLE_CLASSPATH'])
        secure = gate.fixture_command('secure_manual', self.root, {}, ['dart'])
        self.assertEqual(secure[:3], ['bash', 'tool/run_secure_broker_integration.sh', 'dart'])
        self.assertEqual(command[2:4], ['--', 'dart'])
        for fixture, args, count in [('manual', command, 13), ('secure_manual', secure, 20)]:
            for path in gate.manual_suites(fixture):
                self.assertIn(path, args)
                self.assertTrue((gate.ROOT / path).is_file())
            suites = '\n'.join(gate.manual_suites(fixture))
            text = suites + f'\n01:00 +{count}: All tests passed!\n'
            if fixture == 'manual':
                with self.assertRaises(gate.GateError):
                    gate.check_tests(fixture, text)
                text = 'Java and Dart verified both committed offsets after restart\n' + text
            self.assertEqual(gate.check_tests(fixture, text), count)
            with self.assertRaises(gate.GateError):
                gate.check_tests(fixture, text.replace('topic_subscription', 'unrelated'))
        result = dict(kafka_version=gate.VERSION, exit_code=0, cleanup_errors=[],
                      owned_process_stopped=True, data_removed=True, control_removed=True,
                      ports=[29292, 29293], broker_generations=3)
        self.assertEqual(gate.check_cleanup('manual', result), result['ports'])
        with self.assertRaises(gate.GateError):
            gate.check_cleanup('manual', result | dict(broker_generations=2))

    def test_rejects_stale_other_sdk_runner(self):
        directory = self.root / '.dart_tool/pub/bin/test'
        directory.mkdir(parents=True)
        (directory / 'test.dart-3.2.6.snapshot').touch()
        report = {'dart': '3.12.0'}
        with patch.object(gate, 'ROOT', self.root), patch.object(gate.subprocess, 'run'):
            with self.assertRaises(gate.GateError):
                gate.prepare_runner({'DART': 'dart'}, report)
            snapshot = directory / 'test.dart-3.12.0.snapshot'
            snapshot.write_bytes(b'runner')
            runner = gate.prepare_runner({'DART': 'dart'}, report)
            self.assertEqual(runner[-1], str(snapshot))
            self.assertEqual(report['runner_sha256'], gate.digest(snapshot))

    def test_rejects_false_green_partial_failing_and_skipped_runs(self):
        passed = '00:03 +4: All tests passed!\n'
        self.assertEqual(gate.check_tests('plain', passed), 4)
        for text in ('', passed + passed, passed.replace('+4', '+3'),
                     passed.replace('+4', '+4 ~1'), '00:01 +0 -1: failed\n' + passed):
            with self.subTest(text=text), self.assertRaises(gate.GateError):
                gate.check_tests('plain', text)

    def test_two_mode_results_are_distinct(self):
        tls = '00:01 +0: tls: RF3 multiple leaders\n00:04 +1: All tests passed!\n'
        self.assertEqual(gate.check_tests('secure_cluster', tls + tls.replace('tls:', 'sasl:')), 2)
        for text in (tls, tls + tls):
            with self.assertRaises(gate.GateError):
                gate.check_tests('secure_cluster', text)

    def test_migration_requires_completed_gap_and_replacement_per_mode(self):
        def mode_output(mode):
            read = dict(mode=mode, group='g', topic='t', gap_exercised=True,
                        coverage='GAP_EXERCISED', require_stable=True, stable_error=None,
                        expected={'0': 3}, stable_result={'0': 3})
            managed = dict(mode=mode, group='g', topic='t', direct_gap_exercised=True,
                           require_stable_offsets=True, generations_started=2,
                           consumer_reason='cancelled', cleanup_errors=[], stored_before_release={'0': 3})
            return (f'00:00 +0: {mode}: migration\n' +
                    line('STABLE_OFFSET_MIGRATION_READ', read) +
                    line('STABLE_OFFSET_MANAGED_REPLACEMENT', managed) +
                    '00:15 +1: All tests passed!\n')
        text = mode_output('tls') + mode_output('sasl')
        self.assertEqual(gate.check_tests('migration', text), 2)
        for invalid in (text.replace('+1:', '+0 ~1:'), text.replace('GAP_EXERCISED','GAP_NOT_EXERCISED'),
                        text.replace('REPLACEMENT', 'OMITTED'), text + mode_output('sasl'),
                        text.replace('"cancelled"', '"failure"'), text.replace('sasl', 'tls')):
            with self.assertRaises(gate.GateError):
                gate.check_tests('migration', invalid)

    def test_transaction_requires_all_verified_wire_events(self):
        directory = self.root / 'run-1'
        directory.mkdir()
        (directory / 'result.json').write_text(json.dumps(dict(
            exit_code=0, test_exit_code=0, resource_floor_breach=None,
            owned_runner_stopped=True, owned_processes_remaining=[], private_fixture_removed=True)))
        (directory / 'sanitized-runner-output.txt').write_text('00:25 +12: All tests passed!\n')
        receipts = directory / 'verified-receipts.json'
        for n, responses in [(12, 2), (11, 2), (12, 1)]:
            receipts.write_text(json.dumps(dict(cases=[dict(operation88Responses=responses)] * n)))
            if (n, responses) == (12, 2):
                self.assertEqual(gate.check_transaction(self.root), 12)
            else:
                with self.assertRaises(gate.GateError):
                    gate.check_transaction(self.root)

    def test_missing_checkpoint_suite_is_an_error(self):
        with self.assertRaises(gate.GateError):
            gate.check_tests('secure', '00:01 +11: All tests passed!\n')

    def test_plain_receipt_requires_java_and_no_broker_data(self):
        directory = self.root / 'run.1'
        directory.mkdir()
        (directory / 'server.log').write_text('INFO Kafka version: 4.0.2 (runtime)')
        text = ('00:02 +4: All tests passed!\nOfficial Java consumer verified Dart-produced record\n'
                'Kafka fixture stopped; diagnostics: ephemeral\n')
        self.assertEqual(gate.check_smoke('plain', self.root, text), [19092, 19093])
        with self.assertRaises(gate.GateError):
            gate.check_smoke('plain', self.root, text.replace('Official', 'Missing'))
        (directory / 'data').mkdir()
        with self.assertRaises(gate.GateError):
            gate.check_smoke('plain', self.root, text)

    def test_secure_receipt_excludes_fixture_text_and_requires_cleanup(self):
        result = self.root / 'result-private.1.txt'
        result.write_text('Kafka 4.0.2 security fixture: stage=complete, exit=0, mtls=0\n')
        text = ('00:00 +9: loading test/checkpoint_security_integration_test.dart\n'
                'private-message\n00:03 +11: All tests passed!\n'
                'Official Java SASL_SSL consumer verified Dart-produced record\n'
                'Secure Kafka stopped; ephemeral keys/credentials removed\n')
        with patch.object(gate.socket, 'socket') as socket:
            evidence = gate.validate('secure', self.root, text)
            self.assertEqual(socket.call_count, 5)
            self.assertNotIn('private-message', str(evidence))
            socket.return_value.__enter__.return_value.bind.side_effect = OSError()
            with self.assertRaises(OSError):
                gate.validate('secure', self.root, text)
        (self.root / 'private.1').mkdir()
        with self.assertRaises(gate.GateError):
            gate.validate('secure', self.root, text)

    def test_cluster_cleanup_requires_every_field_and_real_restart(self):
        result = dict(kafka_version='4.0.2', exit_code=0, test_exit_code=0, cleanup_errors=[],
                      ports=list(range(19000, 19007)), owned_processes_stopped=True,
                      data_removed=True, control_removed=True, generations={'1': 2, '2': 1, '3': 1})
        self.assertEqual(gate.check_cleanup('cluster', result), result['ports'])
        for key in result:
            with self.subTest(key=key), self.assertRaises((gate.GateError, KeyError)):
                gate.check_cleanup('cluster', {k: v for k, v in result.items() if k != key})
        for invalid in (dict(data_removed=1), dict(exit_code=False), dict(cleanup_errors=['leak']),
                        dict(ports=[19000] * 7), dict(generations={'1': 1, '2': 1, '3': 1})):
            with self.assertRaises(gate.GateError):
                gate.check_cleanup('cluster', result | invalid)

    def test_combined_receipt_requires_modes_guards_and_no_proxies(self):
        result = dict(kafka_version='4.0.2', exit_code=0, test_exit_code=0, cleanup_errors=[],
                      ports=list(range(19000, 19018)), owned_processes_stopped=True,
                      generations={'1': 3, '2': 1, '3': 1}, stage='complete', failure=None,
                      test_process_stopped=True, private_fixture_removed=True,
                      retained_output_secret_scan_passed=True, proxy_stopped=True,
                      ports_reusable=True, controls_stopped=True, requested_modes=['tls', 'sasl'],
                      mode_results={k: dict(completed=True, exit_code=0) for k in ('tls', 'sasl')},
                      guard=dict(reason=None, host_reason=None, stopped=True, peak_test_rss_bytes=10))
        self.assertEqual(gate.check_cleanup('combined', result), result['ports'])
        for invalid in (dict(requested_modes=['tls']), dict(proxy_stopped=False),
                        dict(guard=result['guard'] | dict(reason='stopped')),
                        dict(private_fixture_removed=False), dict(retained_output_secret_scan_passed=False)):
            with self.assertRaises(gate.GateError):
                gate.check_cleanup('combined', result | invalid)

    def endurance(self, name, **changes):
        sample = dict(batches=100, pending_requests=0, admitted_requests=0, queued_bytes=0,
                      buffered_bytes=0, sampled_peak_rss_bytes=128000000)
        guard = line('SOAK_GUARD_RESULT', dict(
            reason=None, exit_code=0, last_metrics=dict(
                disk_free_bytes=5 * 1024 ** 3, mem_available_bytes=3 * 1024 ** 3)))
        if name == 'soak':
            sample.update(workers=4, seconds=1800.1, records=800, payload_bytes_per_record=512)
            progress = line('SOAK_PROGRESS', dict(rss_limit_bytes=gate.RSS, health_failure=None))
            return progress + line('SOAK', sample | changes) + guard
        sample.update(requested_seconds=1800, elapsed_seconds=1800.2, verified_records=400,
                      delivered_records=400, acknowledged_records=400, produce_calls=100,
                      acknowledged_content_bytes=230000, verified_content_bytes=230000,
                      verified_payload_bytes=204800, first_offset=3, next_offset_checkpoint=403,
                      subscription_restarts=29, verified_subscription_restarts=29,
                      expected_subscription_restarts=29, outstanding_records=0,
                      active_subscriptions=0, connections=0, rss_limit_bytes=gate.RSS)
        return line('SUBSCRIPTION_ENDURANCE_RESULT', sample | changes) + guard

    def test_enforces_both_sustained_profiles(self):
        for name, count in (('soak', 800), ('subscription', 400)):
            text = self.endurance(name)
            self.assertEqual(gate.check_endurance(name, text)['records'], count)
            for invalid in (text + text, text.split('SOAK_GUARD_RESULT')[0],
                            self.endurance(name, sampled_peak_rss_bytes=gate.RSS + 1),
                            self.endurance(name, pending_requests=1), text.replace('1800.', '10.')):
                with self.subTest(name=name), self.assertRaises(gate.GateError):
                    gate.check_endurance(name, invalid)

    def test_partial_progress_and_mismatches_are_incomplete(self):
        for name, invalid in [('soak', dict(workers=1)), ('soak', dict(records=799)),
                              ('subscription', dict(requested_seconds=30)),
                              ('subscription', dict(delivered_records=399)),
                              ('subscription', dict(next_offset_checkpoint=402)),
                              ('subscription', dict(verified_subscription_restarts=28))]:
            with self.subTest(name=name, invalid=invalid), self.assertRaises(gate.GateError):
                gate.check_endurance(name, self.endurance(name, **invalid))


if __name__ == '__main__':
    unittest.main()
