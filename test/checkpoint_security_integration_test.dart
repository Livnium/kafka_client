import 'dart:io';

import 'package:kafka_client/kafka_client.dart';
import 'package:test/test.dart';

import '../example/checkpoint_example.dart' show processAndCheckpoint;
import '../example/kafka_client_secure_example.dart' show SecureExampleConfig;

void main() {
  final env = Platform.environment;
  final topic = env['KAFKA_SECURE_CHECKPOINT_TOPIC'];
  final ca = env['KAFKA_SECURE_CA'];
  final tlsPort = env['KAFKA_SECURE_TLS_PORT'];
  final saslPort = env['KAFKA_SECURE_SASL_PORT'];
  final username = env['KAFKA_SECURE_USERNAME'];
  final password = env['KAFKA_SECURE_PASSWORD'];
  final configured = [topic, ca, tlsPort, saslPort, username, password]
      .every((value) => value != null && value.isNotEmpty);

  group('secure checkpoint example', () {
    late KafkaClient observer;
    late int first;
    final markers = [
      KafkaRecord(value: [0, 255]),
      KafkaRecord(key: [1], value: null),
    ];

    setUpAll(() async {
      // Both readers use the same isolated batch with independent group IDs.
      expect(topic, '${env['KAFKA_SECURE_TOPIC']}-checkpoint');
      observer = KafkaClient(
        brokers: [Broker('localhost', int.parse(tlsPort!))],
        tls: KafkaTlsConfig(
            trustedCertificates: await File(ca!).readAsBytes(),
            withTrustedRoots: false),
        maxReadRetries: 10,
      );
      addTearDown(observer.close);
      final response = await observer.produce(topic!, markers, acks: -1);
      first = response!.responses.single.partitionResponses.single.baseOffset;
      expect(first, 0, reason: 'The checkpoint fixture topic must be fresh');
    });

    for (final sasl in [false, true]) {
      final mode = sasl ? 'SASL_SSL PLAIN' : 'TLS';
      test('$mode failed work stays uncommitted and restarts resume in batch',
          () async {
        final config = SecureExampleConfig.fromEnvironment({
          'KAFKA_HOST': 'localhost',
          'KAFKA_PORT': sasl ? saslPort! : tlsPort!,
          'KAFKA_CA_FILE': ca!,
          'KAFKA_TOPIC': topic!,
          if (sasl) 'KAFKA_USERNAME': username!,
          if (sasl) 'KAFKA_PASSWORD': password!,
        });
        final group = '$topic-${sasl ? "sasl" : "tls"}';
        Future<int?> checkpoint() async {
          final saved = await observer.committedOffsets(group, topic,
              partitions: {0}, requireStable: true);
          return saved[0]?.nextOffset;
        }

        expect(await checkpoint(), isNull);
        final failure = StateError('Simulated processing failure');
        await expectLater(
            processAndCheckpoint(config, group, (event) async {
              expect(event.offset, first);
              throw failure;
            }),
            throwsA(same(failure)));
        expect(await checkpoint(), isNull);

        for (var i = 0; i < markers.length; i++) {
          final next = await processAndCheckpoint(config, group, (event) async {
            expect(event.topic, topic);
            expect(event.partition, 0);
            expect(event.offset, first + i);
            expect(event.record.key, markers[i].key);
            expect(event.record.value, markers[i].value);
            expect(await checkpoint(), i == 0 ? null : first + i);
          });
          expect(next, first + i + 1);
          expect(await checkpoint(), next);
        }
      });
    }
  },
      skip: configured ? false : 'Run the owned secure broker fixture',
      timeout: const Timeout(Duration(seconds: 90)));
}
