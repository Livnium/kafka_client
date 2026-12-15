import 'dart:io';

import 'package:kafka_client/kafka_client.dart';

import 'kafka_client_secure_example.dart'
    show SecureExampleConfig, secureExampleFailureCategory;

/// Set KAFKA_HOST, KAFKA_TOPIC and KAFKA_GROUP_ID. Use the same TLS and
/// optional SASL settings as kafka_client_secure_example.dart. Preload at
/// least two records on partition 0. This example changes the group's offset.
/// Use a dedicated group with one writer and no active managed consumers.
Future<void> main() async {
  try {
    final config = SecureExampleConfig.fromEnvironment(Platform.environment);
    final groupId = Platform.environment['KAFKA_GROUP_ID'];
    if (groupId == null || groupId.trim().isEmpty) {
      throw const FormatException('Set KAFKA_GROUP_ID');
    }
    // Start a fresh client both times. Only Kafka carries progress across runs.
    for (var run = 0; run < 2; run++) {
      final next = await processAndCheckpoint(config, groupId, (event) async {
        final bytes = event.record.value?.length;
        stdout.writeln('Offset ${event.offset} received '
            '${bytes == null ? "a tombstone" : "$bytes bytes"}');
        await stdout.flush();
      });
      stdout.writeln('Committed next offset $next');
    }
  } catch (error) {
    stderr
        .writeln('Checkpoint failed (${secureExampleFailureCategory(error)}). '
            'A commit may already be stored. Reconcile before retrying.');
    exitCode = 1;
  }
}

/// A crash between processing and committing can repeat an application effect.
/// Make [process] idempotent and await all of its work before returning.
Future<int> processAndCheckpoint(SecureExampleConfig config, String groupId,
    Future<void> Function(KafkaTopicRecord) process) async {
  final ca = config.caFile;
  final client = KafkaClient(
    brokers: [Broker(config.host, config.port)],
    tls: ca == null
        ? KafkaTlsConfig()
        : KafkaTlsConfig(
            trustedCertificates: await File(ca).readAsBytes(),
            withTrustedRoots: false),
    sasl: config.sasl,
  );
  try {
    final saved = await client.committedOffsets(groupId, config.topic,
        partitions: {0}, requireStable: true);
    // Start at the earliest retained record only after a successful absence.
    // A failed lookup or out-of-range Fetch must stop this run.
    var start = saved[0]?.nextOffset;
    if (start == null) {
      final earliest = await client.listOffsets(config.topic,
          position: KafkaOffsetPosition.earliest);
      start = earliest.topics.single.partitions.single.offset;
    }
    final records = client.subscribe(config.topic, startOffsets: {0: start});
    final event = await records.timeout(const Duration(seconds: 30)).first;
    await process(event);
    final next = event.offset + 1;
    await client.commitOffsets(groupId, config.topic, nextOffsets: {0: next});
    return next;
  } finally {
    await client.close();
  }
}
