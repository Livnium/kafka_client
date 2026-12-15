import 'dart:async';
import 'dart:io';

import 'package:kafka_client/kafka_client.dart';
import 'package:kafka_client/src/api/abstract/kafka_request.dart';
import 'package:kafka_client/src/codec/byte_builder.dart';
import 'package:kafka_client/src/codec/byte_reader.dart';
import 'package:test/test.dart';

// The bootstrap broker also leads a/0 until a test moves it to broker 1.
class _Cluster {
  final brokers = <ServerSocket>[];
  final sockets = <Socket>[];
  final metadata = <String>[];
  final writes = <(String, int, int)>[]; // Topic, partition, receiving broker.
  late Completer<int> unacknowledged;
  Completer<void Function()>? holdNextAck;
  int firstLeader = 0;

  int leader(String topic, int partition) =>
      topic == 'a' && partition == 0 ? firstLeader : 1;

  Future<void> start() async {
    for (final id in [0, 1]) {
      final server = await ServerSocket.bind(InternetAddress.loopbackIPv4, 0);
      brokers.add(server);
      server.listen((socket) {
        sockets.add(socket);
        final buffer = <int>[];
        socket.listen((chunk) {
          buffer.addAll(chunk);
          while (buffer.length >= 4) {
            final end = 4 + KafkaBytesReader.fromBytes(buffer).readInt32();
            if (end > buffer.length) break;
            final request = KafkaBytesReader.fromBytes(buffer.sublist(4, end));
            buffer.removeRange(0, end);
            final reply = respond(id, request, socket);
            if (reply != null) {
              socket.add(KafkaRequest.frame(reply.takeBytes()));
            }
          }
        }, onError: (Object _) {});
      });
    }
  }

  KafkaBytesBuilder? respond(int id, KafkaBytesReader request, Socket socket) {
    final key = request.readInt16();
    request.readInt16(); // Version.
    final reply = KafkaBytesBuilder()..addInt32(request.readInt32());
    request.readString(); // Client ID.
    if (key == 18) {
      reply
        ..addInt16(0)
        ..addInt32(2);
      for (final (api, version) in [(3, 0), (0, 3)]) {
        reply
          ..addInt16(api)
          ..addInt16(version)
          ..addInt16(version);
      }
    } else if (key == 3) {
      expect(request.readInt32(), 1);
      final topic = request.readString()!;
      metadata.add(topic);
      reply.addInt32(2);
      for (final node in [0, 1]) {
        reply
          ..addInt32(node)
          ..addString('127.0.0.1')
          ..addInt32(brokers[node].port);
      }
      reply
        ..addInt32(1)
        ..addInt16(0)
        ..addString(topic)
        ..addInt32(2);
      for (final partition in [0, 1]) {
        final node = leader(topic, partition);
        reply
          ..addInt16(0)
          ..addInt32(partition)
          ..addInt32(node)
          ..addInt32(1)
          ..addInt32(node)
          ..addInt32(1)
          ..addInt32(node);
      }
    } else {
      expect(key, 0);
      request.readString(); // Transactional ID.
      final acks = request.readInt16();
      request.readInt32(); // Timeout.
      expect(request.readInt32(), 1);
      final topic = request.readString()!;
      expect(request.readInt32(), 1);
      final partition = request.readInt32();
      writes.add((topic, partition, id));
      if (acks == 0) {
        unacknowledged.complete(id);
        return null;
      }
      final accepted = id == leader(topic, partition);
      reply
        ..addInt32(1)
        ..addString(topic)
        ..addInt32(1)
        ..addInt32(partition)
        ..addInt16(accepted ? 0 : 6)
        ..addInt64(accepted ? 42 : -1)
        ..addInt64(-1)
        ..addInt32(0);
      final hold = holdNextAck;
      if (hold != null) {
        holdNextAck = null;
        hold.complete(() => socket.add(KafkaRequest.frame(reply.takeBytes())));
        return null;
      }
    }
    return reply;
  }

  Future<void> close() async {
    for (final socket in sockets) {
      socket.destroy();
    }
    for (final server in brokers) {
      await server.close();
    }
  }
}

void main() {
  late _Cluster cluster;
  late KafkaClient client;
  final records = [
    KafkaRecord(value: [1])
  ];

  setUp(() async {
    cluster = _Cluster();
    addTearDown(cluster.close);
    await cluster.start();
    client = KafkaClient(
      brokers: [Broker('127.0.0.1', cluster.brokers.first.port)],
      requestTimeout: const Duration(seconds: 2),
    );
    addTearDown(client.close);
  });

  test(
      'acknowledged writes reuse leaders independently per topic and partition',
      () async {
    for (final acks in [1, -1]) {
      await client.produce('a', records, acks: acks);
      await client.produce('a', records, partition: 1, acks: acks);
      await client.produce('b', records, acks: acks);
      expect(cluster.metadata, ['a', 'a', 'b']);
    }
    final routes = [('a', 0, 0), ('a', 1, 1), ('b', 0, 1)];
    expect(cluster.writes, [...routes, ...routes]);
  });

  test('acks=0 neither warms the cache nor uses an acknowledged route',
      () async {
    Future<void> writeWithoutAck() async {
      cluster.firstLeader = 1;
      cluster.unacknowledged = Completer<int>();
      expect(await client.produce('a', records, acks: 0), isNull);
      // The client only waits for a local flush. Observe actual delivery too.
      expect(
          await cluster.unacknowledged.future
              .timeout(const Duration(seconds: 2)),
          1);
    }

    await writeWithoutAck();
    expect(cluster.metadata, hasLength(1));
    cluster.firstLeader = 0;
    await client.produce('a', records);
    await client.produce('a', records);
    expect(cluster.metadata, hasLength(2));
    await writeWithoutAck();
    expect(cluster.metadata, hasLength(3));
  });

  test('stale leader error surfaces once and the next call rediscovers',
      () async {
    await client.produce('a', records);
    cluster.firstLeader = 1;
    await expectLater(
        client.produce('a', records),
        throwsA(
            isA<KafkaBrokerException>().having((e) => e.errorCode, 'code', 6)));
    expect(cluster.metadata, ['a']);
    expect(cluster.writes, [('a', 0, 0), ('a', 0, 0)]);
    await client.produce('a', records);
    expect(cluster.metadata, ['a', 'a']);
    expect(cluster.writes, [('a', 0, 0), ('a', 0, 0), ('a', 0, 1)]);
  });

  test('a late acknowledgement cannot undo explicit metadata invalidation',
      () async {
    cluster.firstLeader = 1;
    await client.produce('a', records);
    final hold = cluster.holdNextAck = Completer<void Function()>();
    final pending = client.produce('a', records);
    final release = await hold.future.timeout(const Duration(seconds: 2));
    expect(cluster.metadata, ['a']);
    cluster.firstLeader = 0;
    await client.metadata({'a'});
    release();
    expect(await pending, isNotNull);
    await client.produce('a', records);
    expect(cluster.metadata, ['a', 'a', 'a']);
    expect(cluster.writes, [('a', 0, 1), ('a', 0, 1), ('a', 0, 0)]);
  });

  test('the one-second route lifetime starts at discovery, before the ack',
      () async {
    final hold = cluster.holdNextAck = Completer<void Function()>();
    final pending = client.produce('a', records);
    final release = await hold.future.timeout(const Duration(seconds: 2));
    await Future<void>.delayed(const Duration(milliseconds: 1050));
    release();
    expect(await pending, isNotNull);
    cluster.firstLeader = 1;
    await client.produce('a', records);
    expect(cluster.metadata, ['a', 'a']);
    expect(cluster.writes, [('a', 0, 0), ('a', 0, 1)]);
  });
}
