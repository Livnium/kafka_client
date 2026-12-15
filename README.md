# kafka_client — Apache Kafka in pure Dart

[![Native Dart CI on main](https://github.com/Livnium/kafka_client/actions/workflows/native-ci.yml/badge.svg?branch=main)](https://github.com/Livnium/kafka_client/actions/workflows/native-ci.yml?query=branch%3Amain)

`kafka_client` implements the Kafka wire protocol in **pure Dart** and connects
directly to brokers over `dart:io` sockets. It has **zero runtime package
dependencies** and requires no FFI, JVM or proxy on the client side.

Produce records, read from specific partitions and save your next offset
on the broker. **New in 1.1.0**, the [`subscribeBatches()`](#process-a-batch-at-a-time)
method delivers a list of records in one stream event so you can process
them together and checkpoint once.

[pub.dev](https://pub.dev/packages/kafka_client) · [API reference](https://pub.dev/documentation/kafka_client/latest/) · [Examples](https://github.com/Livnium/kafka_client/tree/a8df72fc08f04bf0c7581982d99608658230ebd1/example) · [Report an issue](https://github.com/Livnium/kafka_client/issues)

**Version 1.1.0** targets the Dart VM on Linux x64 with Kafka 4.0.2. The
tested Dart SDKs are 3.2.6 and 3.12.0. The package declares `^3.2.6`.
The [v1 support contract](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/NATIVE_V1_SCOPE.md)
defines the stable API and the limits of that testing.

## Install

Add the package from your Dart project directory.

```sh
dart pub add kafka_client
```

Batch subscriptions require `kafka_client` 1.1.0 or later. If your project
resolves to 1.0.x, you can try the 1.1.0 source in a local project by using
this dependency in `pubspec.yaml` and running `dart pub get`.

```yaml
dependencies:
  kafka_client:
    git:
      url: https://github.com/Livnium/kafka_client.git
      ref: a8df72fc08f04bf0c7581982d99608658230ebd1
```

Existing `subscribe()` calls keep their behavior. If you implement
`KafkaClient` directly, add `subscribeBatches()` or regenerate your mocks.

## Example

Start a trusted local Kafka broker with a plaintext listener at `127.0.0.1:9092`.
Set `KAFKA_HOME` to the directory containing Kafka's `bin/` folder, then
create a dedicated topic for the example.

```sh
"$KAFKA_HOME/bin/kafka-topics.sh" --bootstrap-server 127.0.0.1:9092 \
  --create --if-not-exists --topic dart-example --partitions 1 --replication-factor 1
```

Save this program as `bin/kafka_example.dart`. It writes one UTF-8 record to
partition 0 and reads from the offset Kafka acknowledges, even if the topic
already contains data.

```dart
import 'dart:convert';

import 'package:kafka_client/kafka_client.dart';

Future<void> main() async {
  const topic = 'dart-example';
  final client = KafkaClient(brokers: [Broker('127.0.0.1', 9092)]);
  try {
    final produced = await client.produce(topic, [
      KafkaRecord(key: utf8.encode('key'), value: utf8.encode('Hello 🌍')),
    ]);
    final offset =
        produced!.responses.single.partitionResponses.single.baseOffset;
    final fetched = await client.fetch(topic, offset: offset);

    if (fetched.topics.isEmpty) {
      print('Retry offset $offset after ${fetched.throttleTimeMs} ms.');
      return;
    }
    final records = fetched.topics.single.partitions.single.records;
    for (final record in records) {
      if (record.offset != offset) continue;
      final bytes = record.value;
      final text = bytes == null ? '<tombstone>' : utf8.decode(bytes);
      print('Offset $offset: $text');
      return;
    }
    print('No record visible yet at offset $offset.');
  } finally {
    await client.close();
  }
}
```

```sh
dart run bin/kafka_example.dart
```

On a new topic, expect `Offset 0: Hello 🌍`. If the record is not visible yet,
retry only the Fetch at the same offset. Rerunning the program writes another
record. The [secure example](https://github.com/Livnium/kafka_client/blob/a8df72fc08f04bf0c7581982d99608658230ebd1/example/kafka_client_secure_example.dart)
shows how to poll with a bounded number of attempts.

Keys and values are bytes. A null value is a tombstone, distinct from an empty
value. Records also support headers and millisecond timestamps. If you omit the
timestamp, the client uses the current time.

If you cloned the repository, you can use the same broker and topic with
`dart run example/kafka_client_example.dart` after running `dart pub get`.

## Choosing an API

| Task | Use | What you receive |
| --- | --- | --- |
| Read once from a known position | [`fetch()`](#look-up-an-explicit-starting-position) | One `FetchResponse`, which may be empty |
| Process and checkpoint individual records | [`subscribe()`](#subscribe-to-explicit-partitions) | One `KafkaTopicRecord` per visible record |
| Write to a database or process records in bulk | [`subscribeBatches()`](#process-a-batch-at-a-time) | One `KafkaTopicBatch` per partition Fetch with visible records |

Both subscription methods take the same `startOffsets` map. Your application
chooses when to [save progress](#explicit-broker-stored-checkpoints).

| Import | Scope |
| --- | --- |
| `package:kafka_client/kafka_client.dart` | Stable high-level API for explicit partitions and offsets, manual checkpoints, plaintext, verified TLS and SASL PLAIN over TLS |
| `package:kafka_client/kafka_group.dart` | Experimental classic group membership, processing and bounded rejoin |
| `package:kafka_client/kafka_protocol.dart` | Experimental protocol types for low-level requests through `KafkaClient.send` |

Use uncompressed magic-2 records and read-uncommitted consumption. The
application chooses partitions, owns checkpoints and decides how to handle
uncertain writes. The raw `send` method remains experimental even when called
on a `KafkaClient` from the stable import. Avoid importing `src/` libraries
directly because their interfaces can change.

## Look up an explicit starting position

`fetch` uses an inclusive offset and defaults to literal zero. Each call is
independent. After retention, the earliest available offset may be greater
than zero. Use this helper with an open client to read from the retained
beginning of a partition.

```dart
import 'package:kafka_client/kafka_client.dart';

Future<FetchResponse> fetchEarliest(
  KafkaClient client,
  String topic,
  int partition,
) async {
  final lookup = await client.listOffsets(
    topic,
    partition: partition,
    position: KafkaOffsetPosition.earliest,
  );
  final start = lookup.topics.single.partitions.single.offset;
  return client.fetch(topic, partition: partition, offset: start);
}
```

`KafkaOffsetPosition.latest` returns the exclusive read-uncommitted high
watermark. Fetch from that offset to read new arrivals. Retention can advance
between lookup and Fetch. The application must handle out-of-range errors
explicitly. See [ListOffsets](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/LIST_OFFSETS.md).

- Save the next offset for each partition after processing. Offsets can have
  gaps, so counting returned records can give the wrong position.
- A quota-only reply has no topics and a positive `throttleTimeMs`. Wait at
  least that long before fetching the same offset. A one-shot Fetch returns
  the reply immediately. Subscriptions apply the delay automatically.
- An empty poll alone gives no reason to advance to the high watermark.
  A fully validated control or compacted batch can still advance
  `lastBatchOffset` without delivering any records to the application.

## Subscribe to explicit partitions

`subscribe` returns a single-listener `Stream<KafkaTopicRecord>`. Pass a
nonempty map of partition numbers to inclusive starting offsets. The client
copies the map and polls only those partitions, one Fetch at a time per stream.
It preserves order within each partition.

This helper processes records serially. Supply your own handler and durable
checkpoint store. The caller owns the client and closes it after use.

```dart
import 'package:kafka_client/kafka_client.dart';

Future<void> consume(
  KafkaClient client,
  String topic,
  Map<int, int> savedNextOffsets,
  Future<void> Function(KafkaTopicRecord) process,
  Future<void> Function(String, int, int) saveNextOffset,
) async {
  final records = client.subscribe(topic, startOffsets: savedNextOffsets);
  await for (final event in records) {
    await process(event);
    await saveNextOffset(event.topic, event.partition, event.offset + 1);
  }
}
```

`await for` applies backpressure. An async callback passed directly to
`listen` can overlap with later callbacks. Pausing prevents new Fetch calls,
although an in-flight Fetch may finish and buffer a response. Cancellation
waits for that Fetch and leaves the shared client open. Closing the client
stops all its streams.

A subscription retries eligible transient reads while active. Authentication
failures, invalid responses, resource limits and out-of-range offsets can end
the stream. The [subscription example](https://github.com/Livnium/kafka_client/blob/a8df72fc08f04bf0c7581982d99608658230ebd1/example/subscribe_example.dart)
writes one record, reads it and shows the next offset in memory. To try it
from the repository root with the topic above, run
`KAFKA_TOPIC=dart-example dart run example/subscribe_example.dart`.

### Process a batch at a time

`subscribeBatches()` takes the same arguments as `subscribe()`. It emits one
`KafkaTopicBatch` for each partition Fetch that returns visible records.
You can loop over the unmodifiable `batch.records` list synchronously or
send the whole list to a bulk writer.

```dart
import 'package:kafka_client/kafka_client.dart';

Future<void> consumeBatches(
  KafkaClient client,
  String topic,
  Map<int, int> savedNextOffsets,
  Future<void> Function(List<KafkaRecord>) process,
  Future<void> Function(String, int, int) saveNextOffset,
) async {
  final batches = client.subscribeBatches(topic, startOffsets: savedNextOffsets);
  await for (final batch in batches) {
    await process(batch.records);
    await saveNextOffset(batch.topic, batch.partition, batch.nextOffset);
  }
}
```

One Fetch can contain several producer batches. `maxBytes` is a soft limit.
The client delivers available records without waiting for a batch to fill.
Empty or control-only responses produce no event. See the
[subscription guide](https://github.com/Livnium/kafka_client/blob/a8df72fc08f04bf0c7581982d99608658230ebd1/doc/TOPIC_SUBSCRIPTION.md)
for details on ordering, retries and cancellation.

Save `nextOffset` only after the entire batch succeeds. It accounts for gaps
and filtered control records. If processing fails partway through, restarting
from the previous checkpoint can replay records.

## Explicit broker-stored checkpoints

To store progress in Kafka, use a dedicated group ID with a single writer per
partition. These calls do not join a consumer group or coordinate ownership.

1. Read `client.committedOffsets(groupId, topic, partitions: {0})`. A null
   entry means the broker returned no checkpoint for that partition. Choose
   an initial offset explicitly. Propagate read failures.
2. Subscribe from the saved position. After processing a record, save
   `event.offset + 1`. After processing a whole batch, save `batch.nextOffset`.
   For example, await
   `client.commitOffsets(groupId, topic, nextOffsets: {batch.partition: batch.nextOffset})`
   before advancing to the next batch. Commit sequentially so an older write
   cannot overwrite newer progress.
3. If processing succeeds but committing fails, the next run may repeat the
   work. Make the handler idempotent. `KafkaOffsetCommitException` preserves
   partial results when individual partitions fail.

Default offset reads can lag after coordinator migration. `requireStable: true`
selects OffsetFetch v7. The separate `stableOffsetRetry` policy enables bounded
read retries for unstable offsets and requires stable reads. See
[manual offsets](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/GROUP_OFFSETS.md),
[stable reads](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/GROUP_STABLE_OFFSETS.md)
and [unstable offsets](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/GROUP_UNSTABLE_OFFSETS.md).

## TLS and authentication

Keep plaintext listeners on trusted networks. Use `KafkaTlsConfig()` for
platform trust roots. To trust only a private CA and authenticate with SASL
PLAIN, load credentials from a runtime secret provider and pass them to this
helper. Close the returned client in a `finally` block.

```dart
import 'dart:io';

import 'package:kafka_client/kafka_client.dart';

Future<KafkaClient> secureClient(
  String host,
  String caFilePath,
  String username,
  String password,
) async {
  return KafkaClient(
    brokers: [Broker(host, 9093)],
    tls: KafkaTlsConfig(
      trustedCertificates: await File(caFilePath).readAsBytes(),
      withTrustedRoots: false,
    ),
    sasl: KafkaSaslPlain(username: username, password: password),
  );
}
```

By default, a custom CA augments the platform roots. Every broker hostname,
including advertised leaders and coordinators, must match its certificate.
The client rejects SASL over plaintext. A failed handshake stops discovery
by default. No fallback disables verification or downgrades to plaintext.

**Experimental options** include [mutual TLS (mTLS) with PEM or PKCS12 identities](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/MTLS.md),
[TLS bootstrap fallback](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/TLS_BOOTSTRAP_FALLBACK.md)
and [TLS Fetch recovery](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/TLS_FETCH_RECOVERY.md).
A configured client identity applies to all connections made by that client.
Fetch recovery requires both TLS and `allowTlsBootstrapFallback: true`.

### Run the secure examples

From a [source checkout](https://github.com/Livnium/kafka_client),
run `dart pub get`. Set `KAFKA_HOST` and `KAFKA_TOPIC` to a TLS broker and a
dedicated, pre-created topic. `KAFKA_PORT` defaults to `9093`. Set
`KAFKA_CA_FILE` to trust only a custom CA. For SASL PLAIN, supply both
`KAFKA_USERNAME` and `KAFKA_PASSWORD` securely. Keep credentials out of source
control and logs.

| Command | Effect |
| --- | --- |
| `dart run example/kafka_client_secure_example.dart` | Writes one record to partition 0 and verifies it at the acknowledged offset. |
| `dart run example/checkpoint_example.dart` | Requires a dedicated `KAFKA_GROUP_ID` and two available records on partition 0. Processes and commits one record, then resumes with a fresh client and repeats. |

The [checkpoint example](https://github.com/Livnium/kafka_client/blob/a8df72fc08f04bf0c7581982d99608658230ebd1/example/checkpoint_example.dart)
uses the earliest retained offset when no checkpoint exists. It changes the
group's saved position. Never use an active managed group's ID.

## Reliability and failure semantics

**The client never automatically replays Produce or offset commits.** If a
timeout, disconnect or response error follows a write, the broker may have
stored it. Retrying can duplicate a record or overwrite progress. A later
offset read cannot prove which write succeeded. See the
[reliability contract](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/RELIABILITY_CONTRACT.md)
for commit outcomes and recovery limits.

| Setting | Default | Meaning |
| --- | --- | --- |
| `acks` | `1` | The leader acknowledges. `-1` requests acknowledgement from in-sync replicas. `0` returns null after a local socket flush, with no evidence of broker receipt. |
| `maxReadRetries` | `2` | Extra attempts for eligible read failures, including pre-send leader discovery. Backoff uses jitter with a 50 ms base and a 1 second cap. |
| `connectionTimeout` / `requestTimeout` | 5 s / 10 s | TCP and TLS connection establishment / individual request. A multi-request operation can take longer. |
| `maxInFlightRequests` / `maxConnections` | 100 / 8 | Admission and connection limits. When no idle connection can be evicted, a new endpoint can fail with `KafkaResourceLimitException`. |
| `maxFrameBytes` | 16 MiB | Maximum size of one frame body. |
| `maxPendingRequestBytes` / `maxBufferedResponseBytes` | 32 MiB each | Separate wire-buffer budgets. Application objects and decoded data use additional memory. |

- **Fetch rejects an incomplete first batch.** After one or
  more complete, validated batches, it can ignore a partial final batch and
  return the complete ones. `lastBatchOffset` advances only through the last
  complete batch. A truncated response frame, malformed batch header or CRC
  failure in a complete batch still fails the read. Control records are
  filtered out.
- With `acks=1` or `acks=-1`, repeated writes can reuse a confirmed leader
  for the same topic and partition for up to one second from the start of
  discovery. The client keeps at most 128 routes. A leader change can cause
  a write to fail during that window. The error reaches the caller, and the
  next call looks up the leader again. Disconnects and explicit `metadata()`
  calls clear the cache. Writes with `acks=0` always use fresh discovery.
- Produce's `timeoutMs` bounds the broker's wait for
  acknowledgements. Fetch's `maxWaitMs` bounds the broker's wait for data.
  `maxBytes` is a soft limit because Kafka can return a larger first batch.
- Inspect topic and partition errors in `metadata()`. Metadata v0 follows
  the broker's topic auto-creation policy. Each Fetch retry refreshes leader
  discovery, but an election can outlast the retry budget.
- **Await intended writes before `close()`.** Closing stops streams
  and interrupts pending requests. A request timeout retires its connection
  and can fail other requests on it. `Future.timeout` alone does not cancel
  the underlying work. Use a new client after closing.

## Experimental consumer groups

Choose this API only when Kafka needs to coordinate partition ownership.
Manual subscriptions and checkpoints do not require group membership.

- [KafkaGroupSession](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/GROUP_SESSION.md)
  joins one classic generation with eager range assignment and heartbeats.
  Assignment tokens expire on loss. The session stops on rebalance and never
  rejoins on its own. [Delivery](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/GROUP_DELIVERY.md)
  and [processing acknowledgements](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/GROUP_PROCESSING.md)
  have separate cleanup and commit rules.
- [KafkaGroupConsumer](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/GROUP_CONSUMER.md)
  processes callbacks serially and reloads committed positions for each
  generation. Set `commitAfterProcessing` explicitly. Rejoin is bounded and
  limited to specific failures. Missing offsets require an
  [explicit starting policy](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/GROUP_MISSING_OFFSETS.md).
  Uncertain commits stop the runner. `stop()` revokes immediately.
  `drainAndStop(timeout: ...)` bounds the grace period for work in progress.
  Await `closed` outside the callback for cleanup, which can wait indefinitely
  if the callback never finishes.
- [Classic protocol requests](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/CLASSIC_GROUP_PROTOCOL.md)
  expose single-use primitives. The caller manages heartbeats, revocation
  and safe progress. Canceling a low-level `send` cannot undo a transmitted
  request and may close its connection.

## Wire compatibility

High-level data and offset operations check the broker's advertised support
for the versions their codecs use. Raw `send` requests are caller-managed.
SASL negotiation uses fixed versions on the verified TLS connection.

| API | Wire version |
| --- | --- |
| ApiVersions / Metadata | 0 / 0 |
| Produce / Fetch / ListOffsets | 3 / 4 / 2 |
| FindCoordinator / OffsetCommit | 2 / 6 |
| OffsetFetch | 5 by default, 7 for stable reads |
| SaslHandshake / SaslAuthenticate | 1 / 0 |
| JoinGroup / SyncGroup (experimental) | 4 / 2 |
| Heartbeat / LeaveGroup (experimental) | 2 / 2 |

See Kafka 4.0.2's [record batch format](https://github.com/apache/kafka/blob/4.0.2/clients/src/main/java/org/apache/kafka/common/record/DefaultRecordBatch.java)
and [protocol schemas](https://github.com/apache/kafka/tree/4.0.2/clients/src/main/resources/common/message).

## Scope limits

The client does not implement compression, read-committed consumption,
transactions, idempotent production, exactly-once processing, SCRAM, OAuth,
Kerberos or SASL reauthentication. Applications handle out-of-range offsets
and recovery from failed writes. Server ACLs determine access.

The native `dart:io` transport excludes browsers and Flutter Web. Packaged
Flutter apps, other operating systems and other broker versions are outside
the v1 support contract. Single-host tests do not establish production
capacity or cross-host availability. Historical [broker comparisons](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/BROKER_QUALIFICATION.md),
[graceful shutdown checks](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/GROUP_GRACEFUL_STOP_QUALIFICATION.md)
and [combined mTLS checks](https://github.com/Livnium/kafka_client/blob/v1.0.0/doc/GROUP_GRACEFUL_MTLS_QUALIFICATION.md)
apply to the specific revisions and configurations in those reports.

## Verification

From the repository root, run the ordinary tests with OpenSSL available
for local TLS fixtures. These tests skip external Kafka cases by default.

```sh
dart pub get
dart analyze --fatal-infos
dart test
```

For real-broker tests, both scripts require Bash, Python 3, Java 17+ and a
SHA-512-verified Kafka 4.0.2 distribution. Set `KAFKA_HOME` to the extracted
directory. The secure script also needs OpenSSL. The scripts start their own
loopback brokers in a disposable environment. Never point them at a live
cluster or supply real credentials.

```sh
bash tool/run_broker_integration.sh
bash tool/run_secure_broker_integration.sh
```

See [native CI](https://github.com/Livnium/kafka_client/blob/a8df72fc08f04bf0c7581982d99608658230ebd1/doc/NATIVE_CI.md)
for the SDK locks and [Kafka qualification](https://github.com/Livnium/kafka_client/blob/a8df72fc08f04bf0c7581982d99608658230ebd1/doc/NATIVE_QUALIFICATION.md)
for the Java interoperability, failover, fault and endurance tests. The four
30-minute endurance runs passed on release candidate `6fc96c7`. The `v1.0.0`
tag ran the shorter checks.

## License

Copyright Livnium. The original client code is licensed under the Apache
License, Version 2.0. See [LICENSE](https://github.com/Livnium/kafka_client/blob/v1.0.0/LICENSE),
[NOTICE](https://github.com/Livnium/kafka_client/blob/v1.0.0/NOTICE) and
[third-party notices](https://github.com/Livnium/kafka_client/blob/v1.0.0/THIRD_PARTY_NOTICES.md).
Third-party material retains its own ownership and license.
