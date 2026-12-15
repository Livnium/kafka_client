import 'dart:math';
import 'dart:typed_data';

import 'package:kafka_client/src/codec/byte_builder.dart';
import 'package:kafka_client/src/codec/byte_reader.dart';
import 'package:kafka_client/src/codec/frame_buffer.dart';
import 'package:kafka_client/src/codec/record_batch.dart';
import 'package:test/test.dart';

int _bitwiseCrc32c(List<int> bytes) {
  var crc = 0xffffffff;
  for (final byte in bytes) {
    for (var bit = 0; bit < 8; bit++) {
      final feedback = (crc ^ (byte >> bit)) & 1;
      crc = (crc >> 1) ^ (feedback == 0 ? 0 : 0x82f63b78);
    }
  }
  return crc ^ 0xffffffff;
}

void main() {
  test('mixed large and bytewise frame fragments stay ordered across resets',
      () {
    final buffer = KafkaFrameBuffer();
    final input = Uint8List.fromList(List.generate(16385, (i) => i % 251));
    for (var i = 0; i < 4097; i++) {
      buffer.add(Uint8List.sublistView(input, i, i + 1));
    }
    buffer.add(Uint8List.sublistView(input, 4097, 16384));
    buffer.add(Uint8List.sublistView(input, 16384));
    expect(buffer.length, input.length);
    expect(buffer.takeBytes(), input);
    expect(buffer.length, 0);
    buffer.add(input);
    buffer.add(Uint8List(1));
    buffer.clear();
    expect(buffer.length, 0);
    buffer.add(Uint8List.fromList([42]));
    expect(buffer.takeBytes(), [42]);
  });

  test('record lengths span signed varint boundaries and UTF-8 headers', () {
    const lengths = [0, 63, 64, 8191, 8192];
    const deltas = [0, 63, 64, -64, -65, 8191, 8192, -8192, -8193];
    final records = [
      for (var i = 0; i < 70; i++)
        KafkaRecord(
            timestamp: 10000 + deltas[i % deltas.length],
            value: Uint8List(lengths[i % lengths.length]),
            headers: [
              KafkaRecordHeader('π' * 32, [i])
            ]),
      KafkaRecord(timestamp: 9223372036854775807),
    ];
    final result = decodeRecordBatches(encodeRecordBatch(records));
    expect(result.length, records.length);
    for (var i = 0; i < result.length; i++) {
      expect(result[i].offset, i);
      expect(result[i].timestamp, records[i].timestamp);
      expect(result[i].value?.length, records[i].value?.length);
      if (i < 70) {
        expect(result[i].headers.single.key, 'π' * 32);
        expect(result[i].headers.single.value, [i]);
      }
    }
  });

  test('CRC32C matches bitwise reference across alignments and tails', () {
    final random = Random(42);
    final data =
        Uint8List.fromList(List.generate(4104, (_) => random.nextInt(256)));
    for (var start = 0; start < 8; start++) {
      for (final size in [...List.generate(17, (i) => i), 255, 1024, 4095]) {
        final view = Uint8List.sublistView(data, start, start + size);
        final expected = _bitwiseCrc32c(view);
        expect(crc32c(view), expected, reason: 'start=$start size=$size');
        expect(crc32c(view.toList()), expected);
      }
    }
  });

  test('full-width zigzag numbers have exact bytes and consume no neighbors',
      () {
    final builder = KafkaBytesBuilder()
      ..addVarInt(-2147483648)
      ..addVarLong(-9223372036854775808)
      ..addVarInt(2147483647)
      ..addVarLong(9223372036854775807)
      ..addInt8(42);
    final bytes = builder.takeBytes();
    expect(bytes, [
      ...List.filled(4, 255),
      15,
      ...List.filled(9, 255),
      1,
      254,
      ...List.filled(3, 255),
      15,
      254,
      ...List.filled(8, 255),
      1,
      42,
    ]);
    final reader = KafkaBytesReader.fromBytes(bytes);
    expect(reader.readVarInt(), -2147483648);
    expect(reader.readVarLong(), -9223372036854775808);
    expect(reader.readVarInt(), 2147483647);
    expect(reader.readVarLong(), 9223372036854775807);
    expect(reader.readInt8(), 42);
    expect(reader.isEOF, isTrue);
  });

  test('rejects overlong, overflowing and truncated final zigzag bytes', () {
    for (final width in [5, 10]) {
      final prefix = List.filled(width - 1, 255);
      for (final end in [0, width == 5 ? 16 : 2, 128]) {
        final reader = KafkaBytesReader.fromBytes([...prefix, end, 1]);
        expect(width == 5 ? reader.readVarInt : reader.readVarLong,
            throwsFormatException);
        expect(reader.remaining, 1);
      }
      final data = Uint8List.fromList([0, ...prefix, 1]);
      final reader =
          KafkaBytesReader.fromBytes(Uint8List.sublistView(data, 1, width));
      expect(width == 5 ? reader.readVarInt : reader.readVarLong,
          throwsFormatException);
    }
  });

  test('record fields snapshot mutable inputs and decoded subviews', () {
    final source = Uint8List.fromList([0, 1, 2, 3, 4, 5]);
    final headers = [KafkaRecordHeader('h', Uint8List.sublistView(source, 4))];
    final record = KafkaRecord(
        key: Uint8List.sublistView(source, 1, 2),
        value: Uint8List.sublistView(source, 2, 4),
        headers: headers);
    headers.clear();
    source.fillRange(0, source.length, 0);
    final batch = Uint8List.fromList([
      0,
      ...encodeRecordBatch([record]),
      0
    ]);
    final decoded =
        decodeRecordBatches(Uint8List.sublistView(batch, 1, batch.length - 1))
            .single;
    batch.fillRange(0, batch.length, 0);
    for (final item in [record, decoded]) {
      expect(item.key, [1]);
      expect(item.value, [2, 3]);
      expect(item.headers.single.value, [4, 5]);
      expect(() => item.key![0] = 0, throwsUnsupportedError);
      expect(() => item.value![0] = 0, throwsUnsupportedError);
      expect(() => item.headers.single.value![0] = 0, throwsUnsupportedError);
      expect(item.headers.clear, throwsUnsupportedError);
    }
  });

  test('wide typed lists cannot silently truncate invalid record bytes', () {
    for (final invalid in [-1, 256]) {
      final data = Int16List.fromList([0, invalid, 255]);
      expect(() => encodeRecordBatch([KafkaRecord(key: data)]),
          throwsArgumentError);
      expect(() => encodeRecordBatch([KafkaRecord(value: data)]),
          throwsArgumentError);
      expect(
          () => encodeRecordBatch([
                KafkaRecord(headers: [KafkaRecordHeader('h', data)])
              ]),
          throwsArgumentError);
    }
  });
}
