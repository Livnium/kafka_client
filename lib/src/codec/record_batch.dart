import 'dart:collection';
import 'dart:convert';
import 'dart:typed_data';

import 'byte_builder.dart';
import 'byte_reader.dart' hide KafkaType;

// Keep one compact, privately owned snapshot even when decoding a small field
// from a large Fetch frame. No public record exposes its mutable backing store.
class _RecordBytes extends UnmodifiableListView<int> {
  final Uint8List _bytes;
  _RecordBytes(this._bytes) : super(_bytes);
}

List<int>? _snapshot(List<int>? bytes) {
  if (bytes == null || bytes is _RecordBytes) return bytes;
  if (bytes is Uint8List) return _RecordBytes(Uint8List.fromList(bytes));
  // Preserve out-of-range values for the encoder's byte validation.
  return List<int>.unmodifiable(bytes);
}

/// A record header. Duplicate keys and null values are preserved.
class KafkaRecordHeader {
  final String key;
  final List<int>? value;
  KafkaRecordHeader(this.key, List<int>? value) : value = _snapshot(value);
}

/// A binary record. Null values are tombstones, distinct from empty values.
class KafkaRecord {
  final List<int>? key;
  final List<int>? value;

  /// Creation time in milliseconds; defaults to the current wall-clock time.
  final int timestamp;
  final int offset;
  final List<KafkaRecordHeader> headers;

  KafkaRecord(
      {List<int>? key,
      List<int>? value,
      int? timestamp,
      this.offset = 0,
      List<KafkaRecordHeader> headers = const []})
      : timestamp = timestamp ?? DateTime.now().millisecondsSinceEpoch,
        key = _snapshot(key),
        value = _snapshot(value),
        headers = headers.isEmpty
            ? const []
            : List<KafkaRecordHeader>.unmodifiable(headers);
}

// Slicing-by-8. Row zero advances a reflected Castagnoli CRC by one byte.
// Each subsequent row accounts for one more trailing zero byte.
final _crcTable = _makeCrcTable();

Uint32List _makeCrcTable() {
  final table = Uint32List(8 * 256);
  for (var i = 0; i < 256; i++) {
    var crc = i;
    for (var bit = 0; bit < 8; bit++) {
      crc = (crc >>> 1) ^ ((crc & 1) == 1 ? 0x82f63b78 : 0);
    }
    table[i] = crc;
  }
  for (var i = 256; i < table.length; i++) {
    final crc = table[i - 256];
    table[i] = table[crc & 255] ^ (crc >>> 8);
  }
  return table;
}

/// CRC-32C Castagnoli (not the legacy Kafka message CRC-32).
int crc32c(List<int> bytes) {
  final table = _crcTable;
  var crc = 0xffffffff;
  var i = 0;
  if (bytes is Uint8List) {
    final data = ByteData.sublistView(bytes);
    for (; i + 8 <= bytes.length; i += 8) {
      final low = crc ^ data.getUint32(i, Endian.little);
      final high = data.getUint32(i + 4, Endian.little);
      crc = table[7 * 256 + (low & 255)] ^
          table[6 * 256 + ((low >>> 8) & 255)] ^
          table[5 * 256 + ((low >>> 16) & 255)] ^
          table[4 * 256 + (low >>> 24)] ^
          table[3 * 256 + (high & 255)] ^
          table[2 * 256 + ((high >>> 8) & 255)] ^
          table[256 + ((high >>> 16) & 255)] ^
          table[high >>> 24];
    }
  }
  for (; i < bytes.length; i++) {
    crc = table[(crc ^ bytes[i]) & 255] ^ (crc >>> 8);
  }
  return crc ^ 0xffffffff;
}

// Zigzag adds a sign bit. Dart's bitLength excludes redundant sign bits
// even for negative timestamp deltas, including the int64 minimum.
int _varSize(int value) => 1 + value.bitLength ~/ 7;

int _fieldSize(List<int>? value) =>
    value == null ? 1 : _varSize(value.length) + value.length;

void _varBytes(KafkaBytesBuilder builder, List<int>? bytes) {
  builder.addVarInt(bytes?.length ?? -1);
  if (bytes != null) {
    builder.addRaw(bytes is _RecordBytes ? bytes._bytes : bytes);
  }
}

List<int>? _readVarBytes(KafkaBytesReader reader) {
  final length = reader.readVarInt();
  if (length == -1) return null;
  if (length < -1) {
    throw const FormatException('Invalid nullable record length');
  }
  return reader.readRawView(length);
}

int _checkedAdd(int left, int right) {
  // Native int arithmetic wraps at 64 bits. Overflow reverses the
  // direction of the addition.
  final result = left + right;
  if ((right > 0 && result < left) || (right < 0 && result > left)) {
    throw const FormatException('Record offset or timestamp overflows int64');
  }
  return result;
}

/// Encodes an uncompressed, non-idempotent magic-2 producer batch.
/// Record offsets are assigned sequentially; the broker assigns the base offset.
Uint8List encodeRecordBatch(List<KafkaRecord> records) {
  if (records.isEmpty) {
    throw ArgumentError('A producer batch must not be empty');
  }
  final baseTimestamp = records.first.timestamp;
  var maxTimestamp = baseTimestamp;
  // Reserve fixed fields and fill in length, maximum timestamp and CRC
  // once all the variable-length records have been written.
  final encoded = KafkaBytesBuilder()
    ..addInt64(0)
    ..addInt32(0) // Batch length.
    ..addInt32(-1)
    ..addInt8(2)
    ..addInt32(0) // CRC.
    ..addInt16(0)
    ..addInt32(records.length - 1)
    ..addInt64(baseTimestamp)
    ..addInt64(0) // Max timestamp.
    ..addInt64(-1)
    ..addInt16(-1)
    ..addInt32(-1)
    ..addInt32(records.length);
  for (var index = 0; index < records.length; index++) {
    final record = records[index];
    if (record.timestamp < 0) {
      throw ArgumentError('Timestamp must be nonnegative');
    }
    if (record.timestamp > maxTimestamp) maxTimestamp = record.timestamp;
    // Measure the record before writing it directly into the batch. Encode
    // nonempty header lists once, since UTF-8 byte lengths can vary.
    final delta = record.timestamp - baseTimestamp;
    final key = record.key;
    final value = record.value;
    final headers = record.headers;
    final headerKeys = headers.isEmpty
        ? const <Uint8List>[]
        : [for (final h in headers) utf8.encode(h.key)];
    var length = 1 +
        _varSize(delta) +
        _varSize(index) +
        _fieldSize(key) +
        _fieldSize(value) +
        _varSize(headers.length);
    for (var h = 0; h < headers.length; h++) {
      length += _fieldSize(headerKeys[h]) + _fieldSize(headers[h].value);
    }
    encoded
      ..addVarInt(length)
      ..addInt8(0)
      ..addVarLong(delta)
      ..addVarInt(index);
    _varBytes(encoded, key);
    _varBytes(encoded, value);
    encoded.addVarInt(headers.length);
    for (var h = 0; h < headers.length; h++) {
      _varBytes(encoded, headerKeys[h]);
      _varBytes(encoded, headers[h].value);
    }
  }
  final bytes = encoded.takeBytes();
  if (bytes.length - 12 > 0x7fffffff) {
    throw ArgumentError('Batch length exceeds int32');
  }
  final header = ByteData.sublistView(bytes);
  header.setInt32(8, bytes.length - 12);
  header.setInt64(35, maxTimestamp);
  header.setUint32(17, crc32c(Uint8List.sublistView(bytes, 21)));
  return bytes;
}

/// Decodes complete magic-2 batches, verifies CRCs, and omits control records.
/// Compression is deliberately unsupported and fails rather than losing data.
List<KafkaRecord> decodeRecordBatches(List<int> bytes) =>
    decodeRecordBatchesWithProgress(bytes).records;

/// Package-internal result including progress through omitted batch records.
class DecodedRecordBatches {
  final List<KafkaRecord> records;

  /// Inclusive final offset of the last fully validated batch, or null if empty.
  /// This is neither the high watermark nor the next offset to request.
  final int? lastBatchOffset;

  DecodedRecordBatches(this.records, this.lastBatchOffset);
}

/// Decodes records and preserves the last fully validated batch's log position.
/// Control and compacted batches can advance this position without visible data.
/// Batch order is preserved, without imposing cross-batch offset ordering.
DecodedRecordBatches decodeRecordBatchesWithProgress(List<int> bytes) =>
    _decodeRecordBatchesWithProgress(bytes, allowIncompleteTail: false);

/// Decodes a Fetch record set, ignoring a partial final batch only after at
/// least one complete batch has passed validation. Kafka's byte-limited Fetch
/// responses may cut the next batch short. A partial first batch still fails;
/// omitted bytes never contribute records or progress. Standalone decoding
/// through [decodeRecordBatchesWithProgress] remains strict.
DecodedRecordBatches decodeFetchRecordBatchesWithProgress(List<int> bytes) =>
    _decodeRecordBatchesWithProgress(bytes, allowIncompleteTail: true);

DecodedRecordBatches _decodeRecordBatchesWithProgress(List<int> bytes,
    {required bool allowIncompleteTail}) {
  final input = bytes is Uint8List
      ? KafkaBytesReader.view(bytes)
      : KafkaBytesReader.fromBytes(bytes);
  final result = <KafkaRecord>[];
  int? lastBatchOffset;
  while (input.isNotEOF) {
    final canIgnoreTail = allowIncompleteTail && lastBatchOffset != null;
    if (canIgnoreTail && input.remaining < 12) break;
    final baseOffset = input.readInt64();
    if (baseOffset < 0) {
      throw const FormatException('Negative record batch base offset');
    }
    final batchLength = input.readInt32();
    if (batchLength < 49) {
      throw const FormatException('Invalid record batch length');
    }
    if (canIgnoreTail && input.remaining < batchLength) {
      // Validate the magic byte when the partial header contains it, but never
      // interpret a partial payload, its CRC, or its claimed final offset.
      if (input.remaining >= 5 && input.peekNextBytes(5)[4] != 2) {
        throw const FormatException(
            'Only magic-2 record batches are supported');
      }
      break;
    }
    final batchBytes = input.readRawView(batchLength);
    final batch = KafkaBytesReader.view(batchBytes);
    batch.readInt32(); // Partition leader epoch.
    if (batch.readInt8() != 2) {
      throw const FormatException('Only magic-2 record batches are supported');
    }
    final checksum = batch.readInt32() & 0xffffffff;
    if (crc32c(Uint8List.sublistView(batchBytes, 9)) != checksum) {
      throw const FormatException('Record batch CRC-32C mismatch');
    }
    final attributes = batch.readInt16();
    if ((attributes & 7) != 0) {
      throw UnsupportedError('Compressed record batches are not supported');
    }
    final lastOffsetDelta = batch.readInt32();
    final baseTimestamp = batch.readInt64();
    final maxTimestamp = batch.readInt64();
    batch.readInt64(); // Producer id.
    batch.readInt16(); // Producer epoch.
    batch.readInt32(); // Base sequence.
    final count = batch.readInt32();
    if (count < 0 || count > batch.remaining || lastOffsetDelta < 0) {
      throw const FormatException('Invalid record count or offset delta');
    }
    var previousOffset = -1;
    for (var index = 0; index < count; index++) {
      final length = batch.readVarInt();
      if (length < 6) throw const FormatException('Invalid record length');
      final record = KafkaBytesReader.view(batch.readRawView(length));
      if (record.readInt8() != 0) {
        throw const FormatException('Invalid record attributes');
      }
      final timestampDelta = record.readVarLong();
      final offsetDelta = record.readVarInt();
      if (offsetDelta <= previousOffset || offsetDelta > lastOffsetDelta) {
        throw const FormatException('Invalid record offset delta');
      }
      previousOffset = offsetDelta;
      final key = _readVarBytes(record);
      final value = _readVarBytes(record);
      final headerCount = record.readVarInt();
      if (headerCount < 0 || headerCount > record.remaining ~/ 2) {
        throw const FormatException('Invalid record header count');
      }
      final headers = <KafkaRecordHeader>[];
      for (var h = 0; h < headerCount; h++) {
        final keyLength = record.readVarInt();
        if (keyLength < 0) throw const FormatException('Null header key');
        final headerKey = utf8.decode(record.readRawView(keyLength));
        headers.add(KafkaRecordHeader(headerKey, _readVarBytes(record)));
      }
      if (record.isNotEOF) throw const FormatException('Trailing record bytes');
      if ((attributes & 0x20) == 0) {
        result.add(KafkaRecord(
            key: key,
            value: value,
            timestamp: (attributes & 8) == 0
                ? _checkedAdd(baseTimestamp, timestampDelta)
                : maxTimestamp,
            offset: _checkedAdd(baseOffset, offsetDelta),
            headers: headers));
      }
    }
    if (batch.isNotEOF) {
      throw const FormatException('Trailing record batch bytes');
    }
    lastBatchOffset = _checkedAdd(baseOffset, lastOffsetDelta);
  }
  return DecodedRecordBatches(result, lastBatchOffset);
}
