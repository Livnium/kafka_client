import 'dart:typed_data';

/// Accumulates fragments of one response prefix or body. Large socket reads
/// stay in their original storage until the complete frame can be assembled.
/// Coalesce small fragments to bound the list of chunks even on bytewise reads.
class KafkaFrameBuffer {
  static const _chunkSize = 4096;
  final _chunks = BytesBuilder(copy: false);
  final _small = BytesBuilder();

  int get length => _chunks.length + _small.length;

  /// Takes ownership of [bytes] until the frame is consumed or cleared.
  void add(Uint8List bytes) {
    if (bytes.length >= _chunkSize) {
      _flushSmall();
      _chunks.add(bytes);
    } else {
      _small.add(bytes);
      if (_small.length >= _chunkSize) _flushSmall();
    }
  }

  void _flushSmall() {
    if (_small.isNotEmpty) _chunks.add(_small.takeBytes());
  }

  Uint8List takeBytes() {
    _flushSmall();
    return _chunks.takeBytes();
  }

  void clear() {
    _small.clear();
    _chunks.clear();
  }
}
