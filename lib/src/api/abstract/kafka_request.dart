import 'dart:typed_data';

import '../../codec/byte_builder.dart';

abstract class KafkaRequest {
  static int _nextId = 0;
  final int correlationId = _nextId++ & 0x7fffffff;
  bool get expectsResponse => true;
  List<int> toBytes();
  dynamic parseResponse(List<int> bytes);

  /// Kafka's outer INT32 excludes the four bytes of the length itself.
  static List<int> frame(List<int> body) {
    if (body is! Uint8List || body.length > 0x7fffffff) {
      return (KafkaBytesBuilder()..addBytes(body)).takeBytes();
    }
    // The encoded length is known. Avoid growing an intermediate buffer
    // and keeping its unused capacity alive throughout the socket write.
    final frame = Uint8List(4 + body.length);
    ByteData.sublistView(frame).setInt32(0, body.length);
    frame.setRange(4, frame.length, body);
    return frame;
  }
}
