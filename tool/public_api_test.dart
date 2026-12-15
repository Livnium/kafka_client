import 'package:test/test.dart';

import 'check_public_api.dart' show comparePublicApi, publicApiSnapshot;

const _entry = "export 'src/client.dart' show Client, Position;";
const _source = '''
class Client {
  final int count;
  Client({this.count = 1});
  String? read({required int offset}) => 'v';
  int get next => count + 1;
  void _close() {}
}
enum Position { earliest, latest }
class Internal {}
''';

String _snapshot({String entry = _entry, String source = _source}) {
  final files = {'kafka_client.dart': entry, 'src/client.dart': source};
  return publicApiSnapshot((path) => files[path]!);
}

void main() {
  test('retains defaults, nullability and required parameters', () {
    final before = _snapshot();
    expect(before, contains('Client({this.count = 1})'));
    expect(before, contains('String? read({required int offset})'));
    expect(before, isNot(contains('Internal')));
    expect(before, isNot(contains('_close')));
    for (final mutation in {
      'count = 1': 'count = 2',
      'final int': 'final num',
      'String?': 'String',
      'required int offset': 'int offset = 0',
      'get next': 'get position',
      '_close': 'close',
      'earliest, latest': 'latest, earliest',
    }.entries) {
      final after =
          _snapshot(source: _source.replaceFirst(mutation.key, mutation.value));
      expect(comparePublicApi(before, after), isNotNull, reason: mutation.key);
    }
    final added =
        _snapshot(entry: _entry.replaceFirst('Position', 'Position, Internal'));
    expect(added, contains('Internal()'));
    expect(comparePublicApi(before, added), isNotNull);
  });

  test('ignores formatting, export order, bodies and hidden declarations', () {
    final after = _snapshot(
      entry: "export 'src/client.dart' show Position, Client;",
      source: _source
          .replaceFirst("=> 'v';", '{ return null; }')
          .replaceFirst('class Client', '/// Docs\nclass  Client')
          .replaceFirst('void _close()', 'void _stop(bool fast)')
          .replaceFirst('class Internal {}', ''),
    );
    expect(
        comparePublicApi(_snapshot().replaceAll('\n', '\r\n'), after), isNull);
  });

  test('tracks inherited fields and loss of an implicit constructor', () {
    String view(String base, String constructor) =>
        publicApiSnapshot((path) => {
              'kafka_client.dart': "export 'src/response.dart' show Response;",
              'src/response.dart':
                  'class Response extends KafkaResponse { $constructor }',
              'src/api/abstract/kafka_response.dart':
                  'abstract class KafkaResponse { $base }',
            }[path]!);
    final initial = view('int id = 0;', '');
    expect(initial, contains('Response()'));
    expect(view('int? id = 0;', ''), isNot(initial));
    expect(view('int id = 0;', 'Response._();'), isNot(initial));
  });

  test('fails closed for missing or unsupported declarations', () {
    for (final entry in [
      "export 'src/client.dart';",
      "export 'src/client.dart' show Missing;",
      "export 'src/client.dart' if (dart.library.io) 'src/io.dart' show Client;",
      '$_entry class Extra {}',
    ]) {
      expect(() => _snapshot(entry: entry), throwsStateError);
    }
  });

  test('reports the first difference, including a truncated baseline', () {
    expect(comparePublicApi('class C\n  C()', 'class C\n  C(int i)'),
        'Public API differs at line 2\n-   C()\n+   C(int i)');
    expect(comparePublicApi('class C', 'class C\n  C()'), contains('<end>'));
  });
}
