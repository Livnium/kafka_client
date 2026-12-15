// Compare the native client declarations without running client or broker code.
import 'dart:io';

import 'package:analyzer/dart/analysis/utilities.dart';
import 'package:analyzer/dart/ast/ast.dart';
import 'package:analyzer/dart/ast/visitor.dart';

void main(List<String> args) {
  if (args.isNotEmpty && (args.length != 1 || args.single != '--update')) {
    stderr.writeln('Usage: dart tool/check_public_api.dart [--update]');
    exitCode = 64;
    return;
  }
  final baseline = File('tool/public_api.txt');
  final actual =
      publicApiSnapshot((path) => File('lib/$path').readAsStringSync());
  if (args.isNotEmpty) {
    baseline.writeAsStringSync(actual);
    stdout.writeln(
        'Updated ${baseline.path}. Review the diff before committing.');
    return;
  }
  final change = comparePublicApi(baseline.readAsStringSync(), actual);
  if (change == null) {
    stdout.writeln('Native client declarations match ${baseline.path}.');
  } else {
    stderr.writeln(change);
    stderr.writeln('Review the API change using doc/API_COMPATIBILITY.md.');
    exitCode = 1;
  }
}

String? comparePublicApi(String expected, String actual) {
  final before = expected.replaceAll('\r\n', '\n').split('\n');
  final after = actual.replaceAll('\r\n', '\n').split('\n');
  for (var i = 0; i < before.length || i < after.length; i++) {
    final oldLine = i < before.length ? before[i] : null;
    final newLine = i < after.length ? after[i] : null;
    if (oldLine != newLine) {
      return 'Public API differs at line ${i + 1}\n'
          '- ${oldLine ?? '<end>'}\n+ ${newLine ?? '<end>'}';
    }
  }
  return null;
}

/// The native entry point intentionally uses explicit local show lists. Reject
/// changes to that layout until this check can account for the new exports.
String publicApiSnapshot(String Function(String path) readSource) {
  CompilationUnit parse(String path) =>
      parseString(content: readSource(path), path: path).unit;
  final entry = parse('kafka_client.dart');
  if (entry.declarations.isNotEmpty) {
    throw StateError('Unexpected declarations in kafka_client.dart');
  }
  final types = <String, CompilationUnitMember>{};
  final bases = <String>{};

  void collect(String path, Set<String> names) {
    final unit = parse(path);
    if (unit.directives.any((d) => d is PartDirective)) {
      throw StateError('Unsupported part in $path');
    }
    for (final declaration in unit.declarations) {
      final keyword = switch (declaration) {
        ClassDeclaration d => d.classKeyword,
        EnumDeclaration d => d.enumKeyword,
        _ => null,
      };
      if (keyword == null) continue;
      final name = keyword.next!.lexeme;
      if (!names.remove(name)) continue;
      if (types.containsKey(name)) throw StateError('Duplicate type $name');
      types[name] = declaration;
      if (declaration is ClassDeclaration &&
          declaration.extendsClause != null) {
        bases.add(declaration.extendsClause!.superclass.toSource());
      }
    }
    if (names.isNotEmpty) {
      throw StateError('Missing or unsupported $names in $path');
    }
  }

  for (final directive in entry.directives) {
    if (directive is LibraryDirective) continue;
    if (directive is! ExportDirective ||
        directive.configurations.isNotEmpty ||
        directive.combinators.length != 1 ||
        directive.combinators.single is! ShowCombinator) {
      throw StateError('Expected an unconditional export with one show list');
    }
    final path = directive.uri.stringValue;
    if (path == null ||
        !RegExp(r'^src/([a-z0-9_]+/)*[a-z0-9_]+\.dart$').hasMatch(path)) {
      throw StateError('Expected a local src/ export');
    }
    final show = directive.combinators.single as ShowCombinator;
    collect(path, show.shownNames.map((id) => id.name).toSet());
  }
  if (types.isEmpty) throw StateError('Empty public API');
  // The inherited correlationId is visible on public response types, including
  // in their super parameters. The base itself is not exported.
  final inherited = bases.difference(types.keys.toSet());
  if (inherited.contains('KafkaResponse')) {
    collect('src/api/abstract/kafka_response.dart', {'KafkaResponse'});
  }
  final missing = bases.difference(types.keys.toSet());
  if (missing.isNotEmpty) throw StateError('Untracked base classes $missing');

  final result = StringBuffer();
  for (final name in types.keys.toList()..sort()) {
    final type = types[name]!;
    final header = <String>[];
    // The two pinned analyzers represent the class body differently. Use
    // paired tokens for the header and visit members through the shared API.
    for (var token = type.firstTokenAfterCommentAndMetadata;
        token.endGroup != type.endToken;
        token = token.next!) {
      if (token == type.endToken) throw StateError('Unsupported header $name');
      header.add(token.lexeme);
    }
    final inheritedOnly = inherited.contains(name);
    final visitor = _Members(name, inheritedOnly);
    type.accept(visitor);
    if (type is ClassDeclaration && !visitor.hasConstructor) {
      visitor.signatures.add('$name()');
    }
    if (inheritedOnly) result.write('inherited ');
    result.writeln(header.join(' '));
    if (visitor.constants.isNotEmpty) {
      result.writeln('  ${visitor.constants.join(', ')}');
    }
    for (final member in visitor.signatures..sort()) {
      result.writeln('  $member');
    }
  }
  return result.toString();
}

class _Members extends GeneralizingAstVisitor<void> {
  final String type;
  final bool inheritedOnly;
  final signatures = <String>[];
  final constants = <String>[];
  bool hasConstructor = false;

  _Members(this.type, this.inheritedOnly);

  @override
  void visitEnumConstantDeclaration(EnumConstantDeclaration node) {
    constants
        .add(node.toSource()); // Preserve indexes, even for private values.
  }

  @override
  void visitClassMember(ClassMember node) {
    if (node is ConstructorDeclaration) {
      hasConstructor = true;
      final name = node.name?.lexeme;
      if (name != null && name.startsWith('_')) return;
      signatures.add([
        if (node.constKeyword != null) 'const',
        if (node.factoryKeyword != null) 'factory',
        type + (name == null ? '' : '.$name') + node.parameters.toSource(),
      ].join(' '));
    } else if (node is FieldDeclaration) {
      if (inheritedOnly && node.isStatic) return;
      final fields = node.fields;
      if (fields.variables.every((v) => v.name.lexeme.startsWith('_'))) return;
      if (fields.type == null || fields.variables.length != 1) {
        throw StateError('Expected one explicitly typed public field on $type');
      }
      signatures.add(node.toSource());
    } else if (node is MethodDeclaration) {
      if (inheritedOnly && node.isStatic) return;
      final name = node.name.lexeme;
      if (name.startsWith('_')) return;
      if (node.returnType == null && !node.isSetter) {
        throw StateError('Expected an explicit return type on $type.$name');
      }
      signatures.add([
        if (node.isStatic) 'static',
        if (node.returnType != null) node.returnType!.toSource(),
        if (node.propertyKeyword != null) node.propertyKeyword!.lexeme,
        if (node.isOperator) 'operator',
        name +
            (node.typeParameters?.toSource() ?? '') +
            (node.parameters?.toSource() ?? ''),
      ].join(' '));
    } else {
      throw StateError('Unsupported member on $type');
    }
  }
}
