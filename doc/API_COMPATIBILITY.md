# Native client API compatibility

[The baseline](../tool/public_api.txt) records the v1 declarations
exported by [kafka_client.dart](../lib/kafka_client.dart). It includes declared
parameter defaults, nullability, constructors, fields, getters, setters, methods
and enum order. The inherited `KafkaResponse` section covers the base used for
`super.correlationId`. It does not add an export. The check also flags edits
to `KafkaClient.send` because the method is on the core class. That raw API,
`kafka_protocol.dart` and `kafka_group.dart` remain experimental.

Run these checks at the package root with dependencies resolved for the
selected SDK as described in [native CI](NATIVE_CI.md).

```sh
dart tool/check_public_api.dart
dart test tool/public_api_test.dart
```

Any declaration change, including an addition, requires review. Restore
unintentional changes. For an intentional change, assess existing callers and
implementers, default behavior, versioning and migration guidance. Regenerate
the baseline only for reviewed changes and check the diff on both pinned SDKs.

```sh
dart tool/check_public_api.dart --update
git diff -- tool/public_api.txt
```

The tool parses explicit local `show` exports with the development analyzer.
Unsupported export layouts fail the check. It compares source declarations
without resolving imports, evaluating constants or checking method bodies.
A positional parameter rename can trigger review even when calls still compile.
A behavioral change can pass this check. Keep analyzer, consumer examples,
regressions and real-broker tests in the [release gates](NATIVE_V1_SCOPE.md).

## Batch subscription compatibility in 1.1.0

Existing `subscribe` calls keep their signature, defaults and per-record
delivery. To opt into `subscribeBatches`, process `batch.records` and save
`batch.nextOffset` after the full list succeeds. Classes that directly
implement `KafkaClient` must implement the new method or regenerate their
mocks. Subclasses inherit it.
