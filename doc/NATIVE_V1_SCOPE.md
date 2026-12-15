# Native v1 scope and release gates

**Version 1.0.0** supports native Dart on Linux x64 with Kafka 4.0.2.
Use this document for the compatibility decisions and the
[qualification guide](NATIVE_QUALIFICATION.md) for the runnable checks.

## Stable v1 contract

| Area | Supported in 1.0.0 |
| --- | --- |
| Runtime | Dart VM on Linux x64. Test Dart 3.2.6 and 3.12.0. Keep the SDK constraint `^3.2.6`. |
| Broker | Apache Kafka 4.0.2. The local release jobs use disposable single-node and replicated three-node fixtures. |
| Public API | High-level `kafka_client.dart` methods and their record, result, error and configuration types. Check the [API baseline](API_COMPATIBILITY.md) on both SDKs. |
| Reads | Explicit partitions, uncompressed magic-2 records, read-uncommitted Fetch, earliest/latest lookups and single-listener subscriptions with application-owned positions. |
| Writes | One Produce attempt after routing, default `acks=1`. A missing response can leave a write uncertain. No automatic replay. |
| Checkpoints | Manual broker-stored next offsets with an application-coordinated single writer. Stable reads and bounded unstable-offset retries require separate opt-ins. A partial or unknown commit is visible to the caller. |
| Security | Plaintext on trusted networks or verified server TLS. SASL PLAIN requires TLS. A failed handshake ends discovery by default, including when the first listener accepts TCP and then closes. |
| Timeouts and shutdown | Per-phase deadlines. The stable-offset retry policy has its own overall deadline. Canceling a subscription stops new Fetch work and awaits the current Fetch. Await intended writes before closing. |

The raw `send` interface and additional declarations in `kafka_protocol.dart`
and `kafka_group.dart` remain experimental. Their signatures can change.
Consumer-group callbacks and external effects remain application-owned.
Keep client identities, TLS bootstrap fallback and TLS Fetch recovery opt-in
and experimental. A replacement endpoint must pass the same strict trust and
hostname checks. The default fail-fast outcome is part of the contract.
See [the TLS limit](TLS_BOOTSTRAP_LIMIT.md), [subscription recovery](SUBSCRIPTION_RELIABILITY.md)
and [the reliability contract](RELIABILITY_CONTRACT.md).

The [six-version results](BROKER_QUALIFICATION.md) and
[later observations](QUALIFICATION_OBSERVATIONS.md) are historical evidence.
A wider broker, platform or availability claim requires its own qualification.
Local process and proxy tests share one host. There is no guarantee of
cross-host resilience, throughput, permanent delivery, automatic recovery
from every fault or exactly-once side effects.

## Release verification checklist

Run these checks on the exact revision selected for release. Preserve the
results and exclusions with that revision. Changing package metadata creates
a new candidate and calls for a fresh payload check.

- [ ] Confirm the target and API contract above. Review the public diff, wire
  defaults, compatibility notes and the implications of opt-in policies.
- [ ] Freeze the source, SDK locks and verified Kafka distribution. Record all
  identities and retain the [native CI](NATIVE_CI.md) results, including the
  external cases skipped in the ordinary suite.
- [ ] Pass the full [Kafka workflow](NATIVE_QUALIFICATION.md) on the selected
  revision, including Java interoperability, failure recovery, offset visibility,
  exact test counts and fixture cleanup. Keep the expected terminal TLS result
  separate from explicit recovery.
- [ ] Verify both 30-minute profiles on both SDKs. Require correct record and
  offset coverage and settled counters. Repeat when changing runtime or
  workload assumptions. Keep the [earlier guard stops](V1_READINESS.md)
  visible alongside any later successes.
- [ ] Run the secure example from source and native binaries for each selected
  SDK. Validate trust, hostname and credential rejection. Additional runtime
  forms or independent hosts require separate tests before including them.
- [ ] Confirm repository enforcement and retain the remote CI results.
  [Review the archive](PAYLOAD_CHECK.md), documentation and license notices,
  then complete the [release checklist](RELEASING.md) before publication.

## Deferred features, not mandatory additions for the boundary above

Browser transport, Flutter Web and a WebSocket gateway are deferred. No web
prototype results count as native qualification or permission to ship web APIs.

Compression, SCRAM/OAuth/Kerberos/reauthentication, idempotent production,
transactions/exactly-once workflows, read-committed consumption, automatic
out-of-range reset, automatic partition discovery, KIP-848 membership,
general automatic group recovery and application-effect fencing are not provided.
They become release blockers only if deliberately added to the approved scope.
Their absence must remain clear to users.

Explicit [ListOffsets](LIST_OFFSETS.md) and opt-in managed
[missing-position resolution](GROUP_MISSING_OFFSETS.md) are implemented in source.
Neither changes default fallback behavior. Their separate plaintext 4.0.2/4.4.0
probes qualify only the exact source and scenarios in the
[additional observations](QUALIFICATION_OBSERVATIONS.md), not secure/failover behavior.

Optional native [client certificate identities](MTLS.md) are implemented in
source. They preserve independent server trust and every existing recovery
policy. This is separate from the historical server-only TLS/SASL matrix, and
does not establish packaged mobile support or general certificate rotation.
The [source-specific mTLS observations](MTLS.md#later-exact-source-checks-on-2026-11-04-kafka-440)
record ten Kafka 4.4.0 cases per SDK at `1199abd` on Linux/Dart 3.2.6 and 3.12.0.
They do not carry the older 4.0.2/`81761d2` results to this newer source or close
production-PKI, failover or endurance gates.

Separate opt-in [graceful consumer stop](GROUP_CONSUMER.md#separate-opt-in-graceful-stop)
is implemented in source. Its fixed grace deadline does not bound arbitrary
application work or actual closure. The [source-specific checks](GROUP_GRACEFUL_STOP_QUALIFICATION.md)
do not broaden broker/version, mobile, failover or production-readiness claims.
They separately record 24 Kafka 4.4.0 cases at `46c6355` across Dart 3.2.6/3.12.0
and plaintext/server-authenticated TLS/SASL_SSL PLAIN, one broker/partition.
This is distinct from `693f509`/4.0.2 and does not qualify mTLS-plus-grace or
broader failure/load scenarios.
Later [combined copied-adapter observations](GROUP_GRACEFUL_MTLS_QUALIFICATION.md)
at `b188ec5` cover 32 PEM mTLS-plus-grace cases on Kafka 4.0.2/4.4.0 and both
SDKs, one broker/partition. They do not qualify PKCS12-plus-grace, production
PKI lifecycle, failover or endurance, or make the stock grace fixture mTLS-aware.

Strict-default TLS termination during some failover sequences is a documented
availability limit, not a claim that transparent failover passed. Default-off
bootstrap/Fetch/coordinator recovery policies have narrower, separate contracts.
Version 1.0.0 keeps these policies explicit and tests terminal and recovered outcomes separately.

## Optional codec experiment

A future benchmark could compare a 256-entry byte lookup table with the
current bitwise operations for extracting VarInt payload bits and checking
the continuation bit. No release depends on this experiment.
