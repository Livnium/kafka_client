# Real Kafka qualification

Use the [native qualification workflow](https://github.com/Livnium/kafka_client/blob/main/.github/workflows/native-qualification.yml)
alongside [native CI](NATIVE_CI.md). Both run on Linux x64. The workflow uses
OpenJDK 21, independently pinned Apache Kafka 4.0.2 and the repository's
dependency locks for Dart 3.2.6 and 3.12.0. No publishing token, production
credentials or external Kafka service is required.

Pull requests and merge queues run the smoke and TLS boundary checks on both
SDKs. Manual dispatch and pushes of tags matching `v1.*` or `1.*` run the
entire table with one exception. The `v1.0.0` tag push omits `soak` and
`subscription` on both SDKs. The [four endurance runs](https://github.com/Livnium/kafka_client/actions/runs/49449687972)
passed on release candidate `6fc96c7`. Those results apply to that commit.
Each profile gets a fresh runner. The offsets job runs only on 3.12.0.
All other selected profiles run on both SDKs.

| Profile | Evidence required per SDK |
| --- | --- |
| `smoke` | Four plaintext cases, nine TLS and SASL/PLAIN cases and two secure checkpoint cases. Java produces records for Dart and consumes Dart records on both plaintext and SASL_SSL. The workflow separately runs the seven TLS boundary suites. |
| `checkpoints` | Seven manual offset and six subscription cases on plaintext, plus 20 cases on TLS and SASL_SSL. Dart and Java read each other's offsets and metadata across a broker restart. Tests cover earliest and latest positions around an append, partial commits, pause and cancellation. |
| `runtime` | Ten secure example cases across source and a compiled Linux executable, plus ten [mTLS](MTLS.md) cases with client certificates required. The 3.12.0 job also compiles the Java helpers from the [review archive](PAYLOAD_CHECK.md). |
| `failover` | Three replicated leader-loss and restart cases, one each over plaintext, verified TLS and SASL_SSL. |
| `faults` | Twelve transport fault cases across the three modes and two [combined subscription fault cases](SUBSCRIPTION_RELIABILITY.md) on a secured three-node cluster. |
| `soak` | Four operational recovery tests followed by 1,800 seconds of four-worker Produce and Fetch checks, including exact record and offset coverage. |
| `subscription` | A separate 1,800-second paced test with matching acknowledged, verified and delivered counts, verified bytes, settled counters and 29 verified stream replacements. |
| `offsets` | Transaction-boundary checks and stable-offset reads during coordinator migration with TLS and SASL_SSL. |

The Python runner checks exact executed counts, rejects skips and requires
successful fixture exits and cleanup evidence. It checks that all owned ports
can be rebound on loopback. The two sustained profiles keep a 768 MiB sampled
test-process RSS limit and stop below 2 GiB of free disk or 1 GiB of available
host memory. A partial run fails even when earlier tests passed. The runner
prepares the exact SDK's test harness before starting the deeper fixtures and
records its hash. The smoke profile preserves the shell fixtures' independent
Java checks. Setting `KAFKA_SECURE_CHECKPOINT_TESTS=1` adds the two checkpoint
cases to the secure fixture's default nine without overriding its command.

## Reproduce from a repository checkout

Use Linux x64, Bash, Python 3.10+, OpenSSL, the selected Dart SDK on `PATH`
and OpenJDK 21 on `PATH` with `JAVA_HOME` set. Download the official
[Kafka 4.0.2 binary archive](https://archive.apache.org/dist/kafka/4.0.2/kafka_2.13-4.0.2.tgz)
and verify its SHA-512 before extraction. The workflow pins the digest
recorded in the [distribution receipt](graceful_stop_qualification.json).
Set `KAFKA_HOME` to the extracted directory. The Python runner additionally
verifies the client JAR hash. A JAR check alone cannot establish archive
integrity.

Run in a clean checkout, once per SDK. Each profile owns its own local brokers.
Keep the profiles serial on a shared host. The smoke, fault and operational
fixtures use fixed loopback ports. Allow disk headroom for the full workload.

```sh
set -e
sdk=3.12.0 # repeat with 3.2.6
cp ".github/ci/dependencies/dart-$sdk.lock" pubspec.lock
dart pub get --enforce-lockfile
cmp ".github/ci/dependencies/dart-$sdk.lock" pubspec.lock
evidence=$(mktemp -d)
python3 tool/run_native_qualification.py smoke --output "$evidence/smoke.json"
bash tool/check_boundaries.sh tls
for profile in checkpoints runtime failover faults soak subscription; do
  python3 tool/run_native_qualification.py "$profile" --output "$evidence/$profile.json"
done
if [ "$sdk" = 3.12.0 ]; then
  python3 tool/run_native_qualification.py offsets --output "$evidence/offsets.json"
fi
```

Each `--output` path must be new. The runner writes a JSON receipt only after
all requested checks pass. It discards raw logs and private directories.
For a failure, the last printed fixture name identifies the underlying script
in `tool/run_native_qualification.py`. Run that fixture directly for local
diagnostics. Keep private data out of issues and CI artifacts. The runner
checks can also be tested without Kafka.

```sh
python3 -m unittest discover -s tool -p 'test_native_qualification.py'
```

## Release decision

Require **Required Kafka checks** and the ordinary native CI checks in the
repository's branch rules. Confirm a successful full manual run on the exact
candidate before tagging. The workflow uploads the successful JSON summaries
and boundary success markers for 30 days. The artifact names identify the
source revision, SDK and profile. Retain the selected receipts with the
release record. Repository rules, remote success and publishing authorization
must each be verified separately.

These single-host observations cover one broker version. The combined fault
test expects strict TLS defaults to terminate in the documented outage and
checks recovery with explicit opt-in settings. Neither that outcome nor a
single pair of sustained runs establishes transparent failover, independent
host resilience, capacity or long-term memory behavior. See
[native v1 scope](NATIVE_V1_SCOPE.md) for the remaining support decisions.
