#!/usr/bin/env bash
# Run the repository's exact TLS matrices or the Kafka 4.0.2 offset gates.
# Use the SDK-specific CI lock and a verified Kafka distribution for offsets.
set -euo pipefail
umask 077
cd "$(dirname "$0")/.."
if [[ "$#" != 1 || ( "$1" != tls && "$1" != offsets ) ]]; then
  echo "Usage: bash tool/check_boundaries.sh tls|offsets" >&2
  exit 2
fi
if [[ "$1" == offsets ]]; then
  exec python3 tool/run_native_qualification.py offsets
fi
dart_bin="${DART:-dart}"
sdk="$("$dart_bin" --version 2>&1 | awk '/Dart SDK version:/ {print $4}')"
cmp ".github/ci/dependencies/dart-${sdk}.lock" pubspec.lock
# Ask pub to build or refresh package:test before starting the guarded fixture.
# This avoids resolving dependencies under the test-process RSS guard.
"$dart_bin" test --help >/dev/null
snapshot=".dart_tool/pub/bin/test/test.dart-$sdk.snapshot"
sha256sum "$snapshot" .dart_tool/package_config.json
runner=("$dart_bin" --disable-dart-dev --packages=.dart_tool/package_config.json "$snapshot")

for suite in bootstrap_tls_fallback tls_fetch_recovery group_offsets_tls_boundary \
    group_stable_positions_tls group_unstable_positions_tls group_tls_fetch_recovery \
    group_coordinator_recovery_tls; do
  # Each runner checks its exact allowlist, skipped tests, RSS and cleanup.
  python3 "tool/run_${suite}_integration.py" -- "${runner[@]}" \
    "test/${suite}_integration_test.dart" --concurrency=1 --reporter=json
done
