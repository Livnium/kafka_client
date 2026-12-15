# Offline package review

Run from a clean [repository checkout](https://github.com/Livnium/kafka_client)
on Linux with Python 3 and Dart 3.2.6 or 3.12.0 on `PATH`. The payload checker,
qualification and boundary runners, and their Python tests are checkout-only.
The published package omits these files and the CI dependency snapshots.
Supply the expected version independently of the pubspec.

```sh
python3 tool/check_release_payload.py --version 1.0.0-rc.1
```

The checker uses `dart pub --no-color publish --dry-run --skip-validation`
only to enumerate the paths selected by the installed SDK, including its
`.pubignore` rules. This mode skips dependency resolution and all ordinary
pub validators. It uses a temporary home and cache, needs no credentials, and
uploads nothing. An unrecognized or incomplete listing fails the check.

The local checks compare the changelog and package version, verify the Apache
license, attribution and third-party notice inventory, and check for required
Dart entrypoints, examples, fixtures and Java probe sources. They also check
direct Dart imports, exports and parts against the selected paths. The checker
rejects unexpected file types, legacy source paths, links and some common
credential artifacts. Review every shipped path and run the analyzer separately.

## Inspect a review archive

```sh
review=$(mktemp -d)
archive="$review/kafka_client-1.0.0-rc.1.tar.gz"
python3 tool/check_release_payload.py --version 1.0.0-rc.1 --write-archive "$archive"
tar -tzf "$archive"
python3 tool/check_release_payload.py --version 1.0.0-rc.1 --archive "$archive"
```

`--write-archive` creates a new local copy from the selected files and checks it
again. `--archive` compares a flat-root tar.gz against the current source by
path and contents without extracting it. It requires one regular entry per file
and rejects extra entries, duplicates and content changes. Both commands print
the archive SHA-256. The review copy normalizes timestamps, permissions and
ownership, so the SDK's eventual upload can have a different compressed hash.

Complete the remaining [release checks](RELEASING.md), including validation
by pub, final path review, and explicit authorization before publication.
