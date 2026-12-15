"""Check the offline Dart pub file selection and optionally compare a tarball."""

import argparse
import gzip
import hashlib
import io
import os
from pathlib import Path
import posixpath
import re
import subprocess
import tarfile
import tempfile


ROOT = Path(__file__).resolve().parents[1]
ROOT_FILES = {
    "LICENSE", "NOTICE", "THIRD_PARTY_NOTICES.md", "README.md", "CHANGELOG.md",
    "analysis_options.yaml", "pubspec.yaml",
}
REQUIRED = ROOT_FILES | {
    "lib/kafka_client.dart", "lib/kafka_group.dart", "lib/kafka_protocol.dart",
    "example/kafka_client_example.dart", "example/kafka_client_secure_example.dart",
    "example/subscribe_example.dart", "example/checkpoint_example.dart",
    "tool/public_api.txt", "tool/check_public_api.dart",
    "tool/transaction_offset_probe/run.sh",
    "tool/transaction_offset_probe/OffsetFetchWireOracle.java",
    "tool/transaction_offset_probe/PendingTransactionalOffsetProbe.java",
    "tool/GroupMembershipOracle.java", "tool/GroupOffsetOracle.java",
    "tool/RecordBatchOracle.java", "test/fixtures/record_batch_java_4_0_2.json",
    "test/fixtures/group_membership_java.json",
    "test/support/offset_fetch_v7/manifest.json",
}
SUFFIXES = {
    "lib": {".dart"}, "example": {".dart"}, "test": {".dart", ".json", ".md"},
    "doc": {".md", ".json"}, "third_party_licenses": {".txt"},
    "tool": {".dart", ".java", ".sh", ".py", ".md"},
}
CHECKOUT_ONLY = {
    "tool/check_boundaries.sh", "tool/run_native_qualification.py",
    "tool/test_native_qualification.py", "tool/check_release_payload.py",
    "tool/test_release_payload.py",
}
APACHE_2 = "cfc7749b96f63bd31c3c42b5c471bf756814053e847c10f3eb003417bc523d30"
IMPORT = re.compile(r"""^\s*(?:import|export|part(?:\s+of)?)\s+['"]([^'"]+)['"]""", re.M)


def pub_paths(output):
    """Read the SDK's complete, uncolored dry-run tree or fail on format drift."""
    parents = []
    paths = set()
    in_tree = False
    for line in output.splitlines():
        if not in_tree:
            in_tree = line.startswith("Publishing kafka_client ")
            continue
        if line.startswith("Total compressed archive size:") and paths:
            return paths
        if not line:
            continue
        match = re.fullmatch(
            r"((?:│   |    )*)[├└]── ([a-zA-Z0-9_][a-zA-Z0-9_.-]*)( \([^()]+\))?", line)
        if not match:
            raise ValueError("unexpected filename or unsupported Dart pub tree format")
        indent, name, size = match.groups()
        depth = len(indent) // 4
        if depth > len(parents):
            raise ValueError("missing directory in pub tree")
        parents = parents[:depth]
        if size is None:
            parents.append(name)
            continue
        path = "/".join([*parents, name])
        if path in paths:
            raise ValueError(f"duplicate path in pub tree: {path}")
        paths.add(path)
    raise ValueError("missing or incomplete Dart pub file list")


def source_files():
    # Both SDKs enumerate paths without resolving packages in this mode.
    with tempfile.TemporaryDirectory() as home:
        result = subprocess.run(
            ["dart", "pub", "--no-color", "publish", "--dry-run", "--skip-validation"],
            cwd=ROOT, text=True, capture_output=True, check=True, timeout=90,
            env=dict(os.environ, HOME=home, PUB_CACHE=home, DART_SUPPRESS_ANALYTICS="true"),
        )
    files = {}
    for name in sorted(pub_paths(result.stdout)):
        path = ROOT / name
        if path.resolve() != path or not path.is_file():
            raise ValueError(f"expected a regular source file: {name}")
        files[name] = path.read_bytes()
    return files


def validate(files, version):
    missing = REQUIRED - files.keys()
    if missing:
        raise ValueError("missing files: " + ", ".join(sorted(missing)))
    if len({name.lower() for name in files}) != len(files):
        raise ValueError("case-insensitive filename collision")
    for name, data in files.items():
        parts = name.split("/")
        if (not all(re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9_.-]*", p) for p in parts)
                or (name not in REQUIRED and Path(name).suffix not in SUFFIXES.get(parts[0], set()))
                or name in CHECKOUT_ONLY
                or name.startswith(("doc/api/", "lib/src/utils/", "lib/src/exceptions/"))
                or Path(name).name in {
                    "experimental_types.dart", "api_keys.dart", "crc.dart",
                    "api9_offset_fetch_request.dart", "api9_offset_fetch_response.dart",
                    "api20_delete_topics_request.dart", "api20_delete_topics_response.dart",
                }):
            raise ValueError(f"unexpected package path: {name}")
        text = data.decode("utf-8")
        if (not text.strip() or "\0" in text or
                re.search(r"-----BEGIN [A-Z ]*PRIVATE KEY-----\s+[A-Za-z0-9+/=]{32}", text)
                or re.search(r"(?i)(?:^|/)(?:secrets?|credentials?|passwords?|tokens?)[.]", name)):
            raise ValueError(f"empty, binary, or possibly sensitive file: {name}")
        if name.endswith(".dart"):
            for uri in IMPORT.findall(text):
                if uri.startswith("dart:"):
                    continue
                if uri.startswith("package:kafka_client/"):
                    target = "lib/" + uri.split("/", 1)[1]
                elif uri.startswith("package:") and not name.startswith("lib/"):
                    continue
                else:
                    target = posixpath.normpath(posixpath.join(posixpath.dirname(name), uri))
                if target not in files or (name.startswith("lib/") and not target.startswith("lib/")):
                    raise ValueError(f"unresolved Dart source dependency in {name}: {uri}")
    if (hashlib.sha256(files["LICENSE"]).hexdigest() != APACHE_2
            or b"Copyright Livnium." not in files["NOTICE"]):
        raise ValueError("check Apache license and Livnium attribution")
    notices = re.findall(r"`(third_party_licenses/[^\s`]+\.txt)`",
                         files["THIRD_PARTY_NOTICES.md"].decode())
    if not notices or set(notices) != {n for n in files if n.startswith("third_party_licenses/")}:
        raise ValueError("third-party license inventory mismatch")
    pubspec = files["pubspec.yaml"].decode()
    changelog = files["CHANGELOG.md"].decode()
    if (re.findall(r"^name: (\S+)", pubspec, re.M) != ["kafka_client"]
            or re.findall(r"^version: (\S+)", pubspec, re.M) != [version]
            or not re.match(r"## " + re.escape(version) + r"(?:\s|$)", changelog)):
        raise ValueError("check package name, candidate version and first changelog entry")


def compare_archive(path, files):
    """Verify names and bytes without extracting any archive entries."""
    pending = files.copy()
    with gzip.open(path) as stream, tarfile.open(fileobj=stream, mode="r:") as archive:
        for entry in archive:
            data = pending.pop(entry.name, None)
            if (data is None or entry.type not in (tarfile.REGTYPE, tarfile.AREGTYPE)
                    or entry.mode & 0o7000 or entry.size != len(data)
                    or archive.extractfile(entry).read() != data):
                raise ValueError(f"unexpected, duplicate or changed archive entry: {entry.name!r}")
        # tarfile stops at the first empty block. Check the gzip trailer and
        # reject any second payload hidden behind the tar terminator.
        stream.seek(archive.offset)
        padding = stream.read(2 * tarfile.RECORDSIZE)
        if len(padding) < 2 * tarfile.BLOCKSIZE or any(padding) or stream.read(1):
            raise ValueError("invalid tar terminator or trailing content")
    if pending:
        raise ValueError("archive missing: " + ", ".join(sorted(pending)))


def write_archive(path, files):
    """Write a reproducible local review copy with no owner or timestamp metadata."""
    with path.open("xb") as raw, gzip.GzipFile(filename="", mode="wb", fileobj=raw, mtime=0) as gz:
        with tarfile.open(fileobj=gz, mode="w") as archive:
            for name, data in sorted(files.items()):
                entry = tarfile.TarInfo(name)
                entry.size = len(data)
                entry.mode = 0o755 if name.endswith(".sh") else 0o644
                archive.addfile(entry, io.BytesIO(data))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True, help="expected package version")
    action = parser.add_mutually_exclusive_group()
    action.add_argument("--archive", type=Path, help="compare an existing tar.gz")
    action.add_argument("--write-archive", type=Path, help="write a new tar.gz for review")
    args = parser.parse_args()
    try:
        files = source_files()
        validate(files, args.version)
        if args.write_archive:
            write_archive(args.write_archive, files)
        path = args.archive or args.write_archive
        if path:
            compare_archive(path, files)
            print("Archive SHA-256", hashlib.sha256(path.read_bytes()).hexdigest())
        print(f"Offline payload check passed for kafka_client {args.version} ({len(files)} files).")
    except (ValueError, OSError, EOFError, tarfile.TarError, subprocess.SubprocessError) as error:
        parser.exit(1, f"Payload check failed: {error}\n")


if __name__ == "__main__":
    main()
