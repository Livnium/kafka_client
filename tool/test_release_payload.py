"""Offline regressions for the candidate file selection and archive checks."""

import gzip
import io
from pathlib import Path
import tarfile
import tempfile
import unittest

import check_release_payload as payload


class ReleasePayloadTest(unittest.TestCase):
    def setUp(self):
        self.version = "1.0.0-rc.1"
        self.files = {name: b"fixture\n" for name in payload.REQUIRED}
        for name in ("LICENSE", "NOTICE", "THIRD_PARTY_NOTICES.md"):
            self.files[name] = (payload.ROOT / name).read_bytes()
        for path in (payload.ROOT / "third_party_licenses").glob("*.txt"):
            self.files[f"third_party_licenses/{path.name}"] = path.read_bytes()
        self.files["pubspec.yaml"] = f"name: kafka_client\nversion: {self.version}\n".encode()
        self.files["CHANGELOG.md"] = f"## {self.version} (candidate)\n".encode()
        self.files["lib/kafka_client.dart"] = b"export 'src/a.dart' show A;"
        self.files["lib/src/a.dart"] = b"class A {}"
        self.files["example/subscribe_example.dart"] = (
            b"import 'package:kafka_client/kafka_client.dart';")

    def test_dry_run_paths_follow_tree_depth(self):
        output = """Publishing kafka_client 1.0.0-rc.1 to https://pub.dev:
├── lib
│   ├── src
│   │   └── a.dart (<1 KB)
│   └── kafka_client.dart (2 KB)
└── pubspec.yaml (<1 KB)

Total compressed archive size: 3 KB."""
        self.assertEqual(payload.pub_paths(output), {
            "lib/src/a.dart", "lib/kafka_client.dart", "pubspec.yaml"})
        for bad in (output.split("Total")[0], output.replace("├── lib\n", ""),
                    output.replace("src", "../unsafe"), output.replace("│", "?")):
            with self.assertRaises(ValueError):
                payload.pub_paths(bad)

    def test_required_legal_files_and_dependencies(self):
        payload.validate(self.files, self.version)
        for name in ("lib/src/a.dart", "LICENSE", "NOTICE", "tool/public_api.txt",
                     "third_party_licenses/kafka-4.0.2-NOTICE.txt",
                     "tool/transaction_offset_probe/OffsetFetchWireOracle.java",
                     "tool/transaction_offset_probe/PendingTransactionalOffsetProbe.java"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                payload.validate({p: data for p, data in self.files.items() if p != name},
                                 self.version)

    def test_unwanted_paths_and_invalid_content(self):
        for name in ("verification/debug.md", "tool/secrets.md", "lib/.hidden.dart",
                     "lib/../foo.dart", "doc/api/index.md", "test/client.jks", "pubspec.lock",
                     "tool/check_boundaries.sh", "tool/run_native_qualification.py",
                     "tool/check_release_payload.py", "tool/test_release_payload.py",
                     "lib/src/codec/experimental_types.dart", "lib/src/utils/legacy.dart"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                payload.validate({**self.files, name: b"test"}, self.version)
        for name, bad in [
                ("CHANGELOG.md", b"## 1.0.0-rc.10"),
                ("pubspec.yaml", b"name: kafka_client\nversion: 1.0.0\n"),
                ("LICENSE", b"damaged"),
                ("doc/notes.md", b"-----BEGIN RSA PRIVATE KEY-----\n" + b"A" * 64),
                ("doc/notes.md", b"\x00\x01"),
                ("lib/src/a.dart", b"import 'package:external/dependency.dart';"),
                ("lib/src/a.dart", b"import '../../example/subscribe_example.dart';"),
                ("lib/src/a.dart", b"part 'missing.dart';")]:
            with self.subTest(name=name), self.assertRaises(ValueError):
                payload.validate({**self.files, name: bad}, self.version)

    def test_roundtrip_detects_modified_missing_and_extra_bytes(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "candidate.tar.gz"
            payload.write_archive(path, self.files)
            payload.compare_archive(path, self.files)
            with self.assertRaises(FileExistsError):
                payload.write_archive(path, self.files)
            for expected in [{**self.files, "NOTICE": b"other"},
                             {**self.files, "new.dart": b"new"}, {}]:
                with self.assertRaises(ValueError):
                    payload.compare_archive(path, expected)
            with path.open("ab") as stream:
                stream.write(gzip.compress(b"trailing content"))
            with self.assertRaisesRegex(ValueError, "trailing"):
                payload.compare_archive(path, self.files)

    def test_duplicate_entries_and_links_rejected_without_extraction(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "bad.tar.gz"
            for kind in (tarfile.REGTYPE, tarfile.SYMTYPE, tarfile.LNKTYPE):
                with tarfile.open(path, "w:gz") as archive:
                    entry = tarfile.TarInfo("NOTICE")
                    entry.type = kind
                    entry.size = 1
                    archive.addfile(entry, io.BytesIO(b"x"))
                    if kind == tarfile.REGTYPE:
                        archive.addfile(entry, io.BytesIO(b"x"))
                with self.assertRaises(ValueError):
                    payload.compare_archive(path, {"NOTICE": b"x"})


if __name__ == "__main__":
    unittest.main()
