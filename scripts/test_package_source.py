import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path


class SourceArchiveTest(unittest.TestCase):
    def setUp(self):
        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        self.root = Path(workspace.name)
        for name in (
            "Cargo.lock",
            "README.md",
            "src/lib.rs",
            ".config/nextest.toml",
            "third_party/openraft/LICENSE-APACHE",
            "third_party/openraft/LICENSE-MIT",
            "third_party/openraft/README.md",
        ):
            path = self.root / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(name)
        (self.root / "Cargo.toml").write_text(
            '[package]\nname = "fixture"\nversion = "0.1.0"\n'
        )
        script = self.root / "scripts/package-source.py"
        script.parent.mkdir()
        shutil.copyfile(Path(__file__).with_name("package-source.py"), script)
        self.script = script
        self.archive = self.root / "package.tar.gz"

    def package(self, output):
        return subprocess.run(
            [sys.executable, str(self.script), str(output)],
            capture_output=True,
            text=True,
            check=False,
        )

    def test_archive_is_stable_across_file_modes_and_skips_non_source_files(self):
        self.assertEqual(self.package(self.archive).returncode, 0)
        first = self.archive.read_bytes()
        (self.root / "src/lib.rs").chmod(0o600)
        (self.root / "src/notes.txt").write_text("local notes")
        self.assertEqual(self.package(self.archive).returncode, 0)
        self.assertEqual(first, self.archive.read_bytes())
        with tarfile.open(self.archive) as archive:
            self.assertNotIn("fixture-0.1.0/src/notes.txt", archive.getnames())
            self.assertEqual(archive.getmember("fixture-0.1.0/src/lib.rs").mode, 0o644)

    def test_input_collision_and_symlink_do_not_damage_the_inputs_or_archive(self):
        lock = self.root / "Cargo.lock"
        content = lock.read_bytes()
        self.assertNotEqual(self.package(lock).returncode, 0)
        self.assertEqual(content, lock.read_bytes())

        self.assertEqual(self.package(self.archive).returncode, 0)
        prior = self.archive.read_bytes()
        (self.root / "src/linked.rs").symlink_to(lock)
        self.assertNotEqual(self.package(self.archive).returncode, 0)
        self.assertEqual(prior, self.archive.read_bytes())


if __name__ == "__main__":
    unittest.main()
