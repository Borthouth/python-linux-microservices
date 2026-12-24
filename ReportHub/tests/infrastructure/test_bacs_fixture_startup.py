import gzip
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "tests/start_test_bacs.sh"


class BacsFixtureStartupTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        root = Path(self.temp.name)
        self.private = root / "private"
        self.private.mkdir()
        binary = root / "bin"
        binary.mkdir()
        docker = binary / "docker"
        docker.write_text("""#!/bin/bash
printf '%s\\n' "$*" >> "$FAKE_DOCKER_LOG"
case "$1 $2" in
    "info ") exit 0;;
    "inspect reporthub-bacs-import-lock") [ "$FAKE_BACS_LOCK" = 1 ];;
    "inspect reporthub-bacs-mysql-test") [ "$FAKE_BACS_CONTAINER" = 1 ];;
    "inspect --format") echo true;;
    "volume inspect") [ "$FAKE_BACS_VOLUME" = 1 ];;
    "compose -f") exit 0;;
    "run --rm") [ "$FAKE_BACS_MARKER" = 1 ];;
    "ps --format") if [ "$FAKE_BACS_ACTIVE" = 1 ]; then echo reporthub-app; fi;;
    "create --name"|"update --restart=no"|"update --restart=unless-stopped"|"network disconnect"|"network connect"|"rm reporthub-bacs-import-lock") exit 0;;
    "exec -i") if [[ "$*" == *"reporthub_bacs"* ]]; then echo 208; else cat >/dev/null; fi;;
    "exec reporthub-bacs-mysql-test")
        if [ "$3" = test ]; then [ "$FAKE_BACS_MARKER" = 1 ]; else exit 0; fi;;
    *) exit 1;;
esac
""")
        docker.chmod(0o755)
        self.log = root / "docker.log"
        self.environment = {
            **os.environ,
            "PATH": f"{binary}:{os.environ['PATH']}",
            "BACS_TEST_DIR": str(self.private),
            "FAKE_DOCKER_LOG": str(self.log),
            "FAKE_BACS_LOCK": "0",
            "FAKE_BACS_CONTAINER": "0",
            "FAKE_BACS_VOLUME": "0",
            "FAKE_BACS_MARKER": "0",
            "FAKE_BACS_ACTIVE": "0",
        }

    def credentials(self):
        (self.private / "mysql-root-password").write_text("test-only")
        (self.private / "mysql-reader-password").write_text("test-only")

    def run_script(self, *args):
        return subprocess.run(
            ["bash", str(SCRIPT), *args], cwd=ROOT, env=self.environment,
            capture_output=True, text=True, timeout=10,
        )

    def prepare_reload(self, compressed=None):
        self.credentials()
        self.environment.update(FAKE_BACS_VOLUME="1", FAKE_BACS_MARKER="1")
        dump = compressed if compressed is not None else gzip.compress(b"test dump")
        (self.private / "bacsactive.sql.gz").write_bytes(dump)
        digest = hashlib.sha256(dump).hexdigest()
        (self.private / "bacsactive.sql.gz.sha256").write_text(f"{digest}  bacsactive.sql.gz\n")

    def test_missing_fixture_skips_without_creating_data(self):
        result = self.run_script("start")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("skipping", result.stdout)
        self.assertNotIn("compose", self.log.read_text())

    def test_existing_credentials_without_volume_are_an_error(self):
        self.credentials()
        result = self.run_script("start")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("volume is missing", result.stderr)
        self.assertNotIn("compose", self.log.read_text())

    def test_existing_volume_without_credentials_is_an_error(self):
        self.environment["FAKE_BACS_VOLUME"] = "1"
        result = self.run_script("start")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("credentials are missing", result.stderr)
        self.assertNotIn("compose", self.log.read_text())

    def test_incomplete_import_fails_without_reimporting(self):
        self.credentials()
        self.environment["FAKE_BACS_VOLUME"] = "1"
        result = self.run_script("start")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("incomplete", result.stderr)
        self.assertNotIn("mysql --binary-mode", self.log.read_text())
        self.assertNotIn("compose", self.log.read_text())

    def test_completed_fixture_starts(self):
        self.credentials()
        self.environment.update(FAKE_BACS_VOLUME="1", FAKE_BACS_MARKER="1")
        result = self.run_script("start")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("is ready", result.stdout)
        self.assertIn("up -d --no-deps bacs-mysql-test", self.log.read_text())

    def test_import_lock_blocks_start(self):
        self.environment["FAKE_BACS_LOCK"] = "1"
        result = self.run_script("start")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("import is in progress", result.stderr)
        self.assertNotIn("compose", self.log.read_text())

    def test_stop_only_targets_existing_bacs_container(self):
        self.environment["FAKE_BACS_CONTAINER"] = "1"
        result = self.run_script("stop")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("stop bacs-mysql-test", self.log.read_text())

    def test_reload_requires_explicit_confirmation(self):
        result = self.run_script("reload")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("--confirm-reload", result.stderr)
        self.assertNotIn("create --name", self.log.read_text())

    def test_reload_refuses_changed_dump(self):
        self.prepare_reload()
        (self.private / "bacsactive.sql.gz").write_bytes(b"modified")
        result = self.run_script("reload", "--confirm-reload")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("does not match", result.stderr)
        commands = self.log.read_text()
        self.assertNotIn("network disconnect", commands)
        self.assertNotIn("DROP DATABASE", commands)
        self.assertIn("rm reporthub-bacs-import-lock", commands)

    def test_reload_refuses_running_reporthub(self):
        self.prepare_reload()
        self.environment["FAKE_BACS_ACTIVE"] = "1"
        result = self.run_script("reload", "--confirm-reload")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("Stop ReportHub", result.stderr)
        commands = self.log.read_text()
        self.assertNotIn("network disconnect", commands)
        self.assertNotIn("DROP DATABASE", commands)
        self.assertIn("rm reporthub-bacs-import-lock", commands)

    def test_reload_disconnects_imports_and_reconnects(self):
        self.prepare_reload()
        result = self.run_script("reload", "--confirm-reload")
        self.assertEqual(result.returncode, 0, result.stderr)
        commands = self.log.read_text()
        self.assertLess(commands.index("network disconnect"), commands.index("DROP DATABASE"))
        self.assertLess(commands.index("DROP DATABASE"), commands.index("network connect"))
        self.assertIn("208 tables", result.stdout)

    def test_failed_reload_does_not_reconnect_or_mark_complete(self):
        self.prepare_reload(compressed=b"not gzip")
        result = self.run_script("reload", "--confirm-reload")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("fixture remains isolated", result.stderr)
        commands = self.log.read_text()
        self.assertIn("network disconnect", commands)
        self.assertNotIn("network connect", commands)
        self.assertNotIn(" touch ", commands)
