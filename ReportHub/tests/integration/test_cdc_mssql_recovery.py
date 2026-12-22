import base64
import os
from pathlib import Path
import secrets
import subprocess
import unittest
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]


@unittest.skipUnless(
    os.environ.get("REPORTHUB_CDC_MSSQL_RECOVERY_TEST") == "1",
    "Set REPORTHUB_CDC_MSSQL_RECOVERY_TEST=1 for the disposable recovery test.",
)
class CdcMssqlRecoveryTests(unittest.TestCase):
    def test_expired_history_recovery(self):
        environment = os.environ.copy()
        environment.update({
            "CLEANUP_TEST_PASSWORD": "Ab1!" + secrets.token_urlsafe(28),
            "CLEANUP_TEST_CLICKHOUSE_PASSWORD": secrets.token_urlsafe(32),
            "CLEANUP_TEST_FIELD_KEY": base64.urlsafe_b64encode(os.urandom(32)).decode(),
        })
        compose = [
            "docker", "compose", "--env-file", "/dev/null",
            "-p", f"reporthub-mssql-recovery-{uuid4().hex}",
            "-f", "tests/docker-compose.cdc-cleanup.yml",
            "-f", "tests/docker-compose.cdc-mssql-recovery.yml",
        ]
        try:
            result = subprocess.run(
                [
                    *compose, "up", "--pull", "never", "--no-build",
                    "--abort-on-container-exit", "--exit-code-from", "probe",
                    "--attach", "probe",
                ],
                cwd=ROOT, env=environment, capture_output=True, text=True, timeout=600,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("MSSQL_CDC_RECOVERY_PASSED", result.stdout)
            print(result.stdout, end="")
        finally:
            cleanup = subprocess.run(
                [*compose, "down", "--volumes", "--remove-orphans", "--timeout", "10"],
                cwd=ROOT, env=environment, capture_output=True, text=True, timeout=90,
            )
            self.assertEqual(cleanup.returncode, 0, cleanup.stdout + cleanup.stderr)
