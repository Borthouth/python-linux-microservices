"""Opt-in disposable ClickHouse writer-identity fencing probe."""

import os
from pathlib import Path
import secrets
import subprocess
import unittest
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = ROOT / "tests/docker-compose.cdc-writer-fence-probe.yml"


@unittest.skipUnless(
    os.environ.get("REPORTHUB_CDC_WRITER_FENCE_PROBE") == "1",
    "Set REPORTHUB_CDC_WRITER_FENCE_PROBE=1 for the disposable ClickHouse probe.",
)
class CdcWriterFencingProbeTests(unittest.TestCase):
    def test_revocation_and_inflight_insert(self):
        project = f"reporthub-writer-fence-{uuid4().hex}"
        environment = os.environ.copy()
        environment["CDC_FENCE_PROBE_PASSWORD"] = secrets.token_urlsafe(32)
        environment["CDC_FENCE_PROBE_APP_IMAGE"] = "reporthub-app:latest"
        compose = [
            "docker", "compose", "--env-file", "/dev/null", "--project-name", project,
            "--file", str(COMPOSE_FILE),
        ]
        try:
            result = subprocess.run(
                [
                    *compose, "up", "--pull", "never", "--no-build",
                    "--abort-on-container-exit", "--exit-code-from", "probe",
                    "--attach", "probe",
                ],
                cwd=ROOT, env=environment, capture_output=True, text=True, timeout=180,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            for marker in (
                "REVOKE_REJECTS_PROXY_HELD_AND_EXISTING_SESSION",
                "REVOKE_REJECTS_TEST_ACTIVE_INSERT",
                "KILL_STOPS_TEST_INSERT_NEW_IDENTITY_WRITES",
                "STREAMING_INSERT_REVOKE_RESULT",
                "KILLED_STREAMING_INSERT_LEFT_ROWS",
                "DISTINCT_STAGES_ISOLATE_PARTIAL_AND_DELAYED_INSERTS",
                "DELAYED_EXCHANGE_REPLACED_LIVE_DESPITE_DISTINCT_STAGE",
            ):
                self.assertIn(marker, result.stdout)
            print(result.stdout, end="")
        finally:
            cleanup = subprocess.run(
                [*compose, "down", "--volumes", "--remove-orphans", "--timeout", "10"],
                cwd=ROOT, env=environment, capture_output=True, text=True, timeout=90,
            )
            self.assertEqual(cleanup.returncode, 0, cleanup.stdout + cleanup.stderr)
