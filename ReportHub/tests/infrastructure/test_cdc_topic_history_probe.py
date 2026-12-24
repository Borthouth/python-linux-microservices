"""Opt-in disposable real Kafka/ClickHouse topic-history integration probe."""

import base64
import os
from pathlib import Path
import secrets
import subprocess
import unittest
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = ROOT / "tests/docker-compose.cdc-topic-history-probe.yml"


@unittest.skipUnless(
    os.environ.get("REPORTHUB_CDC_TOPIC_HISTORY_PROBE") == "1",
    "Set REPORTHUB_CDC_TOPIC_HISTORY_PROBE=1 to run the disposable integration probe.",
)
class CdcTopicHistoryProbeTests(unittest.TestCase):
    def test_topic_history_with_real_kafka_and_clickhouse(self):
        docker = subprocess.run(
            ["docker", "info"], cwd=ROOT, capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(docker.returncode, 0, docker.stderr)
        app_image = subprocess.run(
            ["docker", "inspect", "--format", "{{.Image}}", "reporthub-app"],
            cwd=ROOT, capture_output=True, text=True, timeout=30,
        )
        self.assertEqual(app_image.returncode, 0, app_image.stderr)
        for image in ("apache/kafka:3.8.0", "clickhouse/clickhouse-server:latest"):
            result = subprocess.run(
                ["docker", "image", "inspect", image],
                cwd=ROOT, capture_output=True, text=True, timeout=30,
            )
            self.assertEqual(result.returncode, 0, f"Image unavailable: {image}")

        project = f"reporthub-history-probe-{uuid4().hex}"
        environment = os.environ.copy()
        environment.update({
            "HISTORY_PROBE_APP_IMAGE": app_image.stdout.strip(),
            "HISTORY_PROBE_CLICKHOUSE_PASSWORD": secrets.token_urlsafe(32),
            "HISTORY_PROBE_FIELD_KEY": base64.urlsafe_b64encode(os.urandom(32)).decode(),
        })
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
                cwd=ROOT, env=environment, capture_output=True, text=True, timeout=360,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            for marker in (
                "STABLE_HISTORY_CONSUMPTION_PASSED",
                "RESIZED_HISTORY_ACTIVE_REJECTED",
                "RESIZED_HISTORY_REBUILD_REJECTED",
            ):
                self.assertIn(marker, result.stdout)
            print(result.stdout, end="")
        finally:
            cleanup = subprocess.run(
                [*compose, "down", "--volumes", "--remove-orphans", "--timeout", "10"],
                cwd=ROOT, env=environment, capture_output=True, text=True, timeout=90,
            )
            self.assertEqual(cleanup.returncode, 0, cleanup.stdout + cleanup.stderr)


if __name__ == "__main__":
    unittest.main()
