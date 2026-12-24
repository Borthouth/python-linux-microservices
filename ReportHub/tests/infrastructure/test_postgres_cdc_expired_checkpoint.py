import base64
import os
from pathlib import Path
import secrets
import subprocess
import unittest
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = ROOT / "tests/docker-compose.postgres-cdc-expired-checkpoint.yml"


@unittest.skipUnless(
    os.environ.get("REPORTHUB_POSTGRES_CDC_EXPIRED_CHECKPOINT_TEST") == "1",
    "Set REPORTHUB_POSTGRES_CDC_EXPIRED_CHECKPOINT_TEST=1 for the isolated PostgreSQL Debezium probe.",
)
class PostgresCdcExpiredCheckpointIntegrationTests(unittest.TestCase):
    def test_real_postgres_snapshot_expired_checkpoint(self):
        docker = subprocess.run(
            ["docker", "version", "--format", "{{.Server.Version}}"],
            cwd=ROOT, capture_output=True, text=True, timeout=30,
        )
        if docker.returncode:
            self.skipTest("Docker is not available.")

        app_image = subprocess.run(
            ["docker", "inspect", "--format", "{{.Image}}", "reporthub-app"],
            cwd=ROOT, capture_output=True, text=True, timeout=30,
        )
        if app_image.returncode:
            self.skipTest("The existing ReportHub app container is unavailable.")

        required_images = (
            "postgres:15-alpine",
            "apache/kafka:3.8.0",
            "quay.io/debezium/connect:3.5.2.Final",
            "clickhouse/clickhouse-server:latest",
        )
        for image in required_images:
            result = subprocess.run(
                ["docker", "image", "inspect", image],
                cwd=ROOT, capture_output=True, text=True, timeout=30,
            )
            if result.returncode:
                self.skipTest(f"Required image is not cached: {image}")

        project = f"reporthub-pg-cdc-expired-{uuid4().hex}"
        suffix = uuid4().hex[:12]
        environment = os.environ.copy()
        environment.update({
            "POSTGRES_CDC_PROBE_APP_IMAGE": app_image.stdout.strip(),
            "POSTGRES_CDC_PROBE_DB": f"pg_cdc_probe_{suffix}",
            "POSTGRES_CDC_PROBE_USER": f"probe_{suffix}",
            "POSTGRES_CDC_PROBE_PASSWORD": secrets.token_urlsafe(32),
            "POSTGRES_CDC_PROBE_CLICKHOUSE_PASSWORD": secrets.token_urlsafe(32),
            "POSTGRES_CDC_PROBE_FIELD_KEY": base64.urlsafe_b64encode(os.urandom(32)).decode(),
            "POSTGRES_CDC_PROBE_SUFFIX": suffix,
        })
        compose = [
            "docker", "compose", "--env-file", "/dev/null",
            "--project-name", project,
            "--file", str(COMPOSE_FILE),
        ]
        try:
            result = subprocess.run(
                [
                    *compose, "up", "--pull", "never", "--no-build",
                    "--abort-on-container-exit", "--exit-code-from", "probe",
                    "--attach", "probe",
                ],
                cwd=ROOT, env=environment,
                capture_output=True, text=True, timeout=600,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("REAL_POSTGRES_DEBEZIUM_SNAPSHOT_PASSED", result.stdout)
            self.assertIn("EXPIRED_PUBLICATION_CHECKPOINT_PASSED", result.stdout)
            print(result.stdout, end="")
        finally:
            cleanup = subprocess.run(
                [
                    *compose, "down", "--volumes", "--remove-orphans",
                    "--timeout", "10",
                ],
                cwd=ROOT, env=environment,
                capture_output=True, text=True, timeout=90,
            )
            self.assertEqual(cleanup.returncode, 0, cleanup.stdout + cleanup.stderr)


if __name__ == "__main__":
    unittest.main()
