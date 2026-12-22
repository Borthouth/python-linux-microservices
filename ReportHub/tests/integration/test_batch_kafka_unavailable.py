import base64
import os
from pathlib import Path
import secrets
import subprocess
import unittest
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]
COMPOSE_FILE = ROOT / "tests/integration/docker-compose.batch-kafka-isolated.yml"
IMAGES = (
    "postgres:15-alpine",
    "redis:7-alpine",
    "clickhouse/clickhouse-server:latest",
    "mongo:latest",
)


@unittest.skipUnless(
    os.environ.get("REPORTHUB_BATCH_KAFKA_ISOLATION_TEST") == "1",
    "Set REPORTHUB_BATCH_KAFKA_ISOLATION_TEST=1 to run the disposable batch/Kafka isolation probe.",
)
class BatchKafkaUnavailableIntegrationTests(unittest.TestCase):
    def docker(self, *args, timeout=30):
        return subprocess.run(
            ["docker", *args],
            cwd=ROOT,
            text=True,
            capture_output=True,
            timeout=timeout,
        )

    def test_batch_continuations_succeed_with_no_reachable_kafka(self):
        docker_version = self.docker("version", "--format", "{{.Server.Version}}")
        if docker_version.returncode:
            self.skipTest("Docker is not available.")

        app_image_result = self.docker(
            "inspect", "--format", "{{.Config.Image}}", "reporthub-app"
        )
        if app_image_result.returncode:
            self.skipTest("The existing ReportHub app container is unavailable.")
        app_image = app_image_result.stdout.strip()
        running_image_id = self.docker(
            "inspect", "--format", "{{.Image}}", "reporthub-app"
        ).stdout.strip()
        tagged_image = self.docker("image", "inspect", "--format", "{{.Id}}", app_image)
        if tagged_image.returncode or tagged_image.stdout.strip() != running_image_id:
            self.skipTest("The running app image tag is not an exact local image match.")

        for image in IMAGES:
            if self.docker("image", "inspect", image).returncode:
                self.skipTest(f"Required image is not cached; refusing to pull: {image}")

        project = f"reporthub-batch-kafka-probe-{uuid4().hex}"
        token = uuid4().hex
        environment = os.environ.copy()
        environment.update({
            "REPORTHUB_BATCH_PROBE_APP_IMAGE": app_image,
            "BATCH_PROBE_POSTGRES_DB": f"probe_{token[:16]}",
            "BATCH_PROBE_POSTGRES_USER": f"probe_{token[:12]}",
            "BATCH_PROBE_POSTGRES_PASSWORD": secrets.token_urlsafe(32),
            "BATCH_PROBE_CLICKHOUSE_PASSWORD": secrets.token_urlsafe(32),
            "BATCH_PROBE_MONGO_PASSWORD": secrets.token_urlsafe(32),
            "BATCH_PROBE_FIELD_ENCRYPTION_KEY": base64.urlsafe_b64encode(
                os.urandom(32)
            ).decode(),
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
                cwd=ROOT,
                env=environment,
                capture_output=True,
                text=True,
                timeout=360,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("KAFKA_UNAVAILABLE_CONFIRMED", result.stdout)
            self.assertIn("BOUNDED_BATCH_KAFKA_UNAVAILABLE_PASSED", result.stdout)
            self.assertIn("MONGO_BATCH_PRECISION_PASSED", result.stdout)
            self.assertIn("REAL_WORKER_BATCH_PASSED", result.stdout)
            print(result.stdout, end="")
        finally:
            cleanup = subprocess.run(
                [
                    *compose, "down", "--volumes", "--remove-orphans",
                    "--timeout", "10",
                ],
                cwd=ROOT,
                env=environment,
                capture_output=True,
                text=True,
                timeout=90,
            )
            self.assertEqual(cleanup.returncode, 0, cleanup.stdout + cleanup.stderr)


if __name__ == "__main__":
    unittest.main()
