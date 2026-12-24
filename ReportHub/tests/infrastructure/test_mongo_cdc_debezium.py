import base64
import os
from pathlib import Path
from queue import Empty, Queue
import secrets
import subprocess
import threading
import time
import unittest
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[2]


@unittest.skipUnless(
    os.environ.get("REPORTHUB_MONGO_CDC_DEBEZIUM_TEST") == "1",
    "Set REPORTHUB_MONGO_CDC_DEBEZIUM_TEST=1 for the isolated Debezium probe.",
)
class MongoCdcDebeziumTests(unittest.TestCase):
    def test_source_outage_recovery(self):
        environment = os.environ.copy()
        environment.update({
            "MONGO_CDC_TEST_PASSWORD": secrets.token_urlsafe(32),
            "MONGO_CDC_TEST_FIELD_KEY": base64.urlsafe_b64encode(os.urandom(32)).decode(),
        })
        command = [
            "docker", "compose", "--env-file", "/dev/null",
            "-p", f"reporthub-mongo-outage-{uuid4().hex}",
            "-f", "tests/docker-compose.mongo-cdc.yml",
        ]
        process = None
        paused = False
        output = []

        def compose(*args, timeout=90):
            return subprocess.run(
                [*command, *args], cwd=ROOT, env=environment,
                capture_output=True, text=True, timeout=timeout, check=True,
            )

        try:
            compose("up", "-d", "--pull", "never", "mongo", "kafka", "connect", "clickhouse", timeout=180)
            process = subprocess.Popen(
                [*command, "run", "--rm", "-T", "--no-deps", "probe", "--source-outage"],
                cwd=ROOT, env=environment, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT, text=True, bufsize=1,
            )
            lines = Queue()

            def read_output():
                for line in process.stdout:
                    lines.put(line)
                lines.put(None)

            threading.Thread(target=read_output, daemon=True).start()
            deadline = time.monotonic() + 480
            pause_requests = resume_requests = 0
            while True:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    self.fail("Outage probe exceeded 480 seconds:\n" + "".join(output))
                try:
                    line = lines.get(timeout=remaining)
                except Empty:
                    self.fail("Outage probe exceeded 480 seconds:\n" + "".join(output))
                if line is None:
                    break
                output.append(line)
                if line.strip() == "MONGO_OUTAGE_PAUSE_REQUEST":
                    pause_requests += 1
                    self.assertEqual(pause_requests, 1)
                    compose("pause", "mongo")
                    paused = True
                    process.stdin.write("PAUSED\n")
                    process.stdin.flush()
                elif line.strip() == "MONGO_OUTAGE_RESUME_REQUEST":
                    resume_requests += 1
                    self.assertTrue(paused)
                    self.assertEqual(resume_requests, 1)
                    compose("unpause", "mongo")
                    paused = False
                    process.stdin.write("RESUMED\n")
                    process.stdin.flush()
            self.assertEqual(process.wait(timeout=10), 0, "".join(output))
            self.assertEqual((pause_requests, resume_requests), (1, 1))
            self.assertIn("MONGO_SOURCE_OUTAGE_PASSED", "".join(output))
            print("".join(output), end="")
        finally:
            try:
                if paused:
                    compose("unpause", "mongo")
            finally:
                if process is not None:
                    if process.poll() is None:
                        process.terminate()
                        try:
                            process.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.wait(timeout=10)
                    process.stdin.close()
                    process.stdout.close()
                compose("down", "--remove-orphans", "--timeout", "10")

    def test_snapshot_and_change_event_shapes(self):
        environment = os.environ.copy()
        environment.update({
            "MONGO_CDC_TEST_PASSWORD": secrets.token_urlsafe(32),
            "MONGO_CDC_TEST_FIELD_KEY": base64.urlsafe_b64encode(os.urandom(32)).decode(),
        })
        command = [
            "docker", "compose", "--env-file", "/dev/null",
            "-p", f"reporthub-mongo-cdc-{uuid4().hex}",
            "-f", "tests/docker-compose.mongo-cdc.yml",
        ]
        try:
            result = subprocess.run(
                [
                    *command, "up", "--pull", "never",
                    "--abort-on-container-exit", "--exit-code-from", "probe",
                    "--attach", "probe",
                ],
                cwd=ROOT, env=environment, capture_output=True, text=True, timeout=600,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("EXPIRED_PUBLICATION_CHECKPOINT_PASSED", result.stdout)
            self.assertIn("MONGO_CDC_DEBEZIUM_PROBE_PASSED", result.stdout)
            print(result.stdout, end="")
        finally:
            subprocess.run(
                [*command, "down", "--remove-orphans", "--timeout", "10"],
                cwd=ROOT, env=environment, check=True, timeout=90,
            )
