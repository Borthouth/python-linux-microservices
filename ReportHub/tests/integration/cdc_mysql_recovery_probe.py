"""Exercise source-history loss and table rebuilds on disposable services only."""

import os
import subprocess
import sys
import tempfile
import time

import clickhouse_connect
import django
import pymysql

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
django.setup()

from django.conf import settings  # noqa: E402
from django.core.management import call_command  # noqa: E402

from config import celery as celery_app  # noqa: E402
from control_plane.models import (  # noqa: E402
    CdcTableRebuild, DbChoice, IngestionMode, SourceField, SourceProfile, SourceTable,
)
from etl.cdc import _connect_request, consume_source_cdc_batch, ensure_debezium_connector  # noqa: E402
from etl.tasks import create_cdc_table_rebuild_record, rebuild_cdc_table_task  # noqa: E402
from reports.query_builder import quote_clickhouse_identifier, source_table_clickhouse_name  # noqa: E402


def wait_for(description, check, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if check():
            return
        time.sleep(2)
    raise TimeoutError(f"Timed out waiting for {description}")


def main():
    if (
        settings.DATABASES["default"]["HOST"] != "postgres"
        or settings.KAFKA_CONNECT_URL != "http://connect:8083"
        or settings.KAFKA_BOOTSTRAP_SERVERS != "kafka:9092"
        or settings.CLICKHOUSE_HOST != "clickhouse"
    ):
        raise RuntimeError("The recovery probe requires the isolated Compose endpoints.")

    call_command("migrate", interactive=False, verbosity=0)

    def connect_ready():
        try:
            return _connect_request("GET", "/connectors") is not None
        except RuntimeError:
            return False

    wait_for("Kafka Connect", connect_ready, timeout=180)
    mysql = pymysql.connect(
        host="mysql", user="root", password=os.environ["CLEANUP_TEST_PASSWORD"],
        database="recovery_test", autocommit=True, connect_timeout=5,
    )
    warehouse = clickhouse_connect.get_client(
        host=settings.CLICKHOUSE_HOST, port=settings.CLICKHOUSE_PORT,
        username=settings.CLICKHOUSE_USER, password=settings.CLICKHOUSE_PASSWORD,
    )
    try:
        with mysql.cursor() as cursor:
            for name in ("items_a", "items_b"):
                cursor.execute(f"CREATE TABLE {name} (id INT PRIMARY KEY, value INT)")
                cursor.execute(f"INSERT INTO {name} VALUES (1, 10), (2, 20)")

        source = SourceProfile.objects.create(
            name="isolated-mysql-recovery", db_type=DbChoice.MYSQL,
            host="mysql", port=3306, database_name="recovery_test",
            username="root", password=os.environ["CLEANUP_TEST_PASSWORD"],
            ingestion_mode=IngestionMode.CDC,
        )
        tables = []
        for name in ("items_a", "items_b"):
            table = SourceTable.objects.create(
                source=source, schema_name="recovery_test", table_name=name,
                primary_key_fields=["id"],
            )
            for field in ("id", "value"):
                SourceField.objects.create(
                    table=table, field_name=field, data_type="INTEGER", is_selected=True,
                )
            tables.append(table)

        connector = ensure_debezium_connector(source)

        def warehouse_rows(table):
            name = quote_clickhouse_identifier(source_table_clickhouse_name(table))
            if not warehouse.query(f"EXISTS TABLE {name}").result_rows[0][0]:
                return None
            return warehouse.query(
                f"SELECT id, value FROM {name} FINAL WHERE _cdc_deleted = 0 ORDER BY id"
            ).result_rows

        def initial_snapshot_loaded():
            consume_source_cdc_batch(source, warehouse, batch_size=100)
            return all(warehouse_rows(table) == [(1, 10), (2, 20)] for table in tables)

        wait_for("initial snapshot in both warehouse tables", initial_snapshot_loaded)
        _connect_request("PUT", f"/connectors/{connector}/stop")
        wait_for(
            "connector stop",
            lambda: _connect_request("GET", f"/connectors/{connector}/status")
            .get("connector", {}).get("state") == "STOPPED",
        )
        offsets = _connect_request("GET", f"/connectors/{connector}/offsets")
        if not offsets or not offsets.get("offsets"):
            raise RuntimeError("Connector did not persist a source offset before history loss.")

        with mysql.cursor() as cursor:
            for name in ("items_a", "items_b"):
                cursor.execute(f"UPDATE {name} SET value = 11 WHERE id = 1")
                cursor.execute(f"DELETE FROM {name} WHERE id = 2")
                cursor.execute(f"INSERT INTO {name} VALUES (3, 30)")
            cursor.execute("FLUSH BINARY LOGS")
            cursor.execute("SHOW MASTER STATUS")
            current_log = cursor.fetchone()[0]
            cursor.execute("PURGE BINARY LOGS TO %s", (current_log,))

        _connect_request("PUT", f"/connectors/{connector}/resume")
        wait_for(
            "connector failure after binlog loss",
            lambda: any(
                task.get("state") == "FAILED"
                for task in _connect_request(
                    "GET", f"/connectors/{connector}/status"
                ).get("tasks", [])
            ),
        )
        print("MYSQL_HISTORY_LOSS_CONFIRMED", flush=True)

        environment = os.environ.copy()
        environment["C_FORCE_ROOT"] = "1"
        with tempfile.TemporaryFile(mode="w+") as worker_log:
            worker = subprocess.Popen(
                [
                    sys.executable, "-m", "celery", "-A", "config", "worker",
                    "--pool=solo", "--concurrency=1", "-Q", "queue_cdc",
                    "-n", "mysql-recovery@isolated", "--loglevel=INFO",
                ],
                stdout=worker_log, stderr=subprocess.STDOUT, env=environment,
            )
            try:
                def worker_ready():
                    if worker.poll() is not None:
                        raise RuntimeError(f"Recovery worker exited: {worker.returncode}")
                    return celery_app.control.inspect(
                        destination=["mysql-recovery@isolated"], timeout=1,
                    ).ping()

                wait_for("recovery worker", worker_ready, timeout=45)
                for table in tables:
                    table.refresh_from_db()
                    rebuild = create_cdc_table_rebuild_record(table)
                    rebuild_cdc_table_task.apply_async(
                        args=[table.pk, rebuild.pk], queue="queue_cdc",
                    )

                    def rebuild_complete():
                        if worker.poll() is not None:
                            raise RuntimeError(f"Recovery worker exited: {worker.returncode}")
                        rebuild.refresh_from_db()
                        if rebuild.status == CdcTableRebuild.Status.FAILED:
                            raise RuntimeError(f"Recovery failed: {rebuild.last_error}")
                        return rebuild.status == CdcTableRebuild.Status.SUCCEEDED

                    wait_for(f"rebuild of {table.table_name}", rebuild_complete, timeout=180)
                    if warehouse_rows(table) != [(1, 11), (3, 30)]:
                        raise AssertionError(f"Incorrect recovered rows for {table.table_name}")
            finally:
                worker.terminate()
                try:
                    worker.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    worker.kill()
                    worker.wait(timeout=10)

        source.refresh_from_db()
        ensure_debezium_connector(source)
        with mysql.cursor() as cursor:
            for name in ("items_a", "items_b"):
                cursor.execute(f"UPDATE {name} SET value = 12 WHERE id = 1")
                cursor.execute(f"DELETE FROM {name} WHERE id = 3")
                cursor.execute(f"INSERT INTO {name} VALUES (4, 40)")

        def changes_loaded():
            consume_source_cdc_batch(source, warehouse, batch_size=100)
            return all(warehouse_rows(table) == [(1, 12), (4, 40)] for table in tables)

        wait_for("post-recovery inserts, updates and deletes", changes_loaded, timeout=180)
        print("MYSQL_CDC_RECOVERY_PASSED: both tables recovered and streamed changes.", flush=True)
    finally:
        warehouse.close()
        mysql.close()


if __name__ == "__main__":
    main()
