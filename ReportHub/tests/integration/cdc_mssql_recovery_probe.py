"""Exercise SQL Server CDC history loss on disposable services only."""

import os
import subprocess
import sys
import tempfile

import clickhouse_connect
import django
import pyodbc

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
from tests.integration.cdc_mysql_recovery_probe import wait_for  # noqa: E402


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
    password = os.environ["CLEANUP_TEST_PASSWORD"]
    connection_string = (
        "DRIVER={ODBC Driver 18 for SQL Server};SERVER=mssql,1433;"
        f"UID=sa;PWD={password};TrustServerCertificate=yes;"
    )
    master = pyodbc.connect(connection_string + "DATABASE=master;", autocommit=True, timeout=5)
    try:
        def agent_running():
            return master.cursor().execute(
                "SELECT COUNT(*) FROM sys.dm_server_services "
                "WHERE servicename LIKE '%SQL Server Agent%' AND status_desc = 'Running'"
            ).fetchone()[0] == 1

        wait_for("SQL Server Agent", agent_running, timeout=180)
        master.cursor().execute("CREATE DATABASE recovery_test")
    finally:
        master.close()

    sql = pyodbc.connect(connection_string + "DATABASE=recovery_test;", autocommit=True, timeout=5)
    warehouse = clickhouse_connect.get_client(
        host=settings.CLICKHOUSE_HOST, port=settings.CLICKHOUSE_PORT,
        username=settings.CLICKHOUSE_USER, password=settings.CLICKHOUSE_PASSWORD,
    )
    try:
        cursor = sql.cursor()
        cursor.execute("EXEC sys.sp_cdc_enable_db")
        for name in ("items_a", "items_b", "items_empty"):
            cursor.execute(f"CREATE TABLE dbo.{name} (id INT PRIMARY KEY, value INT)")
            cursor.execute(
                f"EXEC sys.sp_cdc_enable_table @source_schema='dbo', @source_name='{name}', "
                "@role_name=NULL, @supports_net_changes=0"
            )
            if name != "items_empty":
                cursor.execute(f"INSERT INTO dbo.{name} VALUES (1, 10), (2, 20)")

        source = SourceProfile.objects.create(
            name="isolated-mssql-recovery", db_type=DbChoice.MSSQL,
            host="mssql", port=1433, database_name="recovery_test",
            username="sa", password=password, ingestion_mode=IngestionMode.CDC,
        )
        tables = []
        for name in ("items_a", "items_b", "items_empty"):
            table = SourceTable.objects.create(
                source=source, schema_name="dbo", table_name=name, primary_key_fields=["id"],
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
            return all(
                warehouse_rows(table) == ([] if table.table_name == "items_empty" else [(1, 10), (2, 20)])
                for table in tables
            )

        wait_for("initial snapshot in both warehouse tables", initial_snapshot_loaded, timeout=180)
        _connect_request("PUT", f"/connectors/{connector}/stop")
        wait_for(
            "connector stop",
            lambda: _connect_request("GET", f"/connectors/{connector}/status")
            .get("connector", {}).get("state") == "STOPPED",
        )
        offsets = _connect_request("GET", f"/connectors/{connector}/offsets")
        if not offsets or not offsets.get("offsets"):
            raise RuntimeError("Connector did not persist a source offset before history loss.")
        for name in ("items_a", "items_b"):
            cursor.execute(f"UPDATE dbo.{name} SET value=11 WHERE id=1")
            cursor.execute(f"DELETE FROM dbo.{name} WHERE id=2")
            cursor.execute(f"INSERT INTO dbo.{name} VALUES (3, 30)")

        def captured_changes():
            return all(
                cursor.execute(f"SELECT COUNT(*) FROM cdc.dbo_{name}_CT").fetchone()[0] >= 5
                for name in ("items_a", "items_b")
            )

        wait_for("source changes in SQL Server CDC", captured_changes, timeout=120)
        for name in ("items_a", "items_b", "items_empty"):
            cursor.execute(
                "DECLARE @watermark binary(10) = sys.fn_cdc_get_max_lsn(); "
                f"EXEC sys.sp_cdc_cleanup_change_table @capture_instance='dbo_{name}', "
                "@low_water_mark=@watermark, @threshold=5000"
            )
        _connect_request("PUT", f"/connectors/{connector}/resume")
        wait_for(
            "connector failure after CDC history loss",
            lambda: any(
                task.get("state") == "FAILED"
                for task in _connect_request(
                    "GET", f"/connectors/{connector}/status"
                ).get("tasks", [])
            ),
            timeout=180,
        )
        print("MSSQL_HISTORY_LOSS_CONFIRMED", flush=True)

        environment = os.environ.copy()
        environment["C_FORCE_ROOT"] = "1"
        with tempfile.TemporaryFile(mode="w+") as worker_log:
            worker = subprocess.Popen(
                [
                    sys.executable, "-m", "celery", "-A", "config", "worker",
                    "--pool=solo", "--concurrency=1", "-Q", "queue_cdc",
                    "-n", "mssql-recovery@isolated", "--loglevel=INFO",
                ],
                stdout=worker_log, stderr=subprocess.STDOUT, env=environment,
            )
            try:
                def worker_ready():
                    if worker.poll() is not None:
                        raise RuntimeError(f"Recovery worker exited: {worker.returncode}")
                    return celery_app.control.inspect(
                        destination=["mssql-recovery@isolated"], timeout=1,
                    ).ping()

                wait_for("recovery worker", worker_ready, timeout=45)
                for table in tables:
                    table.refresh_from_db()
                    rebuild = create_cdc_table_rebuild_record(table)
                    rebuild_cdc_table_task.apply_async(args=[table.pk, rebuild.pk], queue="queue_cdc")

                    def rebuild_complete():
                        if worker.poll() is not None:
                            raise RuntimeError(f"Recovery worker exited: {worker.returncode}")
                        rebuild.refresh_from_db()
                        if rebuild.status == CdcTableRebuild.Status.FAILED:
                            raise RuntimeError(f"Recovery failed: {rebuild.last_error}")
                        return rebuild.status == CdcTableRebuild.Status.SUCCEEDED

                    wait_for(f"rebuild of {table.table_name}", rebuild_complete, timeout=180)
                    expected = [] if table.table_name == "items_empty" else [(1, 11), (3, 30)]
                    if warehouse_rows(table) != expected:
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
        for name in ("items_a", "items_b"):
            cursor.execute(f"UPDATE dbo.{name} SET value=12 WHERE id=1")
            cursor.execute(f"DELETE FROM dbo.{name} WHERE id=3")
            cursor.execute(f"INSERT INTO dbo.{name} VALUES (4, 40)")
        cursor.execute("INSERT INTO dbo.items_empty VALUES (5, 50)")

        def changes_loaded():
            consume_source_cdc_batch(source, warehouse, batch_size=100)
            return all(
                warehouse_rows(table) == ([(5, 50)] if table.table_name == "items_empty" else [(1, 12), (4, 40)])
                for table in tables
            )

        wait_for("post-recovery inserts, updates and deletes", changes_loaded, timeout=180)
        print("MSSQL_CDC_RECOVERY_PASSED: three tables recovered and streamed changes.", flush=True)
    finally:
        warehouse.close()
        sql.close()


if __name__ == "__main__":
    main()
