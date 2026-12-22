import os
import socket
import subprocess
import sys
import tempfile
import time
from unittest.mock import patch
from uuid import uuid4

import clickhouse_connect
import django
import sqlalchemy as sa
from django.conf import settings
from django.core.management import call_command
from kafka import KafkaConsumer
from kafka.errors import KafkaTimeoutError
from pymongo import MongoClient

os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings")
django.setup()

from control_plane.models import (  # noqa: E402
    DbChoice,
    IngestionMode,
    SourceField,
    SourceProfile,
    SourceTable,
)
from etl.tasks import ingest_source_to_clickhouse_task  # noqa: E402
from config import celery as celery_app  # noqa: E402
from reports.query_builder import (  # noqa: E402
    quote_clickhouse_identifier,
    source_table_clickhouse_name,
)


def assert_kafka_unavailable():
    bootstrap_server = settings.KAFKA_BOOTSTRAP_SERVERS
    if bootstrap_server != "127.0.0.1:19092":
        raise AssertionError(f"Unexpected probe Kafka endpoint: {bootstrap_server}")

    try:
        socket.create_connection(("127.0.0.1", 19092), timeout=0.5)
    except OSError:
        pass
    else:
        raise AssertionError("A service unexpectedly accepted the Kafka port.")

    try:
        consumer = KafkaConsumer(
            bootstrap_servers=[bootstrap_server],
            bootstrap_timeout_ms=750,
            request_timeout_ms=750,
        )
    except KafkaTimeoutError:
        print("KAFKA_UNAVAILABLE_CONFIRMED: KafkaConsumer timed out without a broker.")
    else:
        consumer.close()
        raise AssertionError("KafkaConsumer unexpectedly connected to a broker.")


def run_batch_probe():
    assert_kafka_unavailable()
    call_command("migrate", interactive=False, verbosity=0)

    token = uuid4().hex
    table_name = f"probe_items_{token[:12]}"
    source = SourceProfile.objects.create(
        name=f"batch-probe-{token[:12]}",
        db_type=DbChoice.MYSQL,
        host="unused",
        port=3306,
        database_name="isolated_probe",
        username="unused",
        ingestion_mode=IngestionMode.BATCH,
    )
    table = SourceTable.objects.create(
        source=source,
        schema_name="isolated_probe",
        table_name=table_name,
        primary_key_fields=["id"],
    )
    SourceField.objects.create(table=table, field_name="id", data_type="INTEGER")
    SourceField.objects.create(table=table, field_name="value", data_type="VARCHAR")
    SourceField.objects.create(table=table, field_name="amount", data_type="BIGINT")

    source_engine = sa.create_engine("sqlite:///:memory:")
    with source_engine.begin() as connection:
        connection.execute(sa.text(
            f'CREATE TABLE "{table_name}" '
            '(id INTEGER PRIMARY KEY, value VARCHAR, amount INTEGER)'
        ))
        connection.execute(
            sa.text(f'INSERT INTO "{table_name}" (id, value, amount) '
                    'VALUES (:id, :value, :amount)'),
            [
                {"id": 1, "value": "one", "amount": 2**53 + 1},
                {"id": 2, "value": "two", "amount": None},
                {"id": 3, "value": "three", "amount": 2**53 + 3},
                {"id": 4, "value": "four", "amount": None},
                {"id": 5, "value": "five", "amount": 42},
            ],
        )

    queued = []
    insert_batch_sizes = []
    real_get_client = clickhouse_connect.get_client

    def enqueue(*args, **kwargs):
        queued.append((kwargs["args"], kwargs["kwargs"], kwargs["queue"]))

    def recording_client(*args, **kwargs):
        client = real_get_client(*args, **kwargs)
        insert = client.insert

        def record_insert(target, rows, *insert_args, **insert_kwargs):
            insert_batch_sizes.append(len(rows))
            return insert(target, rows, *insert_args, **insert_kwargs)

        client.insert = record_insert
        return client

    try:
        with (
            patch("etl.tasks.create_source_engine", return_value=source_engine),
            patch.object(source_engine, "dispose"),
            patch("etl.tasks.clickhouse_connect.get_client", side_effect=recording_client),
            patch.object(ingest_source_to_clickhouse_task, "apply_async", side_effect=enqueue),
        ):
            result = ingest_source_to_clickhouse_task.apply(
                args=[source.pk],
                kwargs={"batch_size": 2, "ingestion_run_id": token},
                throw=True,
            ).get()
            continuation_kwargs = []
            while queued:
                args, kwargs, queue_name = queued.pop(0)
                continuation_kwargs.append(kwargs)
                if queue_name != "queue_hot":
                    raise AssertionError(f"Unexpected continuation queue: {queue_name}")
                result = ingest_source_to_clickhouse_task.apply(
                    args=args,
                    kwargs=kwargs,
                    throw=True,
                ).get()

        if "completed" not in result.lower():
            raise AssertionError(f"Batch continuation did not complete: {result}")
        if insert_batch_sizes != [2, 2, 1]:
            raise AssertionError(
                f"Expected bounded ClickHouse inserts [2, 2, 1], got {insert_batch_sizes}"
            )
        if len(continuation_kwargs) != 2:
            raise AssertionError(
                f"Expected two continuations, got {len(continuation_kwargs)}"
            )
        if [item["last_key_values"] for item in continuation_kwargs] != [["2"], ["4"]]:
            raise AssertionError(
                "Keyset continuation did not advance through both bounded pages."
            )
        if any(
            item["batch_size"] != 2
            or item["row_offset"] != 0
            or item["origin_mode"] != IngestionMode.BATCH
            or item["ingestion_run_id"] != token
            for item in continuation_kwargs
        ):
            raise AssertionError("Continuation did not preserve the batch run state.")

        table.refresh_from_db()
        target = source_table_clickhouse_name(table)
        client = real_get_client(
            host=settings.CLICKHOUSE_HOST,
            port=settings.CLICKHOUSE_PORT,
            username=settings.CLICKHOUSE_USER,
            password=settings.CLICKHOUSE_PASSWORD,
        )
        try:
            rows = client.query(
                f"SELECT id, value, amount FROM {quote_clickhouse_identifier(target)} ORDER BY id"
            ).result_rows
        finally:
            client.close()
        expected = [
            (1, "one", 2**53 + 1), (2, "two", None),
            (3, "three", 2**53 + 3), (4, "four", None), (5, "five", 42),
        ]
        if rows != expected:
            raise AssertionError(f"Warehouse contents differ: {rows!r}")

        source.refresh_from_db()
        if source.last_sync_status != "SUCCESS":
            raise AssertionError(f"Unexpected sync status: {source.last_sync_status}")
        print(
            "BOUNDED_BATCH_KAFKA_UNAVAILABLE_PASSED: "
            "5 rows with nullable large integers loaded in ClickHouse inserts "
            "[2, 2, 1] with two keyset continuations."
        )
    finally:
        source_engine.dispose()


def run_mongo_batch_probe():
    token = uuid4().hex
    password = os.environ["BATCH_PROBE_MONGO_PASSWORD"]
    source = SourceProfile.objects.create(
        name=f"mongo-batch-probe-{token[:12]}",
        db_type=DbChoice.MONGODB, host="mongo", port=27017,
        database_name="isolated_probe", username="batch_probe", password=password,
        ingestion_mode=IngestionMode.BATCH,
    )
    table = SourceTable.objects.create(
        source=source, schema_name="isolated_probe", table_name=f"items_{token[:12]}",
        primary_key_fields=["_id"],
    )
    SourceField.objects.create(table=table, field_name="_id", data_type="Int64")
    SourceField.objects.create(table=table, field_name="amount", data_type="Int64")
    mongo = MongoClient(
        "mongo", 27017, username="batch_probe", password=password,
        authSource="admin", serverSelectionTimeoutMS=5000,
    )
    try:
        mongo[source.database_name][table.table_name].insert_many([
            {"_id": 1, "amount": 2**53 + 1}, {"_id": 2, "amount": None},
            {"_id": 3, "amount": 2**53 + 3}, {"_id": 4},
            {"_id": 5, "amount": 42},
        ])
    finally:
        mongo.close()

    queued = []

    def enqueue(*args, **kwargs):
        queued.append((kwargs["args"], kwargs["kwargs"]))

    with patch.object(ingest_source_to_clickhouse_task, "apply_async", side_effect=enqueue):
        result = ingest_source_to_clickhouse_task.apply(
            args=[source.pk], kwargs={"batch_size": 2, "ingestion_run_id": token},
            throw=True,
        ).get()
        offsets = []
        while queued:
            args, kwargs = queued.pop(0)
            offsets.append(kwargs["row_offset"])
            result = ingest_source_to_clickhouse_task.apply(
                args=args, kwargs=kwargs, throw=True,
            ).get()

    if "completed" not in result.lower() or offsets != [2, 4]:
        raise AssertionError(f"MongoDB batch continuations failed: {result}, {offsets}")
    table.refresh_from_db()
    client = clickhouse_connect.get_client(
        host=settings.CLICKHOUSE_HOST, port=settings.CLICKHOUSE_PORT,
        username=settings.CLICKHOUSE_USER, password=settings.CLICKHOUSE_PASSWORD,
    )
    try:
        target = quote_clickhouse_identifier(source_table_clickhouse_name(table))
        rows = client.query(f"SELECT `_id`, amount FROM {target} ORDER BY `_id`").result_rows
    finally:
        client.close()
    expected = [
        (1, 2**53 + 1), (2, None), (3, 2**53 + 3), (4, None), (5, 42),
    ]
    if rows != expected:
        raise AssertionError(f"MongoDB warehouse contents differ: {rows!r}")
    print("MONGO_BATCH_PRECISION_PASSED: exact nullable integers across three pages.")


def run_worker_batch_probe():
    token = uuid4().hex
    table_name = f"worker_items_{token[:12]}"
    batch_size = 2500
    expected = [
        (row_id, None if row_id % 7 == 0 else 2**53 + row_id)
        for row_id in range(1, 10004)
    ]
    db_config = settings.DATABASES["default"]
    source_url = sa.URL.create(
        "postgresql+psycopg2", username=db_config["USER"],
        password=db_config["PASSWORD"], host=db_config["HOST"],
        port=int(db_config["PORT"]), database=db_config["NAME"],
    )
    engine = sa.create_engine(source_url)
    try:
        with engine.begin() as connection:
            connection.execute(sa.text(
                f'CREATE TABLE "{table_name}" (id INTEGER PRIMARY KEY, amount BIGINT)'
            ))
            connection.execute(
                sa.text(f'INSERT INTO "{table_name}" (id, amount) VALUES (:id, :amount)'),
                [{"id": row_id, "amount": amount} for row_id, amount in expected],
            )
    finally:
        engine.dispose()
    source = SourceProfile.objects.create(
        name=f"worker-batch-probe-{token[:12]}",
        db_type=DbChoice.POSTGRESQL, host=db_config["HOST"],
        port=int(db_config["PORT"]), database_name=db_config["NAME"],
        username=db_config["USER"], password=db_config["PASSWORD"],
        ingestion_mode=IngestionMode.BATCH,
    )
    table = SourceTable.objects.create(
        source=source, schema_name="public", table_name=table_name,
        primary_key_fields=["id"],
    )
    SourceField.objects.create(table=table, field_name="id", data_type="INTEGER")
    SourceField.objects.create(table=table, field_name="amount", data_type="BIGINT")

    worker_name = f"batch-probe-{token[:12]}@isolated"
    environment = os.environ.copy()
    environment["C_FORCE_ROOT"] = "1"
    with tempfile.TemporaryFile(mode="w+") as worker_log:
        worker = subprocess.Popen(
            [
                sys.executable, "-m", "celery", "-A", "config", "worker",
                "--pool=solo", "--concurrency=1", "-Q", "queue_backfill",
                "-n", worker_name, "--loglevel=INFO",
            ],
            stdout=worker_log, stderr=subprocess.STDOUT, env=environment,
        )
        try:
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                if worker.poll() is not None:
                    raise RuntimeError(f"Isolated batch worker exited: {worker.returncode}")
                if celery_app.control.inspect(
                    destination=[worker_name], timeout=1,
                ).ping():
                    break
            else:
                raise TimeoutError("Isolated batch worker did not respond.")

            first = ingest_source_to_clickhouse_task.apply_async(
                args=[source.pk],
                kwargs={
                    "batch_size": batch_size, "task_queue": "queue_backfill",
                    "ingestion_run_id": token,
                },
                queue="queue_backfill",
            )
            if f"Queued next {batch_size}-row" not in first.get(timeout=45):
                raise AssertionError("The first real worker batch did not queue a continuation.")
            deadline = time.monotonic() + 45
            while time.monotonic() < deadline:
                if worker.poll() is not None:
                    raise RuntimeError(f"Isolated batch worker exited: {worker.returncode}")
                source.refresh_from_db()
                if source.last_sync_status == "FAILED":
                    raise RuntimeError("The real worker batch reported failure.")
                if source.last_sync_status == "SUCCESS":
                    break
                time.sleep(0.25)
            else:
                raise TimeoutError("Real worker batch continuations did not complete.")

            table.refresh_from_db()
            client = clickhouse_connect.get_client(
                host=settings.CLICKHOUSE_HOST, port=settings.CLICKHOUSE_PORT,
                username=settings.CLICKHOUSE_USER, password=settings.CLICKHOUSE_PASSWORD,
            )
            try:
                target = quote_clickhouse_identifier(source_table_clickhouse_name(table))
                rows = client.query(f"SELECT id, amount FROM {target} ORDER BY id").result_rows
            finally:
                client.close()
            if rows != expected:
                raise AssertionError(
                    "Real worker warehouse contents differ from the 10,003 source rows."
                )
            worker_log.seek(0)
            started = worker_log.read().count(
                "task_name=etl.tasks.ingest_source_to_clickhouse_task "
                "queue=queue_backfill state=started"
            )
            if started != 5:
                raise AssertionError(f"Expected five worker batches, observed {started}.")
            print(
                "REAL_WORKER_BATCH_PASSED: 10,003 PostgreSQL rows loaded into "
                "ClickHouse in five bounded tasks."
            )
        finally:
            worker.terminate()
            try:
                worker.wait(timeout=15)
            except subprocess.TimeoutExpired:
                worker.kill()
                worker.wait(timeout=10)


if __name__ == "__main__":
    run_batch_probe()
    run_mongo_batch_probe()
    run_worker_batch_probe()
