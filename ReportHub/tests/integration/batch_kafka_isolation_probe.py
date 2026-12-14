import os
import socket
from unittest.mock import patch
from uuid import uuid4

import clickhouse_connect
import django
import sqlalchemy as sa
from django.conf import settings
from django.core.management import call_command
from kafka import KafkaConsumer
from kafka.errors import KafkaTimeoutError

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

    source_engine = sa.create_engine("sqlite:///:memory:")
    with source_engine.begin() as connection:
        connection.execute(sa.text(
            f'CREATE TABLE "{table_name}" (id INTEGER PRIMARY KEY, value VARCHAR)'
        ))
        connection.execute(sa.text(
            f'INSERT INTO "{table_name}" (id, value) VALUES '
            "(1, 'one'), (2, 'two'), (3, 'three'), (4, 'four'), (5, 'five')"
        ))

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
                f"SELECT id, value FROM {quote_clickhouse_identifier(target)} ORDER BY id"
            ).result_rows
        finally:
            client.close()
        expected = [(1, "one"), (2, "two"), (3, "three"), (4, "four"), (5, "five")]
        if rows != expected:
            raise AssertionError(f"Warehouse contents differ: {rows!r}")

        source.refresh_from_db()
        if source.last_sync_status != "SUCCESS":
            raise AssertionError(f"Unexpected sync status: {source.last_sync_status}")
        print(
            "BOUNDED_BATCH_KAFKA_UNAVAILABLE_PASSED: "
            "5 rows loaded in ClickHouse inserts [2, 2, 1] with two keyset continuations."
        )
    finally:
        source_engine.dispose()


if __name__ == "__main__":
    run_batch_probe()
