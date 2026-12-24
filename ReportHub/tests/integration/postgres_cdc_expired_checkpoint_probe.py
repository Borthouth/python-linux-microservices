"""Real PostgreSQL/Debezium/Kafka probe for an expired rebuild checkpoint."""

import json
import os
import time
from types import SimpleNamespace
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import clickhouse_connect
import django
import psycopg2
from django.conf import settings
from kafka import KafkaConsumer, OffsetAndMetadata, TopicPartition
from kafka.admin import KafkaAdminClient
from unittest.mock import patch


django.setup()

from control_plane.models import DbChoice
from etl.cdc import consume_cdc_table_rebuild_batch


def wait_for(description, operation, timeout=180):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            result = operation()
            if result:
                return result
        except (HTTPError, URLError, psycopg2.Error) as error:
            last_error = error
        time.sleep(1)
    raise TimeoutError(f"Timed out waiting for {description}: {last_error}")


def connect_request(path, payload=None, method=None):
    data = json.dumps(payload).encode() if payload is not None else None
    request = Request(
        f"http://connect:8083{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(request, timeout=10) as response:
            return json.loads(response.read()) if response.readable() else None
    except HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"Kafka Connect HTTP {error.code}: {detail}") from error


def main():
    db_name = os.environ["POSTGRES_DB"]
    db_user = os.environ["POSTGRES_USER"]
    db_password = os.environ["POSTGRES_PASSWORD"]
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    suffix = os.environ["POSTGRES_CDC_PROBE_SUFFIX"]
    table_name = f"rh_expired_{suffix}"
    connector_name = f"rh-pg-expired-{suffix}"
    topic = f"{connector_name}.public.{table_name}"
    notification_topic = f"{connector_name}.notifications"
    slot_name = f"rh_expired_{suffix}"
    publication_name = f"rh_expired_pub_{suffix}"

    connection = psycopg2.connect(
        dbname=db_name, user=db_user, password=db_password,
        host="postgres", port=5432,
    )
    connection.autocommit = True
    with connection.cursor() as cursor:
        cursor.execute(
            f'CREATE TABLE public."{table_name}" '
            "(id INTEGER PRIMARY KEY, value TEXT NOT NULL)"
        )
        cursor.execute(
            f'INSERT INTO public."{table_name}" (id, value) '
            "VALUES (1, 'snapshot-one'), (2, 'snapshot-two'), (3, 'snapshot-three')"
        )
    connection.close()

    config = {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        "topic.prefix": connector_name,
        "database.hostname": "postgres",
        "database.port": "5432",
        "database.user": db_user,
        "database.password": db_password,
        "database.dbname": db_name,
        "plugin.name": "pgoutput",
        "slot.name": slot_name,
        "publication.name": publication_name,
        "schema.include.list": "public",
        "table.include.list": f"public\\.{table_name}",
        "snapshot.mode": "initial",
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
        "notification.enabled.channels": "sink",
        "notification.sink.topic.name": notification_topic,
    }
    wait_for(
        "Kafka Connect API",
        lambda: connect_request(
            "/connectors", {"name": connector_name, "config": config}
        ),
    )

    observed = KafkaConsumer(
        topic,
        bootstrap_servers=[bootstrap],
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=1000,
        value_deserializer=lambda value: json.loads(value) if value else None,
    )
    snapshot_offsets = []
    try:
        def snapshot_observed():
            for records in observed.poll(timeout_ms=1000).values():
                for record in records:
                    value = record.value
                    if isinstance(value, dict) and value.get("op") == "r":
                        snapshot_offsets.append(record.offset)
            return len(snapshot_offsets) >= 3
        wait_for("PostgreSQL Debezium snapshot records", snapshot_observed)
    finally:
        observed.close()

    snapshot_checkpoint = max(snapshot_offsets) + 1

    connection = psycopg2.connect(
        dbname=db_name, user=db_user, password=db_password,
        host="postgres", port=5432,
    )
    connection.autocommit = True
    with connection.cursor() as cursor:
        cursor.execute(
            f'INSERT INTO public."{table_name}" (id, value) '
            "VALUES (4, 'post-snapshot')"
        )
    connection.close()

    data_partition = TopicPartition(topic, 0)
    notification_partition = TopicPartition(notification_topic, 0)
    expired_group = f"{connector_name}-expired-group"
    observer = KafkaConsumer(
        bootstrap_servers=[bootstrap],
        group_id=expired_group,
        enable_auto_commit=False,
    )
    try:
        partitions = [data_partition, notification_partition]

        def event_present():
            beginning = observer.beginning_offsets(partitions)
            end = observer.end_offsets(partitions)
            return end[data_partition] > snapshot_checkpoint

        wait_for("post-snapshot PostgreSQL event", event_present)
        beginning = observer.beginning_offsets(partitions)
        end = observer.end_offsets(partitions)
        observer.assign(partitions)
        observer.commit({
            partition: OffsetAndMetadata(end[partition], "")
            for partition in partitions
        })
        before_commits = {
            partition: observer.committed(partition)
            for partition in partitions
        }
    finally:
        observer.close()

    admin = KafkaAdminClient(bootstrap_servers=[bootstrap])
    try:
        admin.delete_records({data_partition: snapshot_checkpoint + 1})
    finally:
        admin.close()

    verification = KafkaConsumer(bootstrap_servers=[bootstrap], enable_auto_commit=False)
    try:
        verification.assign(partitions)
        retained_beginning = verification.beginning_offsets(partitions)
        retained_end = verification.end_offsets(partitions)
        for partition in partitions:
            committed = before_commits[partition]
            assert retained_beginning[partition] <= committed <= retained_end[partition], (
                retained_beginning, retained_end, before_commits
            )
        assert retained_beginning[data_partition] > snapshot_checkpoint
    finally:
        verification.close()

    ch = clickhouse_connect.get_client(
        host="clickhouse", port=8123,
        username="postgres_cdc_probe",
        password=os.environ["POSTGRES_CDC_PROBE_CLICKHOUSE_PASSWORD"],
    )
    try:
        ch.command(
            "CREATE TABLE IF NOT EXISTS `postgres_cdc_expired_checkpoint_sentinel` "
            "(`id` UInt64, `value` String) ENGINE=MergeTree ORDER BY id"
        )
        ch.command("TRUNCATE TABLE `postgres_cdc_expired_checkpoint_sentinel`")
        ch.insert(
            "postgres_cdc_expired_checkpoint_sentinel",
            [[1, "unchanged"]],
            column_names=["id", "value"],
        )
        before_rows = ch.query(
            "SELECT id, value FROM `postgres_cdc_expired_checkpoint_sentinel`"
        ).result_rows

        profile = SimpleNamespace(
            pk=987654321,
            db_type=DbChoice.POSTGRESQL,
            relationships=SimpleNamespace(all=lambda: []),
        )
        fields = [
            SimpleNamespace(field_name="id", data_type="Int64"),
            SimpleNamespace(field_name="value", data_type="String"),
        ]
        table = SimpleNamespace(
            pk=987654322,
            source=profile,
            schema_name="public",
            table_name=table_name,
            primary_key_fields=["id"],
            cdc_topic_prefix=connector_name,
            fields=SimpleNamespace(all=lambda: fields),
        )
        staging_table = f"rh_expired_stage_{suffix}"
        recovery = SimpleNamespace(
            pk=987654323,
            topic_prefix=connector_name,
            connector_name=connector_name,
            notification_topic=notification_topic,
            consumer_group=f"{connector_name}-expired-group",
            staging_table=staging_table,
            snapshot_end_offsets={"0": snapshot_checkpoint},
            snapshot_start_offset={"partition": 0, "offset": 0},
            snapshot_last_offset=max(snapshot_offsets),
            snapshot_completed=True,
            status="CUTOVER_PENDING",
            Status=SimpleNamespace(
                SNAPSHOTTING="SNAPSHOTTING",
                CUTOVER_PENDING="CUTOVER_PENDING",
            ),
        )
        recording = SimpleNamespace(inserted=False)

        with patch("etl.cdc._required_field_names", return_value={"id", "value"}), \
                patch("etl.cdc._create_cdc_table") as create_table:
            try:
                consume_cdc_table_rebuild_batch(
                    recovery, profile, table, ch, 10,
                )
                raise AssertionError("Expired PostgreSQL publication checkpoint was accepted")
            except RuntimeError as error:
                if "CDC rebuild checkpoint" not in str(error) or "outside Kafka retention" not in str(error):
                    raise

        create_table.assert_not_called()
        assert ch.query(
            f"EXISTS TABLE `{staging_table}`"
        ).result_rows == [(0,)]
        assert ch.query(
            "SELECT id, value FROM `postgres_cdc_expired_checkpoint_sentinel`"
        ).result_rows == before_rows

        committed_check = KafkaConsumer(
            bootstrap_servers=[bootstrap],
            group_id=recovery.consumer_group,
            enable_auto_commit=False,
        )
        try:
            committed_check.assign(partitions)
            assert {
                partition: committed_check.committed(partition)
                for partition in partitions
            } == before_commits
        finally:
            committed_check.close()
    finally:
        ch.close()

    print("REAL_POSTGRES_DEBEZIUM_SNAPSHOT_PASSED", flush=True)
    print("EXPIRED_PUBLICATION_CHECKPOINT_PASSED", flush=True)


if __name__ == "__main__":
    main()
