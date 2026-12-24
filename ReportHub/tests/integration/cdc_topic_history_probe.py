"""Exercise CDC topic-history guards against disposable Kafka and ClickHouse.

Run via REPORTHUB_CDC_TOPIC_HISTORY_PROBE=1 python -m unittest
tests.infrastructure.test_cdc_topic_history_probe -v from ReportHub.
"""

import json
import os
import time
from types import SimpleNamespace
from unittest.mock import patch

import clickhouse_connect
import django
from django.core.management import call_command
from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.admin import KafkaAdminClient, NewPartitions


django.setup()

from control_plane.models import CdcTopicHistory, DbChoice, SourceField, SourceProfile, SourceTable
from etl import cdc
from reports.query_builder import quote_clickhouse_identifier, source_table_clickhouse_name


def committed_offsets(group, partitions):
    consumer = KafkaConsumer(
        bootstrap_servers=["kafka:9092"], group_id=group, enable_auto_commit=False,
        allow_auto_create_topics=False,
    )
    try:
        consumer.assign(partitions)
        return {partition: consumer.committed(partition) for partition in partitions}
    finally:
        consumer.close()


def assert_history_rejected(operation):
    with patch("etl.cdc._create_cdc_table", wraps=cdc._create_cdc_table) as create:
        try:
            operation()
        except RuntimeError as error:
            if "CDC topic history changed" not in str(error):
                raise
        else:
            raise AssertionError("Changed topic history was accepted")
        create.assert_not_called()


def main():
    if os.environ.get("KAFKA_BOOTSTRAP_SERVERS") != "kafka:9092":
        raise RuntimeError("Probe requires its isolated Compose Kafka endpoint")
    call_command("migrate", interactive=False, verbosity=0)
    profile = SourceProfile.objects.create(
        name="history-probe", db_type=DbChoice.POSTGRESQL,
        host="unused", port=5432, database_name="unused", username="unused",
    )
    table = SourceTable.objects.create(
        source=profile, schema_name="public", table_name="events",
        primary_key_fields=["id"],
    )
    SourceField.objects.create(table=table, field_name="id", data_type="INTEGER")
    SourceField.objects.create(table=table, field_name="value", data_type="TEXT")
    generation = cdc._connector_name(profile)
    topic = cdc._topic_name(profile, table)
    notification = f"{generation}.notifications"
    cdc.register_cdc_topic_history(profile, [table], generation, generation, notification)
    histories = {
        history.topic_name: (history.cluster_id, history.topic_id, history.partition_ids)
        for history in CdcTopicHistory.objects.all()
    }
    assert set(histories) == {topic, notification}
    assert histories[topic][2] == [0] and histories[notification][2] == [0]
    cdc.validate_cdc_topic_history([topic, notification], generation)

    producer = KafkaProducer(
        bootstrap_servers=["kafka:9092"],
        key_serializer=lambda value: json.dumps(value).encode(),
        value_serializer=lambda value: json.dumps(value).encode(),
    )
    try:
        producer.send(
            topic, key={"id": 1},
            value={"op": "c", "after": {"id": 1, "value": "stable"}},
            partition=0,
        ).get(timeout=20)
    finally:
        producer.close()

    ch = clickhouse_connect.get_client(
        host="clickhouse", port=8123, username="history_probe",
        password=os.environ["HISTORY_PROBE_CLICKHOUSE_PASSWORD"],
    )
    try:
        stable_group = f"{generation}-stable"
        count = cdc._consume_source_cdc_group(
            profile, ch, [table], 10, stable_group,
            validate_topic_history=True, generation_key=generation,
        )
        warehouse = quote_clickhouse_identifier(source_table_clickhouse_name(table))
        assert count == 1, count
        before_warehouse = ch.query(f"SELECT id, value FROM {warehouse}").result_rows
        assert before_warehouse == [(1, "stable")], before_warehouse
        data0 = TopicPartition(topic, 0)
        assert committed_offsets(stable_group, [data0]) == {data0: 1}
        print("STABLE_HISTORY_CONSUMPTION_PASSED: real row inserted and offset 1 committed", flush=True)

        admin = KafkaAdminClient(bootstrap_servers=["kafka:9092"])
        try:
            admin.create_partitions({topic: NewPartitions(total_count=2)})
            deadline = time.monotonic() + 30
            while time.monotonic() < deadline:
                cluster_id, metadata = cdc._topic_history_snapshot(admin, [topic])
                observed = cdc._parse_topic_history_snapshot(cluster_id, topic, metadata[topic])
                if observed["partition_ids"] == [0, 1]:
                    break
                time.sleep(0.5)
            else:
                raise AssertionError(f"Broker did not expose resized topic: {observed}")
        finally:
            admin.close()
        assert (observed["cluster_id"], observed["topic_id"]) == histories[topic][:2]
        assert CdcTopicHistory.objects.get(topic_name=topic).partition_ids == [0]

        data1 = TopicPartition(topic, 1)
        notice0 = TopicPartition(notification, 0)
        active_group = f"{generation}-mismatch"
        rebuild_group = f"{generation}-rebuild-mismatch"
        active_partitions = [data0, data1]
        rebuild_partitions = [data0, data1, notice0]
        before_active = committed_offsets(active_group, active_partitions)
        before_rebuild = committed_offsets(rebuild_group, rebuild_partitions)
        assert all(offset is None for offset in before_active.values())
        assert all(offset is None for offset in before_rebuild.values())

        staging = "history_probe_stage"
        ch.command(
            f"CREATE TABLE `{staging}` (id Int64, value String) "
            "ENGINE=MergeTree ORDER BY id"
        )
        ch.insert(staging, [[77, "unchanged"]], column_names=["id", "value"])
        before_stage = ch.query(f"SELECT id, value FROM `{staging}`").result_rows
        recovery = SimpleNamespace(
            pk=1, topic_prefix=generation, connector_name=generation,
            notification_topic=notification, consumer_group=rebuild_group,
            staging_table=staging, snapshot_end_offsets={}, status="SNAPSHOTTING",
            Status=SimpleNamespace(CUTOVER_PENDING="CUTOVER_PENDING"),
        )
        assert_history_rejected(lambda: cdc._consume_source_cdc_group(
            profile, ch, [table], 10, active_group,
            validate_topic_history=True, generation_key=generation,
        ))
        assert ch.query(f"SELECT id, value FROM {warehouse}").result_rows == before_warehouse
        assert committed_offsets(active_group, active_partitions) == before_active
        print("RESIZED_HISTORY_ACTIVE_REJECTED: warehouse unchanged; offsets uncommitted", flush=True)

        assert_history_rejected(lambda: cdc.consume_cdc_table_rebuild_batch(
            recovery, profile, table, ch, 10, validate_topic_history=True,
        ))
        assert ch.query(f"SELECT id, value FROM `{staging}`").result_rows == before_stage
        assert ch.query(f"SELECT id, value FROM {warehouse}").result_rows == before_warehouse
        assert committed_offsets(rebuild_group, rebuild_partitions) == before_rebuild
        print("RESIZED_HISTORY_REBUILD_REJECTED: staging unchanged; offsets uncommitted", flush=True)
    finally:
        ch.close()


if __name__ == "__main__":
    main()
