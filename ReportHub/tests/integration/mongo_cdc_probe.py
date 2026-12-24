"""Capture MongoDB Debezium events in a disposable, isolated stack."""

import json
import os
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

import django
import clickhouse_connect
from bson import Decimal128, ObjectId, json_util
from django.core.management import call_command
from django.conf import settings
from django.core.cache import cache
from kafka import KafkaConsumer, KafkaProducer, OffsetAndMetadata, TopicPartition
from kafka.admin import KafkaAdminClient, NewPartitions, NewTopic
from pymongo import MongoClient
from pymongo.errors import ConnectionFailure


os.environ["TMPDIR"] = "/app/logs"
django.setup()

from app.core.celery_app import celery_app
from control_plane.models import (
    CdcTableRebuild, DbChoice, IngestionMode, SourceField, SourceProfile, SourceTable,
)
from etl.cdc import (
    _consume_source_cdc_group, _decode_mongo_cdc_event, _mongo_record_from_message,
    _mongodb_snapshot_offset_committed, _topic_name,
    build_debezium_connector_config, check_mongodb_cdc_readiness, check_mongodb_replica_set,
    consume_cdc_table_rebuild_batch,
)
from reports.query_builder import quote_clickhouse_identifier, source_table_clickhouse_name
from etl.tasks import _run_scheduled_cdc_ingestion, ingest_source_to_clickhouse_task


class CrashBeforeCommit(KafkaConsumer):
    def commit(self, *args, **kwargs):
        os._exit(73)


@celery_app.task(bind=True, name="tests.integration.mongo_cdc_probe.consume_disposable_mongo_events")
def consume_disposable_mongo_events(self, source_id, table_id, group, crash_before_commit=False):
    profile = SourceProfile.objects.get(pk=source_id)
    table = SourceTable.objects.get(pk=table_id, source=profile)
    warehouse = clickhouse_connect.get_client(
        host="clickhouse", port=8123, username="mongo_cdc_test",
        password=os.environ["MONGO_CDC_TEST_PASSWORD"],
    )
    try:
        if crash_before_commit:
            with patch("etl.cdc.KafkaConsumer", CrashBeforeCommit):
                count = _consume_source_cdc_group(profile, warehouse, [table], 100, group)
        else:
            count = _consume_source_cdc_group(profile, warehouse, [table], 100, group)
        return {"count": count, "worker": self.request.hostname}
    finally:
        warehouse.close()


@celery_app.task(bind=True, name="tests.integration.mongo_cdc_probe.run_disposable_scheduled_ingestion")
def run_disposable_scheduled_ingestion(self, source_id, crash_before_commit=False):
    if settings.CDC_EXTERNAL_OPERATION_TRACKING:
        raise RuntimeError("The disposable scheduled probe requires tracking to remain disabled.")
    if crash_before_commit:
        with patch("etl.cdc.KafkaConsumer", CrashBeforeCommit):
            return _run_scheduled_cdc_ingestion(
                self, source_id, batch_size=100, task_queue="mongo_probe",
            )
    return _run_scheduled_cdc_ingestion(self, source_id, batch_size=100, task_queue="mongo_probe")


def wait_for(description, operation, timeout=120):
    deadline = time.monotonic() + timeout
    last_error = None
    while time.monotonic() < deadline:
        try:
            result = operation()
            if result:
                return result
        except (ConnectionFailure, URLError) as error:
            last_error = error
        time.sleep(1)
    raise TimeoutError(f"Timed out waiting for {description}: {last_error}")


def request_connect(path, payload=None, *, method=None):
    data = json.dumps(payload).encode() if payload is not None else None
    request = Request(
        f"http://connect:8083{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(request, timeout=10) as response:
            body = response.read()
            return json.loads(body) if body else None
    except HTTPError as error:
        detail = error.read().decode("utf-8", errors="replace")
        detail = detail.replace(os.environ["MONGO_CDC_TEST_PASSWORD"], "[redacted]")
        raise RuntimeError(f"Kafka Connect HTTP {error.code}: {detail}") from error


def next_event(consumer, expected_op, timeout=90):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        for records in consumer.poll(timeout_ms=1000).values():
            for record in records:
                if record.value and record.value.get("op") == expected_op:
                    return record
    status = request_connect("/connectors/reporthub-source-1/status")
    raise TimeoutError(f"Missing MongoDB {expected_op} event; connector status: {status}")


def source_outage_probe():
    """Exercise a paused MongoDB process without stopping Kafka Connect."""
    password = os.environ["MONGO_CDC_TEST_PASSWORD"]
    client = MongoClient(
        "mongo", 27017, username="mongo_test", password=password, authSource="admin",
        directConnection=True, serverSelectionTimeoutMS=3000, connectTimeoutMS=2000,
        socketTimeoutMS=3000, retryWrites=False,
    )
    warehouse = observer = reader = None
    try:
        wait_for("MongoDB", lambda: client.admin.command("ping"))
        client.admin.command({
            "replSetInitiate": {
                "_id": "rs0", "members": [{"_id": 0, "host": "mongo:27017"}],
            },
        })
        wait_for("MongoDB primary", lambda: client.admin.command("hello").get("isWritablePrimary"))
        collection = client["app_analytics"]["outage_probe"]
        collection.insert_one({"_id": 1, "value": 10})
        call_command("migrate", verbosity=0, interactive=False)
        uri = f"mongodb://mongo_test:{password}@mongo:27017/?authSource=admin&replicaSet=rs0"
        profile = SourceProfile.objects.create(
            name="Isolated source outage", db_type=DbChoice.MONGODB, host="mongo", port=27017,
            username="mongo_test", password=password, database_name="app_analytics",
            mongodb_connection_string=uri,
        )
        table = SourceTable.objects.create(
            source=profile, schema_name="app_analytics", table_name=collection.name,
            primary_key_fields=["_id"],
        )
        for name in ("_id", "value"):
            SourceField.objects.create(table=table, field_name=name, data_type="Int64")
        connector = "reporthub-source-1"
        topic = _topic_name(profile, table)
        group = "reporthub-mongo-outage-probe"
        wait_for("Kafka Connect", lambda: request_connect("/connectors") is not None)
        request_connect("/connectors", {
            "name": connector, "config": build_debezium_connector_config(profile, [table]),
        })
        observer = KafkaConsumer(
            topic, bootstrap_servers=["kafka:9092"], auto_offset_reset="earliest",
            enable_auto_commit=False,
            key_deserializer=lambda value: json.loads(value) if value else None,
            value_deserializer=lambda value: json.loads(value) if value else None,
        )
        warehouse = clickhouse_connect.get_client(
            host="clickhouse", port=8123, username="mongo_cdc_test", password=password,
        )
        reader = KafkaConsumer(
            bootstrap_servers=["kafka:9092"], group_id=group, enable_auto_commit=False,
        )
        snapshot = next_event(observer, "r")
        assert _decode_mongo_cdc_event(snapshot)[2]["value"] == 10
        first_id = _decode_mongo_cdc_event(snapshot)[1]

        def source_position():
            recovery = SimpleNamespace(connector_name=connector, topic_prefix=connector)
            if not _mongodb_snapshot_offset_committed(recovery):
                return None
            response = request_connect(f"/connectors/{connector}/offsets")
            entries = response.get("offsets", [])
            if len(entries) != 1 or entries[0].get("partition") != {"server_id": connector}:
                return None
            return entries[0].get("offset") or None

        snapshot_source = wait_for(
            "snapshot Debezium source checkpoint", source_position, timeout=100,
        )
        collection.update_one({"_id": 1}, {"$set": {"value": 11}})
        before_event = next_event(observer, "u")
        assert _decode_mongo_cdc_event(before_event)[2]["value"] == 11
        partition = TopicPartition(before_event.topic, before_event.partition)
        quoted_table = quote_clickhouse_identifier(source_table_clickhouse_name(table))

        def consume_through(event, expected_rows):
            state = {}

            def check():
                try:
                    _consume_source_cdc_group(profile, warehouse, [table], 100, group)
                except RuntimeError as error:
                    if "did not receive a partition assignment" not in str(error):
                        raise
                    return False
                offset = reader.committed(partition)
                rows = warehouse.query(
                    f"SELECT `_id`, `value` FROM {quoted_table} FINAL "
                    "WHERE `_cdc_deleted` = 0 ORDER BY `_id`"
                ).result_rows
                state.update(offset=offset, rows=rows)
                return offset is not None and offset > event.offset and rows == expected_rows

            try:
                wait_for("ClickHouse rows and consumer offset", check, timeout=120)
            except TimeoutError as error:
                raise TimeoutError(
                    f"Expected rows={expected_rows}, offset>{event.offset}; observed={state}"
                ) from error
            return reader.committed(partition)

        before_consumer = consume_through(before_event, [(first_id, 11)])

        before_source = wait_for(
            "pre-outage committed Debezium source position",
            lambda: (position if (position := source_position()) and position != snapshot_source else None),
            timeout=100,
        )
        print("MONGO_OUTAGE_PAUSE_REQUEST", flush=True)
        if sys.stdin.readline().strip() != "PAUSED":
            raise RuntimeError("Host did not confirm the MongoDB pause")
        try:
            client.admin.command("ping")
            raise AssertionError("MongoDB unexpectedly responded while paused")
        except ConnectionFailure:
            pass
        assert reader.committed(partition) == before_consumer
        outage_source = source_position()
        assert outage_source is not None
        time.sleep(3)
        assert source_position() == outage_source
        assert reader.committed(partition) == before_consumer
        assert warehouse.query(
            f"SELECT `_id`, `value` FROM {quoted_table} FINAL "
            "WHERE `_cdc_deleted` = 0 ORDER BY `_id`"
        ).result_rows == [(first_id, 11)]
        outage_status = request_connect(f"/connectors/{connector}/status")
        print("MONGO_OUTAGE_RESUME_REQUEST", flush=True)
        if sys.stdin.readline().strip() != "RESUMED":
            raise RuntimeError("Host did not confirm the MongoDB resume")
        wait_for("MongoDB after outage", lambda: client.admin.command("ping"), timeout=60)
        assert collection.find_one({"_id": 2}) is None
        collection.insert_one({"_id": 2, "value": 20})
        inserted = next_event(observer, "c", timeout=120)
        assert _decode_mongo_cdc_event(inserted)[2] == {"_id": 2, "value": 20}
        second_id = _decode_mongo_cdc_event(inserted)[1]
        result = collection.update_one({"_id": 1}, {"$set": {"value": 12}})
        assert result.matched_count == 1
        updated = next_event(observer, "u", timeout=120)
        assert _decode_mongo_cdc_event(updated)[1] == first_id
        assert _decode_mongo_cdc_event(updated)[2] == {"_id": 1, "value": 12}
        assert inserted.partition == updated.partition == partition.partition
        assert before_event.offset < inserted.offset < updated.offset
        after_consumer = consume_through(updated, [(first_id, 12), (second_id, 20)])
        after_source = wait_for(
            "post-outage committed Debezium source position",
            lambda: (
                position if (position := source_position())
                and position != outage_source and position != before_source else None
            ),
            timeout=100,
        )
        print(
            "MONGO_SOURCE_OUTAGE_PASSED "
            f"event_offsets={before_event.offset},{inserted.offset},{updated.offset} "
            f"consumer_offsets={before_consumer},{after_consumer} "
            "warehouse_values=11->12,20 "
            f"source_checkpoint_changed={before_source != after_source} "
            f"outage_connector={outage_status['connector']['state']} "
            f"outage_tasks={[task['state'] for task in outage_status['tasks']]}",
            flush=True,
        )
    finally:
        if reader is not None:
            reader.close()
        if observer is not None:
            observer.close()
        if warehouse is not None:
            warehouse.close()
        client.close()


def main():
    password = os.environ["MONGO_CDC_TEST_PASSWORD"]
    client = MongoClient(
        "mongo", 27017, username="mongo_test", password=password,
        authSource="admin", directConnection=True, serverSelectionTimeoutMS=2000,
    )
    wait_for("MongoDB", lambda: client.admin.command("ping"))
    client.admin.command({
        "replSetInitiate": {
            "_id": "rs0",
            "members": [{"_id": 0, "host": "mongo:27017"}],
        },
    })
    wait_for("MongoDB primary", lambda: client.admin.command("hello").get("isWritablePrimary"))
    collection = client["app_analytics"]["documents"]
    snapshot_id = ObjectId()
    collection.insert_one({
        "_id": snapshot_id,
        "value": 1,
        "nested": {"items": [1, "two"]},
        "created": datetime(2026, 1, 2, tzinfo=timezone.utc),
        "amount": Decimal128("12.34"),
    })
    call_command("migrate", verbosity=0, interactive=False)
    uri = f"mongodb://mongo_test:{password}@mongo:27017/?authSource=admin&replicaSet=rs0"
    profile = SourceProfile.objects.create(
        name="Isolated MongoDB", db_type=DbChoice.MONGODB, host="mongo", port=27017,
        username="mongo_test", password=password, database_name="app_analytics",
        mongodb_connection_string=uri,
    )
    profile.refresh_from_db()
    table = SourceTable.objects.create(
        source=profile,
        schema_name="app_analytics", table_name="documents",
        primary_key_fields=["_id"], cdc_topic_prefix="",
    )
    field_types = {"_id": "ObjectId", "value": "Int64", "nested": "JSON", "created": "DateTime"}
    for field_name, data_type in field_types.items():
        SourceField.objects.create(table=table, field_name=field_name, data_type=data_type)
    SourceField.objects.create(
        table=table, field_name="amount", data_type="Decimal", is_selected=False,
    )
    field_types["amount"] = "Decimal"
    readiness = check_mongodb_cdc_readiness(profile)
    assert readiness.topology.status == "ok"
    assert readiness.version.status in {"ok", "untested"}
    assert readiness.change_stream.status == "ok"
    assert readiness.snapshot_access.status == "ok"
    client.admin.command(
        "createUser", "restricted_probe", pwd=password,
        roles=[{"role": "read", "db": "app_analytics"}],
    )
    profile.mongodb_connection_string = (
        f"mongodb://restricted_probe:{password}@mongo:27017/?authSource=admin&replicaSet=rs0"
    )
    limited = check_mongodb_cdc_readiness(profile)
    assert limited.topology.status == "ok"
    assert limited.change_stream.status == "denied"
    assert limited.snapshot_access.status == "ok"
    client.admin.command("createUser", "no_read_probe", pwd=password, roles=[])
    profile.mongodb_connection_string = (
        f"mongodb://no_read_probe:{password}@mongo:27017/?authSource=admin&replicaSet=rs0"
    )
    no_read = check_mongodb_cdc_readiness(profile)
    assert no_read.snapshot_access.status == "denied"
    missing = SourceTable.objects.create(
        source=profile, schema_name="app_analytics", table_name="missing",
        primary_key_fields=["_id"],
    )
    profile.refresh_from_db()
    assert check_mongodb_cdc_readiness(profile).snapshot_access.status == "unknown"
    missing.delete()
    profile.mongodb_connection_string = (
        f"mongodb://mongo_test:{password}@mongo:1/?authSource=admin&replicaSet=rs0"
    )
    unreachable = check_mongodb_cdc_readiness(profile, timeout_ms=500)
    assert unreachable.topology.status == "unreachable"
    assert unreachable.version.status == unreachable.change_stream.status == "unknown"
    standalone = MongoClient(
        "mongo-standalone", 27017, username="mongo_test", password=password,
        authSource="admin", directConnection=True, serverSelectionTimeoutMS=2000,
    )
    try:
        wait_for("standalone MongoDB", lambda: standalone.admin.command("ping"))
        profile.mongodb_connection_string = (
            f"mongodb://mongo_test:{password}@mongo-standalone:27017/?authSource=admin"
        )
        standalone_result = check_mongodb_cdc_readiness(profile)
        assert standalone_result.topology.status == "not_replica_set"
        assert standalone_result.change_stream.status == "unknown"
    finally:
        standalone.close()
    profile.refresh_from_db()
    assert check_mongodb_replica_set(profile).status == "ok"
    profile.mongodb_connection_string = uri.replace("replicaSet=rs0", "replicaSet=wrong")
    assert check_mongodb_replica_set(profile).status == "replica_set_name_mismatch"
    profile.mongodb_connection_string = uri.replace("&replicaSet=rs0", "")
    assert check_mongodb_replica_set(profile).status == "missing_replica_set_name"
    profile.refresh_from_db()
    config = build_debezium_connector_config(profile, [table])
    assert config["mongodb.connection.string"] == uri
    wait_for("Kafka Connect", lambda: request_connect("/connectors") is not None)
    request_connect("/connectors", {"name": "reporthub-source-1", "config": config})
    consumer = KafkaConsumer(
        _topic_name(profile, table), bootstrap_servers=["kafka:9092"],
        auto_offset_reset="earliest", enable_auto_commit=False,
        key_deserializer=lambda value: json.loads(value) if value else None,
        value_deserializer=lambda value: json.loads(value) if value else None,
    )
    try:
        snapshot = next_event(consumer, "r")
        inserted_id = str(snapshot_id)
        collection.insert_one({"_id": inserted_id, "value": 2})
        inserted = next_event(consumer, "c")
        collection.update_one({"_id": snapshot_id}, {"$set": {"value": 3}})
        updated = next_event(consumer, "u")
        collection.delete_one({"_id": inserted_id})
        deleted = next_event(consumer, "d")

        snapshot_document = json_util.loads(snapshot.value["after"])
        inserted_document = json_util.loads(inserted.value["after"])
        updated_document = json_util.loads(updated.value["after"])
        assert json_util.loads(snapshot.key["id"]) == snapshot_id
        assert snapshot_document["_id"] == snapshot_id
        assert snapshot_document["nested"] == {"items": [1, "two"]}
        assert snapshot_document["amount"] == Decimal128("12.34")
        assert json_util.loads(inserted.key["id"]) == inserted_id
        assert inserted_document == {"_id": inserted_id, "value": 2}
        assert json_util.loads(updated.key["id"]) == snapshot_id
        assert updated_document["_id"] == snapshot_id
        assert updated_document["value"] == 3
        assert json_util.loads(deleted.key["id"]) == inserted_id
        assert deleted.value["before"] is None and deleted.value["after"] is None
        assert collection.find_one({"_id": snapshot_id})["value"] == 3
        decoded_snapshot = _decode_mongo_cdc_event(snapshot)
        decoded_insert = _decode_mongo_cdc_event(inserted)
        decoded_update = _decode_mongo_cdc_event(updated)
        decoded_delete = _decode_mongo_cdc_event(deleted)
        assert decoded_snapshot[1] == decoded_update[1]
        assert decoded_insert[1] == decoded_delete[1]
        assert decoded_snapshot[1] != decoded_insert[1]
        assert decoded_snapshot[2]["amount"] == Decimal128("12.34")
        assert decoded_update[2]["value"] == 3
        assert decoded_delete[2] is None
        fields = ["_id", "value", "nested", "created"]
        snapshot_row = _mongo_record_from_message(snapshot, table, fields, field_types)
        insert_row = _mongo_record_from_message(inserted, table, fields, field_types)
        update_row = _mongo_record_from_message(updated, table, fields, field_types)
        delete_row = _mongo_record_from_message(deleted, table, fields, field_types)
        assert snapshot_row["_id"] == update_row["_id"]
        assert insert_row["_id"] == delete_row["_id"] != snapshot_row["_id"]
        assert snapshot_row["nested"] == '{"items":[{"$numberInt":"1"},"two"]}'
        assert update_row["value"] == 3
        assert delete_row["_cdc_deleted"] == 1
        warehouse = clickhouse_connect.get_client(
            host="clickhouse", port=8123, username="mongo_cdc_test", password=password,
        )
        try:
            class FailingInsert:
                def __getattr__(self, name):
                    return getattr(warehouse, name)

                def insert(self, *args, **kwargs):
                    raise RuntimeError("Simulated ClickHouse write failure")

            group = "reporthub-mongo-probe-consumer"

            def expect_write_failure():
                try:
                    _consume_source_cdc_group(profile, FailingInsert(), [table], 100, group)
                except RuntimeError as error:
                    if str(error) != "Simulated ClickHouse write failure":
                        raise
                    return True
                return False

            wait_for("simulated ClickHouse write failure", expect_write_failure)
            offset_reader = KafkaConsumer(bootstrap_servers=["kafka:9092"], group_id=group)
            try:
                partition = TopicPartition(snapshot.topic, snapshot.partition)
                assert offset_reader.committed(partition) is None
            finally:
                offset_reader.close()

            quoted_table = quote_clickhouse_identifier(source_table_clickhouse_name(table))
            target_offsets = {}
            for event in (snapshot, inserted, updated, deleted):
                partition = TopicPartition(event.topic, event.partition)
                target_offsets[partition] = max(target_offsets.get(partition, 0), event.offset + 1)

            def consume_until_complete(consumer_group, expected_value=3):
                offset_reader = KafkaConsumer(
                    bootstrap_servers=["kafka:9092"], group_id=consumer_group,
                    enable_auto_commit=False,
                )
                try:
                    state = {}

                    def consume_and_check():
                        _consume_source_cdc_group(profile, warehouse, [table], 100, consumer_group)
                        offsets = {
                            partition: offset_reader.committed(partition)
                            for partition in target_offsets
                        }
                        state["offsets"] = offsets
                        if any(
                            offsets[partition] is None or offsets[partition] < target
                            for partition, target in target_offsets.items()
                        ):
                            return False
                        rows = warehouse.query(
                            f"SELECT `_id`, `value`, `_cdc_deleted` FROM {quoted_table} FINAL "
                            "WHERE `_cdc_deleted` = 0"
                        ).result_rows
                        tombstones = warehouse.query(
                            f"SELECT `_id`, `value`, `_cdc_deleted` FROM {quoted_table} "
                            "WHERE `_cdc_deleted` = 1"
                        ).result_rows
                        state["rows"] = rows
                        state["tombstones"] = tombstones
                        return (
                            rows == [(snapshot_row["_id"], expected_value, 0)]
                            and (insert_row["_id"], None, 1) in tombstones
                        )

                    try:
                        wait_for("ClickHouse snapshot and changes", consume_and_check)
                    except TimeoutError as error:
                        raise TimeoutError(
                            f"ClickHouse probe timed out: targets={target_offsets}, state={state}"
                        ) from error
                finally:
                    offset_reader.close()

            consume_until_complete(group)
            consume_until_complete("reporthub-mongo-probe-replay")

            class RecordingInsert:
                def __init__(self):
                    self.inserted = False

                def __getattr__(self, name):
                    return getattr(warehouse, name)

                def insert(self, *args, **kwargs):
                    result = warehouse.insert(*args, **kwargs)
                    self.inserted = True
                    return result

            class FailingCommitConsumer(KafkaConsumer):
                def commit(self, *args, **kwargs):
                    raise RuntimeError("Simulated Kafka offset commit failure")

            commit_failure_group = "reporthub-mongo-probe-commit-failure"
            recording = RecordingInsert()

            def expect_commit_failure():
                with patch("etl.cdc.KafkaConsumer", FailingCommitConsumer):
                    try:
                        _consume_source_cdc_group(
                            profile, recording, [table], 100, commit_failure_group,
                        )
                    except RuntimeError as error:
                        if str(error) != "Simulated Kafka offset commit failure":
                            raise
                        return True
                return False

            wait_for("simulated offset commit failure", expect_commit_failure)
            assert recording.inserted
            offset_reader = KafkaConsumer(
                bootstrap_servers=["kafka:9092"], group_id=commit_failure_group,
                enable_auto_commit=False,
            )
            try:
                assert all(offset_reader.committed(partition) is None for partition in target_offsets)
            finally:
                offset_reader.close()
            consume_until_complete(commit_failure_group)

            rebuild = SimpleNamespace(
                pk=1, topic_prefix="reporthub-source-1", connector_name="reporthub-source-1",
                notification_topic="reporthub-mongo-probe-rebuild-notifications",
                consumer_group="reporthub-mongo-probe-rebuild",
                staging_table="reporthub_mongo_probe_stage",
                snapshot_end_offsets={str(partition.partition): offset for partition, offset in target_offsets.items()},
                snapshot_start_offset={"partition": 0, "offset": 0},
                snapshot_last_offset=0, snapshot_completed=True,
                status="CUTOVER_PENDING",
                Status=SimpleNamespace(SNAPSHOTTING="SNAPSHOTTING", CUTOVER_PENDING="CUTOVER_PENDING"),
            )
            admin = KafkaAdminClient(bootstrap_servers=["kafka:9092"])
            try:
                admin.create_topics([
                    NewTopic(rebuild.notification_topic, num_partitions=1, replication_factor=1),
                ])
            finally:
                admin.close()
            wait_for(
                "MongoDB rebuild consumer checkpoint",
                lambda: consume_cdc_table_rebuild_batch(rebuild, profile, table, warehouse, 100),
            )
            stage_rows = warehouse.query(
                "SELECT `_id`, `value` FROM `reporthub_mongo_probe_stage` FINAL "
                "WHERE `_cdc_deleted` = 0"
            ).result_rows
            assert stage_rows == [(snapshot_row["_id"], 3)]

            snapshot_collection = client["app_analytics"]["snapshot_probe"]
            snapshot_collection.insert_many([
                {"_id": index, "value": index} for index in range(32)
            ])
            snapshot_table = SourceTable.objects.create(
                source=profile, schema_name="app_analytics", table_name="snapshot_probe",
                primary_key_fields=["_id"],
            )
            for name, data_type in (("_id", "Int64"), ("value", "Int64")):
                SourceField.objects.create(table=snapshot_table, field_name=name, data_type=data_type)
            connector_name = "reporthub-mongo-probe-snapshot"
            notification_topic = f"{connector_name}.notifications"
            snapshot_topic = _topic_name(profile, snapshot_table, connector_name)
            admin = KafkaAdminClient(bootstrap_servers=["kafka:9092"])
            try:
                admin.create_topics([
                    NewTopic(snapshot_topic, num_partitions=1, replication_factor=1),
                    NewTopic(notification_topic, num_partitions=1, replication_factor=1),
                ])
            finally:
                admin.close()
            snapshot_config = build_debezium_connector_config(
                profile, [snapshot_table], connector_name=connector_name,
                topic_prefix=connector_name, notification_topic=notification_topic,
            )
            assert snapshot_config["heartbeat.interval.ms"] == "10000"
            request_connect("/connectors", {"name": connector_name, "config": snapshot_config})
            snapshot_observer = KafkaConsumer(
                snapshot_topic, bootstrap_servers=["kafka:9092"],
                auto_offset_reset="earliest", enable_auto_commit=False,
                value_deserializer=lambda value: json.loads(value) if value else None,
            )
            try:
                markers = []

                def snapshot_markers_observed():
                    for records in snapshot_observer.poll(timeout_ms=1000).values():
                        for record in records:
                            if record.value and record.value.get("op") == "r":
                                markers.append(record.value.get("source", {}).get("snapshot"))
                    return len(markers) >= 32

                wait_for("MongoDB snapshot marker observation", snapshot_markers_observed, timeout=120)
                assert markers.count("last") == 1
                assert markers[-1] == "last"
            finally:
                snapshot_observer.close()
            snapshot_rebuild = CdcTableRebuild.objects.create(
                source_table=snapshot_table, topic_prefix=connector_name, connector_name=connector_name,
                notification_topic=notification_topic, consumer_group=f"{connector_name}-group",
                staging_table="reporthub_mongo_probe_snapshot_stage",
            )

            def snapshot_drained():
                snapshot_rebuild.refresh_from_db()
                try:
                    return consume_cdc_table_rebuild_batch(
                        snapshot_rebuild, profile, snapshot_table, warehouse, 3,
                    )
                except RuntimeError as error:
                    if "did not receive a partition assignment" not in str(error):
                        raise
                    return False

            try:
                wait_for("MongoDB snapshot completion and checkpoint drain", snapshot_drained, timeout=180)
            except TimeoutError as error:
                snapshot_rebuild.refresh_from_db()
                offsets = request_connect(f"/connectors/{connector_name}/offsets")
                entries = offsets.get("offsets") if isinstance(offsets, dict) else None
                offset = entries[0].get("offset") if (
                    isinstance(entries, list) and len(entries) == 1
                    and isinstance(entries[0], dict)
                ) else None
                raise TimeoutError(
                    "Snapshot checkpoint did not drain: "
                    f"notification={snapshot_rebuild.snapshot_completed}, "
                    f"final_marker={snapshot_rebuild.snapshot_last_offset is not None}, "
                    f"source_offset_type={type(offset).__name__}, "
                    f"source_offset_in_snapshot={offset.get('initsync') if isinstance(offset, dict) else None}, "
                    f"source_offset_seconds_type={type(offset.get('sec')).__name__ if isinstance(offset, dict) else None}"
                ) from error
            assert snapshot_rebuild.status == "CUTOVER_PENDING"
            assert snapshot_rebuild.snapshot_end_offsets["0"] >= 32
            assert snapshot_rebuild.snapshot_start_offset["partition"] == 0
            assert snapshot_rebuild.snapshot_completed
            assert snapshot_rebuild.snapshot_last_offset == 31
            snapshot_rows = warehouse.query(
                "SELECT `value` FROM `reporthub_mongo_probe_snapshot_stage` FINAL "
                "WHERE `_cdc_deleted` = 0 ORDER BY `value`"
            ).result_rows
            assert snapshot_rows == [(index,) for index in range(32)]

            connector_path = f"/connectors/{connector_name}"
            request_connect(f"{connector_path}/stop", method="PUT")

            def snapshot_connector_stopped():
                status = request_connect(f"{connector_path}/status")
                return status["connector"]["state"] == "STOPPED" and not status["tasks"]

            wait_for("snapshot connector stop", snapshot_connector_stopped)
            snapshot_collection.update_one({"_id": 0}, {"$set": {"value": 1234}})
            request_connect(f"{connector_path}/resume", method="PUT")

            def snapshot_connector_running():
                status = request_connect(f"{connector_path}/status")
                return (
                    status["connector"]["state"] == "RUNNING"
                    and status["tasks"]
                    and all(task["state"] == "RUNNING" for task in status["tasks"])
                )

            wait_for("snapshot connector resume", snapshot_connector_running)
            snapshot_table.cdc_topic_prefix = connector_name
            active_group = f"{connector_name}-restart-active"
            active_reader = KafkaConsumer(
                bootstrap_servers=["kafka:9092"], group_id=active_group,
                enable_auto_commit=False,
            )
            try:
                data_partition = TopicPartition(snapshot_topic, 0)

                def consume_after_connector_restart():
                    try:
                        with patch("etl.cdc._create_cdc_table", return_value=(
                            "`reporthub_mongo_probe_snapshot_stage`", ["_id", "value"],
                        )):
                            _consume_source_cdc_group(
                                profile, warehouse, [snapshot_table], 10, active_group,
                                initial_offsets=snapshot_rebuild.snapshot_end_offsets,
                            )
                    except RuntimeError as error:
                        if "did not receive a partition assignment" not in str(error):
                            raise
                        return False
                    rows = warehouse.query(
                        "SELECT `value` FROM `reporthub_mongo_probe_snapshot_stage` FINAL "
                        "WHERE `_cdc_deleted` = 0 ORDER BY `value`"
                    ).result_rows
                    committed = active_reader.committed(data_partition)
                    return (
                        rows == [(index,) for index in range(1, 32)] + [(1234,)]
                        and committed is not None
                        and committed > snapshot_rebuild.snapshot_end_offsets["0"]
                    )

                wait_for("post-restart change from rebuild checkpoint", consume_after_connector_restart)
            finally:
                active_reader.close()

            notification_reader = KafkaConsumer(
                bootstrap_servers=["kafka:9092"], group_id=snapshot_rebuild.consumer_group,
                enable_auto_commit=False,
                value_deserializer=lambda value: json.loads(value) if value else None,
            )
            notification_partition = TopicPartition(notification_topic, 0)
            producer = KafkaProducer(
                bootstrap_servers=["kafka:9092"],
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            )
            try:
                before_resume = notification_reader.committed(notification_partition)

                def reject_skipped_snapshot():
                    try:
                        consume_cdc_table_rebuild_batch(
                            snapshot_rebuild, profile, snapshot_table, warehouse, 3,
                        )
                    except RuntimeError as error:
                        if "did not receive a partition assignment" in str(error):
                            return False
                        if "skipped initial snapshot" not in str(error):
                            raise
                        assert notification_reader.committed(notification_partition) == before_resume
                        return True
                    return False

                wait_for("resumed connector snapshot rejection", reject_skipped_snapshot)

                # Advance only this disposable test group to exercise the separate
                # synthetic restarted-snapshot case; production recovery must not skip it.
                notification_reader.assign([notification_partition])
                notification_reader.seek(notification_partition, before_resume or 0)

                def skip_test_notification():
                    for records in notification_reader.poll(timeout_ms=1000).values():
                        for record in records:
                            if (
                                record.value
                                and record.value.get("aggregate_type") == "Initial Snapshot"
                                and record.value.get("type") == "SKIPPED"
                            ):
                                notification_reader.seek(notification_partition, record.offset + 1)
                                notification_reader.commit()
                                return True
                    return False

                wait_for("test-only notification advancement", skip_test_notification)
                for _ in range(5):
                    producer.send(notification_topic, {
                        "type": "IN_PROGRESS", "aggregate_type": "Initial Snapshot",
                        "additional_data": {"connector_name": connector_name},
                    }).get(timeout=30)
                producer.send(notification_topic, {
                    "type": "STARTED", "aggregate_type": "Initial Snapshot",
                    "additional_data": {"connector_name": connector_name},
                }).get(timeout=30)

                def check_notification_backlog():
                    try:
                        drained = consume_cdc_table_rebuild_batch(
                            snapshot_rebuild, profile, snapshot_table, warehouse, 3,
                        )
                    except RuntimeError as error:
                        if "did not receive a partition assignment" not in str(error):
                            raise
                        return False
                    assert not drained
                    return True

                wait_for("pending notification barrier", check_notification_backlog, timeout=90)

                def reject_restarted_snapshot():
                    snapshot_rebuild.refresh_from_db()
                    before = notification_reader.committed(notification_partition)
                    try:
                        consume_cdc_table_rebuild_batch(
                            snapshot_rebuild, profile, snapshot_table, warehouse, 3,
                        )
                    except RuntimeError as error:
                        if "restarted snapshot" not in str(error):
                            raise
                        assert notification_reader.committed(notification_partition) == before
                        return True
                    return False

                wait_for("restarted snapshot rejection", reject_restarted_snapshot, timeout=90)
            finally:
                producer.close()
                notification_reader.close()

            admin = KafkaAdminClient(bootstrap_servers=["kafka:9092"])
            try:
                admin.delete_records({TopicPartition(snapshot_topic, 0): 1})
            finally:
                admin.close()
            retention_rebuild = SimpleNamespace(
                pk=snapshot_rebuild.pk, topic_prefix=connector_name,
                connector_name=connector_name, notification_topic=notification_topic,
                consumer_group=f"{connector_name}-retention-test",
                staging_table=snapshot_rebuild.staging_table,
                snapshot_end_offsets=snapshot_rebuild.snapshot_end_offsets,
                snapshot_start_offset=snapshot_rebuild.snapshot_start_offset,
                snapshot_last_offset=snapshot_rebuild.snapshot_last_offset,
                snapshot_completed=True, status="CUTOVER_PENDING",
                Status=SimpleNamespace(SNAPSHOTTING="SNAPSHOTTING", CUTOVER_PENDING="CUTOVER_PENDING"),
            )
            try:
                consume_cdc_table_rebuild_batch(
                    retention_rebuild, profile, snapshot_table, warehouse, 3,
                )
                raise AssertionError("A rebuild resumed after Kafka discarded snapshot records")
            except RuntimeError as error:
                assert "outside Kafka retention" in str(error)

            snapshot_table.cdc_topic_prefix = connector_name
            with patch("etl.cdc._create_cdc_table", return_value=(
                "`reporthub_mongo_probe_snapshot_stage`", ["_id", "value"],
            )):
                def reject_ingestion_retention_gap():
                    try:
                        _consume_source_cdc_group(
                            profile, warehouse, [snapshot_table], 10,
                            f"{connector_name}-active-retention-test",
                        )
                    except RuntimeError as error:
                        if "did not receive a partition assignment" in str(error):
                            return False
                        if "outside Kafka retention" not in str(error):
                            raise
                        return True
                    raise AssertionError("An active consumer accepted a Kafka retention gap")

                wait_for("active consumer retention rejection", reject_ingestion_retention_gap)

            relational_group = f"{connector_name}-relational-retention-test"
            offset_writer = KafkaConsumer(
                bootstrap_servers=["kafka:9092"], group_id=relational_group,
                enable_auto_commit=False,
            )
            try:
                partition = TopicPartition(snapshot_topic, 0)
                offset_writer.assign([partition])
                offset_writer.commit({partition: OffsetAndMetadata(0, "")})
            finally:
                offset_writer.close()

            with patch.object(profile, "db_type", DbChoice.POSTGRESQL), \
                    patch("etl.cdc._create_cdc_table") as create_table:
                for group, checkpoint in (
                    (f"{relational_group}-missing", None),
                    (relational_group, None),
                    (f"{relational_group}-checkpoint", {"0": 0}),
                ):
                    def reject_relational_retention_gap():
                        try:
                            _consume_source_cdc_group(
                                profile, warehouse, [snapshot_table], 10, group,
                                initial_offsets=checkpoint,
                            )
                        except RuntimeError as error:
                            if "did not receive a partition assignment" in str(error):
                                return False
                            if "outside Kafka retention" not in str(error):
                                raise
                            return True
                        raise AssertionError("A relational consumer accepted a Kafka retention gap")

                    wait_for("relational consumer retention rejection", reject_relational_retention_gap)

                relational_rebuild = SimpleNamespace(
                    pk=snapshot_rebuild.pk, topic_prefix=connector_name,
                    connector_name=connector_name, notification_topic=notification_topic,
                    consumer_group=f"{relational_group}-rebuild",
                    staging_table=snapshot_rebuild.staging_table,
                    snapshot_end_offsets={}, status="SNAPSHOTTING",
                    Status=SimpleNamespace(
                        SNAPSHOTTING="SNAPSHOTTING", CUTOVER_PENDING="CUTOVER_PENDING",
                    ),
                )

                def reject_relational_rebuild_gap():
                    try:
                        consume_cdc_table_rebuild_batch(
                            relational_rebuild, profile, snapshot_table, warehouse, 10,
                        )
                    except RuntimeError as error:
                        if "did not receive a partition assignment" in str(error):
                            return False
                        if "outside Kafka retention" not in str(error):
                            raise
                        return True
                    raise AssertionError("A relational rebuild accepted a Kafka retention gap")

                wait_for("relational rebuild retention rejection", reject_relational_rebuild_gap)
                create_table.assert_not_called()

            # Expire the actual snapshot checkpoint while keeping the consumer
            # offsets inside retention, so only checkpoint validation can reject it.
            checkpoint = snapshot_rebuild.snapshot_end_offsets["0"]
            data_partition = TopicPartition(snapshot_topic, 0)
            notification_partition = TopicPartition(notification_topic, 0)
            admin = KafkaAdminClient(bootstrap_servers=["kafka:9092"])
            try:
                admin.delete_records({data_partition: checkpoint + 1})
            finally:
                admin.close()

            for db_type in (DbChoice.POSTGRESQL, DbChoice.MONGODB):
                group = f"{connector_name}-expired-publication-{db_type}"
                observer = KafkaConsumer(
                    bootstrap_servers=["kafka:9092"], group_id=group,
                    enable_auto_commit=False,
                )
                try:
                    partitions = [data_partition, notification_partition]

                    def current_bounds():
                        beginning = observer.beginning_offsets(partitions)
                        end = observer.end_offsets(partitions)
                        if beginning[data_partition] <= checkpoint:
                            return False
                        assert beginning[data_partition] <= end[data_partition]
                        return beginning, end

                    beginning, end = wait_for("expired publication checkpoint", current_bounds)
                    observer.assign(partitions)
                    observer.commit({
                        partition: OffsetAndMetadata(end[partition], "")
                        for partition in partitions
                    })
                    before = {partition: observer.committed(partition) for partition in partitions}
                    assert all(
                        beginning[partition] <= before[partition] <= end[partition]
                        for partition in partitions
                    )
                    recovery = SimpleNamespace(
                        pk=snapshot_rebuild.pk, topic_prefix=connector_name,
                        connector_name=connector_name, notification_topic=notification_topic,
                        consumer_group=group, staging_table=snapshot_rebuild.staging_table,
                        snapshot_end_offsets=snapshot_rebuild.snapshot_end_offsets,
                        snapshot_start_offset=snapshot_rebuild.snapshot_start_offset,
                        snapshot_last_offset=snapshot_rebuild.snapshot_last_offset,
                        snapshot_completed=True, status="CUTOVER_PENDING",
                        Status=SimpleNamespace(
                            SNAPSHOTTING="SNAPSHOTTING", CUTOVER_PENDING="CUTOVER_PENDING",
                        ),
                    )
                    recording = RecordingInsert()
                    with patch.object(profile, "db_type", db_type), \
                            patch("etl.cdc._create_cdc_table") as create_table:
                        def reject_expired_publication_checkpoint():
                            try:
                                consume_cdc_table_rebuild_batch(
                                    recovery, profile, snapshot_table, recording, 10,
                                )
                            except RuntimeError as error:
                                if "did not receive a partition assignment" in str(error):
                                    return False
                                if "CDC rebuild checkpoint" not in str(error) or \
                                        "outside Kafka retention" not in str(error):
                                    raise
                                return True
                            raise AssertionError("A rebuild accepted an expired publication checkpoint")

                        wait_for("expired publication checkpoint rejection", reject_expired_publication_checkpoint)
                        create_table.assert_not_called()
                    assert not recording.inserted
                    assert {
                        partition: observer.committed(partition) for partition in partitions
                    } == before
                finally:
                    observer.close()
            print("EXPIRED_PUBLICATION_CHECKPOINT_PASSED", flush=True)

            partition_prefix = f"{connector_name}-partition-change"
            partition_group = f"{partition_prefix}-group"
            with patch.object(profile, "db_type", DbChoice.POSTGRESQL), \
                    patch.object(snapshot_table, "cdc_topic_prefix", partition_prefix):
                partition_topic = _topic_name(profile, snapshot_table)
                admin = KafkaAdminClient(bootstrap_servers=["kafka:9092"])
                try:
                    admin.create_topics([
                        NewTopic(partition_topic, num_partitions=1, replication_factor=1),
                    ])
                    offset_writer = KafkaConsumer(
                        bootstrap_servers=["kafka:9092"], group_id=partition_group,
                        enable_auto_commit=False,
                    )
                    try:
                        partition = TopicPartition(partition_topic, 0)
                        offset_writer.assign([partition])
                        offset_writer.commit({partition: OffsetAndMetadata(0, "")})
                    finally:
                        offset_writer.close()
                    admin.create_partitions({partition_topic: NewPartitions(2)})
                finally:
                    admin.close()

                with patch("etl.cdc._create_cdc_table") as create_table:
                    def reject_partition_change():
                        try:
                            _consume_source_cdc_group(
                                profile, warehouse, [snapshot_table], 10, partition_group,
                            )
                        except RuntimeError as error:
                            if "partition assignment" in str(error):
                                return False
                            if "incomplete committed partition offsets" not in str(error):
                                raise
                            return True
                        raise AssertionError("A relational consumer accepted a new partition")

                    wait_for("relational partition change rejection", reject_partition_change)
                    create_table.assert_not_called()
                verifier = KafkaConsumer(
                    bootstrap_servers=["kafka:9092"], group_id=partition_group,
                    enable_auto_commit=False,
                )
                try:
                    assert verifier.committed(TopicPartition(partition_topic, 1)) is None
                finally:
                    verifier.close()

            empty_collection = client["app_analytics"]["empty_snapshot_probe"]
            empty_collection.database.create_collection(empty_collection.name)
            empty_table = SourceTable.objects.create(
                source=profile, schema_name="app_analytics", table_name=empty_collection.name,
                primary_key_fields=["_id"],
            )
            SourceField.objects.create(
                table=empty_table, field_name="_id", data_type="ObjectId",
            )
            empty_connector = "reporthub-mongo-probe-empty-snapshot"
            empty_topic = _topic_name(profile, empty_table, empty_connector)
            empty_notification = f"{empty_connector}.notifications"
            admin = KafkaAdminClient(bootstrap_servers=["kafka:9092"])
            try:
                admin.create_topics([
                    NewTopic(empty_topic, num_partitions=1, replication_factor=1),
                    NewTopic(empty_notification, num_partitions=1, replication_factor=1),
                ])
            finally:
                admin.close()
            empty_config = build_debezium_connector_config(
                profile, [empty_table], connector_name=empty_connector,
                topic_prefix=empty_connector, notification_topic=empty_notification,
            )
            assert empty_config["heartbeat.interval.ms"] == "10000"
            request_connect("/connectors", {"name": empty_connector, "config": empty_config})
            empty_rebuild = CdcTableRebuild.objects.create(
                source_table=empty_table, connector_name=empty_connector,
                topic_prefix=empty_connector, notification_topic=empty_notification,
                consumer_group=f"{empty_connector}-group",
                staging_table="reporthub_mongo_probe_empty_stage",
            )

            def empty_snapshot_observed():
                empty_rebuild.refresh_from_db()
                try:
                    drained = consume_cdc_table_rebuild_batch(
                        empty_rebuild, profile, empty_table, warehouse, 10,
                    )
                except RuntimeError as error:
                    if "did not receive a partition assignment" not in str(error):
                        raise
                    return False
                assert not drained
                return empty_rebuild.snapshot_completed

            wait_for("empty MongoDB snapshot notification", empty_snapshot_observed, timeout=180)
            assert empty_rebuild.status == "SNAPSHOTTING"
            assert empty_rebuild.snapshot_last_offset is None

            empty_offset_state = {}

            def empty_source_offset_committed():
                offsets = request_connect(f"/connectors/{empty_connector}/offsets")
                entries = offsets.get("offsets") if isinstance(offsets, dict) else None
                if not entries:
                    return False
                matching = [
                    entry for entry in entries
                    if isinstance(entry, dict)
                    and entry.get("partition") == {"server_id": empty_connector}
                ]
                if len(matching) != 1:
                    return False
                offset = matching[0].get("offset")
                empty_offset_state["offset_type"] = type(offset).__name__
                if isinstance(offset, dict):
                    empty_offset_state["in_snapshot"] = offset.get("initsync")
                    empty_offset_state["seconds_type"] = type(offset.get("sec")).__name__
                return _mongodb_snapshot_offset_committed(empty_rebuild)

            try:
                wait_for("empty snapshot source-offset checkpoint", empty_source_offset_committed, timeout=150)
            except TimeoutError as error:
                raise TimeoutError(
                    f"Empty snapshot source-offset checkpoint unavailable: {empty_offset_state}"
                ) from error

            scheduled_collection = client["app_analytics"]["scheduled_probe"]
            scheduled_collection.insert_one({"_id": 42, "value": 1})
            scheduled_profile = SourceProfile.objects.create(
                name="Isolated scheduled MongoDB", db_type=DbChoice.MONGODB,
                host="mongo", port=27017, username="mongo_test", password=password,
                database_name="app_analytics", mongodb_connection_string=uri,
                ingestion_mode=IngestionMode.CDC,
            )
            scheduled_table = SourceTable.objects.create(
                source=scheduled_profile, schema_name="app_analytics",
                table_name="scheduled_probe", primary_key_fields=["_id"],
            )
            for name in ("_id", "value"):
                SourceField.objects.create(table=scheduled_table, field_name=name, data_type="Int64")
            scheduled_topic = _topic_name(scheduled_profile, scheduled_table)
            admin = KafkaAdminClient(bootstrap_servers=["kafka:9092"])
            try:
                admin.create_topics([
                    NewTopic(scheduled_topic, num_partitions=1, replication_factor=1),
                ])
            finally:
                admin.close()

            profile.ingestion_mode = IngestionMode.CDC
            profile.save(update_fields=["ingestion_mode"])
            worker_name = "mongo-probe@localhost"
            with tempfile.TemporaryFile(mode="w+t") as worker_output:
                def start_worker():
                    return subprocess.Popen([
                        sys.executable, "-m", "celery", "-A", "config", "worker",
                        "--pool=solo", "--concurrency=1", "--queues=mongo_probe",
                        "--without-gossip", "--without-mingle", "--without-heartbeat",
                        "--include=tests.integration.mongo_cdc_probe", "--loglevel=WARNING",
                        f"--hostname={worker_name}",
                    ], stdout=worker_output, stderr=subprocess.STDOUT)

                worker = start_worker()
                try:
                    def worker_ready():
                        if worker.poll() is not None:
                            raise RuntimeError("The isolated Celery worker exited before becoming ready.")
                        return celery_app.control.ping(destination=[worker_name], timeout=1)

                    wait_for("isolated Celery worker", worker_ready, timeout=60)
                    blocked = ingest_source_to_clickhouse_task.apply_async(
                        args=[profile.pk], queue="mongo_probe",
                    ).get(timeout=45, propagate=False)
                    assert isinstance(blocked, RuntimeError)
                    assert "MongoDB CDC ingestion is not supported" in str(blocked)

                    scheduled_name = quote_clickhouse_identifier(
                        source_table_clickhouse_name(scheduled_table)
                    )

                    def scheduled_value_is(expected):
                        try:
                            result = run_disposable_scheduled_ingestion.apply_async(
                                args=[scheduled_profile.pk], queue="mongo_probe",
                            ).get(timeout=60)
                        except RuntimeError as error:
                            if "did not receive a partition assignment" not in str(error):
                                raise
                            return False
                        assert result.startswith("Processed ")
                        rows = warehouse.query(
                            f"SELECT `value` FROM {scheduled_name} FINAL WHERE `_cdc_deleted` = 0"
                        ).result_rows
                        return rows == [(expected,)]

                    wait_for(
                        "scheduled ingestion snapshot",
                        lambda: scheduled_value_is(1), timeout=180,
                    )
                    scheduled_collection.update_one({"_id": 42}, {"$set": {"value": 2}})
                    wait_for(
                        "scheduled ingestion update",
                        lambda: scheduled_value_is(2), timeout=180,
                    )
                    scheduled_profile.refresh_from_db()
                    assert scheduled_profile.last_sync_status == "SUCCESS"

                    scheduled_observer = KafkaConsumer(
                        scheduled_topic, bootstrap_servers=["kafka:9092"],
                        auto_offset_reset="earliest", enable_auto_commit=False,
                        key_deserializer=lambda value: json.loads(value) if value else None,
                        value_deserializer=lambda value: json.loads(value) if value else None,
                    )
                    scheduled_reader = KafkaConsumer(
                        bootstrap_servers=["kafka:9092"],
                        group_id=f"reporthub-source-{scheduled_profile.pk}",
                        enable_auto_commit=False,
                    )
                    try:
                        scheduled_collection.update_one({"_id": 42}, {"$set": {"value": 3}})
                        scheduled_event = next_event(scheduled_observer, "u")
                        scheduled_partition = TopicPartition(scheduled_event.topic, scheduled_event.partition)
                        before_scheduled_crash = scheduled_reader.committed(scheduled_partition)
                        assert before_scheduled_crash is not None
                        crash_result = run_disposable_scheduled_ingestion.apply_async(
                            args=[scheduled_profile.pk, True], queue="mongo_probe",
                        )
                        try:
                            exit_code = worker.wait(timeout=45)
                        except subprocess.TimeoutExpired as error:
                            if crash_result.ready():
                                crash_result.get(propagate=True)
                            raise RuntimeError("The scheduled probe did not crash at commit.") from error
                        assert exit_code == 73
                        assert scheduled_reader.committed(scheduled_partition) == before_scheduled_crash
                        rows = warehouse.query(
                            f"SELECT `value` FROM {scheduled_name} FINAL WHERE `_cdc_deleted` = 0"
                        ).result_rows
                        assert rows == [(3,)]
                        assert cache.get(f"reporthub:cdc-ingestion:{scheduled_profile.pk}") is not None
                        worker = start_worker()
                        wait_for("restarted scheduled worker", worker_ready, timeout=60)
                        blocked_by_lock = run_disposable_scheduled_ingestion.apply_async(
                            args=[scheduled_profile.pk], queue="mongo_probe",
                        ).get(timeout=45)
                        assert "already running; queued a retry" in blocked_by_lock
                    finally:
                        scheduled_observer.close()
                        scheduled_reader.close()

                    worker_group = "reporthub-mongo-probe-worker"
                    offset_reader = KafkaConsumer(
                        bootstrap_servers=["kafka:9092"], group_id=worker_group,
                        enable_auto_commit=False,
                    )
                    try:
                        def worker_consumed():
                            result = consume_disposable_mongo_events.apply_async(
                                args=[profile.pk, table.pk, worker_group], queue="mongo_probe",
                            ).get(timeout=45)
                            assert result["worker"] == worker_name
                            offsets = {
                                partition: offset_reader.committed(partition)
                                for partition in target_offsets
                            }
                            return all(
                                offsets[partition] is not None and offsets[partition] >= target
                                for partition, target in target_offsets.items()
                            )

                        wait_for("Celery worker consumption", worker_consumed, timeout=120)
                    finally:
                        offset_reader.close()
                    rows = warehouse.query(
                        f"SELECT `_id`, `value` FROM {quoted_table} FINAL WHERE `_cdc_deleted` = 0"
                    ).result_rows
                    assert rows == [(snapshot_row["_id"], 3)]

                    collection.update_one({"_id": snapshot_id}, {"$set": {"value": 4}})
                    crash_event = next_event(consumer, "u")
                    crash_partition = TopicPartition(crash_event.topic, crash_event.partition)
                    offset_reader = KafkaConsumer(
                        bootstrap_servers=["kafka:9092"], group_id=worker_group,
                        enable_auto_commit=False,
                    )
                    try:
                        before_crash = offset_reader.committed(crash_partition)
                        assert before_crash is not None and before_crash <= crash_event.offset
                        crash_result = consume_disposable_mongo_events.apply_async(
                            args=[profile.pk, table.pk, worker_group, True], queue="mongo_probe",
                        )
                        try:
                            exit_code = worker.wait(timeout=45)
                        except subprocess.TimeoutExpired as error:
                            if crash_result.ready():
                                crash_result.get(propagate=True)
                            raise RuntimeError("The isolated worker did not crash at commit.") from error
                        assert exit_code == 73
                        assert offset_reader.committed(crash_partition) == before_crash
                        rows = warehouse.query(
                            f"SELECT `_id`, `value` FROM {quoted_table} FINAL WHERE `_cdc_deleted` = 0"
                        ).result_rows
                        assert rows == [(snapshot_row["_id"], 4)]

                        worker = start_worker()
                        wait_for("restarted Celery worker", worker_ready, timeout=60)

                        def worker_replayed():
                            try:
                                consume_disposable_mongo_events.apply_async(
                                    args=[profile.pk, table.pk, worker_group], queue="mongo_probe",
                                ).get(timeout=45)
                            except RuntimeError as error:
                                if "did not receive a partition assignment" not in str(error):
                                    raise
                                return False
                            committed = offset_reader.committed(crash_partition)
                            return committed is not None and committed > crash_event.offset

                        wait_for("Celery worker replay after crash", worker_replayed, timeout=120)
                        rows = warehouse.query(
                            f"SELECT `_id`, `value` FROM {quoted_table} FINAL WHERE `_cdc_deleted` = 0"
                        ).result_rows
                        assert rows == [(snapshot_row["_id"], 4)]
                    finally:
                        offset_reader.close()
                finally:
                    if worker.poll() is None:
                        worker.terminate()
                        try:
                            worker.wait(timeout=30)
                        except subprocess.TimeoutExpired:
                            worker.kill()
                            worker.wait(timeout=10)

            collection.update_one({"_id": snapshot_id}, {"$set": {"new_field": "new value"}})
            drift_event = next_event(consumer, "u")
            drift_partition = TopicPartition(drift_event.topic, drift_event.partition)
            offset_reader = KafkaConsumer(
                bootstrap_servers=["kafka:9092"], group_id=group,
                enable_auto_commit=False,
            )
            try:
                before_drift = offset_reader.committed(drift_partition)
                recording = RecordingInsert()

                def expect_schema_drift():
                    try:
                        _consume_source_cdc_group(profile, recording, [table], 100, group)
                    except RuntimeError as error:
                        if "absent from discovered metadata" not in str(error):
                            raise
                        return True
                    return False

                wait_for("MongoDB schema drift rejection", expect_schema_drift)
                assert not recording.inserted
                assert offset_reader.committed(drift_partition) == before_drift
            finally:
                offset_reader.close()
            SourceField.objects.create(
                table=table, field_name="new_field", data_type="String", is_selected=False,
            )
            target_offsets[drift_partition] = drift_event.offset + 1
            consume_until_complete(group, expected_value=4)

            connector_path = "/connectors/reporthub-source-1"
            request_connect(f"{connector_path}/pause", method="PUT")

            def connector_is_paused():
                status = request_connect(f"{connector_path}/status")
                return (
                    status["connector"]["state"] == "PAUSED"
                    and status["tasks"]
                    and all(task["state"] == "PAUSED" for task in status["tasks"])
                )

            wait_for("Debezium connector pause", connector_is_paused)
            collection.update_one({"_id": snapshot_id}, {"$set": {"value": 5}})
            request_connect(f"{connector_path}/resume", method="PUT")

            def connector_is_running():
                status = request_connect(f"{connector_path}/status")
                return (
                    status["connector"]["state"] == "RUNNING"
                    and status["tasks"]
                    and all(task["state"] == "RUNNING" for task in status["tasks"])
                )

            wait_for("Debezium connector resume", connector_is_running)
            resumed = next_event(consumer, "u")
            assert _decode_mongo_cdc_event(resumed)[2]["value"] == 5
            resumed_partition = TopicPartition(resumed.topic, resumed.partition)
            target_offsets[resumed_partition] = resumed.offset + 1
            consume_until_complete(group, expected_value=5)

            added_field = SourceField.objects.get(table=table, field_name="new_field")
            added_field.is_selected = True
            added_field.save(update_fields=["is_selected"])
            offset_reader = KafkaConsumer(
                bootstrap_servers=["kafka:9092"], group_id=group,
                enable_auto_commit=False,
            )
            try:
                before_change = offset_reader.committed(resumed_partition)
                recording = RecordingInsert()
                try:
                    _consume_source_cdc_group(profile, recording, [table], 100, group)
                    raise AssertionError("A new selected field was accepted without a rebuild")
                except RuntimeError as error:
                    assert "coordinated rebuild" in str(error)
                assert not recording.inserted
                assert offset_reader.committed(resumed_partition) == before_change
            finally:
                offset_reader.close()
            added_field.is_selected = False
            added_field.save(update_fields=["is_selected"])
            value_field = SourceField.objects.get(table=table, field_name="value")
            value_field.is_selected = False
            value_field.save(update_fields=["is_selected"])
            collection.update_one({"_id": snapshot_id}, {"$set": {"value": 6}})
            deselected_update = next_event(consumer, "u")
            target_offsets[TopicPartition(
                deselected_update.topic, deselected_update.partition
            )] = deselected_update.offset + 1
            consume_until_complete(group, expected_value=6)
            value_field.is_selected = True
            value_field.save(update_fields=["is_selected"])

            table.cdc_topic_prefix = "reporthub-mongo-probe-invalid"
            invalid_topic = _topic_name(profile, table, table.cdc_topic_prefix)
            producer = KafkaProducer(
                bootstrap_servers=["kafka:9092"],
                key_serializer=lambda value: json.dumps(value).encode("utf-8"),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            )
            try:
                metadata = producer.send(
                    invalid_topic,
                    key={"id": json_util.dumps(snapshot_id)},
                    value={"op": "c", "after": json_util.dumps({
                        "_id": snapshot_id, "value": "not an integer",
                    })},
                ).get(timeout=30)
            finally:
                producer.close()

            invalid_group = "reporthub-mongo-probe-invalid"
            recording = RecordingInsert()

            def expect_invalid_event():
                try:
                    _consume_source_cdc_group(profile, recording, [table], 100, invalid_group)
                except RuntimeError as error:
                    if "cannot be represented safely" not in str(error):
                        raise
                    return True
                return False

            wait_for("invalid MongoDB event", expect_invalid_event)
            assert not recording.inserted
            offset_reader = KafkaConsumer(
                bootstrap_servers=["kafka:9092"], group_id=invalid_group,
                enable_auto_commit=False,
            )
            try:
                assert offset_reader.committed(
                    TopicPartition(metadata.topic, metadata.partition)
                ) is None
            finally:
                offset_reader.close()

            table.cdc_topic_prefix = "reporthub-mongo-probe-multipartition"
            multi_topic = _topic_name(profile, table, table.cdc_topic_prefix)
            admin = KafkaAdminClient(bootstrap_servers=["kafka:9092"])
            try:
                admin.create_topics([NewTopic(name=multi_topic, num_partitions=2, replication_factor=1)])
            finally:
                admin.close()
            producer = KafkaProducer(
                bootstrap_servers=["kafka:9092"],
                key_serializer=lambda value: json.dumps(value).encode("utf-8"),
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
            )
            try:
                metadata = producer.send(
                    multi_topic, key={"id": json_util.dumps(snapshot_id)},
                    value={"op": "c", "after": json_util.dumps({"_id": snapshot_id, "value": 4})},
                ).get(timeout=30)
            finally:
                producer.close()
            multi_group = "reporthub-mongo-probe-multipartition"
            recording = RecordingInsert()
            try:
                _consume_source_cdc_group(profile, recording, [table], 100, multi_group)
                raise AssertionError("A multi-partition MongoDB topic was accepted")
            except RuntimeError as error:
                assert "exactly one partition" in str(error)
            assert not recording.inserted
            offset_reader = KafkaConsumer(
                bootstrap_servers=["kafka:9092"], group_id=multi_group,
                enable_auto_commit=False,
            )
            try:
                assert offset_reader.committed(TopicPartition(metadata.topic, metadata.partition)) is None
            finally:
                offset_reader.close()
        finally:
            warehouse.close()
        print("MongoDB snapshot, insert and full update contain Extended JSON strings; deletes use the key.", flush=True)
        print("Real consumer recovered from write and offset-commit failures and rejected an invalid event.", flush=True)
        print("Isolated Celery worker consumed events; normal MongoDB CDC task remained blocked.", flush=True)
        print("A test-only worker exercised scheduled ingestion with tracking disabled.", flush=True)
        print("A scheduled worker crash retained its ingestion lock and delayed recovery.", flush=True)
        print("An isolated worker crash after write replayed safely after restart.", flush=True)
        print("MongoDB rebuild rows were mapped and multi-partition topics were rejected.", flush=True)
        print("A 32-row idle snapshot drained into staging with heartbeat enabled.", flush=True)
        print("A clean connector stop/resume replayed an update from the rebuild checkpoint.", flush=True)
        print("The rebuild consumer rejected the resumed connector's skipped snapshot.", flush=True)
        print("A pending notification backlog prevented a premature rebuild drain.", flush=True)
        print("A second snapshot start was rejected without committing its notification.", flush=True)
        print("Rebuild and active consumer groups rejected discarded Kafka records.", flush=True)
        print("An empty snapshot stayed gated; its idle connector checkpoint was observed.", flush=True)
        print("Undiscovered fields stopped ingestion until metadata was reviewed.", flush=True)
        print("A source update during connector pause was ingested after resume.", flush=True)
        print("Selecting a new field was blocked until a coordinated rebuild.", flush=True)
        print("Previously selected fields continued updating while deselected.", flush=True)
        print("MONGO_CDC_DEBEZIUM_PROBE_PASSED", flush=True)
    finally:
        consumer.close()
        client.close()


if __name__ == "__main__":
    if "--source-outage" in sys.argv:
        source_outage_probe()
    else:
        main()
