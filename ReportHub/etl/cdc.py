import base64
import binascii
import json
import hashlib
import math
import re
import time
from dataclasses import dataclass
from datetime import (
    date,
    datetime,
    time as datetime_time,
    timedelta,
    timezone as datetime_timezone,
)
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from uuid import UUID

from bson import BSON, ObjectId, json_util
from bson.errors import InvalidBSON, InvalidId
from django.conf import settings
from django.db import transaction
from pymongo import MongoClient
from pymongo.errors import OperationFailure, PyMongoError
from pymongo.uri_parser import parse_uri
from django.utils import timezone
from kafka import KafkaConsumer, TopicPartition
from kafka.admin import KafkaAdminClient, NewTopic

from control_plane.models import (
    CdcTableRebuild,
    CdcTopicHistory,
    DbChoice,
    SourceField,
    SourceProfile,
    SourceTable,
    WarehouseDatasetMapping,
)
from reports.models import ReportDefinition
from reports.query_builder import (
    quote_clickhouse_identifier,
    source_table_clickhouse_name,
)


CDC_VERSION_COLUMN = "_cdc_version"
CDC_DELETED_COLUMN = "_cdc_deleted"
_SENSITIVE_CONNECTOR_CONFIGS = {
    "database.password",
    "mongodb.connection.string",
}
_MASKED_CONFIG_VALUES = {"********", "[hidden]"}


def _connector_name(profile):
    return f"reporthub-source-{profile.pk}"


def _table_cdc_generation(table):
    connector_name = getattr(table, "cdc_connector_name", "")
    topic_prefix = getattr(table, "cdc_topic_prefix", "")
    if bool(connector_name) != bool(topic_prefix):
        raise RuntimeError(
            f"CDC generation metadata is incomplete for "
            f"{table.schema_name}.{table.table_name}."
        )
    return connector_name, topic_prefix


def _connector_suffix(connector_name):
    return hashlib.sha256(connector_name.encode("utf-8")).hexdigest()[:12]


def _oracle_identifier(identifier):
    if isinstance(identifier, str) and identifier == identifier.lower():
        return identifier.upper()
    return identifier


def _topic_component(value):
    return re.sub(r"[^a-zA-Z0-9._-]", "_", str(value))


def _topic_name(profile, table, topic_prefix=None):
    topic_prefix = topic_prefix or getattr(table, "cdc_topic_prefix", "") or _connector_name(profile)
    if profile.db_type == DbChoice.MSSQL:
        components = (
            topic_prefix,
            profile.database_name,
            table.schema_name,
            table.table_name,
        )
    elif profile.db_type == DbChoice.ORACLE:
        components = (
            topic_prefix,
            _oracle_identifier(table.schema_name),
            _oracle_identifier(table.table_name),
        )
    else:
        components = (
            topic_prefix,
            table.schema_name,
            table.table_name,
        )
    return ".".join(_topic_component(component) for component in components)


def _qualified_table_name(profile, table):
    if profile.db_type == DbChoice.MYSQL:
        return f"{profile.database_name}.{table.table_name}"
    if profile.db_type == DbChoice.MSSQL:
        return f"{table.schema_name}.{table.table_name}"
    if profile.db_type == DbChoice.MONGODB:
        return f"{profile.database_name}.{table.table_name}"
    if profile.db_type == DbChoice.ORACLE:
        return (
            f"{_oracle_identifier(table.schema_name)}."
            f"{_oracle_identifier(table.table_name)}"
        )
    return f"{table.schema_name}.{table.table_name}"


def _connector_table_list(profile, tables):
    return ",".join(
        re.escape(_qualified_table_name(profile, table))
        for table in tables
    )


def mongodb_connection_string(profile):
    """Return the MongoDB URI used for CDC, preferring the customer-entered string.

    Without a stored string the URI is built from host and port, which cannot
    name a replica set. Callers must never log the returned value.
    """
    configured = (getattr(profile, "mongodb_connection_string", "") or "").strip()
    if configured:
        return configured
    auth = ""
    if profile.username:
        auth = (
            f"{quote(profile.username, safe='')}:"
            f"{quote(profile.password or '', safe='')}@"
        )
    return (
        f"mongodb://{auth}{profile.host}:{profile.port}/?"
        f"{urlencode({'authSource': 'admin'})}"
    )


@dataclass(frozen=True)
class MongoReplicaSetCheck:
    status: str
    message: str

    @property
    def ok(self):
        return self.status == "ok"


@dataclass(frozen=True)
class MongoCdcReadiness:
    topology: MongoReplicaSetCheck
    version: MongoReplicaSetCheck
    change_stream: MongoReplicaSetCheck
    snapshot_access: MongoReplicaSetCheck


def check_mongodb_replica_set(profile, *, timeout_ms=5000):
    """Read-only check that the connection string names the server's replica set.

    Uses the `hello` command only. Messages never include the connection string.
    """
    uri = mongodb_connection_string(profile)
    try:
        expected = parse_uri(
            uri, validate=True, connect_timeout=timeout_ms / 1000,
        )["options"].get("replicaSet")
    except (PyMongoError, ValueError):
        return MongoReplicaSetCheck(
            "invalid_connection_string",
            "The MongoDB connection string could not be parsed.",
        )

    # Ignore the stored replicaSet name here so a wrong name is reported as a
    # mismatch instead of surfacing as an unreachable server.
    try:
        client = MongoClient(
            uri, replicaSet=None, serverSelectionTimeoutMS=timeout_ms,
            connectTimeoutMS=timeout_ms,
        )
    except (PyMongoError, ValueError):
        return MongoReplicaSetCheck(
            "invalid_connection_string",
            "The MongoDB connection string could not be used.",
        )
    try:
        hello = client.admin.command("hello")
    except PyMongoError as exc:
        return MongoReplicaSetCheck(
            "unreachable",
            f"The MongoDB server could not be reached ({type(exc).__name__}).",
        )
    finally:
        client.close()

    if hello.get("msg") == "isdbgrid":
        return MongoReplicaSetCheck(
            "ok", "The connection reaches a sharded cluster through a mongos router."
        )
    actual = hello.get("setName")
    if actual is None:
        return MongoReplicaSetCheck(
            "not_replica_set",
            "The server is not a replica set member. CDC requires a replica set.",
        )
    if not expected:
        return MongoReplicaSetCheck(
            "missing_replica_set_name",
            f"Add replicaSet={actual} to the connection string.",
        )
    if expected != actual:
        return MongoReplicaSetCheck(
            "replica_set_name_mismatch",
            f"The connection string names replica set {expected}, "
            f"but the server reports {actual}.",
        )
    return MongoReplicaSetCheck("ok", f"Replica set {actual} confirmed.")


def check_mongodb_cdc_readiness(profile, *, timeout_ms=5000):
    """Check selected CDC prerequisites without changing the source."""
    topology = check_mongodb_replica_set(profile, timeout_ms=timeout_ms)
    if not topology.ok:
        unknown = MongoReplicaSetCheck(
            "unknown", "Not checked because the topology check did not pass.",
        )
        return MongoCdcReadiness(topology, unknown, unknown, unknown)

    try:
        client = MongoClient(
            mongodb_connection_string(profile),
            serverSelectionTimeoutMS=timeout_ms,
            connectTimeoutMS=timeout_ms,
            socketTimeoutMS=timeout_ms,
        )
    except (PyMongoError, ValueError):
        unknown = MongoReplicaSetCheck(
            "unknown", "The saved connection could not be opened for further checks.",
        )
        return MongoCdcReadiness(topology, unknown, unknown, unknown)

    try:
        try:
            version_array = client.admin.command("buildInfo").get("versionArray")
            if (
                not isinstance(version_array, list)
                or len(version_array) < 2
                or any(type(part) is not int or part < 0 for part in version_array[:2])
            ):
                version = MongoReplicaSetCheck(
                    "unknown", "The server did not report a recognizable version.",
                )
            elif tuple(version_array[:2]) in {(6, 0), (7, 0), (8, 0)}:
                version = MongoReplicaSetCheck(
                    "ok", f"MongoDB {version_array[0]}.{version_array[1]} is in the Debezium 3.5 tested versions.",
                )
            else:
                version = MongoReplicaSetCheck(
                    "untested",
                    f"MongoDB {version_array[0]}.{version_array[1]} is not in the Debezium 3.5 tested versions (6.0, 7.0, 8.0).",
                )
        except PyMongoError:
            version = MongoReplicaSetCheck(
                "unknown", "Could not read the server version using buildInfo.",
            )

        try:
            with client.watch(max_await_time_ms=timeout_ms):
                pass
            change_stream = MongoReplicaSetCheck(
                "ok", "A deployment-wide change stream opened and was closed successfully.",
            )
        except OperationFailure as error:
            if error.code == 13:
                change_stream = MongoReplicaSetCheck(
                    "denied",
                    "The saved account cannot open a deployment-wide change stream; "
                    "ask the database administrator to check changeStream and find permissions.",
                )
            else:
                change_stream = MongoReplicaSetCheck(
                    "unknown", "The deployment-wide change stream could not be checked.",
                )
        except PyMongoError:
            change_stream = MongoReplicaSetCheck(
                "unknown", "The deployment-wide change stream could not be checked.",
            )
        snapshot_access = _check_mongodb_snapshot_access(client, profile, timeout_ms)
    finally:
        client.close()
    return MongoCdcReadiness(topology, version, change_stream, snapshot_access)


def _check_mongodb_snapshot_access(client, profile, timeout_ms):
    collection_names = sorted({
        table.table_name for table in profile.tables.all() if table.primary_key_fields
    })
    if not collection_names:
        return MongoReplicaSetCheck(
            "unknown", "No keyed collections are configured. Synchronize the source schema first.",
        )
    checked_names = collection_names[:10]
    deadline = time.monotonic() + 10
    database = client[profile.database_name]
    try:
        available = set(database.list_collection_names(
            filter={"name": {"$in": checked_names}}, maxTimeMS=timeout_ms,
        ))
        if set(checked_names) - available:
            return MongoReplicaSetCheck(
                "unknown", "Some configured collections were not found. Synchronize the source schema and retry.",
            )
        for name in checked_names:
            remaining_ms = int((deadline - time.monotonic()) * 1000)
            if remaining_ms <= 0:
                return MongoReplicaSetCheck(
                    "unknown", "The collection access check timed out before completing.",
                )
            with database[name].find(
                {}, {"_id": 1}, limit=1, max_time_ms=min(timeout_ms, remaining_ms),
            ) as cursor:
                next(cursor, None)
    except OperationFailure as error:
        if error.code == 13:
            return MongoReplicaSetCheck(
                "denied", "The saved account cannot list or read the configured collections; "
                "ask the database administrator to check snapshot permissions.",
            )
        return MongoReplicaSetCheck(
            "unknown", "Collection access could not be checked.",
        )
    except PyMongoError:
        return MongoReplicaSetCheck(
            "unknown", "Collection access could not be checked.",
        )
    if len(collection_names) > len(checked_names):
        return MongoReplicaSetCheck(
            "unknown", f"Read access was checked for only {len(checked_names)} of "
            f"{len(collection_names)} keyed collections.",
        )
    return MongoReplicaSetCheck(
        "ok", f"Listing and read access were checked for {len(checked_names)} keyed collection(s).",
    )


def build_debezium_connector_config(
    profile,
    tables=None,
    *,
    connector_name=None,
    topic_prefix=None,
    notification_topic=None,
):
    """Build a Debezium connector config without logging source credentials."""
    tables = list(
        tables if tables is not None
        else SourceTable.objects.filter(source=profile)
    )
    keyed_tables = [table for table in tables if table.primary_key_fields]
    if not keyed_tables:
        raise ValueError(
            "CDC requires at least one source table with an introspected primary key."
        )

    connector_name = connector_name or _connector_name(profile)
    topic_prefix = topic_prefix or connector_name
    connector_suffix = _connector_suffix(connector_name)
    common = {
        "tasks.max": "1",
        "topic.prefix": topic_prefix,
        "key.converter": "org.apache.kafka.connect.json.JsonConverter",
        "key.converter.schemas.enable": "false",
        "value.converter": "org.apache.kafka.connect.json.JsonConverter",
        "value.converter.schemas.enable": "false",
        "snapshot.mode": "initial",
    }
    if notification_topic:
        common.update({
            "notification.enabled.channels": "sink",
            "notification.sink.topic.name": notification_topic,
        })
    host = profile.host
    port = str(profile.port)
    username = profile.username
    password = profile.password or ""
    table_list = _connector_table_list(profile, keyed_tables)

    if profile.db_type == DbChoice.MYSQL:
        config = {
            **common,
            "decimal.handling.mode": "double",
            "time.precision.mode": "connect",
            "connector.class": "io.debezium.connector.mysql.MySqlConnector",
            "database.hostname": host,
            "database.port": port,
            "database.user": username,
            "database.password": password,
            "database.server.id": str(
                50000 + profile.pk
                if connector_name == _connector_name(profile)
                else 1 + int(connector_suffix[:8], 16) % (2**32 - 1)
            ),
            "database.include.list": profile.database_name,
            "table.include.list": table_list,
        }
    elif profile.db_type == DbChoice.POSTGRESQL:
        config = {
            **common,
            "decimal.handling.mode": "double",
            "time.precision.mode": "connect",
            "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
            "database.hostname": host,
            "database.port": port,
            "database.user": username,
            "database.password": password,
            "database.dbname": profile.database_name,
            "schema.include.list": ",".join(
                sorted({table.schema_name for table in keyed_tables})
            ),
            "table.include.list": table_list,
            "plugin.name": "pgoutput",
            "slot.name": (
                f"reporthub_{profile.pk}"
                if connector_name == _connector_name(profile)
                else f"rh_{profile.pk}_{connector_suffix}"
            ),
            "publication.name": (
                f"reporthub_{profile.pk}"
                if connector_name == _connector_name(profile)
                else f"rh_{profile.pk}_{connector_suffix}"
            ),
            "publication.autocreate.mode": "filtered",
            "slot.drop.on.stop": "false",
        }
    elif profile.db_type == DbChoice.MSSQL:
        config = {
            **common,
            "decimal.handling.mode": "double",
            "time.precision.mode": "connect",
            "connector.class": "io.debezium.connector.sqlserver.SqlServerConnector",
            "database.hostname": host,
            "database.port": port,
            "database.user": username,
            "database.password": password,
            "database.names": profile.database_name,
            "table.include.list": table_list,
            "database.encrypt": "false",
        }
    elif profile.db_type == DbChoice.ORACLE:
        cdb_name = getattr(profile, "oracle_cdb_name", "") or ""
        pdb_name = getattr(profile, "oracle_pdb_name", "") or ""
        logminer_username = (
            getattr(profile, "oracle_logminer_username", "") or ""
        )
        logminer_password = (
            getattr(profile, "oracle_logminer_password", None) or ""
        )
        if bool(cdb_name) != bool(pdb_name):
            raise ValueError(
                "Oracle CDC requires both Oracle CDB and PDB names when either is configured."
            )
        if bool(logminer_username) != bool(logminer_password):
            raise ValueError(
                "Oracle CDC requires both LogMiner credentials when either is configured."
            )
        config = {
            **common,
            "decimal.handling.mode": "double",
            "time.precision.mode": "connect",
            "connector.class": "io.debezium.connector.oracle.OracleConnector",
            "database.hostname": host,
            "database.port": port,
            "database.user": logminer_username or username,
            "database.password": logminer_password or password,
            "database.dbname": cdb_name or profile.database_name,
            "schema.include.list": ",".join(
                sorted({
                    _oracle_identifier(table.schema_name)
                    for table in keyed_tables
                })
            ),
            "table.include.list": table_list,
            "database.connection.adapter": "logminer",
        }
        if pdb_name:
            config["database.pdb.name"] = pdb_name
    elif profile.db_type == DbChoice.MONGODB:
        config = {
            **common,
            "connector.class": "io.debezium.connector.mongodb.MongoDbConnector",
            "mongodb.connection.string": mongodb_connection_string(profile),
            "database.include.list": profile.database_name,
            "collection.include.list": table_list,
            "capture.mode": "change_streams_update_full",
            "heartbeat.interval.ms": "10000",
        }
    else:
        raise ValueError(f"CDC is not supported for database type {profile.db_type!r}.")

    if profile.db_type in {
        DbChoice.MYSQL,
        DbChoice.POSTGRESQL,
        DbChoice.MSSQL,
        DbChoice.ORACLE,
    }:
        config.update({
            "schema.history.internal.kafka.bootstrap.servers": (
                settings.KAFKA_CONNECT_BOOTSTRAP_SERVERS
            ),
            "schema.history.internal.kafka.topic": (
                f"reporthub.schema-history.{profile.pk}"
                if connector_name == _connector_name(profile)
                else f"reporthub.schema-history.{profile.pk}.{connector_suffix}"
            ),
        })
    return config


def _connect_request(method, path, body=None, *, redact_error_detail=False):
    base_url = settings.KAFKA_CONNECT_URL.rstrip("/")
    data = None if body is None else json.dumps(body).encode("utf-8")
    request = Request(
        f"{base_url}{path}",
        data=data,
        method=method,
        headers={"Content-Type": "application/json"},
    )
    try:
        with urlopen(request, timeout=15) as response:
            response_body = response.read()
            return json.loads(response_body) if response_body else None
    except HTTPError as exc:
        if (
            exc.code == 404
            and method == "GET"
            and path.endswith(("/config", "/status"))
        ):
            return None
        response_body = exc.read().decode("utf-8", errors="replace")
        detail = "" if redact_error_detail else _connect_error_detail(response_body, body)
        message = (
            f"Kafka Connect returned HTTP {exc.code} for {method} {path}."
        )
        if detail:
            message = f"{message} Details: {detail}"
        raise RuntimeError(message) from exc
    except URLError as exc:
        raise RuntimeError(
            "Kafka Connect is unavailable; check KAFKA_CONNECT_URL and the "
            "Debezium Connect service."
        ) from exc


def _connect_error_detail(response_body, request_body):
    if not response_body:
        return ""
    try:
        parsed_body = json.loads(response_body)
    except (TypeError, ValueError):
        detail = response_body
    else:
        detail = (
            parsed_body.get("message", response_body)
            if isinstance(parsed_body, dict)
            else response_body
        )
        if not isinstance(detail, str):
            detail = json.dumps(detail, sort_keys=True)

    for secret in _connector_secrets(request_body):
        detail = detail.replace(secret, "[redacted]")
    return detail[:2000]


def _connector_secrets(value):
    secrets = set()
    if isinstance(value, dict):
        for key, item in value.items():
            if isinstance(item, str) and any(
                marker in str(key).lower()
                for marker in ("password", "connection.string")
            ):
                if item:
                    secrets.add(item)
            else:
                secrets.update(_connector_secrets(item))
    elif isinstance(value, (list, tuple)):
        for item in value:
            secrets.update(_connector_secrets(item))
    return secrets


def _connector_configs_match(existing, desired):
    for key, value in desired.items():
        existing_value = existing.get(key)
        if key in _SENSITIVE_CONNECTOR_CONFIGS and (
            existing_value is None
            or existing_value in _MASKED_CONFIG_VALUES
        ):
            continue
        if existing_value != value:
            return False
    return all(
        key in desired or key == "name" or key in _SENSITIVE_CONNECTOR_CONFIGS
        for key in existing
    )


def _topic_history_snapshot(admin, topic_names):
    cluster_id = admin.describe_cluster().get("cluster_id")
    if not isinstance(cluster_id, str) or not cluster_id.strip():
        raise RuntimeError("Kafka cluster identity is unavailable; CDC must remain paused.")
    wanted = set(topic_names)
    metadata = {
        item.get("name"): item
        for item in admin.describe_topics()
        if isinstance(item, dict) and item.get("name") in wanted
    }
    return cluster_id, metadata


def _parse_topic_history_snapshot(cluster_id, topic_name, metadata):
    if not isinstance(metadata, dict) or metadata.get("error_code") != 0:
        raise RuntimeError(
            f"Kafka metadata for CDC topic {topic_name} is unavailable; "
            "CDC must remain paused."
        )
    topic_id = metadata.get("topic_id")
    try:
        parsed_topic_id = UUID(str(topic_id))
    except (AttributeError, TypeError, ValueError):
        parsed_topic_id = None
    if parsed_topic_id is None or parsed_topic_id.int == 0:
        raise RuntimeError(
            f"Kafka topic identity for {topic_name} is unavailable; CDC must remain paused."
        )
    partitions = metadata.get("partitions")
    if not isinstance(partitions, list):
        raise RuntimeError(
            f"Kafka partition metadata for {topic_name} is invalid; CDC must remain paused."
        )
    partition_ids = sorted(
        partition.get("partition_index")
        for partition in partitions
        if isinstance(partition, dict)
        and type(partition.get("partition_index")) is int
        and partition.get("error_code") == 0
    )
    if (
        len(partition_ids) != len(partitions)
        or not partition_ids
        or partition_ids != list(range(len(partition_ids)))
    ):
        raise RuntimeError(
            f"Kafka partition metadata for {topic_name} is incomplete or invalid; "
            "CDC must remain paused."
        )
    return {
        "cluster_id": cluster_id,
        "topic_id": str(parsed_topic_id),
        "partition_ids": partition_ids,
    }


def _assert_topic_history_matches(
    history, generation_key, cluster_id, topic_name, metadata
):
    observed = _parse_topic_history_snapshot(cluster_id, topic_name, metadata)
    if (
        history.generation_key != generation_key
        or history.cluster_id != observed["cluster_id"]
        or history.topic_id != observed["topic_id"]
        or history.partition_ids != observed["partition_ids"]
    ):
        raise RuntimeError(
            f"CDC topic history changed for {topic_name}; do not resize or recreate "
            "the topic. Pause CDC and rebuild from a new generation."
        )


def _cdc_topic_names(profile, tables, topic_prefix, notification_topic=None):
    topic_names = [
        _topic_name(profile, table, topic_prefix)
        for table in tables
    ]
    if notification_topic:
        topic_names.append(notification_topic)
    return list(dict.fromkeys(topic_names))


def register_cdc_topic_history(
    profile, tables, connector_name, topic_prefix, notification_topic=None
):
    if profile.db_type == DbChoice.MONGODB:
        return
    topic_names = _cdc_topic_names(
        profile, tables, topic_prefix, notification_topic,
    )
    if not topic_names:
        return
    bootstrap_servers = [
        server.strip()
        for server in settings.KAFKA_BOOTSTRAP_SERVERS.split(",")
        if server.strip()
    ]
    if not bootstrap_servers:
        raise RuntimeError("Kafka bootstrap servers are not configured; CDC must remain paused.")
    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id="reporthub-cdc-topic-history",
    )
    try:
        cluster_id, metadata_by_name = _topic_history_snapshot(admin, topic_names)
        histories = {
            history.topic_name: history
            for history in CdcTopicHistory.objects.filter(topic_name__in=topic_names)
        }
        new_topics = []
        for topic_name in topic_names:
            history = histories.get(topic_name)
            metadata = metadata_by_name.get(topic_name)
            if history is not None:
                if metadata is None:
                    raise RuntimeError(
                        f"Recorded CDC topic {topic_name} is missing; refusing to recreate it."
                    )
                _assert_topic_history_matches(
                    history, connector_name, cluster_id, topic_name, metadata,
                )
            elif metadata is not None:
                raise RuntimeError(
                    f"CDC topic {topic_name} already exists without recorded history. "
                    "Do not adopt its current partition count; rebuild on a new generation."
                )
            else:
                new_topics.append(topic_name)
        if not new_topics:
            return

        admin.create_topics(
            [
                NewTopic(topic, num_partitions=-1, replication_factor=-1)
                for topic in new_topics
            ],
            wait_for_metadata=True,
        )
        created_metadata = {
            item.get("name"): item
            for item in admin.describe_topics(topics=new_topics)
            if isinstance(item, dict) and item.get("name") in new_topics
        }
        new_histories = []
        for topic_name in new_topics:
            observed = _parse_topic_history_snapshot(
                cluster_id, topic_name, created_metadata.get(topic_name),
            )
            new_histories.append(CdcTopicHistory(
                topic_name=topic_name,
                generation_key=connector_name,
                cluster_id=observed["cluster_id"],
                topic_id=observed["topic_id"],
                partition_ids=observed["partition_ids"],
            ))
        with transaction.atomic():
            CdcTopicHistory.objects.bulk_create(new_histories)
    finally:
        admin.close()


def validate_cdc_topic_history(topic_names, generation_key):
    topic_names = list(dict.fromkeys(topic_names))
    if not topic_names:
        return
    bootstrap_servers = [
        server.strip()
        for server in settings.KAFKA_BOOTSTRAP_SERVERS.split(",")
        if server.strip()
    ]
    if not bootstrap_servers:
        raise RuntimeError("Kafka bootstrap servers are not configured; CDC must remain paused.")
    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id="reporthub-cdc-topic-history-check",
    )
    try:
        cluster_id, metadata_by_name = _topic_history_snapshot(admin, topic_names)
        histories = {
            history.topic_name: history
            for history in CdcTopicHistory.objects.filter(topic_name__in=topic_names)
        }
        for topic_name in topic_names:
            history = histories.get(topic_name)
            metadata = metadata_by_name.get(topic_name)
            if history is None:
                raise RuntimeError(
                    f"CDC topic {topic_name} has no recorded partition history; "
                    "refusing to consume it."
                )
            if metadata is None:
                raise RuntimeError(
                    f"Recorded CDC topic {topic_name} is missing; refusing to recreate it."
                )
            _assert_topic_history_matches(
                history, generation_key, cluster_id, topic_name, metadata,
            )
    finally:
        admin.close()


def _ensure_connector_config(
    profile,
    tables,
    name,
    topic_prefix,
    notification_topic=None,
):
    register_cdc_topic_history(
        profile, tables, name, topic_prefix, notification_topic,
    )
    config = build_debezium_connector_config(
        profile,
        tables,
        connector_name=name,
        topic_prefix=topic_prefix,
        notification_topic=notification_topic,
    )
    existing = _connect_request("GET", f"/connectors/{name}/config")
    if existing is None:
        _connect_request(
            "POST",
            "/connectors",
            {"name": name, "config": config},
        )
    elif not _connector_configs_match(existing, config):
        _connect_request("PUT", f"/connectors/{name}/config", config)
    deadline = time.monotonic() + 30
    restart_attempted = False
    while time.monotonic() < deadline:
        status = _connect_request("GET", f"/connectors/{name}/status")
        if status:
            connector_state = status.get("connector", {}).get("state")
            tasks = status.get("tasks", [])
            task_states = [task.get("state") for task in tasks]
            if connector_state == "FAILED" or "FAILED" in task_states:
                if not restart_attempted:
                    if connector_state == "FAILED":
                        _connect_request("POST", f"/connectors/{name}/restart")
                    for task in tasks:
                        if task.get("state") == "FAILED":
                            _connect_request(
                                "POST", f"/connectors/{name}/tasks/{task['id']}/restart"
                            )
                    restart_attempted = True
            if connector_state == "RUNNING" and task_states and all(
                state == "RUNNING" for state in task_states
            ):
                return name
        time.sleep(1)
    if restart_attempted:
        raise RuntimeError(
            f"Debezium connector {name} failed to start after a restart. "
            "Check Kafka Connect and source database logs."
        )
    raise RuntimeError(
        f"Debezium connector {name} did not become ready within 30 seconds."
    )


def ensure_debezium_connector(profile):
    tables = list(profile.tables.all())
    keyed_tables = [table for table in tables if table.primary_key_fields]
    main_tables = [
        table for table in keyed_tables
        if not _table_cdc_generation(table)[0]
    ]
    main_name = _connector_name(profile)
    if main_tables:
        _ensure_connector_config(
            profile,
            main_tables,
            main_name,
            main_name,
        )

    generation_names = []
    for table in keyed_tables:
        name, topic_prefix = _table_cdc_generation(table)
        if not name:
            continue
        _ensure_connector_config(
            profile,
            [table],
            name,
            topic_prefix,
            notification_topic=f"{name}.notifications",
        )
        generation_names.append(name)

    if main_tables:
        return main_name
    return generation_names[0] if generation_names else None


def _required_field_names(profile, table):
    required = set(table.primary_key_fields or [])
    for relation in profile.relationships.all():
        if (
            relation.from_schema == table.schema_name
            and relation.from_table == table.table_name
        ):
            required.add(relation.from_field)
        if (
            relation.to_schema == table.schema_name
            and relation.to_table == table.table_name
        ):
            required.add(relation.to_field)
    for report in ReportDefinition.objects.filter(source=profile):
        selected_columns = (report.config or {}).get("selectedColumns", [])
        selected_columns = (
            selected_columns if isinstance(selected_columns, list) else []
        )
        table_ids = {
            column.get("table_id")
            for column in selected_columns
            if isinstance(column, dict) and column.get("table_id") is not None
        }
        report_tables = {
            str(report_table.pk): report_table
            for report_table in SourceTable.objects.filter(
                source=profile,
                pk__in=table_ids,
            )
        }
        has_attributable_config = False
        for column in selected_columns:
            if not isinstance(column, dict):
                continue
            report_table = report_tables.get(str(column.get("table_id")))
            if report_table is None:
                continue
            has_attributable_config = True
            if report_table.pk == table.pk and column.get("field_name"):
                required.add(column["field_name"])
        if report.base_table_id == table.pk and not has_attributable_config:
            required.update(
                field for field in (report.selected_fields or [])
                if isinstance(field, str)
            )
    mappings = WarehouseDatasetMapping.objects.filter(
        source_profile=profile,
        table_name=table.table_name,
    )
    if mappings.exists():
        selected = set(
            mappings.filter(is_enabled=True).values_list("field_name", flat=True)
        )
        return selected | required
    return set(
        table.fields.filter(is_selected=True).values_list("field_name", flat=True)
    ) | required


def _normalize_value(value):
    if isinstance(value, dict):
        if set(value) == {"$oid"}:
            return str(value["$oid"])
        if set(value) == {"$date"}:
            date_value = value["$date"]
            if isinstance(date_value, (int, float)):
                return datetime.fromtimestamp(
                    date_value / 1000,
                    tz=datetime_timezone.utc,
                ).isoformat()
            return date_value
        if set(value) in ({"$numberInt"}, {"$numberLong"}):
            return int(next(iter(value.values())))
        if set(value) in ({"$numberDouble"}, {"$numberDecimal"}):
            return float(next(iter(value.values())))
        return json.dumps(value, default=str)
    if isinstance(value, list):
        return json.dumps(value, default=str)
    if hasattr(value, "isoformat"):
        return value.isoformat()
    return value


def _coerce_cdc_row(row, table, field_types):
    from etl.tasks import map_to_clickhouse_type

    for field_name, value in list(row.items()):
        if field_name in {CDC_VERSION_COLUMN, CDC_DELETED_COLUMN} or value is None:
            continue
        source_type = field_types.get(field_name, "").lower()
        clickhouse_type = map_to_clickhouse_type(
            field_types.get(field_name, ""),
            is_nullable=field_name not in table.primary_key_fields,
        ).lower()
        if isinstance(value, (int, float)) and "timestamp" in source_type:
            row[field_name] = datetime.fromtimestamp(
                value / 1000,
                tz=datetime_timezone.utc,
            ).isoformat()
        elif isinstance(value, (int, float)) and "datetime" in source_type:
            row[field_name] = datetime.fromtimestamp(
                value / 1000,
                tz=datetime_timezone.utc,
            ).isoformat()
        elif isinstance(value, (int, float)) and "time" in source_type:
            row[field_name] = (
                datetime_time(0) + timedelta(milliseconds=value)
            ).isoformat()
        elif isinstance(value, (int, float)) and "date" in source_type:
            row[field_name] = (
                date(1970, 1, 1) + timedelta(days=value)
            ).isoformat()
        elif "string" in clickhouse_type:
            if isinstance(value, (datetime, date, datetime_time)):
                row[field_name] = value.isoformat()
            elif not isinstance(value, str):
                row[field_name] = str(value)
        elif "uint8" in clickhouse_type and isinstance(value, bool):
            row[field_name] = int(value)
        elif "int" in clickhouse_type:
            row[field_name] = int(value)
        elif "float" in clickhouse_type:
            row[field_name] = float(value)
    return row


def _event_version(kafka_offset):
    # A primary key stays on one Kafka partition, whose offsets are monotonic.
    return int(kafka_offset) + 1


def _oracle_field_value(values, field_name):
    if field_name in values:
        return values[field_name], True
    if not isinstance(field_name, str) or field_name != field_name.lower():
        return None, False

    canonical_name = field_name.upper()
    candidates = [
        name for name in values
        if isinstance(name, str) and name.upper() == canonical_name
    ]
    if len(candidates) > 1:
        raise RuntimeError(
            f"Oracle CDC event has ambiguous casing for identifier "
            f"{field_name!r}."
        )
    if canonical_name in values:
        return values[canonical_name], True
    return None, False


def _create_cdc_table(
    ch_client,
    profile,
    table,
    field_names,
    *,
    physical_table_name=None,
    staging=False,
):
    from etl.tasks import map_to_clickhouse_type

    physical_name = physical_table_name or source_table_clickhouse_name(table)
    quoted_name = quote_clickhouse_identifier(physical_name)
    existing = ch_client.query(
        f"EXISTS TABLE {quoted_name}"
    ).result_rows[0][0]
    if not staging and not existing and table.cdc_managed:
        raise RuntimeError(
            f"Cannot resume CDC for {table.schema_name}.{table.table_name}: "
            "its warehouse table is missing. A fresh coordinated CDC snapshot "
            "is required before ingestion can resume."
        )
    if not staging and existing and not table.cdc_managed:
        raise RuntimeError(
            f"Cannot switch {table.schema_name}.{table.table_name} to CDC: "
            "its existing warehouse table must remain available until a "
            "coordinated CDC snapshot is ready."
        )
    if existing and (staging or table.cdc_managed):
        description = ch_client.query(f"DESCRIBE TABLE {quoted_name}").result_rows
        actual_columns = {row[0] for row in description}
        source_fields = {
            field.field_name: field for field in table.fields.all()
        }
        if profile.db_type == DbChoice.MONGODB:
            actual_types = {row[0]: row[1] for row in description}
            existing_fields = actual_columns - {CDC_VERSION_COLUMN, CDC_DELETED_COLUMN}
            if not existing_fields.issubset(source_fields):
                raise RuntimeError(
                    f"MongoDB CDC metadata for {table.schema_name}.{table.table_name} "
                    "no longer describes its warehouse fields; a coordinated rebuild "
                    "is required before ingestion can resume."
                )
            field_names = sorted(set(field_names) | existing_fields)
            expected_types = {
                field_name: (
                    "String" if field_name == "_id" else
                    map_to_clickhouse_type(
                        source_fields[field_name].data_type,
                        is_nullable=field_name not in table.primary_key_fields,
                    )
                )
                for field_name in field_names
            }
            expected_types.update({
                CDC_VERSION_COLUMN: "UInt64",
                CDC_DELETED_COLUMN: "UInt8",
            })
            if any(actual_types.get(name) != expected for name, expected in expected_types.items()):
                raise RuntimeError(
                    f"MongoDB CDC warehouse schema for {table.schema_name}.{table.table_name} "
                    "does not match the selected source fields; a coordinated rebuild "
                    "is required before ingestion can resume."
                )
            return quoted_name, field_names
        for field_name in field_names:
            if field_name in actual_columns:
                continue
            field = source_fields[field_name]
            ch_type = map_to_clickhouse_type(
                field.data_type,
                is_nullable=field_name not in table.primary_key_fields,
            )
            safe_name = field_name.replace("`", "``")
            ch_client.command(
                f"ALTER TABLE {quoted_name} ADD COLUMN IF NOT EXISTS "
                f"`{safe_name}` {ch_type}"
            )
        if CDC_VERSION_COLUMN not in actual_columns:
            ch_client.command(
                f"ALTER TABLE {quoted_name} ADD COLUMN IF NOT EXISTS "
                f"`{CDC_VERSION_COLUMN}` UInt64 DEFAULT 0"
            )
        if CDC_DELETED_COLUMN not in actual_columns:
            ch_client.command(
                f"ALTER TABLE {quoted_name} ADD COLUMN IF NOT EXISTS "
                f"`{CDC_DELETED_COLUMN}` UInt8 DEFAULT 0"
            )
        return quoted_name, field_names

    source_fields = {field.field_name: field for field in table.fields.all()}
    all_fields = list(field_names)
    column_defs = []
    for field_name in all_fields:
        field = source_fields[field_name]
        ch_type = (
            "String" if profile.db_type == DbChoice.MONGODB and field_name == "_id" else
            map_to_clickhouse_type(
                field.data_type,
                is_nullable=field_name not in table.primary_key_fields,
            )
        )
        safe_name = field_name.replace("`", "``")
        column_defs.append(f"`{safe_name}` {ch_type}")
    column_defs.extend([
        f"`{CDC_VERSION_COLUMN}` UInt64",
        f"`{CDC_DELETED_COLUMN}` UInt8",
    ])
    order_by = ", ".join(
        f"`{key.replace('`', '``')}`" for key in table.primary_key_fields
    )
    ch_client.command(
        f"CREATE TABLE {quoted_name} ({', '.join(column_defs)}) "
        f"ENGINE = ReplacingMergeTree({CDC_VERSION_COLUMN}, {CDC_DELETED_COLUMN}) "
        f"ORDER BY ({order_by})"
    )
    if not staging:
        table.cdc_managed = True
        table.clickhouse_uses_replacing_merge_tree = True
        table.save(update_fields=[
            "cdc_managed",
            "clickhouse_uses_replacing_merge_tree",
        ])
    return quoted_name, all_fields


def _clickhouse_table_uuid(ch_client, table_name):
        result = ch_client.query(
            "SELECT toString(uuid) FROM system.tables "
            "WHERE database = currentDatabase() AND name = {table_name:String}",
            parameters={"table_name": table_name},
        ).result_rows
        return result[0][0] if result else ""


def _validate_cdc_topic_partitions(consumer, topics, *, mongodb=False):
    validated = {}
    for topic in topics:
        partitions = consumer.partitions_for_topic(topic)
        if not partitions or any(type(partition) is not int or partition < 0 for partition in partitions):
            raise RuntimeError(
                f"CDC topic {topic} partition metadata is unavailable or invalid; "
                "the Kafka offset was not committed."
            )
        if mongodb and len(partitions) != 1:
            raise RuntimeError(
                f"MongoDB CDC topic {topic} must have exactly one partition "
                "for offset-based ordering; the Kafka offset was not committed."
            )
        validated[topic] = partitions
    return validated


def _validate_cdc_consumer_offsets(consumer, topic_partitions, initial_offsets=None):
    partitions = {
        TopicPartition(topic, partition)
        for topic, numbers in topic_partitions.items()
        for partition in numbers
    }
    if not partitions.issubset(consumer.assignment()):
        raise RuntimeError(
            "CDC consumer did not receive a partition assignment for every "
            "required topic; the Kafka offset was not committed."
        )
    if initial_offsets is not None and (
        len(topic_partitions) != 1
        or not isinstance(initial_offsets, dict)
        or set(initial_offsets) != {str(partition.partition) for partition in partitions}
        or any(type(offset) is not int or offset < 0 for offset in initial_offsets.values())
    ):
        raise RuntimeError("CDC initial offsets are invalid; the Kafka offset was not committed.")
    beginning = consumer.beginning_offsets(partitions)
    end = consumer.end_offsets(partitions)
    if set(beginning) != partitions or set(end) != partitions:
        raise RuntimeError("CDC Kafka offset bounds are incomplete.")
    committed_offsets = {
        partition: consumer.committed(partition) for partition in partitions
    }
    if initial_offsets is None:
        for topic in topic_partitions:
            offsets = [
                offset for partition, offset in committed_offsets.items()
                if partition.topic == topic
            ]
            if any(offset is None for offset in offsets) and any(
                offset is not None for offset in offsets
            ):
                raise RuntimeError(
                    f"CDC topic {topic} has incomplete committed partition offsets; "
                    "the topic may have changed or offsets may have expired. "
                    "Investigate its history before resuming; the Kafka offset was not committed."
                )
    for partition in partitions:
        earliest = beginning[partition]
        latest = end[partition]
        committed = committed_offsets[partition]
        starting_offset = (
            initial_offsets[str(partition.partition)]
            if committed is None and initial_offsets is not None else committed
        )
        if (
            type(earliest) is not int or type(latest) is not int
            or earliest < 0 or latest < earliest
            or (starting_offset is None and earliest != 0)
            or (starting_offset is not None and (
                type(starting_offset) is not int or not earliest <= starting_offset <= latest
            ))
        ):
            raise RuntimeError(
                f"CDC offsets for {partition.topic} are missing or outside "
                "Kafka retention; the Kafka offset was not committed."
            )


def _validate_cdc_rebuild_checkpoint(consumer, topic, partitions, checkpoint):
    if (
        not isinstance(checkpoint, dict)
        or set(checkpoint) != {str(partition) for partition in partitions}
        or any(type(offset) is not int or offset < 0 for offset in checkpoint.values())
    ):
        raise RuntimeError("CDC rebuild has an invalid snapshot checkpoint.")
    topic_partitions = {TopicPartition(topic, partition) for partition in partitions}
    beginning = consumer.beginning_offsets(topic_partitions)
    end = consumer.end_offsets(topic_partitions)
    if set(beginning) != topic_partitions or set(end) != topic_partitions:
        raise RuntimeError("CDC rebuild Kafka offset bounds are incomplete.")
    for partition in topic_partitions:
        earliest = beginning[partition]
        latest = end[partition]
        offset = checkpoint[str(partition.partition)]
        if (
            type(earliest) is not int or type(latest) is not int
            or earliest < 0 or latest < earliest or not earliest <= offset <= latest
        ):
            raise RuntimeError(
                f"CDC rebuild checkpoint for {topic} is outside Kafka retention."
            )


def _mongodb_snapshot_offset_committed(recovery):
    response = _connect_request(
        "GET", f"/connectors/{recovery.connector_name}/offsets",
        redact_error_detail=True,
    )
    if not isinstance(response, dict) or not isinstance(response.get("offsets"), list):
        raise RuntimeError("Kafka Connect returned invalid MongoDB source offsets.")
    entries = response["offsets"]
    if not entries:
        return False
    if len(entries) != 1 or not isinstance(entries[0], dict):
        raise RuntimeError("Kafka Connect returned ambiguous MongoDB source offsets.")
    entry = entries[0]
    if entry.get("partition") != {"server_id": recovery.topic_prefix}:
        raise RuntimeError("Kafka Connect returned an unexpected MongoDB source partition.")
    offset = entry.get("offset")
    if offset is None or offset == {}:
        return False
    if not isinstance(offset, dict):
        raise RuntimeError("Kafka Connect returned an invalid MongoDB source offset.")
    snapshot_state = offset.get("initsync")
    if snapshot_state is True:
        return False
    if snapshot_state is not None and snapshot_state is not False:
        raise RuntimeError("Kafka Connect returned an invalid MongoDB snapshot state.")
    seconds, order = offset.get("sec"), offset.get("ord")
    if type(seconds) is not int or type(order) is not int:
        raise RuntimeError(
            "Kafka Connect returned an invalid MongoDB source position "
            f"(seconds type: {type(seconds).__name__}, order type: {type(order).__name__})."
        )
    token = offset.get("resume_token")
    if token is not None:
        if not isinstance(token, str):
            raise RuntimeError("Kafka Connect returned an invalid MongoDB resume token.")
        try:
            token_document = BSON(base64.b64decode(token, validate=True)).decode()
        except (binascii.Error, InvalidBSON, ValueError):
            raise RuntimeError("Kafka Connect returned an invalid MongoDB resume token.") from None
        token_data = token_document.get("_data")
        if not isinstance(token_data, (str, bytes)) or not token_data:
            raise RuntimeError("Kafka Connect returned an invalid MongoDB resume token.")
        return True
    return seconds > 0


def _save_rebuild_batch_checkpoint(recovery, fields, batch_id, expected_status):
    if batch_id is None:
        recovery.save(update_fields=[*fields, "updated_at"])
        return
    updated_at = timezone.now()
    updated = CdcTableRebuild.objects.filter(
        pk=recovery.pk,
        status=expected_status,
        snapshot_batch_inflight=True,
        snapshot_batch_id=batch_id,
    ).update(
        **{field: getattr(recovery, field) for field in fields},
        updated_at=updated_at,
    )
    if updated != 1:
        raise RuntimeError(
            f"CDC rebuild {recovery.pk} snapshot batch no longer owns its checkpoint."
        )
    recovery.updated_at = updated_at


def consume_cdc_table_rebuild_batch(
        recovery,
        profile,
        table,
        ch_client,
        batch_size,
        *,
        validate_topic_history=False,
        snapshot_batch_id=None,
):
        topic = _topic_name(profile, table, recovery.topic_prefix)
        target_offsets = recovery.snapshot_end_offsets or {}
        consumer = KafkaConsumer(
            bootstrap_servers=[
                server.strip()
                for server in settings.KAFKA_BOOTSTRAP_SERVERS.split(",")
                if server.strip()
            ],
            group_id=recovery.consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            allow_auto_create_topics=False,
            key_deserializer=lambda value: (
                json.loads(value.decode("utf-8")) if value is not None else None
            ),
            value_deserializer=lambda value: (
                json.loads(value.decode("utf-8")) if value is not None else None
            ),
            consumer_timeout_ms=1000,
        )
        try:
            consumer.subscribe([topic, recovery.notification_topic])
            required_fields = _required_field_names(profile, table)
            field_types = {
                field.field_name: field.data_type
                for field in table.fields.all()
            }
            records = consumer.poll(timeout_ms=10000, max_records=batch_size)
            if not consumer.assignment():
                raise RuntimeError(
                    f"Kafka consumer for CDC rebuild {recovery.pk} did not receive "
                    "a partition assignment."
                )
            topic_partition_numbers = _validate_cdc_topic_partitions(
                consumer, [topic, recovery.notification_topic],
                mongodb=profile.db_type == DbChoice.MONGODB,
            )
            _validate_cdc_consumer_offsets(consumer, topic_partition_numbers)
            if validate_topic_history:
                validate_cdc_topic_history(
                    [topic, recovery.notification_topic],
                    recovery.connector_name,
                )
            if recovery.status == recovery.Status.CUTOVER_PENDING:
                _validate_cdc_rebuild_checkpoint(
                    consumer, topic, topic_partition_numbers[topic], target_offsets,
                )
            if profile.db_type == DbChoice.MONGODB:
                mongodb_partitions = topic_partition_numbers[topic]
                snapshot_start = recovery.snapshot_start_offset
                snapshot_last_offset = recovery.snapshot_last_offset
                completion_observed = recovery.snapshot_completed
                if not isinstance(snapshot_start, dict) or (
                    snapshot_start and (
                        set(snapshot_start) != {"partition", "offset"}
                        or type(snapshot_start["partition"]) is not int
                        or snapshot_start["partition"] not in (
                            topic_partition_numbers[recovery.notification_topic]
                        )
                        or type(snapshot_start["offset"]) is not int
                        or snapshot_start["offset"] < 0
                    )
                ):
                    raise RuntimeError(
                        f"MongoDB CDC rebuild {recovery.pk} has an invalid snapshot start checkpoint."
                    )
                if not isinstance(recovery.snapshot_end_offsets, dict) or (
                    recovery.status == recovery.Status.CUTOVER_PENDING and (
                        not snapshot_start
                        or not completion_observed
                        or snapshot_last_offset is None
                        or set(target_offsets) != {
                            str(partition) for partition in mongodb_partitions
                        }
                        or any(
                            type(offset) is not int or offset < 0
                            for offset in target_offsets.values()
                        )
                    )
                ):
                    raise RuntimeError(
                        f"MongoDB CDC rebuild {recovery.pk} has an invalid snapshot checkpoint; "
                        "the Kafka offset was not committed."
                    )
                if snapshot_last_offset is not None and (
                    type(snapshot_last_offset) is not int or snapshot_last_offset < 0
                ):
                    raise RuntimeError(
                        f"MongoDB CDC rebuild {recovery.pk} has an invalid final snapshot offset."
                    )
                if recovery.status == recovery.Status.CUTOVER_PENDING and any(
                    offset <= snapshot_last_offset for offset in target_offsets.values()
                ):
                    raise RuntimeError(
                        f"MongoDB CDC rebuild {recovery.pk} checkpoint precedes the final snapshot event."
                    )
            physical_name, field_names = _create_cdc_table(
                ch_client,
                profile,
                table,
                sorted(required_fields),
                physical_table_name=recovery.staging_table,
                staging=True,
            )

            inserts = []
            snapshot_completed = recovery.status == recovery.Status.CUTOVER_PENDING
            for partition_records in records.values():
                for message in partition_records:
                    if message.topic == topic:
                        partition_target = target_offsets.get(str(message.partition))
                        if (
                            partition_target is not None
                            and message.offset >= int(partition_target)
                        ):
                            continue
                        if profile.db_type == DbChoice.MONGODB:
                            row = _mongo_record_from_message(
                                message, table, field_names, field_types,
                            )
                            source = message.value.get("source") if row is not None else None
                            if source is not None and not isinstance(source, dict):
                                raise RuntimeError(
                                    "MongoDB CDC event has invalid source metadata; "
                                    "the Kafka offset was not committed."
                                )
                            if (
                                row is not None
                                and message.value.get("op") == "r"
                                and source is not None
                                and source.get("snapshot") == "last"
                            ):
                                if snapshot_last_offset is not None and snapshot_last_offset != message.offset:
                                    raise RuntimeError(
                                        f"MongoDB CDC rebuild {recovery.pk} saw multiple final snapshot events; "
                                        "its staging table must be rebuilt from scratch."
                                    )
                                snapshot_last_offset = message.offset
                        else:
                            row = _record_from_message(
                                message,
                                table,
                                field_names,
                                normalize_identifiers=profile.db_type == DbChoice.ORACLE,
                            )
                        if row is not None:
                            inserts.append(row if profile.db_type == DbChoice.MONGODB else
                                           _coerce_cdc_row(row, table, field_types))
                    elif message.topic == recovery.notification_topic:
                        event = message.value
                        if not isinstance(event, dict):
                            continue
                        details = event.get("additional_data") or {}
                        if details.get("connector_name") != recovery.connector_name:
                            continue
                        if (
                            profile.db_type == DbChoice.MONGODB
                            and event.get("aggregate_type") == "Initial Snapshot"
                            and event.get("type") == "STARTED"
                        ):
                            start = {"partition": message.partition, "offset": message.offset}
                            if snapshot_start and snapshot_start != start:
                                raise RuntimeError(
                                    f"MongoDB CDC rebuild {recovery.pk} saw a restarted snapshot; "
                                    "its staging table must be rebuilt from scratch."
                                )
                            if not snapshot_start:
                                recovery.snapshot_start_offset = snapshot_start = start
                                _save_rebuild_batch_checkpoint(
                                    recovery, ["snapshot_start_offset"],
                                    snapshot_batch_id, recovery.status,
                                )
                        if (
                            profile.db_type == DbChoice.MONGODB
                            and event.get("aggregate_type") == "Initial Snapshot"
                            and event.get("type") in {"ABORTED", "SKIPPED"}
                        ):
                            raise RuntimeError(
                                f"Debezium reported a {event['type'].lower()} initial "
                                f"snapshot for MongoDB CDC rebuild {recovery.pk}; "
                                "the Kafka offset was not committed."
                            )
                        if (
                            event.get("type") == "TABLE_SCAN_COMPLETED"
                            and details.get("status") != "SUCCEEDED"
                        ):
                            raise RuntimeError(
                                "Debezium reported a failed table scan for the "
                                f"CDC rebuild of {table.schema_name}.{table.table_name}."
                            )
                        if (
                            event.get("type") == "COMPLETED"
                            and event.get("aggregate_type") == "Initial Snapshot"
                        ):
                            if profile.db_type == DbChoice.MONGODB and not snapshot_start:
                                raise RuntimeError(
                                    f"MongoDB CDC rebuild {recovery.pk} has no snapshot start "
                                    "notification; the Kafka offset was not committed."
                                )
                            if profile.db_type == DbChoice.MONGODB:
                                completion_observed = True
                            else:
                                snapshot_completed = True

            if inserts:
                if validate_topic_history:
                    validate_cdc_topic_history(
                        [topic, recovery.notification_topic],
                        recovery.connector_name,
                    )
                insert_settings = (
                    {"settings": {"query_id": f"cdc_rebuild_batch_{snapshot_batch_id}"}}
                    if snapshot_batch_id is not None else {}
                )
                ch_client.insert(
                    physical_name,
                    [
                        [row.get(field) for field in field_names]
                        + [row[CDC_VERSION_COLUMN], row[CDC_DELETED_COLUMN]]
                        for row in inserts
                    ],
                    column_names=field_names + [
                        CDC_VERSION_COLUMN,
                        CDC_DELETED_COLUMN,
                    ],
                    **insert_settings,
                )

            if profile.db_type == DbChoice.MONGODB:
                updated_fields = []
                if recovery.snapshot_last_offset != snapshot_last_offset:
                    recovery.snapshot_last_offset = snapshot_last_offset
                    updated_fields.append("snapshot_last_offset")
                if recovery.snapshot_completed != completion_observed:
                    recovery.snapshot_completed = completion_observed
                    updated_fields.append("snapshot_completed")
                if updated_fields:
                    _save_rebuild_batch_checkpoint(
                        recovery, updated_fields, snapshot_batch_id, recovery.status,
                    )
                snapshot_completed = (
                    completion_observed and snapshot_last_offset is not None
                    and (
                        recovery.status == recovery.Status.CUTOVER_PENDING
                        or _mongodb_snapshot_offset_committed(recovery)
                    )
                )

            if (
                snapshot_completed
                and recovery.status == recovery.Status.SNAPSHOTTING
            ):
                partitions = (
                    mongodb_partitions if profile.db_type == DbChoice.MONGODB
                    else consumer.partitions_for_topic(topic) or set()
                )
                topic_partitions = {
                    TopicPartition(topic, partition)
                    for partition in partitions
                }
                end_offsets = consumer.end_offsets(topic_partitions) if partitions else {}
                if profile.db_type == DbChoice.MONGODB and (
                    set(end_offsets) != topic_partitions
                    or any(type(offset) is not int or offset < 0 for offset in end_offsets.values())
                    or any(offset <= snapshot_last_offset for offset in end_offsets.values())
                ):
                    raise RuntimeError(
                        f"MongoDB CDC rebuild {recovery.pk} could not establish "
                        "a complete snapshot checkpoint; the Kafka offset was not committed."
                    )
                recovery.snapshot_end_offsets = {
                    str(partition.partition): offset
                    for partition, offset in end_offsets.items()
                }
                previous_status = recovery.status
                recovery.status = recovery.Status.CUTOVER_PENDING
                _save_rebuild_batch_checkpoint(
                    recovery, ["snapshot_end_offsets", "status"],
                    snapshot_batch_id, previous_status,
                )

            if not target_offsets and recovery.snapshot_end_offsets:
                target_offsets = recovery.snapshot_end_offsets
            if recovery.status == recovery.Status.CUTOVER_PENDING:
                _validate_cdc_rebuild_checkpoint(
                    consumer, topic, topic_partition_numbers[topic], target_offsets,
                )
            notifications_drained = True
            if (
                profile.db_type == DbChoice.MONGODB
                and recovery.status == recovery.Status.CUTOVER_PENDING
            ):
                notification_partitions = {
                    TopicPartition(recovery.notification_topic, partition)
                    for partition in topic_partition_numbers[recovery.notification_topic]
                }
                notification_end = consumer.end_offsets(notification_partitions)
                if (
                    set(notification_end) != notification_partitions
                    or any(type(offset) is not int or offset < 0 for offset in notification_end.values())
                ):
                    raise RuntimeError(
                        f"MongoDB CDC rebuild {recovery.pk} could not check notification offsets; "
                        "the Kafka offset was not committed."
                    )
                for partition, end_offset in notification_end.items():
                    position = consumer.position(partition)
                    if type(position) is not int or position < 0 or position > end_offset:
                        raise RuntimeError(
                            f"MongoDB CDC rebuild {recovery.pk} has an invalid notification position; "
                            "the Kafka offset was not committed."
                        )
                    if position < end_offset:
                        notifications_drained = False
            if records:
                if validate_topic_history:
                    validate_cdc_topic_history(
                        [topic, recovery.notification_topic],
                        recovery.connector_name,
                    )
                consumer.commit()

            if recovery.status != recovery.Status.CUTOVER_PENDING:
                return False
            if not notifications_drained:
                return False
            if not target_offsets:
                return True

            assignment = consumer.assignment()
            for partition_number, target in target_offsets.items():
                partition = TopicPartition(topic, int(partition_number))
                if partition not in assignment:
                    return False
                if consumer.position(partition) < int(target):
                    return False
            return True
        finally:
            consumer.close()


def _decode_mongo_cdc_event(message):
    payload = message.value
    if payload is None:
        return None
    if not isinstance(payload, dict) or payload.get("op") not in {"c", "u", "d", "r"}:
        raise RuntimeError("Unsupported MongoDB CDC event; the Kafka offset was not committed.")
    key = message.key
    if not isinstance(key, dict) or not isinstance(key.get("id"), str):
        raise RuntimeError("MongoDB CDC event has no encoded document key; the Kafka offset was not committed.")

    def decode(value):
        if not isinstance(value, str):
            raise RuntimeError("MongoDB CDC event contains invalid Extended JSON; the Kafka offset was not committed.")
        try:
            return json_util.loads(value)
        except (ValueError, TypeError, OverflowError, InvalidId) as error:
            raise RuntimeError(
                "MongoDB CDC event contains invalid Extended JSON; the Kafka offset was not committed."
            ) from error

    def canonical_id(value):
        try:
            return json_util.dumps(
                value, json_options=json_util.CANONICAL_JSON_OPTIONS,
                separators=(",", ":"), ensure_ascii=False,
            )
        except (ValueError, TypeError, OverflowError) as error:
            raise RuntimeError(
                "MongoDB CDC document key cannot be represented; the Kafka offset was not committed."
            ) from error

    document_id = canonical_id(decode(key["id"]))
    operation = payload["op"]
    if operation == "d":
        return operation, document_id, None
    document = decode(payload.get("after"))
    if not isinstance(document, dict) or "_id" not in document:
        raise RuntimeError("MongoDB CDC document has no _id; the Kafka offset was not committed.")
    if canonical_id(document["_id"]) != document_id:
        raise RuntimeError("MongoDB CDC document key does not match _id; the Kafka offset was not committed.")
    return operation, document_id, document


def _mongo_record_from_message(message, table, field_names, field_types):
    decoded = _decode_mongo_cdc_event(message)
    if decoded is None:
        return None
    if table.primary_key_fields != ["_id"] or "_id" not in field_names:
        raise RuntimeError("MongoDB CDC requires the _id primary key; the Kafka offset was not committed.")
    operation, document_id, document = decoded
    if document is not None:
        undiscovered_fields = set(document) - set(field_types) - {"_id"}
        if undiscovered_fields:
            raise RuntimeError(
                "MongoDB CDC document contains fields absent from discovered metadata; "
                "review schema changes before resuming. The Kafka offset was not committed."
            )
    row = {"_id": document_id}
    for field_name in field_names:
        if field_name == "_id":
            continue
        value = document.get(field_name) if document is not None else None
        if value is None:
            row[field_name] = None
            continue
        source_type = field_types.get(field_name, "").lower()
        try:
            if source_type == "json" and isinstance(value, (dict, list)):
                value = json_util.dumps(
                    value, json_options=json_util.CANONICAL_JSON_OPTIONS,
                    separators=(",", ":"), ensure_ascii=False,
                )
            elif source_type == "objectid" and isinstance(value, ObjectId):
                value = str(value)
            elif source_type == "string" and isinstance(value, str):
                pass
            elif source_type == "boolean" and isinstance(value, bool):
                value = int(value)
            elif source_type == "int64" and isinstance(value, int) and not isinstance(value, bool) and -(2**63) <= value < 2**63:
                pass
            elif source_type == "float64" and type(value) is float and math.isfinite(value):
                pass
            elif source_type == "datetime" and isinstance(value, datetime):
                value = value.replace(tzinfo=datetime_timezone.utc) if value.tzinfo is None else value
                value = value.isoformat()
            else:
                raise ValueError("Value does not match the discovered field type")
        except (TypeError, ValueError, OverflowError) as error:
            raise RuntimeError(
                f"MongoDB CDC field {field_name!r} cannot be represented safely; "
                "the Kafka offset was not committed."
            ) from error
        row[field_name] = value
    row[CDC_VERSION_COLUMN] = _event_version(message.offset)
    row[CDC_DELETED_COLUMN] = 1 if operation == "d" else 0
    return row


def _record_from_message(message, table, field_names, normalize_identifiers=False):
    payload = message.value
    if not isinstance(payload, dict):
        return None
    operation = payload.get("op")
    if operation not in {"c", "u", "d", "r"}:
        return None
    deleted = operation == "d"
    source_row = payload.get("before") if deleted else payload.get("after")
    source_row = source_row if isinstance(source_row, dict) else {}
    key = message.key if isinstance(message.key, dict) else {}
    row = {}
    for field_name in field_names:
        if not normalize_identifiers:
            value = source_row.get(field_name, key.get(field_name))
        elif field_name in source_row:
            value = source_row[field_name]
        elif field_name in key:
            value = key[field_name]
        else:
            value, found = _oracle_field_value(source_row, field_name)
            if not found:
                value, _ = _oracle_field_value(key, field_name)
        row[field_name] = _normalize_value(value)
    if any(row.get(primary_key) is None for primary_key in table.primary_key_fields):
        raise RuntimeError(
            f"CDC event for {table.schema_name}.{table.table_name} has no "
            "complete primary key; the Kafka offset was not committed."
        )
    row[CDC_VERSION_COLUMN] = _event_version(message.offset)
    row[CDC_DELETED_COLUMN] = 1 if deleted else 0
    return row


def consume_source_cdc_batch(
    profile, ch_client, batch_size=None, *, validate_topic_history=False
):
    tables = [
        table for table in profile.tables.all()
        if table.primary_key_fields
    ]
    if not tables:
        return 0
    if batch_size is None:
        batch_size = settings.DEFAULT_ETL_BATCH_SIZE
    main_tables = []
    generation_tables = []
    for table in tables:
        connector_name, _ = _table_cdc_generation(table)
        if connector_name:
            generation_tables.append(table)
        else:
            main_tables.append(table)
    processed = _consume_source_cdc_group(
        profile,
        ch_client,
        main_tables,
        batch_size,
        _connector_name(profile),
        validate_topic_history=validate_topic_history,
        generation_key=_connector_name(profile),
    )
    for table in generation_tables:
        connector_name, topic_prefix = _table_cdc_generation(table)
        recovery = CdcTableRebuild.objects.filter(
            source_table=table,
            connector_name=connector_name,
            status=CdcTableRebuild.Status.SUCCEEDED,
        ).order_by("-created_at").first()
        if recovery is None:
            raise RuntimeError(
                f"CDC generation for {table.schema_name}.{table.table_name} "
                "has no successful rebuild checkpoint."
            )
        processed += _consume_source_cdc_group(
            profile,
            ch_client,
            [table],
            batch_size,
            f"{connector_name}-active",
            initial_offsets=recovery.snapshot_end_offsets,
            validate_topic_history=validate_topic_history,
            generation_key=connector_name,
        )
    return processed


def _consume_source_cdc_group(
    profile,
    ch_client,
    tables,
    batch_size,
    group_id,
    initial_offsets=None,
    *,
    validate_topic_history=False,
    generation_key="",
):
    if not tables:
        return 0
    topic_tables = {
        _topic_name(profile, table, getattr(table, "cdc_topic_prefix", "") or None): table
        for table in tables
    }
    consumer = KafkaConsumer(
        bootstrap_servers=[
            server.strip()
            for server in settings.KAFKA_BOOTSTRAP_SERVERS.split(",")
            if server.strip()
        ],
        group_id=group_id,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        allow_auto_create_topics=False,
        key_deserializer=lambda value: (
            json.loads(value.decode("utf-8")) if value is not None else None
        ),
        value_deserializer=lambda value: (
            json.loads(value.decode("utf-8")) if value is not None else None
        ),
        consumer_timeout_ms=1000,
    )
    messages = []
    try:
        consumer.subscribe(list(topic_tables))
        field_names_by_table = {
            table.pk: _required_field_names(profile, table)
            for table in tables
        }
        field_types_by_table = {
            table.pk: {
                field.field_name: field.data_type
                for field in table.fields.all()
            }
            for table in tables
        }
        records = consumer.poll(timeout_ms=10000, max_records=batch_size)
        if not consumer.assignment():
            raise RuntimeError(
                f"Kafka consumer for {group_id} did not receive "
                "a partition assignment; CDC progress was not checked."
            )
        topic_partitions = _validate_cdc_topic_partitions(
            consumer, topic_tables, mongodb=profile.db_type == DbChoice.MONGODB,
        )
        _validate_cdc_consumer_offsets(consumer, topic_partitions, initial_offsets)
        if validate_topic_history:
            if not generation_key:
                raise RuntimeError(
                    "CDC topic generation is missing; the Kafka offset was not committed."
                )
            validate_cdc_topic_history(topic_tables, generation_key)
        if initial_offsets is not None:
            seek_to_checkpoint = False
            for partition in consumer.assignment():
                if consumer.committed(partition) is not None:
                    continue
                offset = initial_offsets.get(str(partition.partition))
                if offset is None:
                    consumer.seek_to_beginning(partition)
                else:
                    consumer.seek(partition, int(offset))
                seek_to_checkpoint = True
            if seek_to_checkpoint:
                records = consumer.poll(timeout_ms=10000, max_records=batch_size)
                if not consumer.assignment():
                    raise RuntimeError(
                        f"Kafka consumer for {group_id} lost its partition "
                        "assignment while initializing offsets."
                    )
                topic_partitions = _validate_cdc_topic_partitions(
                    consumer, topic_tables, mongodb=profile.db_type == DbChoice.MONGODB,
                )
                _validate_cdc_consumer_offsets(consumer, topic_partitions, initial_offsets)
                if validate_topic_history:
                    validate_cdc_topic_history(topic_tables, generation_key)
        physical_tables = {
            table.pk: _create_cdc_table(
                ch_client, profile, table, sorted(field_names_by_table[table.pk]),
            )
            for table in tables
        }
        if profile.db_type == DbChoice.MONGODB:
            field_names_by_table = {
                table_id: names for table_id, (_, names) in physical_tables.items()
            }
        for partition_records in records.values():
            messages.extend(partition_records)
        messages.sort(key=lambda message: (message.topic, message.partition, message.offset))

        inserts_by_table = {}
        for message in messages:
            table = topic_tables.get(message.topic)
            if table is None:
                continue
            if profile.db_type == DbChoice.MONGODB:
                row = _mongo_record_from_message(
                    message, table, field_names_by_table[table.pk],
                    field_types_by_table[table.pk],
                )
            else:
                row = _record_from_message(
                    message,
                    table,
                    field_names_by_table[table.pk],
                    normalize_identifiers=profile.db_type == DbChoice.ORACLE,
                )
            if row is None:
                continue
            if profile.db_type != DbChoice.MONGODB:
                row = _coerce_cdc_row(
                    row,
                    table,
                    field_types_by_table[table.pk],
                )
            inserts_by_table.setdefault(table.pk, (table, []))[1].append(row)

        for table, rows in inserts_by_table.values():
            if validate_topic_history:
                validate_cdc_topic_history(topic_tables, generation_key)
            physical_name, field_names = physical_tables[table.pk]
            ch_client.insert(
                physical_name,
                [[row.get(field) for field in field_names] +
                 [row[CDC_VERSION_COLUMN], row[CDC_DELETED_COLUMN]]
                 for row in rows],
                column_names=field_names + [
                    CDC_VERSION_COLUMN,
                    CDC_DELETED_COLUMN,
                ],
            )
            table.last_synced_at = timezone.now()
            table.save(update_fields=["last_synced_at"])
        if messages:
            if validate_topic_history:
                validate_cdc_topic_history(topic_tables, generation_key)
            consumer.commit()
        return len(messages)
    finally:
        consumer.close()
