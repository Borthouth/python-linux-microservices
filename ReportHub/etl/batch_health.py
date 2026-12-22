import logging

import clickhouse_connect
from clickhouse_connect.driver.exceptions import ClickHouseError
from django.conf import settings
from django.db import transaction
from django.utils import timezone
from pymongo.errors import PyMongoError
from sqlalchemy.exc import SQLAlchemyError
from urllib3.exceptions import HTTPError

from control_plane.models import BatchSourceHealth, DbChoice, IngestionMode, SourceProfile
from etl.cdc_health import stale_after
from etl.tasks import create_mongo_client, create_source_engine


logger = logging.getLogger(__name__)


def _check_source(source):
    if source.db_type == DbChoice.MONGODB:
        client = create_mongo_client(source)
        try:
            client.admin.command("ping")
        finally:
            client.close()
        return
    timeouts = {
        DbChoice.MYSQL: {"connect_timeout": 3, "read_timeout": 3, "write_timeout": 3},
        DbChoice.POSTGRESQL: {"connect_timeout": 3},
        DbChoice.MSSQL: {"timeout": 3},
        DbChoice.ORACLE: {"tcp_connect_timeout": 3, "retry_count": 0},
    }
    if source.db_type not in timeouts:
        raise ValueError(f"Unsupported source type: {source.db_type}")
    engine = create_source_engine(source, connect_args=timeouts[source.db_type])
    try:
        with engine.connect():
            pass
    finally:
        engine.dispose()


def _check_warehouse():
    client = clickhouse_connect.get_client(
        host=settings.CLICKHOUSE_HOST, port=settings.CLICKHOUSE_PORT,
        username=settings.CLICKHOUSE_USER, password=settings.CLICKHOUSE_PASSWORD,
        connect_timeout=3, send_receive_timeout=3,
    )
    try:
        client.query("SELECT 1")
    finally:
        client.close()


def check_batch_source(source_id):
    started_at = timezone.now()
    source = SourceProfile.objects.filter(
        pk=source_id, is_active=True, ingestion_mode=IngestionMode.BATCH,
    ).first()
    if source is None:
        return
    try:
        _check_source(source)
        source_reachable = True
    except (SQLAlchemyError, PyMongoError, OSError) as exc:
        logger.warning("Batch source health check failed for %s (%s).", source_id, type(exc).__name__)
        source_reachable = False
    try:
        _check_warehouse()
        warehouse_reachable = True
    except (ClickHouseError, HTTPError, OSError) as exc:
        logger.warning("Batch warehouse health check failed for %s (%s).", source_id, type(exc).__name__)
        warehouse_reachable = False
    with transaction.atomic():
        result, _ = BatchSourceHealth.objects.select_for_update().get_or_create(
            source_id=source_id,
            defaults={"checked_at": started_at, "source_reachable": None, "warehouse_reachable": None},
        )
        if result.checked_at > started_at:
            return
        result.checked_at = started_at
        result.source_reachable = source_reachable
        result.warehouse_reachable = warehouse_reachable
        result.save(update_fields=["checked_at", "source_reachable", "warehouse_reachable"])


def batch_source_health(source, now=None):
    now = now or timezone.now()
    if not source.is_active or source.ingestion_mode != IngestionMode.BATCH:
        return None
    result = getattr(source, "batch_health", None)
    if (
        result is None or result.checked_at < now - stale_after()
        or result.checked_at > now or source.updated_at > result.checked_at
    ):
        return {"source": None, "warehouse": None, "checked_at": None}
    return {
        "source": result.source_reachable,
        "warehouse": result.warehouse_reachable,
        "checked_at": result.checked_at,
    }
