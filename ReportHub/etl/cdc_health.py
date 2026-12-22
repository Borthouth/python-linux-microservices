import json
import logging
from datetime import timedelta

from django.db import transaction
from django.conf import settings
from django.utils import timezone

from control_plane.models import CdcConnectorHealthSnapshot, DbChoice, IngestionMode, SourceProfile
from etl.cdc import _connect_request, _connector_name, _table_cdc_generation


UNHEALTHY_STATES = {"FAILED", "PAUSED", "STOPPED", "UNASSIGNED", "MISSING"}
logger = logging.getLogger(__name__)


def stale_after():
    return timedelta(minutes=3 * settings.SOURCE_HEALTH_CHECK_INTERVAL_MINUTES)


def expected_connectors(source):
    if source.db_type == DbChoice.MONGODB:
        return None
    names = set()
    for table in source.tables.all():
        if not table.primary_key_fields:
            continue
        try:
            name, _ = _table_cdc_generation(table)
        except RuntimeError:
            return None
        names.add(name or _connector_name(source))
    return sorted(names) if names else None


def connector_state(status):
    if status is None:
        return "MISSING"
    if not isinstance(status, dict):
        return "UNKNOWN"
    connector = status.get("connector")
    tasks = status.get("tasks")
    if not isinstance(connector, dict) or not isinstance(tasks, list):
        return "UNKNOWN"
    states = [connector.get("state")]
    states.extend(task.get("state") if isinstance(task, dict) else None for task in tasks)
    if any(isinstance(state, str) and state in UNHEALTHY_STATES for state in states):
        return "FAILED"
    if tasks and all(state == "RUNNING" for state in states):
        return "RUNNING"
    return "UNKNOWN"


def run_connector_health_check():
    started_at = timezone.now()
    sources = list(
        SourceProfile.objects.filter(is_active=True, ingestion_mode=IngestionMode.CDC)
        .prefetch_related("tables")
    )
    try:
        response = _connect_request("GET", "/connectors?expand=status")
    except (RuntimeError, OSError, json.JSONDecodeError) as exc:
        logger.warning("CDC connector health check unavailable (%s).", type(exc).__name__)
        response = None
    available = isinstance(response, dict)
    results = {}
    if available:
        for source in sources:
            names = expected_connectors(source)
            states = {}
            for name in names or []:
                entry = response.get(name)
                if name not in response:
                    states[name] = "MISSING"
                elif not isinstance(entry, dict):
                    states[name] = "UNKNOWN"
                else:
                    states[name] = connector_state(entry.get("status", {}))
            results[str(source.pk)] = {
                "expected": names,
                "states": states,
            }
    with transaction.atomic():
        snapshot, _ = CdcConnectorHealthSnapshot.objects.select_for_update().get_or_create(
            pk=1, defaults={"checked_at": started_at},
        )
        if snapshot.checked_at > started_at:
            return
        snapshot.checked_at = started_at
        snapshot.available = available
        snapshot.sources = results
        snapshot.save(update_fields=["checked_at", "available", "sources"])


def source_connector_health(source, snapshot, now=None):
    now = now or timezone.now()
    unknown = {
        "state": "unknown",
        "checked_at": snapshot.checked_at if snapshot is not None else None,
        "connectors": [],
    }
    if not source.is_active or source.ingestion_mode != IngestionMode.CDC:
        return None
    if (
        snapshot is None or not snapshot.available
        or snapshot.checked_at < now - stale_after() or snapshot.checked_at > now
        or source.updated_at > snapshot.checked_at
    ):
        return unknown
    names = expected_connectors(source)
    result = snapshot.sources.get(str(source.pk))
    if not names or not isinstance(result, dict) or result.get("expected") != names:
        return unknown
    states = result.get("states")
    if not isinstance(states, dict) or set(states) != set(names):
        return unknown
    details = [{"name": name, "state": states[name]} for name in names]
    if any(
        isinstance(item["state"], str) and item["state"] in UNHEALTHY_STATES
        for item in details
    ):
        state = "unhealthy"
    elif all(item["state"] == "RUNNING" for item in details):
        state = "running"
    else:
        state = "unknown"
    return {"state": state, "checked_at": snapshot.checked_at, "connectors": details}
