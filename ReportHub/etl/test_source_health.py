from datetime import timedelta
from unittest.mock import patch

from django.test import TestCase, override_settings
from django.utils import timezone
from sqlalchemy.exc import OperationalError
from django_celery_beat.models import PeriodicTask
from django_celery_beat.schedulers import ModelEntry

from config import celery as celery_app
from control_plane.models import (
    BatchSourceHealth, CdcConnectorHealthSnapshot, DbChoice, IngestionMode,
    SourceProfile, SourceTable,
)
from etl.batch_health import batch_source_health, check_batch_source
from etl.cdc_health import connector_state, run_connector_health_check, source_connector_health
from etl.tasks import schedule_batch_health_checks


class SourceHealthTests(TestCase):
    def setUp(self):
        self.cdc = SourceProfile.objects.create(
            name="CDC source", db_type=DbChoice.MYSQL, host="remote.example",
            database_name="db", username="reader", ingestion_mode=IngestionMode.CDC,
        )
        self.table = SourceTable.objects.create(
            source=self.cdc, schema_name="db", table_name="items", primary_key_fields=["id"],
        )
        self.batch = SourceProfile.objects.create(
            name="Batch source", db_type=DbChoice.POSTGRESQL, host="remote.example",
            database_name="db", username="reader", ingestion_mode=IngestionMode.BATCH,
        )

    def test_connector_check_reports_current_required_failure_and_ignores_old_generations(self):
        name = f"reporthub-source-{self.cdc.pk}"
        response = {
            name: {"status": {"connector": {"state": "RUNNING"}, "tasks": [{"state": "FAILED"}]}},
            "old-generation": {"status": {"connector": {"state": "FAILED"}, "tasks": []}},
        }
        with patch("etl.cdc_health._connect_request", return_value=response):
            run_connector_health_check()
        snapshot = CdcConnectorHealthSnapshot.objects.get(pk=1)
        health = source_connector_health(self.cdc, snapshot)
        self.assertEqual(health["state"], "unhealthy")
        self.assertEqual(health["connectors"], [{"name": name, "state": "FAILED"}])
        self.assertNotIn("old-generation", str(snapshot.sources))

        response[name]["status"]["tasks"][0]["state"] = "RUNNING"
        with patch("etl.cdc_health._connect_request", return_value=response):
            run_connector_health_check()
        snapshot.refresh_from_db()
        self.assertEqual(source_connector_health(self.cdc, snapshot)["state"], "running")

    def test_missing_unavailable_stale_and_changed_generation_are_not_running(self):
        with patch("etl.cdc_health._connect_request", return_value={}):
            run_connector_health_check()
        snapshot = CdcConnectorHealthSnapshot.objects.get(pk=1)
        self.assertEqual(source_connector_health(self.cdc, snapshot)["state"], "unhealthy")
        self.table.cdc_connector_name = "new-generation"
        self.table.cdc_topic_prefix = "new-generation"
        self.table.save()
        self.assertEqual(source_connector_health(self.cdc, snapshot)["state"], "unknown")
        snapshot.checked_at = timezone.now() - timedelta(minutes=16)
        self.assertEqual(source_connector_health(self.cdc, snapshot)["state"], "unknown")
        with patch("etl.cdc_health._connect_request", side_effect=RuntimeError("unavailable")):
            run_connector_health_check()
        snapshot.refresh_from_db()
        self.assertFalse(snapshot.available)
        self.assertEqual(source_connector_health(self.cdc, snapshot)["state"], "unknown")

    def test_malformed_connector_states_are_unknown(self):
        self.assertEqual(connector_state({"connector": {"state": {}}, "tasks": []}), "UNKNOWN")
        self.assertEqual(connector_state({"connector": {"state": "RUNNING"}, "tasks": []}), "UNKNOWN")
        self.assertEqual(connector_state({"connector": {"state": "RUNNING"}, "tasks": [{}]}), "UNKNOWN")

    def test_health_schedules_are_registered_on_the_periodic_queue(self):
        names = {
            "etl.tasks.check_cdc_connector_health",
            "etl.tasks.schedule_batch_health_checks",
        }
        self.assertEqual(
            set(PeriodicTask.objects.filter(task__in=names, queue="queue_periodic")
                .values_list("task", flat=True)),
            names,
        )

    def test_beat_reconciles_interval_without_enabling_a_disabled_check(self):
        task = PeriodicTask.objects.get(name="Check CDC connector health")
        task.enabled = False
        task.save(update_fields=["enabled"])
        ModelEntry.from_entry(
            task.name, app=celery_app, task=task.task, schedule=timedelta(minutes=2),
            options={"queue": "queue_periodic"},
        )
        task.refresh_from_db()
        self.assertEqual(task.interval.schedule.run_every.total_seconds(), 120)
        self.assertFalse(task.enabled)

    @patch("etl.batch_health._check_warehouse")
    @patch("etl.batch_health._check_source")
    def test_batch_checks_distinguish_source_failure_and_stale_results(self, check_source, check_warehouse):
        check_source.side_effect = OperationalError("connection", {}, Exception("secret"))
        check_batch_source(self.batch.pk)
        health = batch_source_health(self.batch)
        self.assertIs(health["source"], False)
        self.assertIs(health["warehouse"], True)
        self.assertEqual(check_warehouse.call_count, 1)
        result = BatchSourceHealth.objects.get(source=self.batch)
        result.checked_at = timezone.now() - timedelta(minutes=16)
        result.save(update_fields=["checked_at"])
        self.batch.refresh_from_db()
        self.assertIsNone(batch_source_health(self.batch)["source"])

    @override_settings(SOURCE_HEALTH_CHECK_INTERVAL_MINUTES=5)
    @patch("etl.tasks.check_batch_source_health.apply_async")
    def test_schedule_only_checks_active_batch_sources(self, dispatch):
        schedule_batch_health_checks()
        dispatch.assert_called_once_with(args=[self.batch.pk], expires=300)

    @override_settings(SOURCE_HEALTH_CHECK_INTERVAL_MINUTES=10)
    def test_staleness_tracks_configured_interval(self):
        result = BatchSourceHealth.objects.create(
            source=self.batch, checked_at=timezone.now() - timedelta(minutes=20),
            source_reachable=True, warehouse_reachable=True,
        )
        self.batch.updated_at = result.checked_at - timedelta(seconds=1)
        self.assertIs(batch_source_health(self.batch)["source"], True)
        result.checked_at = timezone.now() - timedelta(minutes=31)
        result.save(update_fields=["checked_at"])
        self.batch.refresh_from_db()
        self.batch.updated_at = result.checked_at - timedelta(seconds=1)
        self.assertIsNone(batch_source_health(self.batch)["source"])
