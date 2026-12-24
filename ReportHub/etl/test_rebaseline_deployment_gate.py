from types import SimpleNamespace
from unittest.mock import patch

from django.test import TransactionTestCase

from control_plane.models import (
    CdcSourceExternalOperation,
    CdcSourceRebaseline,
    DbChoice,
    IngestionMode,
    SourceProfile,
    SourceTable,
)
from etl.cdc import _save_rebuild_batch_checkpoint
from etl.cdc_external_operations import (
    _begin_cdc_external_operation,
    _complete_cdc_external_operation,
)
from etl.tasks import (
    _claim_cdc_rebuild_snapshot_batch,
    _release_cdc_rebuild_snapshot_batch,
    _run_cdc_mode_refresh,
    create_cdc_table_rebuild_record,
    ingest_source_to_clickhouse_task,
    rebuild_cdc_table_task,
)


class RebaselineExternalOperationGateTests(TransactionTestCase):
    def setUp(self):
        self.source = SourceProfile.objects.create(
            name="Gated source",
            db_type=DbChoice.POSTGRESQL,
            host="localhost",
            port=5432,
            database_name="test_db",
            username="test_user",
            ingestion_mode=IngestionMode.CDC,
        )
        self.other_source = SourceProfile.objects.create(
            name="Unrelated source",
            db_type=DbChoice.POSTGRESQL,
            host="localhost",
            port=5432,
            database_name="test_db",
            username="test_user",
            ingestion_mode=IngestionMode.CDC,
        )
        self.run = CdcSourceRebaseline.objects.create(source=self.source)

    def test_active_rebaseline_rejects_external_work_for_every_status_and_kind(self):
        for status in (
            CdcSourceRebaseline.Status.QUEUED,
            CdcSourceRebaseline.Status.RUNNING,
            CdcSourceRebaseline.Status.BLOCKED,
        ):
            self.run.status = status
            self.run.save(update_fields=["status"])
            for kind in CdcSourceExternalOperation.Kind.values:
                for run_id in (None, self.run.pk):
                    with self.subTest(status=status, kind=kind, run_id=run_id):
                        matching_child = (
                            status == CdcSourceRebaseline.Status.RUNNING
                            and kind == CdcSourceExternalOperation.Kind.REBUILD
                            and run_id == self.run.pk
                        )
                        reason = (
                            "deployment fencing" if matching_child
                            else "rebaseline is active"
                        )
                        with self.assertRaisesRegex(RuntimeError, reason):
                            _begin_cdc_external_operation(
                                self.source.pk, kind, "test-task",
                                source_rebaseline_pk=run_id,
                            )
                        self.assertFalse(
                            CdcSourceExternalOperation.objects.filter(
                                source=self.source
                            ).exists()
                        )

    def test_active_rebaseline_does_not_block_another_source(self):
        self.run.status = CdcSourceRebaseline.Status.BLOCKED
        self.run.save(update_fields=["status"])
        operation = _begin_cdc_external_operation(
            self.other_source.pk, CdcSourceExternalOperation.Kind.INGESTION,
            "other-source-task",
        )
        self.assertEqual(operation.source_id, self.other_source.pk)
        _complete_cdc_external_operation(self.other_source.pk, operation.pk)

    @patch("etl.tasks.set_task_progress")
    @patch("etl.tasks._ingest_source_to_clickhouse_batch")
    def test_refresh_pauses_during_rebaseline_even_without_external_tracking(
        self, ingest_batch, set_progress,
    ):
        task = SimpleNamespace(request=SimpleNamespace(id="refresh-task"))
        with self.settings(CDC_EXTERNAL_OPERATION_TRACKING=False):
            for status in (
                CdcSourceRebaseline.Status.QUEUED,
                CdcSourceRebaseline.Status.RUNNING,
                CdcSourceRebaseline.Status.BLOCKED,
            ):
                with self.subTest(status=status):
                    self.run.status = status
                    self.run.save(update_fields=["status"])
                    result = _run_cdc_mode_refresh(task, self.source.pk, {})
                    self.assertIn("rebaseline is active", result)
            ingest_batch.assert_not_called()
            self.assertEqual(set_progress.call_count, 3)

            self.run.status = CdcSourceRebaseline.Status.SUCCEEDED
            self.run.save(update_fields=["status"])
            ingest_batch.return_value = "refresh completed"
            self.assertEqual(
                _run_cdc_mode_refresh(task, self.source.pk, {}),
                "refresh completed",
            )
            ingest_batch.assert_called_once_with(task, self.source.pk)

    @patch("etl.tasks.set_task_progress")
    @patch("etl.tasks._ingest_source_to_clickhouse_batch")
    def test_queued_refresh_task_skips_during_blocked_rebaseline(
        self, ingest_batch, set_progress,
    ):
        self.run.status = CdcSourceRebaseline.Status.BLOCKED
        self.run.save(update_fields=["status"])
        for tracking in (True, False):
            for options in ({"cdc_fallback_only": True}, {"full_refresh": True}):
                with self.subTest(tracking=tracking, options=options):
                    with self.settings(CDC_EXTERNAL_OPERATION_TRACKING=tracking):
                        result = ingest_source_to_clickhouse_task.apply(
                            args=[self.source.pk], kwargs=options, throw=True,
                        ).get()
                    self.assertIn("rebaseline is active", result)
        ingest_batch.assert_not_called()
        self.assertEqual(set_progress.call_count, 4)

    def test_revoked_snapshot_owner_cannot_restore_an_abandoned_checkpoint(self):
        table = SourceTable.objects.create(
            source=self.source, schema_name="public", table_name="events",
            primary_key_fields=["id"], cdc_managed=True,
        )
        rebuild = create_cdc_table_rebuild_record(table)
        batch_id = _claim_cdc_rebuild_snapshot_batch(rebuild.pk)
        rebuild.refresh_from_db()

        rebuild.snapshot_end_offsets = {"0": 42}
        rebuild.status = rebuild.Status.CUTOVER_PENDING
        _save_rebuild_batch_checkpoint(
            rebuild, ["snapshot_end_offsets", "status"], batch_id,
            rebuild.Status.SNAPSHOTTING,
        )
        rebuild.refresh_from_db()
        self.assertEqual(rebuild.status, rebuild.Status.CUTOVER_PENDING)
        self.assertEqual(rebuild.snapshot_end_offsets, {"0": 42})

        stale = type(rebuild).objects.get(pk=rebuild.pk)
        type(rebuild).objects.filter(pk=rebuild.pk).update(
            status=rebuild.Status.FAILED,
        )
        stale.snapshot_end_offsets = {"0": 100}
        with self.assertRaisesRegex(RuntimeError, "no longer owns"):
            _save_rebuild_batch_checkpoint(
                stale, ["snapshot_end_offsets", "status"], batch_id,
                stale.Status.CUTOVER_PENDING,
            )
        with self.assertRaisesRegex(RuntimeError, "ownership changed"):
            _release_cdc_rebuild_snapshot_batch(rebuild.pk, batch_id)
        rebuild.refresh_from_db()
        self.assertEqual(rebuild.status, rebuild.Status.FAILED)
        self.assertEqual(rebuild.snapshot_end_offsets, {"0": 42})
        self.assertTrue(rebuild.snapshot_batch_inflight)

    def test_replaced_batch_owner_cannot_update_checkpoint(self):
        table = SourceTable.objects.create(
            source=self.source, schema_name="public", table_name="events",
            primary_key_fields=["id"], cdc_managed=True,
        )
        rebuild = create_cdc_table_rebuild_record(table)
        old_batch = _claim_cdc_rebuild_snapshot_batch(rebuild.pk)
        rebuild.refresh_from_db()
        type(rebuild).objects.filter(pk=rebuild.pk).update(
            snapshot_batch_id="new-owner",
        )
        rebuild.staging_uuid = "stale-stage"
        with self.assertRaisesRegex(RuntimeError, "no longer owns"):
            _save_rebuild_batch_checkpoint(
                rebuild, ["staging_uuid"], old_batch, rebuild.status,
            )
        rebuild.refresh_from_db()
        self.assertEqual(rebuild.staging_uuid, "")
        self.assertEqual(rebuild.snapshot_batch_id, "new-owner")

    @patch("etl.cdc._create_cdc_table")
    @patch("etl.cdc._clickhouse_table_uuid")
    @patch("etl.tasks.clickhouse_connect.get_client")
    def test_stale_worker_does_not_fail_new_snapshot_owner(
        self, get_client, table_uuid, create_table,
    ):
        table = SourceTable.objects.create(
            source=self.source, schema_name="public", table_name="events",
            primary_key_fields=["id"], cdc_managed=True,
            clickhouse_uses_replacing_merge_tree=True,
        )
        rebuild = create_cdc_table_rebuild_record(table)
        get_client.return_value.query.return_value.result_rows = [["Atomic"]]

        def replace_owner(*args, **kwargs):
            type(rebuild).objects.filter(pk=rebuild.pk).update(
                snapshot_batch_id="new-owner",
            )
            return "active-uuid"

        table_uuid.side_effect = replace_owner
        with self.settings(CDC_EXTERNAL_OPERATION_TRACKING=False):
            with self.assertRaisesRegex(RuntimeError, "no longer owns"):
                rebuild_cdc_table_task.apply(
                    args=[table.pk, rebuild.pk], throw=True,
                ).get()
        rebuild.refresh_from_db()
        self.assertEqual(rebuild.status, rebuild.Status.SNAPSHOTTING)
        self.assertEqual(rebuild.snapshot_batch_id, "new-owner")
        self.assertFalse(rebuild.active_table_checked)
        self.assertEqual(rebuild.last_error, "")
        create_table.assert_not_called()

    @patch("etl.cdc.consume_cdc_table_rebuild_batch", return_value=True)
    @patch("etl.cdc._required_field_names", return_value=["id"])
    @patch("etl.cdc._create_cdc_table")
    @patch("etl.cdc._clickhouse_table_uuid", side_effect=["old", "old", "stage"])
    @patch("etl.tasks.clickhouse_connect.get_client")
    def test_stale_cutover_failure_does_not_overwrite_new_owner(
        self, get_client, table_uuid, create_table, fields, consume,
    ):
        table = SourceTable.objects.create(
            source=self.source, schema_name="public", table_name="events",
            primary_key_fields=["id"], cdc_managed=True,
            clickhouse_uses_replacing_merge_tree=True,
        )
        rebuild = create_cdc_table_rebuild_record(table)
        rebuild.status = rebuild.Status.CUTOVER_PENDING
        rebuild.staging_uuid = "stage"
        rebuild.active_uuid_before = "old"
        rebuild.active_table_checked = True
        rebuild.save(update_fields=[
            "status", "staging_uuid", "active_uuid_before", "active_table_checked",
        ])
        client = get_client.return_value
        client.query.return_value.result_rows = [["Atomic"]]

        def replace_owner(*args, **kwargs):
            type(rebuild).objects.filter(pk=rebuild.pk).update(
                cutover_command_id="new-owner", last_error="new owner state",
            )
            raise ConnectionError("stale worker response lost")

        client.command.side_effect = replace_owner
        with self.settings(
            CDC_EXTERNAL_OPERATION_TRACKING=False,
            CACHES={"default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache"}},
        ):
            with self.assertRaisesRegex(ConnectionError, "stale worker response lost"):
                rebuild_cdc_table_task.apply(
                    args=[table.pk, rebuild.pk], throw=True,
                ).get()
        rebuild.refresh_from_db()
        self.assertEqual(rebuild.status, rebuild.Status.CUTOVER_PENDING)
        self.assertEqual(rebuild.cutover_command_id, "new-owner")
        self.assertEqual(rebuild.last_error, "new owner state")
