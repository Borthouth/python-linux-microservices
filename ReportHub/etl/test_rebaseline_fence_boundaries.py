from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import uuid4

from django.test import TestCase, TransactionTestCase, skipUnlessDBFeature

from control_plane.models import (
    CdcSourceExternalOperation,
    CdcSourceRebaseline,
    DbChoice,
    IngestionMode,
    SourceProfile,
)
from control_plane.views.cdc_rebuilds import _queue_source_rebaseline
from etl.cdc_external_operations import (
    _begin_cdc_external_operation,
    _track_cdc_external_operation,
)


@skipUnlessDBFeature("has_select_for_update")
class RebaselineExternalBoundaryTests(TransactionTestCase):
    def setUp(self):
        self.source = SourceProfile.objects.create(
            name="Rebaseline external boundary",
            db_type=DbChoice.POSTGRESQL,
            host="localhost",
            port=5432,
            database_name="test_db",
            username="test_user",
            ingestion_mode=IngestionMode.CDC,
        )

    def test_tracker_rejects_rebaseline_even_without_tracking_or_run(self):
        for tracking in (True, False):
            with self.subTest(tracking=tracking), self.settings(CDC_EXTERNAL_OPERATION_TRACKING=tracking):
                work = Mock()
                with self.assertRaisesRegex(RuntimeError, "deployment fencing"):
                    with _track_cdc_external_operation(
                        self.source.pk,
                        CdcSourceExternalOperation.Kind.REBUILD,
                        source_rebaseline_pk=99999,
                    ):
                        work()
                work.assert_not_called()
                self.assertFalse(CdcSourceExternalOperation.objects.exists())

    def test_direct_registration_rejects_orphan_rebaseline_id(self):
        with self.assertRaisesRegex(RuntimeError, "deployment fencing"):
            _begin_cdc_external_operation(
                self.source.pk,
                CdcSourceExternalOperation.Kind.REBUILD,
                source_rebaseline_pk=99999,
            )
        self.assertFalse(CdcSourceExternalOperation.objects.exists())


class RebaselineDispatchBoundaryTests(TestCase):
    def setUp(self):
        self.source = SourceProfile.objects.create(
            name="Rebaseline dispatch boundary",
            db_type=DbChoice.POSTGRESQL,
            host="localhost",
            port=5432,
            database_name="test_db",
            username="test_user",
            ingestion_mode=IngestionMode.CDC,
        )
        self.run = CdcSourceRebaseline.objects.create(
            source=self.source,
            status=CdcSourceRebaseline.Status.QUEUED,
            task_id=str(uuid4()),
        )

    @patch("control_plane.views.cdc_rebuilds.messages.error")
    @patch("control_plane.views.cdc_rebuilds.current_app.send_task")
    def test_commit_callback_blocks_without_publishing(self, send_task, message):
        _queue_source_rebaseline(
            self.run.pk, self.source.pk, self.run.task_id, SimpleNamespace(),
        )

        self.run.refresh_from_db()
        self.assertEqual(self.run.status, CdcSourceRebaseline.Status.BLOCKED)
        self.assertIn("deployment fencing", self.run.last_error)
        self.assertIsNotNone(self.run.completed_at)
        send_task.assert_not_called()
        message.assert_called_once()

    @patch("control_plane.views.cdc_rebuilds.messages.error")
    @patch("control_plane.views.cdc_rebuilds.current_app.send_task")
    def test_stale_callback_does_not_change_successor(self, send_task, message):
        _queue_source_rebaseline(
            self.run.pk, self.source.pk, str(uuid4()), SimpleNamespace(),
        )

        self.run.refresh_from_db()
        self.assertEqual(self.run.status, CdcSourceRebaseline.Status.QUEUED)
        self.assertEqual(self.run.last_error, "")
        send_task.assert_not_called()
        message.assert_called_once()
