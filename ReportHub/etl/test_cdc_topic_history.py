from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from django.test import TestCase

from control_plane.models import CdcTopicHistory, DbChoice
from etl.cdc import register_cdc_topic_history, validate_cdc_topic_history


class CdcTopicHistoryTests(TestCase):
    def setUp(self):
        self.profile = SimpleNamespace(
            pk=12,
            db_type=DbChoice.POSTGRESQL,
        )
        self.table = SimpleNamespace(
            schema_name="public",
            table_name="events",
        )
        self.topic_name = "connector-12.public.events"
        self.generation_key = "connector-12"
        self.metadata = {
            "name": self.topic_name,
            "error_code": 0,
            "topic_id": "62c2e0ce-f08e-40be-851a-59d9fa258a4c",
            "partitions": [
                {"error_code": 0, "partition_index": 0},
                {"error_code": 0, "partition_index": 1},
            ],
        }
        self.admin = MagicMock()
        self.admin.describe_cluster.return_value = {"cluster_id": "cluster-1"}
        self.admin.describe_topics.side_effect = [
            [],
            [self.metadata],
        ]
        self.admin_patcher = patch(
            "etl.cdc.KafkaAdminClient", return_value=self.admin,
        )
        self.admin_patcher.start()
        self.addCleanup(self.admin_patcher.stop)

    def register(self):
        register_cdc_topic_history(
            self.profile,
            [self.table],
            self.generation_key,
            self.generation_key,
        )

    def test_registration_creates_new_topic_and_persists_identity(self):
        self.register()

        history = CdcTopicHistory.objects.get(topic_name=self.topic_name)
        self.assertEqual(history.generation_key, self.generation_key)
        self.assertEqual(history.cluster_id, "cluster-1")
        self.assertEqual(history.topic_id, self.metadata["topic_id"])
        self.assertEqual(history.partition_ids, [0, 1])
        created_topic = self.admin.create_topics.call_args.args[0][0]
        self.assertEqual(created_topic.name, self.topic_name)
        self.assertEqual(created_topic.num_partitions, -1)
        self.assertEqual(created_topic.replication_factor, -1)
        self.assertTrue(self.admin.create_topics.call_args.kwargs["wait_for_metadata"])

    def test_registration_refuses_to_adopt_an_existing_unrecorded_topic(self):
        self.admin.describe_topics.side_effect = None
        self.admin.describe_topics.return_value = [self.metadata]

        with self.assertRaisesMessage(RuntimeError, "without recorded history"):
            self.register()

        self.admin.create_topics.assert_not_called()
        self.assertFalse(CdcTopicHistory.objects.exists())

    def test_registration_rejects_recreated_or_resized_topic(self):
        CdcTopicHistory.objects.create(
            topic_name=self.topic_name,
            generation_key=self.generation_key,
            cluster_id="cluster-1",
            topic_id=self.metadata["topic_id"],
            partition_ids=[0, 1],
        )
        changed = {
            **self.metadata,
            "topic_id": "bdd00a2a-a822-4a14-9f37-4cd7ec7ab1bb",
        }
        self.admin.describe_topics.side_effect = None
        self.admin.describe_topics.return_value = [changed]

        with self.assertRaisesMessage(RuntimeError, "topic history changed"):
            self.register()

        self.admin.create_topics.assert_not_called()

    def test_validation_fails_if_recorded_topic_is_missing(self):
        CdcTopicHistory.objects.create(
            topic_name=self.topic_name,
            generation_key=self.generation_key,
            cluster_id="cluster-1",
            topic_id=self.metadata["topic_id"],
            partition_ids=[0, 1],
        )
        self.admin.describe_topics.side_effect = None
        self.admin.describe_topics.return_value = []

        with self.assertRaisesMessage(RuntimeError, "is missing"):
            validate_cdc_topic_history([self.topic_name], self.generation_key)
