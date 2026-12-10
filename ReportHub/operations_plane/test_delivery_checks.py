from datetime import datetime, timezone as datetime_timezone
from io import StringIO
from unittest.mock import Mock, patch

from django.core.management import call_command, CommandError
from django.test import SimpleTestCase

from operations_plane.log_store import DELIVERY_CHECK_SETTINGS, delivery_summary
from otel.source_policy import SOURCE_CATEGORIES


class DeliverySummaryTests(SimpleTestCase):
    @patch('operations_plane.log_store._client')
    def test_summary_queries_bounded_category_aggregates_without_log_bodies(self, client_factory):
        start = datetime(2026, 12, 9, tzinfo=datetime_timezone.utc)
        end = datetime(2026, 12, 10, tzinfo=datetime_timezone.utc)
        first = datetime(2026, 12, 9, 1, tzinfo=datetime_timezone.utc)
        last = datetime(2026, 12, 9, 2, tzinfo=datetime_timezone.utc)
        client = Mock()
        client_factory.return_value = client
        client.query.return_value.result_rows = [('django', 3, first, last)]

        result = delivery_summary(start, end)

        self.assertEqual(result, [{
            'source_category': 'django',
            'event_count': 3,
            'first_event_time': first,
            'last_event_time': last,
        }])
        query, = client.query.call_args.args
        self.assertIn('GROUP BY source_category', query)
        self.assertIn('Timestamp >= {range_start:', query)
        self.assertIn('Timestamp < {range_end:', query)
        self.assertNotIn('Body', query)
        self.assertEqual(client.query.call_args.kwargs['settings'], DELIVERY_CHECK_SETTINGS)
        self.assertEqual(client.query.call_args.kwargs['parameters']['range_start'], start)
        client.close.assert_called_once_with()

    def test_summary_rejects_empty_or_reversed_ranges_without_connecting(self):
        start = datetime(2026, 12, 10, tzinfo=datetime_timezone.utc)
        with patch('operations_plane.log_store._client') as client_factory:
            with self.assertRaises(ValueError):
                delivery_summary(start, start)
            with self.assertRaises(ValueError):
                delivery_summary(start, start.replace(day=9))
        client_factory.assert_not_called()

    @patch('operations_plane.management.commands.check_operations_log_delivery.collection_status')
    @patch('operations_plane.management.commands.check_operations_log_delivery.delivery_summary')
    def test_command_reports_each_category_and_does_not_call_empty_as_loss(self, summary, status):
        status.return_value = {
            'applied': False,
            'categories': [
                {'key': key, 'state': 'Unconfirmed'} for key, _ in SOURCE_CATEGORIES
            ],
        }
        summary.return_value = []
        output = StringIO()

        call_command('check_operations_log_delivery', hours=4, stdout=output)

        text = output.getvalue()
        self.assertIn('Collector choices: unconfirmed', text)
        self.assertIn('Django [Unconfirmed]: 0 events; no arrivals observed (not proof of loss)', text)
        self.assertIn('not prove complete delivery', text)
        self.assertEqual(text.count('no arrivals observed (not proof of loss)'), len(SOURCE_CATEGORIES))
        summary.assert_called_once()

    def test_command_rejects_unbounded_lookback(self):
        for hours in (0, 169):
            with self.subTest(hours=hours), self.assertRaises(CommandError):
                call_command('check_operations_log_delivery', hours=hours, stdout=StringIO())
