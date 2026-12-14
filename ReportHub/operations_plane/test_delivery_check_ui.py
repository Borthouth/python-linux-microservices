from datetime import datetime, timedelta, timezone as datetime_timezone
from types import SimpleNamespace
from unittest.mock import patch

from django.core.exceptions import PermissionDenied
from django.template.loader import get_template
from django.test import RequestFactory, SimpleTestCase
from django.urls import reverse

from operations_plane.log_store import LogStoreUnavailable
from operations_plane.models import OperationsLogSources
from operations_plane.source_views import log_sources_view
from otel.source_policy import SOURCE_CATEGORIES


class DeliveryCheckUITests(SimpleTestCase):
    def setUp(self):
        self.factory = RequestFactory()
        self.path = reverse('operations_plane:log_sources')
        self.admin = SimpleNamespace(has_permission=lambda permission: True)
        self.status = {
            'applied': False,
            'pending': False,
            'status_error': 'Collector confirmation is unavailable.',
            'categories': [
                {'key': key, 'state': 'Unconfirmed', 'enabled': True}
                for key, _ in SOURCE_CATEGORIES
            ],
        }

    def request(self, method='get', data=None):
        request = (
            self.factory.post(self.path, data or {})
            if method == 'post'
            else self.factory.get(self.path)
        )
        request.user = SimpleNamespace(is_authenticated=True)
        request.session = {}
        request.resolver_match = SimpleNamespace(namespace='operations_plane', url_name='log_sources')
        return request

    def render_context(self, render):
        return render.call_args.args[2]

    def render_page(self, render):
        template_name = render.call_args.args[1]
        context = dict(self.render_context(render))
        context['operations_permissions'] = {'change_log_sources': True, 'check_log_delivery': True}
        return get_template(template_name).render(context)

    @patch('operations_plane.source_views.delivery_summary')
    @patch('operations_plane.source_views.render')
    @patch('operations_plane.source_views.collection_status')
    @patch('operations_plane.source_views.OperationsLogSources.objects.filter')
    @patch('operations_plane.views._active_operations_user')
    def test_ordinary_page_load_does_not_query_clickhouse(
        self, active_user, selection_filter, collection, render, summary,
    ):
        active_user.return_value = self.admin
        selection_filter.return_value.first.return_value = None
        collection.return_value = self.status

        log_sources_view(self.request())

        summary.assert_not_called()
        self.assertIsNone(self.render_context(render)['delivery_check_result'])
        self.assertFalse(self.render_context(render)['delivery_check_attempted'])
        self.assertIn('Check delivery now', self.render_page(render))

    @patch('operations_plane.source_views.delivery_summary')
    @patch('operations_plane.source_views.render')
    @patch('operations_plane.source_views.collection_status')
    @patch('operations_plane.source_views.OperationsLogSources.objects.filter')
    @patch('operations_plane.views._active_operations_user')
    def test_explicit_admin_post_returns_bounded_results_and_unconfirmed_state(
        self, active_user, selection_filter, collection, render, summary,
    ):
        active_user.return_value = self.admin
        selection_filter.return_value.first.return_value = None
        self.status['pending'] = True
        collection.return_value = self.status
        first = datetime(2026, 12, 10, 10, tzinfo=datetime_timezone.utc)
        summary.return_value = [{
            'source_category': 'django',
            'event_count': 2,
            'first_event_time': first,
            'last_event_time': first + timedelta(minutes=3),
        }]

        response = log_sources_view(self.request('post', {
            'action': 'delivery-check',
            'hours': '4',
        }))

        self.assertEqual(response, render.return_value)
        range_start, range_end = summary.call_args.args
        self.assertEqual(range_end - range_start, timedelta(hours=4))
        context = self.render_context(render)
        self.assertTrue(context['delivery_check_attempted'])
        self.assertEqual(context['delivery_check_error'], '')
        self.assertFalse(context['applied'])
        categories = {item['key']: item for item in context['delivery_check_result']['categories']}
        self.assertEqual(categories['django']['event_count'], 2)
        self.assertEqual(categories['django']['state'], 'Unconfirmed')
        self.assertEqual(categories['redis']['event_count'], 0)
        self.assertEqual(len(categories), len(SOURCE_CATEGORIES))
        self.assertFalse(context['form'].is_bound)
        html = self.render_page(render)
        self.assertIn('Collector choices are unconfirmed', html)
        self.assertIn('Check delivery now', html)
        self.assertIn('Refresh the page to update this status', html)
        self.assertNotIn('http-equiv="refresh"', html)
        self.assertIn('2</td>', html)

    @patch('operations_plane.source_views.delivery_summary')
    @patch('operations_plane.source_views.render')
    @patch('operations_plane.source_views.collection_status')
    @patch('operations_plane.source_views.OperationsLogSources.objects.filter')
    @patch('operations_plane.views._active_operations_user')
    def test_storage_error_and_invalid_window_are_visible_without_fallback_results(
        self, active_user, selection_filter, collection, render, summary,
    ):
        active_user.return_value = self.admin
        selection_filter.return_value.first.return_value = None
        collection.return_value = self.status
        summary.side_effect = LogStoreUnavailable

        log_sources_view(self.request('post', {'action': 'delivery-check', 'hours': '24'}))
        context = self.render_context(render)
        self.assertIn('ClickHouse log storage is unavailable', context['delivery_check_error'])
        self.assertIsNone(context['delivery_check_result'])
        summary.reset_mock()

        log_sources_view(self.request('post', {'action': 'delivery-check', 'hours': '999'}))
        context = self.render_context(render)
        self.assertTrue(context['delivery_check_form'].errors)
        self.assertIsNone(context['delivery_check_result'])
        summary.assert_not_called()

    @patch('operations_plane.source_views.render')
    @patch('operations_plane.source_views.OperationsLogSources.objects.filter')
    @patch('operations_plane.views._active_operations_user')
    def test_support_user_cannot_run_or_view_admin_delivery_check(
        self, active_user, selection_filter, render,
    ):
        active_user.return_value = SimpleNamespace(has_permission=lambda permission: False)

        with self.assertRaises(PermissionDenied):
            log_sources_view(self.request('post', {'action': 'delivery-check', 'hours': '24'}))

        selection_filter.assert_not_called()
        render.assert_not_called()
