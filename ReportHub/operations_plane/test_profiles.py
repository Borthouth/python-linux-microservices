from datetime import timedelta
from types import SimpleNamespace
from unittest.mock import Mock, patch
from uuid import uuid4

from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.db import connection
from django.db.migrations.executor import MigrationExecutor
from django.test import Client, TestCase, TransactionTestCase, override_settings
from django.urls import reverse
from django.utils import timezone

from control_plane.models import CdcConnectorHealthSnapshot, ControlPlaneUser, SourceProfile, SourceTable
from operations_plane.log_store import LogStoreUnavailable
from operations_plane.models import (
    OperationsLogAnalysis, OperationsLogSearch, OperationsPermission,
    OperationsProfile, OperationsProfilePermissionAudit, OperationsUser,
)
from operations_plane.tasks import run_log_analysis, run_log_search


@override_settings(OPERATIONS_HOST='')
class OperationsProfileTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user(
            username=str(uuid4()), password='strong-password-2026!', is_staff=True, is_superuser=True,
        )
        self.profile = OperationsProfile.objects.create(name='Limited')
        self.account = OperationsUser.objects.create(auth_user=self.user, username='limited', profile=self.profile)
        self.client.force_login(self.user)

    def allow(self, *permissions):
        self.profile.permissions.set(OperationsPermission.objects.filter(code__in=permissions))

    def test_source_health_summary_requires_permission_and_does_not_expose_names(self):
        source = SourceProfile.objects.create(
            name="private source", host="remote", database_name="test", username="reader",
            ingestion_mode="cdc",
        )
        SourceTable.objects.create(
            source=source, table_name="items", primary_key_fields=["id"],
        )
        connector = f"reporthub-source-{source.pk}"
        CdcConnectorHealthSnapshot.objects.create(
            pk=1, available=True, checked_at=timezone.now(),
            sources={str(source.pk): {"expected": [connector], "states": {connector: "FAILED"}}},
        )
        self.assertNotContains(self.client.get(reverse('operations_plane:dashboard')), 'Source health summary')
        self.allow('view_source_health')
        response = self.client.get(reverse('operations_plane:dashboard'))
        self.assertContains(response, '1 unhealthy')
        self.assertNotContains(response, source.name)
        self.assertNotContains(response, connector)

    def test_navbar_uses_available_name_or_account_username(self):
        for first, last, expected in (
            ('First', 'Last', 'First Last'),
            ('First', '', 'First'),
            ('', 'Last', 'Last'),
            ('', '', self.account.username),
        ):
            with self.subTest(first=first, last=last):
                self.account.first_name = first
                self.account.last_name = last
                self.account.save(update_fields=['first_name', 'last_name'])
                response = self.client.get(reverse('operations_plane:dashboard'))
                self.assertContains(response, f'>{expected}</a>')

    def test_staff_and_superuser_do_not_override_profile(self):
        for route in ('live_logs', 'logs', 'log_search_history', 'log_sources', 'accounts', 'profiles'):
            with self.subTest(route=route):
                self.assertEqual(self.client.get(reverse('operations_plane:' + route)).status_code, 403)
        with patch('operations_plane.views.latest_ingestion_time', return_value=None):
            page = self.client.get(reverse('operations_plane:dashboard'))
        self.assertNotContains(page, 'href="%s"' % reverse('operations_plane:live_logs'))
        self.assertNotContains(page, 'href="%s"' % reverse('operations_plane:accounts'))

    def test_permissions_are_reloaded_and_revocation_applies_to_existing_session(self):
        self.allow('live_logs')
        with patch('operations_plane.log_views.collection_status', return_value={'categories': []}):
            self.assertEqual(self.client.get(reverse('operations_plane:live_logs')).status_code, 200)
        self.allow()
        self.assertEqual(self.client.get(reverse('operations_plane:live_logs_data')).status_code, 403)
        self.account.is_active = False
        self.account.save()
        self.assertEqual(self.client.get(reverse('operations_plane:dashboard')).status_code, 302)

    def test_saved_search_and_ai_access_remain_private(self):
        self.allow('saved_searches', 'view_ai', 'run_ai', 'delete_searches')
        other_auth = get_user_model().objects.create_user(username=str(uuid4()))
        other = OperationsUser.objects.create(auth_user=other_auth, username='other', profile=self.profile)
        now = timezone.now()
        search = OperationsLogSearch.objects.create(
            requested_by=other, range_start=now - timedelta(hours=1), range_end=now,
            status=OperationsLogSearch.Status.COMPLETED,
        )
        analysis = OperationsLogAnalysis.objects.create(
            requested_by=other, search=search, range_start=search.range_start, range_end=now,
        )
        for route, pk in [('log_search_detail', search.pk), ('log_analysis_status', analysis.pk)]:
            self.assertEqual(self.client.get(reverse('operations_plane:' + route, args=[pk])).status_code, 404)
        self.assertEqual(self.client.post(reverse('operations_plane:delete_log_search', args=[search.pk]), {'confirm': 'yes'}).status_code, 404)
        self.assertEqual(self.client.post(reverse('operations_plane:analyze_logs'), {'search_id': search.pk}).status_code, 404)
        self.assertTrue(OperationsLogSearch.objects.filter(pk=search.pk).exists())

    def test_ai_action_and_delete_are_independent(self):
        self.allow('saved_searches', 'view_ai')
        now = timezone.now()
        search = OperationsLogSearch.objects.create(
            requested_by=self.account, range_start=now - timedelta(hours=1), range_end=now,
            status=OperationsLogSearch.Status.COMPLETED,
        )
        page = self.client.get(reverse('operations_plane:log_search_detail', args=[search.pk]))
        self.assertEqual(page.status_code, 200)
        self.assertNotContains(page, 'Analyze saved results with AI')
        self.assertEqual(self.client.post(reverse('operations_plane:analyze_logs'), {'search_id': search.pk}).status_code, 403)
        self.assertEqual(self.client.post(reverse('operations_plane:delete_log_search', args=[search.pk]), {'confirm': 'yes'}).status_code, 403)

    def test_account_and_profile_managers_cannot_grant_or_take_over_higher_permissions(self):
        self.allow('accounts', 'profiles')
        high = OperationsProfile.objects.get(name='Operations Admin')
        privileged = OperationsUser.objects.create(
            username='privileged', auth_user=get_user_model().objects.create_user(username=str(uuid4())), profile=high,
        )
        self.assertEqual(self.client.get(reverse('operations_plane:account_edit', args=[privileged.pk])).status_code, 403)
        self.assertEqual(self.client.get(reverse('operations_plane:profile_edit', args=[high.pk])).status_code, 403)
        response = self.client.post(reverse('operations_plane:profile_create'), {
            'name': 'Escalate', 'permissions': list(OperationsPermission.objects.filter(code__in=['accounts', 'change_log_sources']).values_list('pk', flat=True)),
        })
        self.assertEqual(response.status_code, 403)
        response = self.client.post(reverse('operations_plane:account_create'), {
            'username': 'escalate', 'password': 'strong-password-2026!', 'profile': high.pk, 'is_active': 'on',
        })
        self.assertEqual(response.status_code, 200)
        self.assertFalse(OperationsUser.objects.filter(username='escalate').exists())

    def test_separate_identity_and_recovery(self):
        self.allow(*OperationsPermission.objects.values_list('code', flat=True))
        response = self.client.post(reverse('operations_plane:account_create'), {
            'username': 'new-user', 'password': 'strong-password-2026!',
            'profile': self.profile.pk, 'is_active': 'on',
        })
        self.assertEqual(response.status_code, 302)
        new = OperationsUser.objects.get(username='new-user')
        self.assertNotEqual(new.auth_user.username, new.username)
        self.assertTrue(new.auth_user.check_password('strong-password-2026!'))
        self.assertFalse(new.auth_user.is_superuser)
        self.account.is_active = False
        self.account.save()
        with patch('operations_plane.management.commands.recover_operations_user.getpass', side_effect=['recovered-password-2026!', 'recovered-password-2026!']):
            call_command('recover_operations_user', username='limited')
        self.account.refresh_from_db()
        self.assertTrue(self.account.is_active)
        self.assertEqual(set(self.account.profile.permissions.values_list('code', flat=True)), set(OperationsPermission.objects.values_list('code', flat=True)))
        self.assertTrue(self.account.auth_user.check_password('recovered-password-2026!'))

    def test_shared_control_identity_is_rejected(self):
        ControlPlaneUser.objects.create(auth_user=self.user, username='control', email='control@example.test')
        self.assertEqual(self.client.get(reverse('operations_plane:dashboard')).status_code, 302)
        self.client.logout()
        response = self.client.post(reverse('operations_plane:login'), {
            'username': self.account.username, 'password': 'strong-password-2026!',
        })
        self.assertContains(response, 'Invalid username or password.')

    def test_administration_post_requires_csrf(self):
        self.allow('accounts', 'profiles')
        client = Client(enforce_csrf_checks=True)
        client.force_login(self.user)
        self.assertEqual(client.post(reverse('operations_plane:profile_create'), {'name': 'bad'}).status_code, 403)

    def test_profile_permission_changes_are_audited(self):
        self.allow('profiles', 'live_logs')
        permission = OperationsPermission.objects.get(code='live_logs')
        response = self.client.post(reverse('operations_plane:profile_create'), {
            'name': 'New profile', 'permissions': [permission.pk],
        })
        self.assertEqual(response.status_code, 302)
        profile = OperationsProfile.objects.get(name='New profile')
        audit = OperationsProfilePermissionAudit.objects.get(profile=profile)
        self.assertEqual(audit.permission_codes, ['live_logs'])
        self.assertEqual(audit.actor_id, self.user.pk)

    def test_queued_jobs_do_not_run_after_permission_revocation(self):
        now = timezone.now()
        search = OperationsLogSearch.objects.create(
            requested_by=self.account, range_start=now - timedelta(hours=1), range_end=now,
        )
        analysis = OperationsLogAnalysis.objects.create(
            requested_by=self.account, search=search, range_start=search.range_start, range_end=now,
        )
        with patch('operations_plane.tasks.search_logs') as search_logs, patch('operations_plane.tasks._ensure_local_ollama') as ollama:
            run_log_search(search.pk)
            run_log_analysis(analysis.pk)
        search.refresh_from_db()
        analysis.refresh_from_db()
        self.assertEqual(search.status, search.Status.FAILED)
        self.assertEqual(analysis.status, analysis.Status.FAILED)
        search_logs.assert_not_called()
        ollama.assert_not_called()

    def test_running_search_discards_results_when_profile_is_revoked(self):
        self.allow('search_logs')
        now = timezone.now()
        search = OperationsLogSearch.objects.create(
            requested_by=self.account, range_start=now - timedelta(hours=1), range_end=now,
        )

        def revoke_during_query(*args, **kwargs):
            self.allow()
            return {'rows': [{'message': 'must not be saved'}], 'has_more': False}

        with patch('operations_plane.tasks.search_logs', side_effect=revoke_during_query):
            run_log_search(search.pk)
        search.refresh_from_db()
        self.assertEqual(search.status, search.Status.FAILED)
        self.assertEqual(search.results, [])
        self.assertIn('no longer has permission', search.error_message)
        self.assertTrue(search.history.filter(status=search.Status.RUNNING).exists())
        self.assertEqual(search.history.first().status, search.Status.FAILED)

    def test_running_search_checks_again_after_connecting(self):
        self.allow('search_logs')
        now = timezone.now()
        search = OperationsLogSearch.objects.create(
            requested_by=self.account, range_start=now - timedelta(hours=1), range_end=now,
        )
        client = Mock()

        def revoke_during_connect():
            self.allow()
            return client

        with patch('operations_plane.log_store._client', side_effect=revoke_during_connect), \
             patch('operations_plane.log_store._query') as query:
            run_log_search(search.pk)
        search.refresh_from_db()
        self.assertEqual(search.status, search.Status.FAILED)
        query.assert_not_called()
        client.close.assert_called_once()

    def test_worker_failure_preserves_started_at_in_history(self):
        self.allow('search_logs')
        now = timezone.now()
        search = OperationsLogSearch.objects.create(
            requested_by=self.account, range_start=now - timedelta(hours=1), range_end=now,
        )
        with patch('operations_plane.tasks.search_logs', side_effect=LogStoreUnavailable):
            with self.assertRaises(LogStoreUnavailable):
                run_log_search(search.pk)
        search.refresh_from_db()
        self.assertEqual(search.status, search.Status.FAILED)
        self.assertIsNotNone(search.started_at)
        self.assertEqual(search.history.first().started_at, search.started_at)

    def test_running_analysis_stops_before_ai_after_account_deactivation(self):
        self.allow('view_ai', 'run_ai')
        now = timezone.now()
        search = OperationsLogSearch.objects.create(
            requested_by=self.account, range_start=now - timedelta(hours=1), range_end=now,
        )
        analysis = OperationsLogAnalysis.objects.create(
            requested_by=self.account, search=search, saved_result_filters={},
            range_start=search.range_start, range_end=now,
        )

        def deactivate_during_read(record):
            OperationsUser.objects.filter(pk=self.account.pk).update(is_active=False)
            return {'samples': [{'message': 'private'}], 'total_events': 1, 'breakdown': []}

        with patch('operations_plane.tasks._ensure_local_ollama'), \
             patch('operations_plane.tasks._saved_analysis_data', side_effect=deactivate_during_read), \
             patch('operations_plane.tasks._generate_summary') as generate:
            run_log_analysis(analysis.pk)
        analysis.refresh_from_db()
        self.assertEqual(analysis.status, analysis.Status.FAILED)
        self.assertEqual(analysis.summary, '')
        generate.assert_not_called()

    def test_running_analysis_stops_between_ai_batches(self):
        self.allow('view_ai', 'run_ai')
        now = timezone.now()
        search = OperationsLogSearch.objects.create(
            requested_by=self.account, range_start=now - timedelta(hours=1), range_end=now,
        )
        analysis = OperationsLogAnalysis.objects.create(
            requested_by=self.account, search=search, saved_result_filters={},
            range_start=search.range_start, range_end=now,
        )
        data = {'samples': [{'message': 'private'}], 'total_events': 1, 'breakdown': []}

        def revoke_during_generation(prompt):
            self.allow('view_ai')
            return 'discard this result'

        with patch('operations_plane.tasks._ensure_local_ollama'), \
             patch('operations_plane.tasks._saved_analysis_data', return_value=data), \
             patch('operations_plane.tasks._prompt_batches', return_value=['first', 'second']), \
             patch('operations_plane.tasks._generate_summary', side_effect=revoke_during_generation) as generate:
            run_log_analysis(analysis.pk)
        analysis.refresh_from_db()
        self.assertEqual(analysis.status, analysis.Status.FAILED)
        self.assertEqual(analysis.summary, '')
        generate.assert_called_once_with('first')

    def test_legacy_analysis_stops_between_clickhouse_queries(self):
        self.allow('view_ai', 'run_ai')
        now = timezone.now()
        analysis = OperationsLogAnalysis.objects.create(
            requested_by=self.account, range_start=now - timedelta(hours=1), range_end=now,
        )

        def revoke_during_query(*args, **kwargs):
            self.allow('view_ai')
            return SimpleNamespace(result_rows=[(1,)])

        with patch('operations_plane.tasks._ensure_local_ollama'), \
             patch('operations_plane.log_store._client') as client, \
             patch('operations_plane.log_store._query', side_effect=revoke_during_query) as query, \
             patch('operations_plane.tasks._generate_summary') as generate:
            run_log_analysis(analysis.pk)
        analysis.refresh_from_db()
        self.assertEqual(analysis.status, analysis.Status.FAILED)
        query.assert_called_once()
        generate.assert_not_called()
        client.return_value.close.assert_called_once()

    def test_analysis_rechecks_authorization_before_publishing(self):
        self.allow('view_ai', 'run_ai')
        now = timezone.now()
        search = OperationsLogSearch.objects.create(
            requested_by=self.account, range_start=now - timedelta(hours=1), range_end=now,
        )
        analysis = OperationsLogAnalysis.objects.create(
            requested_by=self.account, search=search, saved_result_filters={},
            range_start=search.range_start, range_end=now,
        )

        def revoke_after_summary(data, check_authorized):
            get_user_model().objects.filter(pk=self.user.pk).update(is_active=False)
            return 'must not be saved'

        with patch('operations_plane.tasks._ensure_local_ollama'), \
             patch('operations_plane.tasks._saved_analysis_data', return_value={
                 'samples': [], 'total_events': 0, 'breakdown': [],
             }), patch('operations_plane.tasks._summarize_log_data', side_effect=revoke_after_summary):
            run_log_analysis(analysis.pk)
        analysis.refresh_from_db()
        self.assertEqual(analysis.status, analysis.Status.FAILED)
        self.assertEqual(analysis.summary, '')

    def test_log_source_view_does_not_grant_change_or_delivery(self):
        self.allow('view_log_sources')
        status = {'applied': False, 'pending': False, 'status_error': '', 'categories': []}
        with patch('operations_plane.source_views.collection_status', return_value=status):
            page = self.client.get(reverse('operations_plane:log_sources'))
        self.assertEqual(page.status_code, 200)
        self.assertNotContains(page, 'Save and apply')
        self.assertNotContains(page, 'Check delivery now')
        self.assertEqual(self.client.post(reverse('operations_plane:log_sources'), {}).status_code, 403)
        self.assertEqual(self.client.post(reverse('operations_plane:log_sources'), {'action': 'delivery-check', 'hours': 24}).status_code, 403)

    def test_my_account_shows_username_without_allowing_changes(self):
        url = reverse('operations_plane:my_account')
        response = self.client.get(url)
        self.assertContains(response, f'>{self.account.username}</p>')
        self.assertNotContains(response, str(self.user.username))
        self.assertNotContains(response, 'name="username"')
        response = self.client.post(url, {
            'username': 'tampered', 'email': 'updated@example.test',
            'first_name': 'First', 'last_name': 'Last',
        })
        self.assertRedirects(response, url)
        self.account.refresh_from_db()
        self.assertEqual(self.account.username, 'limited')

    def test_self_service_password_change_requires_current_password(self):
        url = reverse('operations_plane:my_account')
        payload = {
            'email': 'updated@example.test', 'current_password': 'wrong',
            'new_password': 'replacement-password-2026!', 'confirm_password': 'replacement-password-2026!',
        }
        self.assertEqual(self.client.post(url, payload).status_code, 200)
        self.user.refresh_from_db()
        self.assertTrue(self.user.check_password('strong-password-2026!'))
        payload['current_password'] = 'strong-password-2026!'
        self.assertEqual(self.client.post(url, payload).status_code, 302)
        self.user.refresh_from_db()
        self.account.refresh_from_db()
        self.assertTrue(self.user.check_password('replacement-password-2026!'))
        self.assertEqual(self.account.email, 'updated@example.test')
        self.assertEqual(self.client.get(url).status_code, 200)


class OperationsRoleMigrationTests(TransactionTestCase):
    def test_existing_users_and_private_search_survive_profile_migration(self):
        executor = MigrationExecutor(connection)
        old_target = [('operations_plane', '0010_saved_result_analysis_filters')]
        new_target = [('operations_plane', '0013_remove_legacy_role')]
        executor.migrate(old_target)
        try:
            old_apps = executor.loader.project_state(old_target).apps
            user_model = old_apps.get_model('auth', 'User')
            account_model = old_apps.get_model('operations_plane', 'OperationsUser')
            search_model = old_apps.get_model('operations_plane', 'OperationsLogSearch')
            admin_auth = user_model.objects.create(username='migration-admin')
            support_auth = user_model.objects.create(username='migration-support')
            unknown_auth = user_model.objects.create(username='migration-unknown')
            admin = account_model.objects.create(auth_user_id=admin_auth.pk, username='migration-admin', role='ADMIN')
            support = account_model.objects.create(auth_user_id=support_auth.pk, username='migration-support', role='SUPPORT')
            unknown = account_model.objects.create(auth_user_id=unknown_auth.pk, username='migration-unknown', role='OTHER')
            now = timezone.now()
            search = search_model.objects.create(requested_by_id=support.pk, range_start=now - timedelta(hours=1), range_end=now, results=[{'message': 'private'}])
            executor = MigrationExecutor(connection)
            executor.migrate(new_target)
            new_apps = executor.loader.project_state(new_target).apps
            accounts = new_apps.get_model('operations_plane', 'OperationsUser')
            searches = new_apps.get_model('operations_plane', 'OperationsLogSearch')
            admin_codes = set(accounts.objects.get(pk=admin.pk).profile.permissions.values_list('code', flat=True))
            support_codes = set(accounts.objects.get(pk=support.pk).profile.permissions.values_list('code', flat=True))
            self.assertIn('accounts', admin_codes)
            self.assertIn('change_log_sources', admin_codes)
            self.assertNotIn('view_log_sources', support_codes)
            self.assertIn('run_ai', support_codes)
            self.assertEqual(accounts.objects.get(pk=unknown.pk).profile_id, accounts.objects.get(pk=support.pk).profile_id)
            self.assertEqual(searches.objects.get(pk=search.pk).results, [{'message': 'private'}])
        finally:
            MigrationExecutor(connection).migrate(new_target)
