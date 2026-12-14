from io import StringIO
from importlib import import_module
from types import SimpleNamespace
from unittest.mock import patch

from django.apps import apps
from django.contrib.auth import get_user_model
from django.core.management import call_command
from django.core.management.base import CommandError
from django.test import TestCase
from django.urls import reverse
from django_celery_beat.models import IntervalSchedule, PeriodicTask

from control_plane.access import authorized_source_ids, effective_profile_permissions
from control_plane.models import (
    ControlPlanePermission, ControlPlaneProfile, ControlPlaneProfileMembership,
    ControlPlaneProfilePermission, ControlPlaneProfileSourceAccess, ControlPlaneUser,
    DbChoice, Role, SourceProfile, SourceTable,
)
from reports.models import EmailAuditLog, ReportDefinition, ReportUserRecipient
from operations_plane.models import OperationsUser


class ProfileAuthorizationTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user(
            username="staff-auth", password="safe-password", is_staff=True, is_superuser=True,
        )
        self.account = ControlPlaneUser.objects.create(auth_user=self.user, username="staff")
        self.profile = ControlPlaneProfile.objects.create(name="Operators")
        ControlPlaneProfileMembership.objects.create(user=self.account, profile=self.profile)
        self.client.force_login(self.user)

    def grant(self, code):
        ControlPlaneProfilePermission.objects.create(
            profile=self.profile, permission=ControlPlanePermission.objects.get(pk=code),
        )

    def test_staff_is_not_a_permission_and_active_profile_is_required(self):
        url = reverse("control_plane:dlq_list")
        self.assertEqual(self.client.get(url).status_code, 403)
        self.grant("view_dlq")
        self.assertEqual(self.client.get(url).status_code, 200)
        self.assertEqual(self.client.post(reverse("control_plane:dlq_retry", args=[42])).status_code, 403)
        self.profile.is_active = False
        self.profile.save(update_fields=["is_active"])
        self.assertEqual(self.client.get(url).status_code, 403)

    def test_cdc_failure_navigation_matches_cdc_permission(self):
        profile_url = reverse("control_plane:user_profile")
        failure_url = reverse("control_plane:cdc_failure_history")
        self.grant("view_all_pipeline_runs")
        self.assertNotContains(self.client.get(profile_url), f'href="{failure_url}"')
        self.assertEqual(self.client.get(failure_url).status_code, 403)

        ControlPlaneProfilePermission.objects.filter(
            profile=self.profile, permission_id="view_all_pipeline_runs",
        ).delete()
        self.grant("view_cdc")
        self.assertContains(self.client.get(profile_url), f'href="{failure_url}"')
        self.assertEqual(self.client.get(failure_url).status_code, 200)

    def test_dashboard_navigation_exposes_permitted_scoped_history(self):
        self.grant("view_dashboard")
        response = self.client.get(reverse("control_plane:user_profile"))
        with patch("control_plane.views.dashboard.get_redis_client") as redis:
            redis.return_value.keys.return_value = []
            for name in (
                "active_pipeline_executions", "active_report_generations",
                "pipeline_history", "report_history",
            ):
                with self.subTest(name=name):
                    url = reverse(f"control_plane:{name}")
                    self.assertContains(response, f'href="{url}"')
                    self.assertEqual(self.client.get(url).status_code, 200)

    def test_dlq_only_does_not_show_empty_history_menu(self):
        self.grant("view_dlq")
        response = self.client.get(reverse("control_plane:user_profile"))
        self.assertContains(response, f'href="{reverse("control_plane:dlq_list")}"')
        self.assertNotContains(response, "<span>History</span>")
        self.assertNotContains(response, f'href="{reverse("control_plane:pipeline_history")}"')

    def test_dashboard_links_are_hidden_without_dashboard_permission(self):
        response = self.client.get(reverse("control_plane:user_profile"))
        self.assertNotContains(response, f'href="{reverse("control_plane:dashboard")}"')
        self.grant("view_dashboard")
        self.assertContains(
            self.client.get(reverse("control_plane:user_profile")),
            f'href="{reverse("control_plane:dashboard")}"',
        )

    def test_login_defaults_to_an_accessible_page(self):
        self.client.logout()
        login_url = reverse("control_plane:login")
        credentials = {"username": "staff", "password": "safe-password"}
        response = self.client.post(login_url, credentials)
        self.assertRedirects(response, reverse("control_plane:user_profile"))

        self.client.logout()
        self.grant("view_dashboard")
        response = self.client.post(login_url, credentials)
        self.assertRedirects(response, reverse("control_plane:dashboard"), fetch_redirect_response=False)

        self.client.logout()
        response = self.client.post(login_url + "?next=/control-plane/profile/", credentials)
        self.assertRedirects(response, reverse("control_plane:user_profile"))

    def test_source_list_shows_status_and_sync_only_for_authorized_users(self):
        source = SourceProfile.objects.create(
            name="Visible source", db_type=DbChoice.POSTGRESQL, host="localhost",
            database_name="source", username="reader", is_active=True,
        )
        grant = ControlPlaneProfileSourceAccess.objects.create(
            profile=self.profile, source=source, role=Role.VIEWER,
        )
        self.grant("view_sources")
        list_url = reverse("control_plane:source_list")
        sync_url = reverse("control_plane:source_sync", args=[source.pk])
        response = self.client.get(list_url)
        self.assertContains(response, ">Active</span>")
        self.assertNotContains(response, f'action="{sync_url}"')
        self.assertEqual(self.client.post(sync_url).status_code, 403)

        self.grant("run_source_sync")
        response = self.client.get(list_url)
        self.assertNotContains(response, f'action="{sync_url}"')
        self.assertEqual(self.client.post(sync_url).status_code, 403)

        grant.role = Role.ADMIN
        grant.save(update_fields=["role"])
        self.assertContains(self.client.get(list_url), f'action="{sync_url}"')
        source.is_active = False
        source.save(update_fields=["is_active"])
        response = self.client.get(list_url)
        self.assertContains(response, ">Inactive</span>")
        self.assertNotContains(response, f'action="{sync_url}"')
        self.assertContains(response, 'title="Source must be active to sync"')

    def test_profile_roles_combine(self):
        source = SourceProfile.objects.create(
            name="Source", db_type=DbChoice.POSTGRESQL, host="localhost",
            database_name="source", username="reader",
        )
        self.assertEqual(authorized_source_ids(self.user), [])
        ControlPlaneProfileSourceAccess.objects.create(profile=self.profile, source=source, role=Role.VIEWER)
        self.assertEqual(authorized_source_ids(self.user), [source.pk])
        self.assertEqual(authorized_source_ids(self.user, role=Role.ADMIN), [])
        other = ControlPlaneProfile.objects.create(name="Administrators")
        ControlPlaneProfileMembership.objects.create(user=self.account, profile=other)
        ControlPlaneProfileSourceAccess.objects.create(profile=other, source=source, role=Role.ADMIN)
        self.assertEqual(authorized_source_ids(self.user, role=Role.ADMIN), [source.pk])

    def test_recovery_grants_only_account_management(self):
        call_command("recover_control_plane_admin", username=self.account.username, stdout=StringIO())
        self.assertEqual(effective_profile_permissions(self.user), {"manage_accounts", "view_accounts", "view_profiles"})
        self.assertEqual(self.client.get(reverse("control_plane:account_list")).status_code, 200)

    def test_full_recovery_grants_features_and_current_sources_not_report_recipients(self):
        source = SourceProfile.objects.create(
            name="Recovery source", db_type=DbChoice.POSTGRESQL, host="localhost",
            database_name="source", username="reader",
        )
        table = SourceTable.objects.create(source=source, table_name="records")
        report = ReportDefinition.objects.create(name="Recovery report", source=source, base_table=table)
        call_command(
            "recover_control_plane_admin", username=self.account.username,
            full_access=True, stdout=StringIO(),
        )
        self.assertEqual(
            effective_profile_permissions(self.user),
            set(ControlPlanePermission.objects.filter(is_active=True).values_list("pk", flat=True)),
        )
        self.assertEqual(authorized_source_ids(self.user, role=Role.ADMIN), [source.pk])
        self.assertFalse(ReportUserRecipient.objects.filter(report=report, user=self.account).exists())
        self.assertFalse(report.profile_recipients.exists())

    def test_migration_does_not_convert_legacy_grants_or_staff_status(self):
        source = SourceProfile.objects.create(
            name="Report source", db_type=DbChoice.POSTGRESQL, host="localhost",
            database_name="source", username="reader",
        )
        table = SourceTable.objects.create(source=source, table_name="records")
        report = ReportDefinition.objects.create(name="Report", source=source, base_table=table)
        ReportUserRecipient.objects.create(report=report, user=self.account)
        migration = import_module("control_plane.migrations.0060_control_plane_permissions")
        migration.seed_permissions(apps, SimpleNamespace(connection=SimpleNamespace(alias="default")))
        self.assertEqual(authorized_source_ids(self.user), [])
        self.assertEqual(effective_profile_permissions(self.user), set())
        self.assertTrue(ReportUserRecipient.objects.filter(report=report, user=self.account).exists())

    def test_source_viewer_cannot_manage_or_see_other_sources(self):
        source = SourceProfile.objects.create(
            name="Visible source", db_type=DbChoice.POSTGRESQL, host="localhost",
            database_name="source", username="reader",
        )
        SourceProfile.objects.create(
            name="Hidden source", db_type=DbChoice.POSTGRESQL, host="localhost",
            database_name="source", username="reader",
        )
        ControlPlaneProfileSourceAccess.objects.create(profile=self.profile, source=source, role=Role.VIEWER)
        self.grant("view_sources")
        self.grant("manage_sources")
        response = self.client.get(reverse("control_plane:source_list"))
        self.assertContains(response, "Visible source")
        self.assertNotContains(response, "Hidden source")
        self.assertEqual(self.client.get(reverse("control_plane:source_edit", args=[source.pk])).status_code, 403)
        self.assertEqual(self.client.post(reverse("control_plane:source_toggle_active", args=[source.pk])).status_code, 403)

    def test_audit_requires_profile_permission_even_for_superuser(self):
        url = reverse("control_plane:audit_log")
        self.assertEqual(self.client.get(url).status_code, 403)
        self.grant("view_audit")
        self.assertEqual(self.client.get(url).status_code, 200)

    def test_email_audit_actions_require_separate_permissions(self):
        log = EmailAuditLog.objects.create(
            report=None, execution=None, recipients="recipient@example.test", status="failed",
        )
        self.grant("view_email_audit")
        url = reverse("control_plane:email_audit_logs")
        retry = reverse("control_plane:email_audit_requeue", args=[log.pk])
        delete = reverse("control_plane:email_audit_delete", args=[log.pk])
        response = self.client.get(url)
        self.assertNotContains(response, retry)
        self.assertNotContains(response, delete)
        self.assertEqual(self.client.post(retry).status_code, 403)
        self.assertEqual(self.client.post(delete).status_code, 403)

        self.grant("retry_email_delivery")
        self.grant("delete_email_audit")
        response = self.client.get(url)
        self.assertContains(response, retry)
        self.assertContains(response, delete)

    def test_pipeline_permissions_do_not_control_report_tasks(self):
        self.grant("view_pipeline_automations")
        self.grant("manage_pipeline_automations")
        self.grant("run_pipeline_automations")
        interval = IntervalSchedule.objects.create(every=1, period=IntervalSchedule.HOURS)
        report_task = PeriodicTask.objects.create(
            name="Report task", task="reports.tasks.execute_report_task", interval=interval,
        )
        pipeline_task = PeriodicTask.objects.create(
            name="Pipeline task",
            task="etl.tasks.trigger_all_active_source_introspection_task", interval=interval,
        )
        listing = self.client.get(reverse("control_plane:pipeline_automation_list"))
        self.assertContains(listing, "Pipeline task")
        self.assertNotContains(listing, "Report task")
        for action in ("pipeline_automation_edit", "pipeline_automation_toggle",
                       "pipeline_automation_run", "pipeline_automation_delete"):
            self.assertEqual(self.client.post(reverse(f"control_plane:{action}", args=[report_task.pk])).status_code, 404)
        url = reverse("control_plane:pipeline_automation_toggle", args=[pipeline_task.pk])
        self.assertEqual(self.client.get(url).status_code, 405)
        self.assertEqual(self.client.post(url).status_code, 302)

    def test_feature_views_require_their_own_active_profile_permissions(self):
        cases = (
            ("source_list", "view_sources"),
            ("warehouse_list", "view_warehouse"),
            ("cdc_rebuild_list", "view_cdc"),
            ("cdc_cleanup_list", "view_cdc_cleanup"),
            ("pipeline_automation_list", "view_pipeline_automations"),
            ("dlq_list", "view_dlq"),
            ("email_audit_logs", "view_email_audit"),
            ("file_delivery_audit", "view_file_deliveries"),
            ("transfer_destination_list", "view_integrations"),
        )
        for route, permission in cases:
            with self.subTest(route=route):
                url = reverse(f"control_plane:{route}")
                self.assertEqual(self.client.get(url).status_code, 403)
                self.grant(permission)
                self.assertEqual(self.client.get(url).status_code, 200)

    def test_account_inventory_permission_does_not_allow_changes(self):
        self.grant("view_accounts")
        url = reverse("control_plane:account_list")
        response = self.client.get(url)
        self.assertEqual(response.status_code, 200)
        self.assertNotContains(response, "Create Control Plane account")
        self.assertEqual(self.client.post(url, {}).status_code, 403)
        self.assertEqual(
            self.client.post(reverse("control_plane:account_toggle_active", args=[self.account.pk])).status_code,
            403,
        )

    def test_operations_account_cannot_use_or_recover_control_permissions(self):
        source = SourceProfile.objects.create(
            name="Isolated source", db_type=DbChoice.POSTGRESQL, host="localhost",
            database_name="source", username="reader",
        )
        self.grant("manage_accounts")
        ControlPlaneProfileSourceAccess.objects.create(profile=self.profile, source=source, role=Role.ADMIN)
        OperationsUser.objects.create(auth_user=self.user, username="operations-user")
        self.assertEqual(effective_profile_permissions(self.user), set())
        self.assertEqual(authorized_source_ids(self.user), [])
        with self.assertRaises(CommandError):
            call_command("recover_control_plane_admin", username=self.account.username, stdout=StringIO())
