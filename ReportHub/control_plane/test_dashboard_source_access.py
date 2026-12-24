from datetime import timedelta
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.template.loader import render_to_string
from django.test import SimpleTestCase, TestCase, override_settings
from django.urls import reverse
from django.utils import timezone

from control_plane.models import (
    CdcConnectorHealthSnapshot,
    ControlPlaneProfile,
    ControlPlaneProfileMembership,
    ControlPlanePermission,
    ControlPlaneProfilePermission,
    ControlPlaneProfileSourceAccess,
    ControlPlaneUser,
    Role,
    SourceProfile,
    SourceTable,
    SyncStatus,
)
from reports.models import ReportDefinition, ReportExecution, ReportUserRecipient


class SourceHealthDisplayTests(SimpleTestCase):
    def test_connector_details_are_in_dialog_without_hiding_overall_health(self):
        rendered = render_to_string("control_plane/components/source_health.html", {
            "control_permissions": {"view_cdc"},
            "source_name": "Test source",
            "cdc": {
                "state": "unhealthy",
                "connectors": [
                    {"name": "connector-one", "state": "FAILED"},
                    {"name": "connector-two", "state": "RUNNING"},
                ],
            },
        })
        self.assertIn("CDC connectors: Unhealthy", rendered)
        self.assertIn('<dialog aria-label="Connector details for Test source"', rendered)
        self.assertIn("Connector details (2)", rendered)
        self.assertIn("connector-one", rendered)
        self.assertIn("FAILED", rendered)
        self.assertIn("connector-two", rendered)
        self.assertIn("RUNNING", rendered)

    def test_empty_connector_list_has_no_details_control(self):
        rendered = render_to_string("control_plane/components/source_health.html", {
            "control_permissions": {"view_cdc"},
            "cdc": {"state": "unknown", "connectors": []},
        })
        self.assertIn("CDC connectors: Unknown or stale", rendered)
        self.assertNotIn("<dialog", rendered)


@override_settings(CACHES={"default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache"}})
class DashboardRecentSourceAccessTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user(username="dashboard-viewer")
        self.account = ControlPlaneUser.objects.create(auth_user=self.user, username="dashboard-viewer")
        self.dashboard_profile = ControlPlaneProfile.objects.create(name="Dashboard access")
        ControlPlaneProfileMembership.objects.create(user=self.account, profile=self.dashboard_profile)
        ControlPlaneProfilePermission.objects.create(
            profile=self.dashboard_profile,
            permission=ControlPlanePermission.objects.get(pk="view_dashboard"),
        )
        self.sources = [
            SourceProfile.objects.create(
                name=f"Source {i}", host="localhost", database_name="synthetic", username="reader",
                last_sync_status=SyncStatus.SUCCESS,
            )
            for i in range(8)
        ]
        now = timezone.now()
        for i, source in enumerate(self.sources):
            SourceProfile.objects.filter(pk=source.pk).update(updated_at=now + timedelta(seconds=i))
        self.client.force_login(self.user)
        redis = patch("control_plane.views.dashboard.get_redis_client")
        redis.start().return_value.keys.return_value = []
        self.addCleanup(redis.stop)
        dlq = patch("control_plane.views.dashboard.load_dlq_entries", return_value=[])
        dlq.start()
        self.addCleanup(dlq.stop)

    def dashboard(self):
        return self.client.get(reverse("control_plane:dashboard"))

    def test_source_health_respects_source_and_cdc_permissions(self):
        for code in ("view_sources", "view_cdc"):
            ControlPlaneProfilePermission.objects.create(
                profile=self.dashboard_profile,
                permission=ControlPlanePermission.objects.get(pk=code),
            )
        ControlPlaneProfileSourceAccess.objects.create(
            profile=self.dashboard_profile, source=self.sources[0], role=Role.VIEWER,
        )
        self.sources[0].ingestion_mode = "cdc"
        self.sources[0].save(update_fields=["ingestion_mode"])
        SourceTable.objects.create(
            source=self.sources[0], schema_name="public", table_name="items",
            primary_key_fields=["id"],
        )
        name = f"reporthub-source-{self.sources[0].pk}"
        CdcConnectorHealthSnapshot.objects.create(
            pk=1, checked_at=timezone.now(), available=True,
            sources={str(self.sources[0].pk): {"expected": [name], "states": {name: "FAILED"}}},
        )
        page = self.dashboard()
        self.assertContains(page, "CDC connectors: Unhealthy")
        self.assertContains(page, name)
        self.assertNotContains(page, "Source 1")
        ControlPlaneProfilePermission.objects.filter(
            profile=self.dashboard_profile, permission_id="view_cdc",
        ).delete()
        self.assertNotContains(self.dashboard(), name)

    def test_staff_flags_do_not_grant_dashboard_access(self):
        ControlPlaneProfilePermission.objects.filter(profile=self.dashboard_profile).delete()
        self.user.is_staff = True
        self.user.is_superuser = True
        self.user.save(update_fields=["is_staff", "is_superuser"])
        for name in ("dashboard", "active_pipelines_fragment", "active_reports_fragment"):
            with self.subTest(view=name):
                self.assertEqual(self.client.get(reverse(f"control_plane:{name}")).status_code, 403)

    def test_profile_grants_filter_before_limit_and_revoke_immediately(self):
        profile = ControlPlaneProfile.objects.create(name="Dashboard profile")
        ControlPlaneProfileMembership.objects.create(user=self.account, profile=profile)
        ControlPlaneProfileSourceAccess.objects.create(
            profile=profile, source=self.sources[1], role=Role.ANALYST,
        )

        response = self.dashboard()
        self.assertEqual(list(response.context["recent_jobs"]), [self.sources[1]])
        self.assertNotContains(response, "Source 0")
        self.assertContains(response, "Source 1")
        self.assertNotContains(response, "Source 7")

        profile.is_active = False
        profile.save(update_fields=["is_active"])
        response = self.dashboard()
        self.assertEqual(list(response.context["recent_jobs"]), [])
        self.assertNotContains(response, "Source 0")
        self.assertNotContains(response, "Source 1")

    def test_pipeline_progress_only_shows_sources_in_active_profiles(self):
        profile = ControlPlaneProfile.objects.create(name="Pipeline viewers")
        ControlPlaneProfileMembership.objects.create(user=self.account, profile=profile)
        ControlPlaneProfileSourceAccess.objects.create(
            profile=profile, source=self.sources[0], role=Role.VIEWER,
        )
        events = {
            "allowed": {"status": "RUNNING", "source_id": str(self.sources[0].pk), "source_name": "Allowed pipeline"},
            "denied": {"status": "RUNNING", "source_id": str(self.sources[1].pk), "source_name": "Denied pipeline"},
            "unknown": {"status": "RUNNING", "source_name": "Unscoped pipeline"},
        }
        with patch("control_plane.views.dashboard.get_redis_client") as redis, patch(
            "control_plane.views.dashboard.get_task_progress", side_effect=lambda task_id: events[task_id],
        ):
            redis.return_value.keys.return_value = [f"task:progress:{key}" for key in events]
            for name in ("dashboard", "active_pipelines_fragment", "active_pipeline_executions"):
                with self.subTest(view=name):
                    response = self.client.get(reverse(f"control_plane:{name}"))
                    self.assertContains(response, "Allowed pipeline")
                    self.assertNotContains(response, "Denied pipeline")
                    self.assertNotContains(response, "Unscoped pipeline")
            profile.is_active = False
            profile.save(update_fields=["is_active"])
            self.assertNotContains(
                self.client.get(reverse("control_plane:active_pipelines_fragment")),
                "Allowed pipeline",
            )

    def test_report_progress_requires_report_and_source_grants(self):
        profile = ControlPlaneProfile.objects.create(name="Report source viewers")
        ControlPlaneProfileMembership.objects.create(user=self.account, profile=profile)
        ControlPlaneProfileSourceAccess.objects.create(
            profile=profile, source=self.sources[0], role=Role.VIEWER,
        )
        from control_plane.models import SourceTable

        table = SourceTable.objects.create(source=self.sources[0], table_name="items")
        allowed = ReportDefinition.objects.create(name="Allowed report", source=self.sources[0], base_table=table)
        denied = ReportDefinition.objects.create(name="Denied report", source=self.sources[0], base_table=table)
        grant = ReportUserRecipient.objects.create(report=allowed, user=self.account)
        ReportExecution.objects.create(report=allowed, status="running")
        ReportExecution.objects.create(report=denied, status="running")

        for name in ("dashboard", "active_reports_fragment", "active_report_generations"):
            with self.subTest(view=name):
                response = self.client.get(reverse(f"control_plane:{name}"))
                self.assertContains(response, "Allowed report")
                self.assertNotContains(response, "Denied report")
        grant.delete()
        self.assertNotContains(
            self.client.get(reverse("control_plane:active_reports_fragment")),
            "Allowed report",
        )

    def test_report_progress_uses_current_users_source_membership_date(self):
        other_user = get_user_model().objects.create_user(username="older-member")
        other = ControlPlaneUser.objects.create(auth_user=other_user, username="older-member")
        profile = ControlPlaneProfile.objects.create(name="Shared source")
        ControlPlaneProfileMembership.objects.create(user=other, profile=profile)
        ControlPlaneProfileSourceAccess.objects.create(
            profile=profile, source=self.sources[0], role=Role.VIEWER,
        )
        from control_plane.models import SourceTable

        table = SourceTable.objects.create(source=self.sources[0], table_name="records")
        report = ReportDefinition.objects.create(name="Shared report", source=self.sources[0], base_table=table)
        ReportUserRecipient.objects.create(report=report, user=self.account)
        old = ReportExecution.objects.create(report=report, status="running")
        ControlPlaneProfileMembership.objects.create(user=self.account, profile=profile)
        current = ReportExecution.objects.create(report=report, status="running")

        response = self.client.get(reverse("control_plane:active_report_generations"))
        self.assertEqual(list(response.context["page_obj"]), [current])
        self.assertNotIn(old, response.context["page_obj"])

    def test_global_pipeline_permission_keeps_latest_five_non_running_sources(self):
        self.user.is_staff = True
        self.user.save(update_fields=["is_staff"])
        self.assertEqual(list(self.dashboard().context["recent_jobs"]), [])
        ControlPlaneProfilePermission.objects.create(
            profile=self.dashboard_profile,
            permission=ControlPlanePermission.objects.get(pk="view_all_pipeline_runs"),
        )
        SourceProfile.objects.filter(pk=self.sources[7].pk).update(last_sync_status=SyncStatus.RUNNING)
        response = self.dashboard()
        self.assertEqual(list(response.context["recent_jobs"]), self.sources[2:7][::-1])
        self.assertContains(response, "Source 6")
        self.assertNotContains(response, "Source 7")
