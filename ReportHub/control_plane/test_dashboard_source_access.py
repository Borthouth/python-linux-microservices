from datetime import timedelta
from unittest.mock import patch

from django.contrib.auth import get_user_model
from django.test import TestCase, override_settings
from django.urls import reverse
from django.utils import timezone

from control_plane.models import (
    ControlPlaneProfile,
    ControlPlaneProfileMembership,
    ControlPlaneProfileSourceAccess,
    ControlPlaneUser,
    Role,
    SourceProfile,
    SyncStatus,
    UserSourceAccess,
)


@override_settings(CACHES={"default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache"}})
class DashboardRecentSourceAccessTests(TestCase):
    def setUp(self):
        self.user = get_user_model().objects.create_user(username="dashboard-viewer")
        self.account = ControlPlaneUser.objects.create(auth_user=self.user, username="dashboard-viewer")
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

    def test_direct_and_profile_grants_filter_before_limit_and_revoke_immediately(self):
        direct = UserSourceAccess.objects.create(user=self.user, source=self.sources[0], role=Role.VIEWER)
        profile = ControlPlaneProfile.objects.create(name="Dashboard profile")
        ControlPlaneProfileMembership.objects.create(user=self.account, profile=profile)
        ControlPlaneProfileSourceAccess.objects.create(
            profile=profile, source=self.sources[1], role=Role.ANALYST,
        )

        response = self.dashboard()
        self.assertEqual(list(response.context["recent_jobs"]), [self.sources[1], self.sources[0]])
        self.assertContains(response, "Source 0")
        self.assertContains(response, "Source 1")
        self.assertNotContains(response, "Source 7")

        direct.delete()
        profile.is_active = False
        profile.save(update_fields=["is_active"])
        response = self.dashboard()
        self.assertEqual(list(response.context["recent_jobs"]), [])
        self.assertNotContains(response, "Source 0")
        self.assertNotContains(response, "Source 1")

    def test_global_admin_keeps_latest_five_non_running_sources(self):
        self.user.is_staff = True
        self.user.save(update_fields=["is_staff"])
        SourceProfile.objects.filter(pk=self.sources[7].pk).update(last_sync_status=SyncStatus.RUNNING)
        response = self.dashboard()
        self.assertEqual(list(response.context["recent_jobs"]), self.sources[2:7][::-1])
        self.assertContains(response, "Source 6")
        self.assertNotContains(response, "Source 7")
