import json
from datetime import date, timedelta
from unittest.mock import patch
from uuid import uuid4

from django.contrib.auth import get_user_model
from django.test import Client, TestCase, override_settings
from django.urls import reverse

from help_center.guides import CONTROL_GUIDES, OPERATIONS_GUIDES, available_guides, daily_guide
from help_center.access import control_guides, operations_guides
from control_plane.models import (
    ControlPlanePermission, ControlPlaneProfile, ControlPlaneProfileMembership,
    ControlPlaneProfilePermission, ControlPlaneProfileSourceAccess, ControlPlaneUser,
    Role, SourceProfile, UserWidgetPreference,
)
from operations_plane.models import OperationsPermission, OperationsProfile, OperationsUser, OperationsWidgetPreference
from reports.ollama import OllamaUnavailable


@override_settings(OPERATIONS_HOST="", OLLAMA_BASE_URL="http://ollama:11434")
class HelpTests(TestCase):
    def setUp(self):
        self.control_user = get_user_model().objects.create_user(username="help-control")
        self.control_account = ControlPlaneUser.objects.create(
            auth_user=self.control_user, username="help-control",
        )
        self.control_profile = ControlPlaneProfile.objects.create(name="Help control")
        ControlPlaneProfileMembership.objects.create(
            user=self.control_account, profile=self.control_profile,
        )
        self.ops_user = get_user_model().objects.create_user(username=str(uuid4()))
        self.ops_profile = OperationsProfile.objects.create(name="Help operations")
        self.ops_account = OperationsUser.objects.create(
            auth_user=self.ops_user, username="help-ops", profile=self.ops_profile,
        )
        self.control_url = reverse("control_plane:help")
        self.ops_url = reverse("operations_plane:help")

    def grant_control(self, *permissions):
        for permission in ControlPlanePermission.objects.filter(code__in=permissions):
            ControlPlaneProfilePermission.objects.get_or_create(
                profile=self.control_profile, permission=permission,
            )

    def grant_ops(self, *permissions):
        self.ops_profile.permissions.set(OperationsPermission.objects.filter(code__in=permissions))

    def day_for_guide(self, guides, key):
        index = next(i for i, guide in enumerate(guides) if guide.key == key)
        first = date(2026, 1, 1)
        return first + timedelta(days=(index - first.toordinal()) % len(guides))

    def test_daily_selection_rotates_and_handles_empty_catalog(self):
        day = date(2026, 1, 1)
        with patch("help_center.guides.timezone.localdate", return_value=day):
            self.assertIsNone(daily_guide([]))
            first = daily_guide(CONTROL_GUIDES)
            self.assertEqual(daily_guide(CONTROL_GUIDES), first)
        with patch("help_center.guides.timezone.localdate", return_value=day + timedelta(days=1)):
            self.assertNotEqual(daily_guide(CONTROL_GUIDES), first)

    @patch("control_plane.views.dashboard.get_redis_client")
    def test_control_tip_requires_guide_and_source_role_and_preference_persists(self, redis):
        redis.return_value.keys.return_value = []
        self.client.force_login(self.control_user)
        self.grant_control("view_dashboard", "view_cdc", "run_cdc_rebuild")
        source = SourceProfile.objects.create(
            name="Tip source", host="source", database_name="db", username="reader",
        )
        grant = ControlPlaneProfileSourceAccess.objects.create(
            profile=self.control_profile, source=source, role=Role.ADMIN,
        )
        day = self.day_for_guide(control_guides(self.control_user), "control-cdc-rebuild")
        with patch("help_center.guides.timezone.localdate", return_value=day):
            dashboard_url = reverse("control_plane:dashboard")
            page = self.client.get(dashboard_url)
            self.assertEqual(page.context["daily_tip"].key, "control-cdc-rebuild")
            self.assertContains(page, "#control-cdc-rebuild")
            guide_page = self.client.get(reverse("control_plane:help"), {"q": page.context["daily_tip"].title})
            self.assertContains(guide_page, 'id="control-cdc-rebuild"')
            preference_url = reverse("control_plane:update_widget_preferences")
            for visible in (False, True):
                result = self.client.post(
                    preference_url, json.dumps({"widget": "tip", "visible": visible}),
                    content_type="application/json",
                )
                self.assertEqual(result.status_code, 200)
                self.assertEqual(UserWidgetPreference.objects.get(user=self.control_user).show_tip, visible)
                self.assertEqual(self.client.get(dashboard_url).context["widget_prefs"].show_tip, visible)
            grant.role = Role.VIEWER
            grant.save(update_fields=["role"])
            self.assertNotEqual(self.client.get(dashboard_url).context["daily_tip"].key, "control-cdc-rebuild")

    def test_operations_tip_is_permission_filtered_and_preference_persists(self):
        self.client.force_login(self.ops_user)
        self.grant_ops("view_log_sources")
        day = self.day_for_guide(operations_guides(self.ops_account), "operations-log-sources")
        with patch("help_center.guides.timezone.localdate", return_value=day):
            dashboard_url = reverse("operations_plane:dashboard")
            page = self.client.get(dashboard_url)
            self.assertEqual(page.context["daily_tip"].key, "operations-log-sources")
            self.assertContains(page, "#operations-log-sources")
            result = self.client.post(
                reverse("operations_plane:update_widget_preferences"),
                json.dumps({"widget": "tip", "visible": False}),
                content_type="application/json",
            )
            self.assertEqual(result.status_code, 200)
            self.assertFalse(OperationsWidgetPreference.objects.get(operations_user=self.ops_account).show_tip)
            self.assertContains(self.client.get(dashboard_url), 'id="widget-tip-wrapper" class="hidden ')
            self.grant_ops()
            self.assertNotEqual(self.client.get(dashboard_url).context["daily_tip"].key, "operations-log-sources")
            result = self.client.post(
                reverse("operations_plane:update_widget_preferences"),
                json.dumps({"widget": "tip", "visible": True}),
                content_type="application/json",
            )
            self.assertEqual(result.status_code, 200)
            self.assertTrue(self.client.get(dashboard_url).context["widget_prefs"].show_tip)

    def test_control_search_and_rebuild_require_permissions_and_source_admin(self):
        self.client.force_login(self.control_user)
        self.grant_control("view_sources", "view_cdc", "run_cdc_rebuild")
        page = self.client.get(self.control_url, {"q": "expired HISTORY"})
        self.assertNotContains(page, "Recover a CDC table")
        source = SourceProfile.objects.create(
            name="Source", host="source", database_name="db", username="reader",
        )
        ControlPlaneProfileSourceAccess.objects.create(
            profile=self.control_profile, source=source, role=Role.ADMIN,
        )
        page = self.client.get(self.control_url, {"q": "expired HISTORY"})
        self.assertContains(page, "Recover a CDC table")
        self.assertNotContains(page, "Search operational logs")
        self.assertContains(page, reverse("control_plane:cdc_rebuild_list"))
        self.assertNotContains(page, "Investigate a report file delivery")

    def test_operations_guides_and_ai_use_operations_permissions(self):
        self.client.force_login(self.ops_user)
        self.grant_ops("search_logs")
        page = self.client.get(self.ops_url, {"q": "warning"})
        self.assertContains(page, "Search operational logs")
        self.assertNotContains(page, "Recover a CDC table")
        self.assertNotContains(page, "Use AI")
        self.assertEqual(self.client.post(self.ops_url, {"q": "Find errors"}).status_code, 403)
        self.grant_ops("search_logs", "view_ai", "run_ai")
        self.assertContains(self.client.get(self.ops_url), "Use AI")

    @patch("help_center.guides.generate_text")
    def test_ordinary_search_in_each_plane_does_not_call_ai(self, generate):
        for user, url, grant, query, expected in (
            (self.control_user, self.control_url, lambda: self.grant_control("view_sources"),
             "source", "Sources"),
            (self.ops_user, self.ops_url, lambda: self.grant_ops("search_logs", "view_ai", "run_ai"),
             "warning", "Search operational logs"),
        ):
            with self.subTest(url=url):
                grant()
                self.client.force_login(user)
                response = self.client.get(url, {"q": query})
                self.assertContains(response, expected)
                self.assertContains(response, "Search results")
                self.assertNotContains(response, "AI-suggested guides")
        generate.assert_not_called()

    @patch("help_center.guides.generate_text")
    def test_search_mode_badge_in_each_plane(self, generate):
        for user, url, grant in (
            (self.control_user, self.control_url, lambda: self.grant_control("view_sources")),
            (self.ops_user, self.ops_url, lambda: self.grant_ops("search_logs", "view_ai", "run_ai")),
        ):
            with self.subTest(url=url):
                grant()
                self.client.force_login(user)
                self.assertNotContains(self.client.get(url), "Search mode:")
                standard = self.client.get(url, {"q": "source"})
                self.assertContains(standard, "Standard search")
                self.assertNotContains(standard, "AI-assisted")

                generate.side_effect = None
                generate.return_value = json.dumps({"guide_ids": []})
                ai = self.client.post(url, {"q": "source"})
                self.assertContains(ai, "AI-assisted")
                self.assertNotContains(ai, "Standard search")

                generate.side_effect = OllamaUnavailable()
                failed = self.client.post(url, {"q": "source"})
                self.assertContains(failed, "AI failed")
                self.assertNotContains(failed, "AI-assisted")
                self.assertNotContains(failed, "Standard search")

    @patch("help_center.guides.generate_text")
    def test_control_ai_requires_a_permitted_guide(self, generate):
        self.client.force_login(self.control_user)
        with patch("control_plane.views.help.control_guides", return_value=[]):
            self.assertNotContains(self.client.get(self.control_url), "Use AI")
            self.assertEqual(self.client.post(self.control_url, {"q": "source"}).status_code, 403)
        generate.assert_not_called()
        self.grant_control("view_sources")
        generate.return_value = json.dumps({"guide_ids": ["control-source-health"]})
        response = self.client.post(self.control_url, {"q": "source"})
        self.assertContains(response, "AI-suggested guides")
        self.assertContains(response, "Check a data source")

    def test_operations_help_shows_the_signed_in_account_and_profile(self):
        self.client.force_login(self.ops_user)
        page = self.client.get(self.ops_url)
        self.assertContains(page, self.ops_account.full_name)
        self.assertContains(page, self.ops_profile.name)
        self.assertNotContains(page, "No profile")

    def test_each_plane_uses_its_own_layout_and_disables_caching(self):
        self.client.force_login(self.control_user)
        self.grant_control("view_sources")
        control = self.client.get(self.control_url)
        self.assertContains(control, "ReportHub Control Plane")
        self.assertContains(control, "text-2xl font-extrabold")
        self.assertIn("no-store", control["Cache-Control"])

        self.client.force_login(self.ops_user)
        self.grant_ops("search_logs")
        operations = self.client.get(self.ops_url)
        self.assertContains(operations, "Operations workspace")
        self.assertContains(operations, "text-3xl font-extrabold")
        self.assertIn("no-store", operations["Cache-Control"])

    @override_settings(OPERATIONS_HOST="ops.example", ALLOWED_HOSTS=["ops.example"])
    def test_operations_help_supports_its_dedicated_host(self):
        self.client.force_login(self.ops_user)
        self.grant_ops("search_logs")
        response = self.client.get("/help/", HTTP_HOST="ops.example")
        self.assertContains(response, 'href="/logs/"')
        self.assertNotContains(response, "Recover a CDC table")

    @patch("help_center.guides.generate_text")
    def test_ai_receives_only_permitted_plane_guides_and_renders_verified_text(self, generate):
        generate.return_value = json.dumps({"guide_ids": ["operations-search-logs"]})
        self.client.force_login(self.ops_user)
        self.grant_ops("search_logs", "view_ai", "run_ai")
        response = self.client.post(self.ops_url, {"q": "How do I find errors?"})
        self.assertContains(response, "AI-suggested guides")
        self.assertContains(response, "Search operational logs")
        prompt = generate.call_args.args[0]
        self.assertIn("operations-search-logs", prompt)
        self.assertNotIn("operations-log-sources", prompt)
        self.assertNotIn("control-cdc-rebuild", prompt)

    @patch("help_center.guides.generate_text")
    def test_ai_rejects_unauthorized_ids_and_invalid_output(self, generate):
        self.client.force_login(self.ops_user)
        self.grant_ops("search_logs", "view_ai", "run_ai")
        for answer in (
            json.dumps({"guide_ids": ["control-cdc-rebuild"]}),
            json.dumps({"guide_ids": ["operations-log-sources"]}),
            "not json",
        ):
            with self.subTest(answer=answer):
                generate.return_value = answer
                response = self.client.post(self.ops_url, {"q": "How do I fix it?"})
                self.assertContains(response, "Help AI is unavailable or returned an invalid response")
                self.assertNotContains(response, "Recover a CDC table")

    @patch("help_center.guides.generate_text")
    def test_permission_revocation_during_ai_request_blocks_result(self, generate):
        self.client.force_login(self.ops_user)
        self.grant_ops("search_logs", "view_ai", "run_ai")

        def revoke(*args, **kwargs):
            self.grant_ops("view_ai", "run_ai")
            return json.dumps({"guide_ids": ["operations-search-logs"]})

        generate.side_effect = revoke
        self.assertEqual(self.client.post(self.ops_url, {"q": "Find errors"}).status_code, 403)

    @patch("help_center.guides.generate_text")
    def test_revoked_suggestion_is_rejected_when_other_guides_remain(self, generate):
        self.client.force_login(self.ops_user)
        self.grant_ops("search_logs", "view_log_sources", "view_ai", "run_ai")

        def revoke(*args, **kwargs):
            self.grant_ops("view_log_sources", "view_ai", "run_ai")
            return json.dumps({"guide_ids": ["operations-search-logs"]})

        generate.side_effect = revoke
        self.assertEqual(self.client.post(self.ops_url, {"q": "Find errors"}).status_code, 403)

    @patch("help_center.guides.generate_text")
    def test_ai_unavailable_or_nonlocal_fails_visibly(self, generate):
        self.client.force_login(self.control_user)
        self.grant_control("view_sources")
        generate.side_effect = OllamaUnavailable()
        self.assertContains(
            self.client.post(self.control_url, {"q": "Check connection"}),
            "Help AI is unavailable",
        )
        generate.reset_mock()
        with self.settings(OLLAMA_BASE_URL="https://example.com"):
            self.assertContains(
                self.client.post(self.control_url, {"q": "Check connection"}),
                "Help AI is unavailable",
            )
        generate.assert_not_called()

    def test_plane_accounts_cannot_access_other_plane(self):
        self.client.force_login(self.ops_user)
        self.assertEqual(self.client.get(self.control_url).status_code, 404)
        self.client.force_login(self.control_user)
        self.assertEqual(self.client.get(self.ops_url).status_code, 302)

    @patch("help_center.guides.generate_text")
    def test_unified_search_is_bounded_and_get_never_calls_ai(self, generate):
        for user, url, grant in (
            (self.control_user, self.control_url, lambda: self.grant_control("view_sources")),
            (self.ops_user, self.ops_url, lambda: self.grant_ops("search_logs", "view_ai", "run_ai")),
        ):
            with self.subTest(url=url):
                grant()
                self.client.force_login(user)
                page = self.client.get(url, {"q": "x" * 201})
                self.assertContains(page, "Search must be 200 characters or fewer.")
                self.assertContains(page, 'maxlength="200"')
                self.assertEqual(page.content.decode().count('name="q"'), 1)
                self.assertNotContains(page, 'name="question"')
                self.assertContains(self.client.post(url, {"q": ""}), "Enter a search or question to use AI.")
                self.assertContains(self.client.post(url, {"q": "x" * 201}), "Search must be 200 characters or fewer.")
                self.client.get(url, {"q": "x" * 200})
        generate.assert_not_called()

    @patch("help_center.guides.generate_text")
    def test_ai_submit_requires_csrf_for_both_planes(self, generate):
        generate.return_value = json.dumps({"guide_ids": []})
        client = Client(enforce_csrf_checks=True)
        for user, url, grant in (
            (self.control_user, self.control_url, lambda: self.grant_control("view_sources")),
            (self.ops_user, self.ops_url, lambda: self.grant_ops("search_logs", "view_ai", "run_ai")),
        ):
            with self.subTest(url=url):
                grant()
                client.force_login(user)
                page = client.get(url)
                self.assertContains(page, 'formmethod="post"')
                token = str(page.context["csrf_token"])
                self.assertContains(page, f'name="csrfmiddlewaretoken" value="{token}"')
                self.assertEqual(client.post(url, {"q": "find a guide"}).status_code, 403)
                response = client.post(url, {
                    "q": "x" * 200, "csrfmiddlewaretoken": token,
                })
                self.assertContains(response, "AI-suggested guides")
        self.assertEqual(generate.call_count, 2)

    def test_expanded_guides_are_separate_and_link_to_existing_plane_routes(self):
        keys = [guide.key for guide in (*CONTROL_GUIDES, *OPERATIONS_GUIDES)]
        self.assertEqual(len(keys), len(set(keys)))
        for plane, guides in (("control", CONTROL_GUIDES), ("operations", OPERATIONS_GUIDES)):
            for guide in guides:
                with self.subTest(guide=guide.key):
                    self.assertTrue(guide.key.startswith(f"{plane}-"))
                    self.assertTrue(reverse(guide.route))

    def test_report_run_guide_accepts_either_run_permission(self):
        self.client.force_login(self.control_user)
        self.assertNotContains(self.client.get(self.control_url), "Run a report and view its history")
        for permission in ("run_reports", "run_all_reports"):
            with self.subTest(permission=permission):
                self.grant_control(permission)
                self.assertContains(self.client.get(self.control_url), "Run a report and view its history")
                ControlPlaneProfilePermission.objects.filter(
                    profile=self.control_profile, permission_id=permission,
                ).delete()

    def test_new_action_guides_require_the_action_permission(self):
        self.client.force_login(self.control_user)
        self.grant_control("view_dlq", "view_file_deliveries")
        page = self.client.get(self.control_url)
        self.assertContains(page, "Inspect a failed background task")
        self.assertNotContains(page, "Retry a supported dead-letter task")
        self.assertNotContains(page, "Resend a failed report file delivery")
        self.grant_control("retry_dlq", "retry_file_delivery")
        page = self.client.get(self.control_url)
        self.assertContains(page, "Retry a supported dead-letter task")
        self.assertContains(page, "Resend a failed report file delivery")

    def test_account_archive_guide_requires_account_view_and_management_permissions(self):
        self.client.force_login(self.control_user)
        self.grant_control("view_accounts")
        self.assertNotContains(
            self.client.get(self.control_url),
            "Archive or restore a Control Plane account",
        )

        self.grant_control("manage_accounts")
        page = self.client.get(self.control_url)
        self.assertContains(page, "Archive or restore a Control Plane account")
        self.assertContains(page, "restored account remains inactive")
        self.assertContains(page, reverse("control_plane:account_list"))

        ControlPlaneProfilePermission.objects.filter(
            profile=self.control_profile, permission_id="view_accounts",
        ).delete()
        self.assertNotContains(
            self.client.get(self.control_url),
            "Archive or restore a Control Plane account",
        )

    @patch("help_center.guides.generate_text")
    def test_ai_catalog_includes_all_authorized_guide_summaries_without_steps(self, generate):
        generate.return_value = json.dumps({"guide_ids": ["operations-widgets"]})
        self.client.force_login(self.ops_user)
        self.grant_ops(*OperationsPermission.objects.values_list("code", flat=True))
        response = self.client.post(self.ops_url, {"q": "How do I customize widgets?"})
        self.assertContains(response, "Customize the Operations dashboard")
        prompt = generate.call_args.args[0]
        catalog_text = prompt.split("Catalog: ", 1)[1].split("\nQuestion: ", 1)[0]
        catalog = json.loads(catalog_text)
        expected = available_guides(
            "operations", set(OperationsPermission.objects.values_list("code", flat=True)),
        )
        self.assertEqual({entry["id"] for entry in catalog}, {guide.key for guide in expected})
        self.assertTrue(all(set(entry) == {"id", "title", "summary"} for entry in catalog))
        self.assertLess(len(catalog_text.encode()), 8000)
