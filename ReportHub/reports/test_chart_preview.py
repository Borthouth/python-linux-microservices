import json
import re
import shutil
import subprocess
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from clickhouse_connect.driver.exceptions import OperationalError
from django.contrib.auth import get_user_model
from django.core.exceptions import PermissionDenied
from django.middleware.csrf import _get_new_csrf_string
from django.test import Client, RequestFactory, SimpleTestCase, TestCase, override_settings
from django.urls import reverse

from control_plane.models import ControlPlaneUser, SourceProfile, SourceTable
from reports.chart_preview import preview_rows, preview_source_guard, render_preview
from reports.views import chart_preview


def configuration():
    return {
        "reportType": "grouped_summary",
        "selectedRelationships": [],
        "selectedColumns": [
            {"field_name": "category", "aggregate": ""},
            {"field_name": "amount", "aggregate": "COUNT"},
        ],
        "chart": {"type": "bar", "categoryIndex": 0, "valueIndex": 1, "aggregation": "COUNT"},
    }


class ChartPreviewTests(SimpleTestCase):
    def setUp(self):
        self.factory = RequestFactory()
        self.source = SourceProfile(id=1)
        self.table = SourceTable(id=2, source=self.source)
        self.user = SimpleNamespace(
            is_authenticated=True, is_active=True,
            control_plane_account=SimpleNamespace(is_active=True, archived_at=None),
        )

    def request(self, config=None, **extra):
        request = self.factory.post(
            "/reports/ajax/chart-preview/",
            json.dumps({"source_id": 1, "table_id": 2, "config": config or configuration(), **extra}),
            content_type="application/json",
        )
        request.user = self.user
        return request

    @patch("control_plane.access.has_profile_permission", return_value=True)
    @patch("reports.views.profile_source_grants")
    @patch("reports.views.SourceTable.objects.select_related")
    @patch("reports.views.build_clickhouse_report_query")
    @patch("reports.views.preview_source_guard")
    @patch("reports.chart_preview.build_clickhouse_report_query")
    @patch("reports.chart_preview.clickhouse_connect.get_client")
    def test_preview_uses_bounded_query_and_real_chart(
        self, get_client, query, guard, validate, tables, grants, permission
    ):
        tables.return_value.get.return_value = self.table
        grants.return_value.filter.return_value.exists.return_value = True
        guard.return_value = nullcontext()
        query.return_value = ("SELECT example", ["category", "count"], ["", "COUNT"])
        get_client.return_value.query.return_value.result_rows = [
            ("A", 10), ("A", 5), ("B", 2),
        ]
        response = chart_preview(self.request())
        self.assertEqual(response.status_code, 200)
        result = json.loads(response.content)
        self.assertIn("<svg", result["svg"])
        self.assertEqual(result["row_count"], 3)
        self.assertIn("already aggregated", result["recommendations"][0])
        sql = get_client.return_value.query.call_args.args[0]
        self.assertIn("LIMIT 500", sql)
        self.assertIn("max_rows_to_read = 100000", sql)
        self.assertIn("max_execution_time = 5", sql)
        get_client.return_value.close.assert_called_once()
        self.assertIn("no-store", response["Cache-Control"])

    @patch("control_plane.access.has_profile_permission", return_value=True)
    @patch("reports.views.profile_source_grants")
    @patch("reports.views.preview_source_guard")
    def test_ungranted_source_is_denied_before_query(self, guard, grants, permission):
        grants.return_value.filter.return_value.exists.return_value = False
        with self.assertRaises(PermissionDenied):
            chart_preview(self.request())
        guard.assert_not_called()

    @patch("control_plane.access.has_profile_permission", return_value=False)
    def test_management_permission_required(self, permission):
        with self.assertRaises(PermissionDenied):
            chart_preview(self.request())

    @patch("control_plane.access.has_profile_permission", return_value=True)
    @patch("reports.views.profile_source_grants")
    @patch("reports.views.SourceTable.objects.select_related")
    @patch("reports.views.ReportDefinition.objects.get")
    @patch("reports.views.preview_source_guard")
    def test_saved_filters_fail_closed(self, guard, report, tables, grants, permission):
        grants.return_value.filter.return_value.exists.return_value = True
        tables.return_value.get.return_value = self.table
        report.return_value.filter_config = {"field": "secret"}
        response = chart_preview(self.request(report_id="saved"))
        self.assertEqual(response.status_code, 400)
        self.assertIn("saved filters", json.loads(response.content)["error"])
        guard.assert_not_called()

    @patch("control_plane.access.has_profile_permission", return_value=True)
    @patch("reports.views.profile_source_grants")
    @patch("reports.views.SourceTable.objects.select_related")
    @patch("reports.views.build_clickhouse_report_query")
    @patch("reports.views.preview_source_guard")
    @patch("reports.views.preview_rows")
    def test_query_errors_are_explicit_and_do_not_leak_details(
        self, query, guard, validate, tables, grants, permission
    ):
        grants.return_value.filter.return_value.exists.return_value = True
        tables.return_value.get.return_value = self.table
        guard.return_value = nullcontext()
        query.side_effect = OperationalError("private details")
        with self.assertLogs("reports.views", level="ERROR"):
            response = chart_preview(self.request())
        self.assertEqual(response.status_code, 503)
        self.assertNotIn("private details", response.content.decode())

    @patch("control_plane.access.has_profile_permission", return_value=True)
    @patch("reports.views.build_chart_data", side_effect=ValueError("private validation details"))
    def test_validation_error_does_not_expose_exception(self, chart, permission):
        response = chart_preview(self.request())
        self.assertEqual(response.status_code, 400)
        self.assertNotIn("private validation details", response.content.decode())

    @patch("control_plane.access.has_profile_permission", return_value=True)
    @patch("reports.views.profile_source_grants")
    @patch("reports.views.SourceTable.objects.select_related")
    @patch("reports.views.build_clickhouse_report_query")
    @patch("reports.views.preview_source_guard")
    @patch("reports.views.preview_rows", side_effect=ValueError("private query details"))
    def test_preview_value_error_does_not_expose_exception(
        self, rows, guard, validate, tables, grants, permission
    ):
        grants.return_value.filter.return_value.exists.return_value = True
        tables.return_value.get.return_value = self.table
        guard.return_value = nullcontext()
        response = chart_preview(self.request())
        self.assertEqual(response.status_code, 400)
        self.assertNotIn("private query details", response.content.decode())

    @patch("control_plane.access.has_profile_permission", return_value=True)
    @patch("reports.views.preview_source_guard")
    def test_invalid_chart_and_filters_fail_before_query(self, guard, permission):
        config = configuration()
        config["chart"]["valueIndex"] = 0
        self.assertEqual(chart_preview(self.request(config)).status_code, 400)
        config = configuration()
        config["filters"] = [{"field": "category"}]
        self.assertEqual(chart_preview(self.request(config)).status_code, 400)
        guard.assert_not_called()

    @patch("reports.chart_preview.CdcToBatchTransition.objects.filter")
    @patch("reports.chart_preview.transaction.atomic")
    @patch("reports.chart_preview.connection")
    @patch("reports.chart_preview._track_cdc_external_operation")
    def test_cutover_guard_blocks_pending_before_query(self, track, connection, atomic, transitions):
        track.return_value = nullcontext()
        atomic.return_value = nullcontext()
        connection.vendor = "postgresql"
        transitions.return_value.exists.return_value = True
        with self.assertRaisesRegex(RuntimeError, "cutover is pending"):
            with preview_source_guard(1):
                self.fail("Pending cutover must block the preview")
        track.assert_called_once()

    def test_real_chart_transformation_and_recommendations(self):
        config = configuration()
        result = render_preview(config, ["category", "count"], [("A", 10), ("A", 5)])
        self.assertIn("already aggregated", result["recommendations"][0])
        self.assertIn(">2<", result["svg"])
        config["chart"]["type"] = "line"
        result = render_preview(config, ["category", "count"], [("A", 10), ("B", 5)])
        self.assertIn("not guaranteed", result["recommendations"][-1])

    @patch("reports.chart_preview.build_clickhouse_report_query")
    @patch("reports.chart_preview.clickhouse_connect.get_client")
    def test_row_cap_and_query_failure_closes_client(self, client, query):
        query.return_value = ("SELECT example", ["category", "count"], [])
        client.return_value.query.return_value.result_rows = [("A", 1)] * 501
        _, rows = preview_rows(MagicMock(), configuration())
        self.assertEqual(len(rows), 500)
        client.return_value.query.side_effect = OperationalError("private details")
        with self.assertRaises(OperationalError):
            preview_rows(MagicMock(), configuration())
        self.assertEqual(client.return_value.close.call_count, 2)

    def test_preview_disabled_binding_returns_boolean_for_each_state(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("Node.js is unavailable")
        template = (Path(__file__).parent / "templates/reports/components/report_form_content.html").read_text()
        button = re.search(r'<button type="button" x-show="chart.type" @click="previewChart\(\)"(.*?)</button>', template, re.S)
        self.assertIsNotNone(button)
        expression = re.search(r':disabled="([^"]+)"', button.group(1)).group(1)
        script = """
const assert = require('assert');
const evaluate = new Function('previewLoading', 'metadataLoading', 'metadataError', 'return (' + process.argv[1] + ')');
assert.strictEqual(evaluate(false, false, ''), false);
assert.strictEqual(evaluate(true, false, ''), true);
assert.strictEqual(evaluate(false, true, ''), true);
assert.strictEqual(evaluate(false, false, 'Metadata unavailable'), true);
"""
        result = subprocess.run([node, "-e", script, expression], text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_preview_uses_button_ancestor_form_and_csrf(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("Node.js is unavailable")
        version = subprocess.check_output([node, "--version"], text=True).strip()
        flags = ["--harmony-optional-chaining", "--harmony-nullish"] if int(version[1:].split(".")[0]) < 14 else []
        script = r"""
const fs = require('fs'), vm = require('vm'), assert = require('assert');
let factory, init, request, token = 'synthetic-token', unauthorized = false;
global.document = {
  addEventListener: (name, fn) => { if (name === 'alpine:init') init = fn; },
  getElementById: () => null,
  querySelector: selector => ({value: selector === '#id_source' ? '1' : '2'})
};
global.Alpine = {data: (name, fn) => { factory = fn; }};
global.fetch = async (url, options) => {
  request = {url, options};
  if (unauthorized) return {ok: false, json: async () => { throw new Error('not JSON'); }};
  return {ok: true, json: async () => ({svg: '<svg/>', row_count: 1, recommendations: []})};
};
vm.runInThisContext(fs.readFileSync(process.argv[1], 'utf8'));
init();
const builder = factory();
const form = {
  dataset: {previewUrl: '/synthetic-preview/', reportId: ''},
  querySelector: () => token ? {value: token} : null
};
builder.$el = {closest: selector => selector === 'form' ? form : null};
builder.$refs = {previewDialog: {showModal: () => {}}};
(async () => {
  await builder.previewChart();
  assert.strictEqual(request.url, '/synthetic-preview/');
  assert.strictEqual(request.options.headers['X-CSRFToken'], 'synthetic-token');
  assert.strictEqual(JSON.parse(request.options.body).source_id, '1');
  assert(builder.previewImage.startsWith('data:image/svg+xml'));
  unauthorized = true;
  await builder.previewChart();
  assert(builder.previewError.includes('permissions'));
  token = ''; request = null;
  await builder.previewChart();
  assert.strictEqual(request, null);
  assert(builder.previewError.includes('Refresh the page'));
})().catch(error => { console.error(error); process.exitCode = 1; });
"""
        js_path = Path(__file__).parent / "static/reports/js/report.js"
        result = subprocess.run([node, *flags, "-e", script, str(js_path)], text=True, capture_output=True)
        self.assertEqual(result.returncode, 0, result.stderr)


@override_settings(CACHES={"default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache"}})
class ChartPreviewHttpTests(TestCase):
    def test_authentication_permissions_and_csrf(self):
        client = Client(enforce_csrf_checks=True)
        url = reverse("reports:chart_preview")
        payload = json.dumps({"source_id": 1, "table_id": 2, "config": configuration()})
        token = _get_new_csrf_string()
        client.cookies["csrftoken"] = token
        headers = {"HTTP_X_CSRFTOKEN": token}

        self.assertEqual(client.post(url, payload, content_type="application/json", **headers).status_code, 302)
        user = get_user_model().objects.create_user(username="preview-http-test")
        ControlPlaneUser.objects.create(auth_user=user, username="preview-http-test")
        client.force_login(user)
        self.assertEqual(client.post(url, payload, content_type="application/json").status_code, 403)

        with patch("control_plane.access.has_profile_permission", return_value=False):
            self.assertEqual(client.post(url, payload, content_type="application/json", **headers).status_code, 403)

        with patch("control_plane.access.has_profile_permission", return_value=True), \
             patch("reports.views.profile_source_grants") as grants, \
             patch("reports.views.preview_rows") as rows:
            grants.return_value.filter.return_value.exists.return_value = False
            self.assertEqual(client.post(url, payload, content_type="application/json", **headers).status_code, 403)
            rows.assert_not_called()
            grants.return_value.filter.return_value.exists.return_value = True
            source = SourceProfile(id=1)
            table = SourceTable(id=2, source=source)
            with patch("reports.views.SourceTable.objects.select_related") as tables, \
                 patch("reports.views.build_clickhouse_report_query"), \
                 patch("reports.views.preview_source_guard", return_value=nullcontext()):
                tables.return_value.get.return_value = table
                rows.return_value = (["category", "count"], [("A", 2)])
                response = client.post(url, payload, content_type="application/json", **headers)
            self.assertEqual(response.status_code, 200)
            self.assertIn("<svg", response.json()["svg"])
            rows.assert_called_once()
