import json
import os
import shutil
import subprocess
import unittest
from pathlib import Path

import clickhouse_connect
from django.contrib.auth import get_user_model
from django.test import SimpleTestCase, TestCase, override_settings
from django.urls import reverse

from control_plane.models import (
    ControlPlanePermission, ControlPlaneProfile, ControlPlaneProfileMembership,
    ControlPlaneProfilePermission, ControlPlaneUser, SourceField, SourceProfile,
    SourceRelationship, SourceTable,
)
from reports.models import ReportDefinition
from reports.query_builder import build_clickhouse_report_query, source_table_clickhouse_name


@override_settings(CACHES={"default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache"}})
class RelatedTableMetadataTests(TestCase):
    def setUp(self):
        auth = get_user_model().objects.create_user(username="path-builder")
        account = ControlPlaneUser.objects.create(auth_user=auth, username="path-builder")
        profile = ControlPlaneProfile.objects.create(name="Path builders")
        ControlPlaneProfileMembership.objects.create(user=account, profile=profile)
        ControlPlaneProfilePermission.objects.create(
            profile=profile, permission=ControlPlanePermission.objects.get(pk="manage_reports"),
        )
        self.client.force_login(auth)
        self.source = SourceProfile.objects.create(
            name="Paths", host="localhost", database_name="synthetic", username="reader",
        )
        self.other = SourceProfile.objects.create(
            name="Other paths", host="localhost", database_name="synthetic", username="reader",
        )
        self.tables = {}
        for name in ("employees", "departments", "companies", "regions", "salaries"):
            table = SourceTable.objects.create(source=self.source, table_name=name)
            SourceField.objects.create(table=table, field_name="id", data_type="integer")
            self.tables[name] = table

    def relationship(self, origin, destination, source_field, target_field, constraint, source=None):
        return SourceRelationship.objects.create(
            source=source or self.source,
            from_table=origin, to_table=destination,
            from_field=source_field, to_field=target_field, constraint_name=constraint,
        )

    def metadata(self, source=None, table=None):
        return self.client.get(reverse("reports:ajax_load_related_tables"), {
            "source_id": (source or self.source).pk,
            "table_id": (table or self.tables["employees"]).pk,
        })

    def test_composite_branches_reverse_and_cycle_boundaries(self):
        direct1 = self.relationship("employees", "departments", "dept_id", "id", "dept")
        direct2 = self.relationship("employees", "departments", "dept_region", "region", "dept")
        alternate = self.relationship("employees", "departments", "manager_dept", "id", "manager")
        child1 = self.relationship("departments", "companies", "company_id", "id", "company")
        child2 = self.relationship("departments", "companies", "company_region", "region", "company")
        branch = self.relationship("departments", "regions", "region_id", "id", "region")
        reverse = self.relationship("salaries", "employees", "employee_id", "id", "salary")
        reverse_child = self.relationship("salaries", "companies", "company_id", "id", "salary_company")
        self.relationship("departments", "employees", "head_id", "id", "cycle")
        self.relationship("departments", "departments", "parent_id", "id", "self")
        self.relationship("companies", "regions", "region_id", "id", "third_hop")
        self.relationship("departments", "regions", "other_id", "id", "other_source", self.other)

        response = self.metadata()
        self.assertEqual(response.status_code, 200)
        paths = {item["key"]: item for item in response.json()}
        direct_key = f"{direct1.pk},{direct2.pk}"
        child_key = f"{direct_key}/{child1.pk},{child2.pk}"
        alternate_key = f"{alternate.pk}/{child1.pk},{child2.pk}"
        self.assertEqual(paths[direct_key]["join_pairs"], [
            {"base_field": "dept_id", "related_field": "id"},
            {"base_field": "dept_region", "related_field": "region"},
        ])
        self.assertEqual(paths[child_key]["parent_key"], direct_key)
        self.assertEqual(paths[child_key]["relationship_ids"], [child1.pk, child2.pk])
        self.assertEqual(paths[child_key]["table_id"], self.tables["companies"].pk)
        self.assertEqual(paths[child_key]["fields"], ["id"])
        self.assertEqual(paths[child_key]["path_label"],
                         "public.employees → public.departments → public.companies")
        self.assertIn(alternate_key, paths)
        self.assertIn(f"{direct_key}/{branch.pk}", paths)
        self.assertTrue(paths[str(reverse.pk)]["reverse"])
        self.assertIn(f"{reverse.pk}/{reverse_child.pk}", paths)
        self.assertEqual(paths[str(reverse.pk)]["join_pairs"], [
            {"base_field": "id", "related_field": "employee_id"},
        ])
        self.assertEqual(len([key for key in paths if key.startswith(direct_key + "/")]), 2)
        self.assertTrue(all(key.count("/") <= 1 for key in paths))

    def test_unknown_or_wrong_source_returns_empty_and_login_is_required(self):
        self.assertEqual(self.metadata(source=self.other).json(), [])
        self.assertEqual(self.client.get(reverse("reports:ajax_load_related_tables"), {
            "source_id": self.source.pk, "table_id": "not-an-id",
        }).json(), [])
        self.client.logout()
        self.assertEqual(self.metadata().status_code, 302)

    def test_grouped_path_configuration_survives_edit_and_reload(self):
        direct = self.relationship("employees", "departments", "dept_id", "id", "dept")
        child = self.relationship("departments", "companies", "company_id", "id", "company")
        key = f"{direct.pk}/{child.pk}"
        config = {
            "reportType": "grouped_summary",
            "selectedRelationships": [str(direct.pk), key],
            "selectedColumns": [{
                "field": f"{key}:id", "field_name": "id", "table_key": key,
                "table_id": self.tables["companies"].pk, "table_name": "Company",
                "label": "Companies", "aggregate": "COUNT",
            }],
            "chart": {"type": "bar", "categoryIndex": None, "valueIndex": 0},
            "showTotals": True, "summaryPosition": "bottom",
        }
        report = ReportDefinition.objects.create(
            name="Company summary", source=self.source, base_table=self.tables["employees"],
            config=config, join_config=config["selectedRelationships"],
        )
        url = reverse("reports:report_edit", args=[report.pk])
        response = self.client.post(url, {
            "name": report.name, "source": self.source.pk,
            "base_table": self.tables["employees"].pk, "export_format": "csv",
            "config_json": json.dumps(config),
        })
        self.assertEqual(response.status_code, 302)
        report.refresh_from_db()
        self.assertEqual(report.join_config, config["selectedRelationships"])
        self.assertEqual(report.config["selectedColumns"], config["selectedColumns"])
        self.assertEqual(report.config["chart"], config["chart"])
        self.assertEqual(report.selected_fields, ["id"])
        response = self.client.get(url)
        self.assertContains(response, 'id="report-config-data"')
        self.assertContains(response, key)
        self.assertEqual(response.context["report"].config["selectedColumns"][0]["aggregate"], "COUNT")

    @unittest.skipUnless(
        os.environ.get("REPORTHUB_ISOLATED_REPORT_JOIN_TEST") == "1",
        "Requires a disposable ClickHouse server.",
    )
    def test_two_hop_grouped_query_against_clickhouse(self):
        employees = self.tables["employees"]
        departments = self.tables["departments"]
        companies = self.tables["companies"]
        SourceField.objects.create(table=employees, field_name="salary", data_type="integer")
        SourceField.objects.create(table=companies, field_name="name", data_type="String")
        direct = self.relationship("employees", "departments", "department_id", "id", "department")
        second = self.relationship("departments", "companies", "company_id", "id", "company")
        direct_key = str(direct.pk)
        path = f"{direct_key}/{second.pk}"
        report = ReportDefinition(
            source=self.source, base_table=employees, join_config=[direct_key, path],
            config={"reportType": "grouped_summary"},
        )
        query, headers, _ = build_clickhouse_report_query(report, [
            {"table_key": path, "field_name": "name", "label": "Company"},
            {"table_key": "base", "field_name": "id", "aggregate": "COUNT"},
            {"table_key": "base", "field_name": "salary", "aggregate": "SUM"},
        ])
        client = clickhouse_connect.get_client(
            host=os.environ["REPORTHUB_ISOLATED_CLICKHOUSE_HOST"], port=8123,
            username=os.environ["REPORTHUB_ISOLATED_CLICKHOUSE_USER"],
            password=os.environ["REPORTHUB_ISOLATED_CLICKHOUSE_PASSWORD"],
        )
        try:
            names = [source_table_clickhouse_name(table) for table in (employees, departments, companies)]
            client.command(f"CREATE TABLE `{names[0]}` (id UInt64, department_id UInt64, salary UInt64) ENGINE=Memory")
            client.command(f"CREATE TABLE `{names[1]}` (id UInt64, company_id UInt64) ENGINE=Memory")
            client.command(f"CREATE TABLE `{names[2]}` (id UInt64, name String) ENGINE=Memory")
            client.insert(names[0], [[1, 1, 10], [2, 1, 20], [3, 2, 7], [4, 3, 8]])
            client.insert(names[1], [[1, 1], [2, 2], [3, 99]])
            client.insert(names[2], [[1, "Acme"], [2, "Zen"]])
            rows = client.query(query, settings={"join_use_nulls": 1}).result_rows
            self.assertCountEqual(rows, [("Acme", 2, 30), ("Zen", 1, 7), (None, 1, 8)])
            self.assertEqual(headers, ["Company", "COUNT(id)", "SUM(salary)"])
        finally:
            client.close()


class BuilderJavascriptTests(SimpleTestCase):
    def test_saved_paths_branch_removal_and_fetch_errors(self):
        node = shutil.which("node")
        if not node:
            self.skipTest("Node.js is unavailable")
        version = subprocess.check_output([node, "--version"], text=True).strip()
        flags = ["--harmony-optional-chaining", "--harmony-nullish"] if int(version[1:].split(".")[0]) < 14 else []
        script = r"""
const fs = require('fs'), vm = require('vm'), assert = require('assert');
const path = process.argv[1];
const saved = {
  reportType: 'grouped_summary', selectedRelationships: ['12,13', '12,13/20,21', '30'],
  selectedColumns: [
    {field:'base:id', table_key:'base', table_id:1, field_name:'id', label:'ID', aggregate:''},
    {field:'12,13/20,21:name', table_key:'12,13/20,21', table_id:3, field_name:'name', label:'Company', aggregate:'COUNT'},
    {field:'30:name', table_key:'30', table_id:4, field_name:'name', label:'Other', aggregate:'SUM'}
  ], chart:{type:'bar', categoryIndex:1, valueIndex:2, aggregation:'SUM', title:'chart'}
};
let factory, init;
const base = {value:'1', selectedOptions:[{textContent:'employees'}]};
global.document = {
  addEventListener: (name, fn) => { if (name === 'alpine:init') init = fn; },
  getElementById: () => ({textContent: JSON.stringify(saved)}),
  querySelector: s => s === '#id_source' ? {value:'10'} : s === '#id_base_table' ? base : null
};
global.Alpine = {data: (name, fn) => { factory = fn; }};
vm.runInThisContext(fs.readFileSync(path, 'utf8'));
init();
const builder = factory();
const tables = [
  {key:'12,13', parent_key:null, table_id:2, label:'department', path_label:'employees → department', fields:['id']},
  {key:'12,13/20,21', parent_key:'12,13', table_id:3, label:'company', path_label:'employees → department → company', fields:['name']},
  {key:'30', parent_key:null, table_id:4, label:'other', path_label:'employees → other', fields:['name']},
  {key:'30/20,21', parent_key:'30', table_id:3, label:'company', path_label:'employees → other → company', fields:['name']}
];
let fail = false;
global.fetch = url => Promise.resolve({
  ok: !fail, json: () => Promise.resolve(url.includes('load-columns') ? ['id'] : tables)
});
(async () => {
  await builder.loadColumns('1');
  assert.deepStrictEqual(builder.selectedRelationships, saved.selectedRelationships);
  assert.strictEqual(builder.selectedColumns[1].table_id, 3);
  assert.strictEqual(builder.selectedColumns[1].aggregate, 'COUNT');
  assert.strictEqual(builder.selectedColumns[1].table_name, 'employees → department → company');
  assert.strictEqual(builder.visibleRelatedTables.length, 4);
  assert.strictEqual(builder.hasInvalidRelationships, false);
  builder.toggleRelationship(builder.relatedTables[0]);
  assert.deepStrictEqual(builder.selectedRelationships, ['30']);
  assert.deepStrictEqual(builder.selectedColumns.map(c => c.table_key), ['base', '30']);
  assert.strictEqual(builder.chart.categoryIndex, null);
  assert.strictEqual(builder.chart.valueIndex, 1);
  assert.strictEqual(builder.visibleRelatedTables.length, 3);
  builder.toggleRelationship(builder.relatedTables[3]);
  builder.addField(builder.availableFields.find(f => f.table_key === '30/20,21'));
  assert.strictEqual(builder.selectedColumns[2].table_id, 3);
  assert.strictEqual(builder.selectedColumns[2].table_name, 'employees → other → company');
  const before = JSON.stringify([builder.selectedRelationships, builder.selectedColumns, builder.chart]);
  fail = true;
  await builder.loadColumns('1');
  assert(builder.metadataError);
  assert.strictEqual(JSON.stringify([builder.selectedRelationships, builder.selectedColumns, builder.chart]), before);
  builder.aiDescription = 'Test draft';
  await builder.generateReportDesign();
  assert(builder.aiDesignError);
  assert.strictEqual(JSON.stringify([builder.selectedRelationships, builder.selectedColumns, builder.chart]), before);
  const sync = reportFormSync();
  sync.selectedSource = '10';
  sync.selectedTable = '1';
  await sync.loadTables('10', true);
  assert.strictEqual(sync.selectedTable, '1');
  assert(sync.tableLoadMessage.includes('Could not load tables'));
  fail = false;
  await builder.loadColumns('1');
  assert.strictEqual(builder.metadataError, '');
  assert(builder.availableFields.some(f => f.table_key === '30/20,21'));
  tables.splice(3, 1);
  await builder.loadColumns('1');
  assert(builder.hasInvalidRelationships);
  assert(builder.selectedRelationships.includes('30/20,21'));
  document.getElementById = () => ({textContent: JSON.stringify({
    selectedRelationships:['30'],
    selectedColumns:[{field:'30:name', table_key:'30', field_name:'name', label:'Old', aggregate:'SUM'}]
  })});
  const oldReport = factory();
  await oldReport.loadColumns('1');
  assert.strictEqual(oldReport.selectedColumns[0].table_id, 4);
  assert.strictEqual(oldReport.selectedColumns[0].aggregate, 'SUM');
  assert.deepStrictEqual(oldReport.selectedRelationships, ['30']);
})().catch(error => { console.error(error); process.exitCode = 1; });
"""
        js_path = Path(__file__).parent / "static/reports/js/report.js"
        result = subprocess.run(
            [node, *flags, "-e", script, str(js_path)], text=True, capture_output=True,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
