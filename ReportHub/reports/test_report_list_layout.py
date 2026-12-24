import re
from types import SimpleNamespace
from uuid import UUID

from django.template.loader import render_to_string
from django.test import SimpleTestCase
from django.urls import reverse


class ReportListLayoutTests(SimpleTestCase):
    def render_list(self, reports, **context):
        return render_to_string(
            "reports/components/report_list_content.html",
            {
                "page_obj": reports,
                "filter_options": [
                    {"value": "active", "label": "Active"},
                    {"value": "inactive", "label": "Inactive"},
                ],
                **context,
            },
        )

    def report(self, pk, active):
        return SimpleNamespace(
            pk=UUID(int=pk),
            name=f"Report {pk}",
            description=f"Description {pk}",
            is_active=active,
            source=SimpleNamespace(name="Example source"),
            base_table=SimpleNamespace(table_name="example_table"),
            export_format="pdf",
            can_run=True,
        )

    def test_status_appears_with_name_and_actions_remain_available(self):
        inactive = self.report(2, False)
        inactive.name = "DEMO ONLY - Artifact reconciliation"
        html = self.render_list(
            [self.report(1, True), inactive],
            can_manage_reports=True,
            can_view_all_reports=True,
            status_filter="inactive",
        )
        self.assertNotRegex(html, r"<th[^>]*>\s*Status\s*</th>")
        rows = re.findall(r"<tr class=\"hover:.*?</tr>", html, re.DOTALL)
        self.assertEqual(len(rows), 2)
        for row, name, color, badge_classes, status in (
            (rows[0], "Report 1", "text-white", "bg-emerald-500/10 border border-emerald-500/20 text-emerald-400", "Active"),
            (rows[1], inactive.name, "text-red-300", "bg-red-500/10 border border-red-500/20 text-red-400", "Deactivated"),
        ):
            cells = re.findall(r"<td\b.*?</td>", row, re.DOTALL)
            self.assertEqual(len(cells), 5)
            self.assertRegex(
                cells[0],
                rf'<span class="[^"]*font-medium {color}">{re.escape(name)}</span>'
                rf'\s*<span class="[^"]*{re.escape(badge_classes)}[^"]*">{status}</span>',
            )
            self.assertIn("History", cells[-1])
            self.assertIn("Edit", cells[-1])
        self.assertIn("Description 1", rows[0])
        self.assertIn("Description 2", rows[1])
        self.assertIn(reverse("reports:report_run", args=[UUID(int=1)]), rows[0])
        self.assertIn("Deactivate", rows[0])
        self.assertIn("disabled", rows[1])
        self.assertIn("Activate", rows[1])
        self.assertRegex(html, r'<option value="inactive"\s+selected')

    def test_restricted_and_empty_views(self):
        html = self.render_list([self.report(1, True)])
        self.assertNotIn(reverse("reports:report_edit", args=[UUID(int=1)]), html)
        self.assertIn("See history", html)
        self.assertIn("History", html)

        html = self.render_list([], status_filter="inactive")
        self.assertIn('colspan="5"', html)
        self.assertIn("No reports match your search and status.", html)
