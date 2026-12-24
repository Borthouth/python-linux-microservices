from django.test import TestCase

from control_plane.models import (
    SourceField,
    SourceProfile,
    SourceRelationship,
    SourceTable,
    WarehouseDatasetMapping,
)
from etl.tasks import _batch_required_fields_by_table, _batch_selected_fields
from reports.models import ReportDefinition


class BatchFieldSelectionTests(TestCase):
    def setUp(self):
        self.source = SourceProfile.objects.create(
            name="Batch source", host="example", database_name="bacs", username="reader"
        )
        self.table = SourceTable.objects.create(
            source=self.source, schema_name="bacs", table_name="orders"
        )
        for name, selected in (
            ("id", False),
            ("customer_id", False),
            ("report_field", False),
            ("enabled_field", False),
            ("disabled_field", True),
        ):
            SourceField.objects.create(
                table=self.table, field_name=name, data_type="int", is_selected=selected
            )
        SourceRelationship.objects.create(
            source=self.source,
            from_schema="bacs", from_table="orders", from_field="customer_id",
            to_schema="bacs", to_table="customers", to_field="id",
        )
        ReportDefinition.objects.create(
            name="Orders report", source=self.source, base_table=self.table,
            selected_fields=["report_field"],
        )

    def selected_names(self):
        required = _batch_required_fields_by_table(self.source)
        return {
            field.field_name
            for field in _batch_selected_fields(self.source, self.table, required)
        }

    def mapping(self, field_name, enabled):
        WarehouseDatasetMapping.objects.create(
            source_profile=self.source, table_name=self.table.table_name,
            field_name=field_name, is_enabled=enabled,
        )

    def test_disabled_mappings_exclude_table_even_with_required_fields(self):
        self.mapping("enabled_field", False)
        self.mapping("disabled_field", False)

        self.assertEqual(self.selected_names(), set())

    def test_enabled_mapping_includes_required_relationship_and_report_fields(self):
        self.mapping("enabled_field", True)
        self.mapping("disabled_field", False)

        self.assertEqual(
            self.selected_names(), {"enabled_field", "customer_id", "report_field"}
        )

    def test_without_mappings_legacy_selection_includes_required_fields(self):
        self.assertEqual(
            self.selected_names(), {"disabled_field", "customer_id", "report_field"}
        )
