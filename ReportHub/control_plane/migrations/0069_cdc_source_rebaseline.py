import django.db.models.deletion
from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("control_plane", "0068_cdctablerebuild_snapshot_batch_fence"),
    ]

    operations = [
        migrations.CreateModel(
            name="CdcSourceRebaseline",
            fields=[
                ("id", models.BigAutoField(auto_created=True, primary_key=True, serialize=False, verbose_name="ID")),
                ("status", models.CharField(choices=[("QUEUED", "Queued"), ("RUNNING", "Running"), ("BLOCKED", "Blocked"), ("FAILED", "Failed"), ("SUCCEEDED", "Succeeded")], max_length=16)),
                ("table_ids", models.JSONField(blank=True, default=list)),
                ("next_table_index", models.PositiveIntegerField(default=0)),
                ("task_id", models.CharField(blank=True, default="", max_length=255)),
                ("legacy_ingestion_drained", models.BooleanField(default=False)),
                ("last_error", models.TextField(blank=True, default="")),
                ("started_at", models.DateTimeField(blank=True, null=True)),
                ("completed_at", models.DateTimeField(blank=True, null=True)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
                ("updated_at", models.DateTimeField(auto_now=True)),
                ("current_rebuild", models.ForeignKey(blank=True, null=True, on_delete=django.db.models.deletion.SET_NULL, related_name="source_rebaselines", to="control_plane.cdctablerebuild")),
                ("source", models.ForeignKey(on_delete=django.db.models.deletion.CASCADE, related_name="cdc_source_rebaselines", to="control_plane.sourceprofile")),
            ],
        ),
        migrations.AddConstraint(
            model_name="cdcsourcerebaseline",
            constraint=models.UniqueConstraint(condition=models.Q(("status__in", ["QUEUED", "RUNNING", "BLOCKED"])), fields=("source",), name="uniq_active_cdc_source_rebaseline"),
        ),
    ]
