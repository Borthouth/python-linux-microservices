from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("control_plane", "0067_cdctablerebuild_cutover_command"),
    ]

    operations = [
        migrations.AddField(
            model_name="cdctablerebuild",
            name="snapshot_batch_inflight",
            field=models.BooleanField(default=False),
        ),
        migrations.AddField(
            model_name="cdctablerebuild",
            name="snapshot_batch_id",
            field=models.CharField(blank=True, default="", max_length=64),
        ),
        migrations.AddField(
            model_name="cdctablerebuild",
            name="snapshot_batch_started_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
    ]
