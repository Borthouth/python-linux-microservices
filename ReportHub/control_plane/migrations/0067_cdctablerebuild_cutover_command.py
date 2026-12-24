from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("control_plane", "0066_cdctopichistory"),
    ]

    operations = [
        migrations.AddField(
            model_name="cdctablerebuild",
            name="cutover_command_inflight",
            field=models.BooleanField(default=False),
        ),
        migrations.AddField(
            model_name="cdctablerebuild",
            name="cutover_command_id",
            field=models.CharField(blank=True, default="", max_length=64),
        ),
        migrations.AddField(
            model_name="cdctablerebuild",
            name="cutover_command_started_at",
            field=models.DateTimeField(blank=True, null=True),
        ),
    ]
