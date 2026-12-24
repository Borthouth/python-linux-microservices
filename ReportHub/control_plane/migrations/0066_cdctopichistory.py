from django.db import migrations, models


class Migration(migrations.Migration):

    dependencies = [
        ("control_plane", "0065_userwidgetpreference_show_tip"),
    ]

    operations = [
        migrations.CreateModel(
            name="CdcTopicHistory",
            fields=[
                (
                    "id",
                    models.BigAutoField(
                        auto_created=True,
                        primary_key=True,
                        serialize=False,
                        verbose_name="ID",
                    ),
                ),
                ("topic_name", models.CharField(max_length=249, unique=True)),
                ("generation_key", models.CharField(max_length=255)),
                ("cluster_id", models.CharField(max_length=255)),
                ("topic_id", models.CharField(max_length=64)),
                ("partition_ids", models.JSONField(default=list)),
                ("created_at", models.DateTimeField(auto_now_add=True)),
            ],
        ),
    ]
