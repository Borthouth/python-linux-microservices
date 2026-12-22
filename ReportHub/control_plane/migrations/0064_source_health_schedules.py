from django.db import migrations


TASKS = (
    ("Check CDC connector health", "etl.tasks.check_cdc_connector_health"),
    ("Schedule batch source health checks", "etl.tasks.schedule_batch_health_checks"),
)


def create_schedules(apps, schema_editor):
    using = schema_editor.connection.alias
    schedules = apps.get_model("django_celery_beat", "IntervalSchedule").objects.using(using)
    tasks = apps.get_model("django_celery_beat", "PeriodicTask").objects.using(using)
    schedule, _ = schedules.get_or_create(every=5, period="minutes")
    for name, task in TASKS:
        tasks.get_or_create(
            name=name,
            defaults={"task": task, "interval": schedule, "queue": "queue_periodic"},
        )


def remove_schedules(apps, schema_editor):
    tasks = apps.get_model("django_celery_beat", "PeriodicTask").objects.using(
        schema_editor.connection.alias
    )
    for name, task in TASKS:
        tasks.filter(name=name, task=task).delete()


class Migration(migrations.Migration):
    dependencies = [
        ("control_plane", "0063_batchsourcehealth"),
        ("django_celery_beat", "0019_alter_periodictasks_options"),
    ]

    operations = [migrations.RunPython(create_schedules, remove_schedules)]
