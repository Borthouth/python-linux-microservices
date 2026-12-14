from django.db import migrations


def add_permission(apps, schema_editor):
    permission = apps.get_model("control_plane", "ControlPlanePermission")
    permission.objects.using(schema_editor.connection.alias).create(
        code="run_reports",
        name="Run assigned reports",
        category="Reports",
        description=(
            "Run reports assigned to the user or an active profile when the "
            "user also has profile access to the report's source. Configured "
            "deliveries are triggered."
        ),
    )


class Migration(migrations.Migration):
    dependencies = [
        ("control_plane", "0058_remove_historicaltrackeduser_history_user_and_more"),
    ]

    operations = [migrations.RunPython(add_permission, migrations.RunPython.noop)]
