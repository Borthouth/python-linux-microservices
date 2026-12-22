from django.db import migrations


def add_permission(apps, schema_editor):
    apps.get_model("operations_plane", "OperationsPermission").objects.using(
        schema_editor.connection.alias
    ).get_or_create(code="view_source_health", defaults={"name": "View source health summary"})


class Migration(migrations.Migration):
    dependencies = [("operations_plane", "0013_remove_legacy_role")]

    operations = [migrations.RunPython(add_permission, migrations.RunPython.noop)]
