from django.db import migrations


PERMISSIONS = [
    ("manage_reports", "Manage reports", "Reports", "Configure reports and their assignments globally; does not grant execution or source access."),
    ("view_all_reports", "View all reports", "Reports", "View report inventory and history globally; does not grant execution or source access."),
    ("run_all_reports", "Run all accessible reports", "Reports", "Run any report whose source is accessible, without adding email recipients."),
    ("cancel_report_runs", "Cancel report runs", "Reports", "Cancel report runs; does not grant report execution or visibility."),
    ("reconcile_report_artifacts", "Reconcile report artifacts", "Reports", "Reconcile report artifacts; does not grant report execution or visibility."),
    ("view_dashboard", "View dashboard", "Dashboard", "Access the Control Plane dashboard."),
    ("view_all_pipeline_runs", "View all pipeline runs", "Dashboard", "View pipeline executions globally."),
    ("view_schedules", "View schedules", "Dashboard", "View schedules."),
    ("manage_schedules", "Manage schedules", "Dashboard", "Configure schedules."),
    ("run_schedules", "Run schedules", "Dashboard", "Run schedules."),
    ("view_accounts", "View accounts", "Governance", "View Control Plane account inventory."),
    ("view_profiles", "View access profiles", "Governance", "View access profile and permission inventories."),
    ("manage_accounts", "Manage accounts and profiles", "Governance", "Manage Control Plane accounts, profiles, and their grants."),
    ("view_audit", "View audit", "Governance", "View the Control Plane audit log."),
    ("view_email_audit", "View email audit", "Governance", "View email delivery audit records."),
    ("retry_email_delivery", "Retry email delivery", "Governance", "Retry email delivery."),
    ("delete_email_audit", "Delete email audit", "Governance", "Delete email delivery audit records."),
    ("view_file_deliveries", "View file deliveries", "Governance", "View file delivery audit records."),
    ("retry_file_delivery", "Retry file delivery", "Governance", "Retry file delivery."),
    ("view_sources", "View sources", "Sources", "View data source configuration."),
    ("manage_sources", "Manage sources", "Sources", "Create and configure data sources."),
    ("run_source_sync", "Run source sync", "Sources", "Run source synchronization."),
    ("view_warehouse", "View warehouse mappings", "Warehouse", "View warehouse field mappings."),
    ("manage_warehouse", "Manage warehouse mappings", "Warehouse", "Configure warehouse field mappings."),
    ("view_pipeline_automations", "View pipeline automations", "ETL", "View global pipeline automation configuration."),
    ("manage_pipeline_automations", "Manage pipeline automations", "ETL", "Configure global pipeline automations, including all-source jobs."),
    ("run_pipeline_automations", "Run pipeline automations", "ETL", "Run global pipeline automations, including all-source jobs."),
    ("view_cdc", "View CDC", "CDC", "View CDC rebuilds and transition status for granted sources."),
    ("run_cdc_rebuild", "Run CDC rebuilds", "CDC", "Start or resume rebuilds for sources with Admin access."),
    ("manage_cdc_transition", "Manage CDC transitions", "CDC", "Operate CDC transition staging."),
    ("view_cdc_cleanup", "View CDC cleanup", "CDC", "View CDC cleanup records for granted sources."),
    ("manage_cdc_cleanup", "Manage CDC cleanup", "CDC", "Operate cleanup for sources with Admin access, subject to all cleanup safeguards."),
    ("view_dlq", "View dead letter queue", "DLQ", "View the dead letter queue globally."),
    ("retry_dlq", "Retry dead letter queue", "DLQ", "Retry dead letter queue entries."),
    ("view_integrations", "View integrations", "Integrations", "View transfer destinations."),
    ("manage_integrations", "Manage integrations", "Integrations", "Configure and test transfer destinations."),
]


def seed_permissions(apps, schema_editor):
    db = schema_editor.connection.alias
    Permission = apps.get_model("control_plane", "ControlPlanePermission")

    for code, name, category, description in PERMISSIONS:
        Permission.objects.using(db).get_or_create(
            code=code, defaults={"name": name, "category": category, "description": description},
        )

class Migration(migrations.Migration):
    dependencies = [
        ("control_plane", "0059_run_report_permission"),
        ("reports", "0016_report_recipient_access"),
    ]

    operations = [migrations.RunPython(seed_permissions)]
