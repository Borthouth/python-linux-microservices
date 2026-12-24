import json
import logging
from django.contrib.auth.decorators import login_required
from django.shortcuts import render, get_object_or_404, redirect
from django.http import JsonResponse
from django.db.models import OuterRef, Subquery
from django.db import transaction
from django.core.paginator import Paginator
from django.core.exceptions import PermissionDenied, ValidationError
from .models import (
    ReportDefinition, 
    SourceTable, 
    SourceField, 
    ReportExecution
)
from .forms import ReportDefinitionForm
from datetime import timedelta
from django.http import Http404, HttpResponseRedirect
from django.conf import settings
from django.db.models import Q
from minio import Minio
from .tasks import execute_report_task
from django.contrib import messages
from django.template.loader import render_to_string
from django.http import HttpResponse
from django.views.decorators.csrf import csrf_exempt
from django.views.decorators.http import require_POST
from django.views.decorators.cache import never_cache
from clickhouse_connect.driver.exceptions import ClickHouseError
from django.db import DatabaseError
from control_plane.access import has_profile_permission, profile_permission_required
from control_plane.models import SourceRelationship
from .query_builder import relationship_groups
from .ai_design import OllamaUnavailable, generate_report_design
from .access import profile_source_grants, report_access_start
from .email_webhooks import handle_email_webhook
from .metadata_views import guard_report_creation, guard_report_mutation
from .charting import build_chart_data
from .chart_preview import preview_source_guard, preview_rows, render_preview
from .query_builder import build_clickhouse_report_query


logger = logging.getLogger(__name__)


class PreviewHasSavedFilters(Exception):
    pass


@login_required
@profile_permission_required("manage_reports")
@require_POST
@never_cache
def chart_preview(request):
    try:
        if int(request.META.get("CONTENT_LENGTH") or 0) > 65536:
            raise ValueError("Preview configuration is too large.")
        payload = json.loads(request.body)
        if not isinstance(payload, dict):
            raise ValueError("Preview configuration must be an object.")
        config = payload.get("config")
        if not isinstance(config, dict):
            raise ValueError("Preview configuration must be an object.")
        if config.get("reportType", "tabular") not in ("tabular", "grouped_summary"):
            raise ValueError("Choose a supported report layout.")
        columns = config.get("selectedColumns")
        relationships = config.get("selectedRelationships")
        if not isinstance(columns, list) or not 1 <= len(columns) <= 50:
            raise ValueError("Select between 1 and 50 report fields.")
        if not isinstance(relationships, list) or len(relationships) > 20:
            raise ValueError("Select at most 20 table relationships.")
        for column in columns:
            if not isinstance(column, dict) or any(
                not isinstance(column.get(key, ""), str) or len(column.get(key, "")) > 255
                for key in ("table_key", "field_name", "field", "label", "aggregate")
            ):
                raise ValueError("A selected report field is invalid.")
        if any(not isinstance(key, str) or len(key) > 255 for key in relationships):
            raise ValueError("A selected relationship is invalid.")
        if any(config.get(key) for key in ("filters", "filterConfig", "filter_config")):
            raise ValueError("Report filters are not supported by this preview.")
        chart = config.get("chart")
        build_chart_data(chart, ["field"] * len(columns), [[1] * len(columns)])
        if not isinstance(chart.get("title", ""), str):
            raise ValueError("The chart title must be text.")
        source_id = int(payload.get("source_id"))
        table_id = int(payload.get("table_id"))
        if not (0 < source_id < 2**63 and 0 < table_id < 2**63):
            raise ValueError("Select a valid source and base table.")
    except (ValueError, TypeError, json.JSONDecodeError, UnicodeDecodeError):
        return JsonResponse({"error": "Invalid preview configuration. Check the selected fields and chart settings."}, status=400)

    account = getattr(request.user, "control_plane_account", None)
    if (
        not account or not account.is_active or account.archived_at
        or not request.user.is_active
        or not profile_source_grants(account).filter(source_id=source_id).exists()
    ):
        raise PermissionDenied

    def make_report():
        table = SourceTable.objects.select_related("source").get(pk=table_id, source_id=source_id)
        report_id = payload.get("report_id")
        if report_id:
            existing = ReportDefinition.objects.get(pk=report_id)
            if existing.filter_config:
                raise PreviewHasSavedFilters
        return ReportDefinition(
            source=table.source, base_table=table, config=config, join_config=relationships,
        )

    try:
        report = make_report()
        build_clickhouse_report_query(report, columns)
        with preview_source_guard(source_id):
            report = make_report()
            headers, rows = preview_rows(report, config)
        result = render_preview(config, headers, rows)
    except (SourceTable.DoesNotExist, ReportDefinition.DoesNotExist, ValidationError):
        return JsonResponse({"error": "The selected source, table, or report is unavailable."}, status=400)
    except PreviewHasSavedFilters:
        return JsonResponse({"error": "Preview is unavailable for reports with saved filters."}, status=400)
    except ValueError:
        return JsonResponse({"error": "Preview cannot be generated with the selected report configuration or chart data."}, status=400)
    except (ClickHouseError, DatabaseError, OSError, RuntimeError):
        logger.exception("Chart preview query or coordination failed")
        return JsonResponse(
            {"error": "Preview could not be completed within the safety limits or the data source is unavailable. Try a simpler report or contact an administrator."},
            status=503,
        )
    return JsonResponse(result)


def can_view_all_reports(user):
    return has_profile_permission(user, "view_all_reports")


@login_required
def report_list(request):
    search_query = request.GET.get('q', '').strip()
    status_filter = request.GET.get('status', '')
    # Only expose artifacts generated after the current report configuration was saved.
    latest_execution = ReportExecution.objects.filter(
        report=OuterRef('pk')
    ).order_by('-created_at')
    downloadable_execution = ReportExecution.objects.filter(
        report=OuterRef('pk'),
        status='completed',
        completed_at__gte=OuterRef('updated_at'),
    ).exclude(file_path__isnull=True).exclude(file_path='').order_by('-completed_at')

    reports = ReportDefinition.objects.annotate(
        latest_status=Subquery(latest_execution.values('status')[:1]),
        latest_execution_pk=Subquery(latest_execution.values('pk')[:1]),
        latest_file_path=Subquery(latest_execution.values('file_path')[:1]),
        latest_run_time=Subquery(latest_execution.values('created_at')[:1]),
        downloadable_execution_pk=Subquery(downloadable_execution.values('pk')[:1]),
        downloadable_file_path=Subquery(downloadable_execution.values('file_path')[:1]),
    ).order_by('-created_at')

    account = getattr(request.user, "control_plane_account", None)
    if not account or not account.is_active or account.archived_at or not request.user.is_active:
        assigned_reports = ReportDefinition.objects.none()
    else:
        assigned_reports = ReportDefinition.objects.filter(
            Q(user_recipients__user=account, user_recipients__created_at__isnull=False) |
            Q(profile_recipients__profile__is_active=True,
              profile_recipients__created_at__isnull=False,
              profile_recipients__profile__memberships__user=account,
              profile_recipients__profile__memberships__created_at__isnull=False)
        ).filter(
            source_id__in=profile_source_grants(account).values("source_id")
        ).distinct()
    if not can_view_all_reports(request.user):
        reports = reports.filter(pk__in=assigned_reports.values("pk"))

    if search_query:
        reports = reports.filter(
            Q(name__icontains=search_query) |
            Q(description__icontains=search_query) |
            Q(source__name__icontains=search_query)
        )
    if status_filter == 'active':
        reports = reports.filter(is_active=True)
    elif status_filter == 'inactive':
        reports = reports.filter(is_active=False)

    page_obj = Paginator(reports, 15).get_page(request.GET.get('page'))
    can_run_reports = has_profile_permission(request.user, "run_reports")
    can_run_all = has_profile_permission(request.user, "run_all_reports")
    runnable_ids = set()
    if can_run_reports:
        runnable_ids = set(assigned_reports.filter(
            pk__in=[report.pk for report in page_obj]
        ).values_list("pk", flat=True))
    if can_run_all and account:
        source_ids = set(profile_source_grants(account).values_list("source_id", flat=True))
        runnable_ids.update(report.pk for report in page_obj if report.source_id in source_ids)
    for report in page_obj:
        report.can_run = report.pk in runnable_ids
    return render(request, 'reports/report_list.html', {
        'reports': page_obj,
        'page_obj': page_obj,
        'search_query': search_query,
        'status_filter': status_filter,
        'can_manage_reports': has_profile_permission(request.user, "manage_reports"),
        'can_view_all_reports': can_view_all_reports(request.user),
        'filter_options': [
            {'value': 'active', 'label': 'Active'},
            {'value': 'inactive', 'label': 'Inactive'},
        ],
    })


@login_required
@profile_permission_required("manage_reports")
@guard_report_creation
@transaction.atomic
def report_create(request):
    if request.method == 'POST':
        form = ReportDefinitionForm(request.POST, user=request.user)
        if form.is_valid():
            report = form.save(commit=False)
            report.created_by = request.user
            report.is_active = True  # Ensure new reports start active by default
            
            # Capture and save the visual builder configuration JSON payload
            config_raw = request.POST.get('config_json')
            if config_raw:
                try:
                    config_data = json.loads(config_raw)
                    report.config = config_data
                    report.join_config = config_data.get('selectedRelationships', [])
                    
                    # Sync active columns into selected_fields for execution tasks
                    active_cols = config_data.get('selectedColumns', [])
                    if active_cols:
                        report.selected_fields = [
                            col.get('field_name') or col['field']
                            for col in active_cols
                        ]
                except json.JSONDecodeError:
                    pass
            config = report.config if isinstance(report.config, dict) else {}
            config['includeAiSummary'] = (
                form.cleaned_data['include_ai_summary']
                and report.export_format in {'pdf', 'xlsx', 'json'}
            )
            report.config = config
                    
            report.save()
            form.save_m2m()
            form.save_recipients(request.user)
            return redirect('reports:report_list')
    else:
        form = ReportDefinitionForm(user=request.user)
    return render(request, 'reports/report_form.html', {'form': form, 'title': 'Create New Report', 'button_text': 'Create Report'})


@login_required
@profile_permission_required("manage_reports")
@guard_report_mutation(post_only=True, may_change_source=True)
@transaction.atomic
def report_edit(request, pk):
    report = get_object_or_404(ReportDefinition, pk=pk)
    previous_active_state = report.is_active

    if request.method == 'POST':
        form = ReportDefinitionForm(request.POST, instance=report, user=request.user)
        if form.is_valid():
            report = form.save(commit=False)
            report.is_active = previous_active_state
            
            config_raw = request.POST.get('config_json')
            if config_raw:
                try:
                    config_data = json.loads(config_raw)
                    report.config = config_data
                    report.join_config = config_data.get('selectedRelationships', [])
                    
                    active_cols = config_data.get('selectedColumns', [])
                    if active_cols:
                        report.selected_fields = [
                            col.get('field_name') or col['field']
                            for col in active_cols
                        ]
                except json.JSONDecodeError:
                    pass
            config = report.config if isinstance(report.config, dict) else {}
            config['includeAiSummary'] = (
                form.cleaned_data['include_ai_summary']
                and report.export_format in {'pdf', 'xlsx', 'json'}
            )
            report.config = config
                    
            report.save()
            form.save_m2m()
            form.save_recipients(request.user)
            return redirect('reports:report_list')
    else:
        form = ReportDefinitionForm(instance=report, user=request.user)
        
    return render(request, 'reports/report_form.html', {
        'form': form, 
        'report': report,
        'title': f'Edit Report: {report.name}', 
        'button_text': 'Update Report'
    })


@login_required
@require_POST
def report_run(request, pk):
    report = get_object_or_404(ReportDefinition, pk=pk)
    can_run_assigned = has_profile_permission(request.user, "run_reports")
    can_run_all = has_profile_permission(request.user, "run_all_reports")
    if not can_run_assigned and not can_run_all:
        raise PermissionDenied
    account = getattr(request.user, "control_plane_account", None)
    has_global_access = (
        can_run_all and account
        and profile_source_grants(account).filter(source_id=report.source_id).exists()
    )
    if not has_global_access and not (can_run_assigned and report_access_start(report, account)):
        raise Http404
    if not report.is_active:
        messages.error(request, "The report must be active before it can be run.")
        return redirect("reports:report_list")

    # Create a pending execution record
    execution = ReportExecution.objects.create(report=report, status='pending')
    
    # Dispatch Celery task asynchronously
    execute_report_task.delay(str(report.id), str(execution.id))
    
    # Redirect to history / list page with a success notice
    messages.info(request, f"Report execution started for '{report.name}'. Check history for status updates.")
    return redirect('reports:report_list')


@login_required
@profile_permission_required("manage_reports")
@guard_report_mutation()
def report_toggle(request, pk):
    report = get_object_or_404(ReportDefinition, pk=pk)
    report.is_active = not report.is_active
    report.save()
    return redirect('reports:report_list')


@login_required
@profile_permission_required("manage_reports")
@guard_report_mutation(post_only=True)
def report_delete(request, pk):
    if request.method == 'POST':
        report = get_object_or_404(ReportDefinition, pk=pk)
        report.delete()
    return redirect('reports:report_list')


@login_required
@profile_permission_required("manage_reports")
def ajax_load_tables(request):
    source_id = request.GET.get('source_id')
    if not source_id:
        return JsonResponse([], safe=False)
    # Fetch tables linked to this specific SourceProfile
    tables = SourceTable.objects.filter(source_id=source_id).values('id', 'table_name')
    return JsonResponse(list(tables), safe=False)


@login_required
@profile_permission_required("manage_reports")
def ajax_load_table_fields(request):
    table_id = request.GET.get('base_table')
    # Fetch fields belonging to the selected table
    fields = SourceField.objects.filter(table_id=table_id) if table_id else []
    return render(request, 'reports/components/field_checkboxes.html', {'fields': fields})


@login_required
@profile_permission_required("manage_reports")
def ajax_load_table_columns(request):
    table_id = request.GET.get('table_id')
    if not table_id:
        return JsonResponse([], safe=False)
    try:
        source_table = SourceTable.objects.get(pk=table_id)
        # Fetch the actual introspected field names from SourceField
        fields = source_table.fields.all().values_list('field_name', flat=True)
        columns = list(fields)
            
        return JsonResponse(columns, safe=False)
    except SourceTable.DoesNotExist:
        return JsonResponse([], safe=False)


@login_required
@profile_permission_required("manage_reports")
def ajax_load_related_tables(request):
    source_id = request.GET.get('source_id')
    table_id = request.GET.get('table_id')
    if not source_id or not table_id:
        return JsonResponse([], safe=False)

    try:
        base_table = SourceTable.objects.get(pk=table_id, source_id=source_id)
    except (SourceTable.DoesNotExist, ValueError, TypeError):
        return JsonResponse([], safe=False)

    groups = relationship_groups(SourceRelationship.objects.filter(source_id=source_id))
    tables = {
        (table.schema_name, table.table_name): table
        for table in SourceTable.objects.filter(source_id=source_id).prefetch_related('fields')
    }
    base_identity = (base_table.schema_name, base_table.table_name)
    base_label = f"{base_table.schema_name}.{base_table.table_name}"

    result = []
    for group in groups:
        first = group[0]
        from_identity = (first.from_schema, first.from_table)
        to_identity = (first.to_schema, first.to_table)
        from_is_base = from_identity == base_identity
        if not from_is_base and to_identity != base_identity:
            continue
        related_schema = first.to_schema if from_is_base else first.from_schema
        related_name = first.to_table if from_is_base else first.from_table
        related_identity = (related_schema, related_name)
        related_table = tables.get(related_identity)
        if related_table is None:
            continue

        relationship_ids = sorted(item.pk for item in group)
        key = ','.join(str(item) for item in relationship_ids)
        related_label = f"{related_schema}.{related_name}"
        pairs = [
            {
                'base_field': item.from_field if from_is_base else item.to_field,
                'related_field': item.to_field if from_is_base else item.from_field,
            }
            for item in group
        ]
        result.append({
            'key': key,
            'relationship_ids': relationship_ids,
            'parent_key': None,
            'table_id': related_table.pk,
            'table_name': related_table.table_name,
            'schema_name': related_table.schema_name,
            'label': related_label,
            'path_label': f"{base_label} → {related_label}",
            'reverse': not from_is_base,
            'join_pairs': pairs,
            'fields': [field.field_name for field in related_table.fields.all()],
        })

        if related_identity == base_identity:
            continue
        for child_group in groups:
            child = child_group[0]
            if (child.from_schema, child.from_table) != related_identity:
                continue
            target_identity = (child.to_schema, child.to_table)
            if target_identity in (base_identity, related_identity):
                continue
            target_table = tables.get(target_identity)
            if target_table is None:
                continue
            child_ids = sorted(item.pk for item in child_group)
            target_label = f"{child.to_schema}.{child.to_table}"
            result.append({
                'key': f"{key}/" + ','.join(str(item) for item in child_ids),
                'parent_key': key,
                'relationship_ids': child_ids,
                'table_id': target_table.pk,
                'table_name': target_table.table_name,
                'schema_name': target_table.schema_name,
                'label': target_label,
                'path_label': f"{base_label} → {related_label} → {target_label}",
                'reverse': False,
                'join_pairs': [
                    {'base_field': item.from_field, 'related_field': item.to_field}
                    for item in child_group
                ],
                'fields': [field.field_name for field in target_table.fields.all()],
            })

    return JsonResponse(result, safe=False)


@login_required
@profile_permission_required("manage_reports")
@require_POST
def ai_report_design(request):
    try:
        payload = json.loads(request.body)
    except (json.JSONDecodeError, UnicodeDecodeError):
        return JsonResponse({"error": "The request body must be valid JSON."}, status=400)
    if not isinstance(payload, dict):
        return JsonResponse({"error": "The request body must be a JSON object."}, status=400)

    description = payload.get("description")
    if not isinstance(description, str) or not description.strip():
        return JsonResponse({"error": "Describe the report you want to create."}, status=400)
    if len(description) > 2000:
        return JsonResponse({"error": "Keep the report description under 2,000 characters."}, status=400)

    try:
        base_table = SourceTable.objects.get(
            pk=payload.get("table_id"),
            source_id=payload.get("source_id"),
        )
    except (SourceTable.DoesNotExist, ValueError, TypeError):
        return JsonResponse({"error": "Select a valid data source and base table first."}, status=400)

    base_label = f"{base_table.schema_name}.{base_table.table_name}"
    schema = {
        "base_table": {
            "table_id": base_table.pk,
            "label": base_label,
            "fields": [
                {"name": field.field_name, "type": field.data_type}
                for field in base_table.fields.order_by("field_name")
            ],
        },
        "related_tables": [],
    }

    relationships = SourceRelationship.objects.filter(source_id=base_table.source_id).filter(
        Q(from_schema=base_table.schema_name, from_table=base_table.table_name)
        | Q(to_schema=base_table.schema_name, to_table=base_table.table_name)
    )
    for group in relationship_groups(relationships):
        first = group[0]
        from_is_base = (
            first.from_schema == base_table.schema_name
            and first.from_table == base_table.table_name
        )
        related_schema = first.to_schema if from_is_base else first.from_schema
        related_name = first.to_table if from_is_base else first.from_table
        related_table = SourceTable.objects.filter(
            source_id=base_table.source_id,
            schema_name=related_schema,
            table_name=related_name,
        ).first()
        if related_table is None:
            continue
        relationship_ids = sorted(item.pk for item in group)
        schema["related_tables"].append({
            "key": ",".join(str(item) for item in relationship_ids),
            "table_id": related_table.pk,
            "label": f"{related_table.schema_name}.{related_table.table_name}",
            "join_pairs": [
                {
                    "base_field": item.from_field if from_is_base else item.to_field,
                    "related_field": item.to_field if from_is_base else item.from_field,
                }
                for item in group
            ],
            "fields": [
                {"name": field.field_name, "type": field.data_type}
                for field in related_table.fields.order_by("field_name")
            ],
        })

    try:
        config = generate_report_design(description.strip(), schema)
    except OllamaUnavailable:
        return JsonResponse(
            {"error": "The local AI service is unavailable. Check that Ollama is running and the configured model is installed."},
            status=503,
        )
    except ValueError:
        logger.exception("AI report design generation or validation failed")
        return JsonResponse(
            {"error": "The AI returned an invalid report configuration. Please try again."},
            status=422,
        )
    return JsonResponse({"config": config})


@login_required
def report_history(request, pk):
    report = get_object_or_404(ReportDefinition, pk=pk)
    search_query = request.GET.get('q', '').strip()
    status_filter = request.GET.get('status', '')
    executions = report.executions.prefetch_related("file_deliveries").order_by('-created_at')
    if not can_view_all_reports(request.user):
        start = report_access_start(report, getattr(request.user, "control_plane_account", None))
        if not start:
            raise Http404
        executions = executions.filter(created_at__gte=start)
    if search_query:
        search = Q(status__icontains=search_query)
        if can_view_all_reports(request.user):
            search |= Q(file_path__icontains=search_query)
        executions = executions.filter(search)
    if status_filter in dict(ReportExecution.STATUS_CHOICES):
        executions = executions.filter(status=status_filter)
    page_obj = Paginator(executions, 20).get_page(request.GET.get('page'))
    return render(request, 'reports/report_history.html', {
        'report': report,
        'executions': page_obj,
        'page_obj': page_obj,
        'search_query': search_query,
        'status_filter': status_filter,
        'can_view_all_reports': can_view_all_reports(request.user),
        'filter_options': [
            {'value': value, 'label': label}
            for value, label in ReportExecution.STATUS_CHOICES
        ],
    })


def get_minio_client():
    # Pulls your Minio endpoint and credentials from Django settings
    endpoint = getattr(settings, 'MINIO_STORAGE_ENDPOINT', 'minio:9000')
    if endpoint.startswith('http://'):
        endpoint = endpoint[7:]
    elif endpoint.startswith('https://'):
        endpoint = endpoint[8:]
        
    return Minio(
        endpoint,
        access_key=getattr(settings, 'MINIO_STORAGE_ACCESS_KEY', ''),
        secret_key=getattr(settings, 'MINIO_STORAGE_SECRET_KEY', ''),
        secure=getattr(settings, 'MINIO_STORAGE_USE_HTTPS', False)
    )


def get_internal_minio_client():
    endpoint = getattr(settings, 'AWS_S3_ENDPOINT_URL', 'http://minio:9000')
    if endpoint.startswith('http://'):
        endpoint = endpoint[7:]
    elif endpoint.startswith('https://'):
        endpoint = endpoint[8:]
        
    return Minio(
        endpoint,
        access_key=getattr(settings, 'AWS_ACCESS_KEY_ID', 'minioadmin'),
        secret_key=getattr(settings, 'AWS_SECRET_ACCESS_KEY', 'minioadminpassword'),
        secure=False
    )


@login_required
def report_download(request, execution_pk):
    execution = get_object_or_404(ReportExecution.objects.select_related("report"), pk=execution_pk)
    if not can_view_all_reports(request.user):
        start = report_access_start(execution.report, getattr(request.user, "control_plane_account", None))
        if not start or not execution.created_at or execution.created_at < start or execution.status != "completed":
            raise Http404
    
    if not execution.file_path:
        raise Http404("Report file path not found.")
        
    bucket_name = getattr(settings, 'AWS_STORAGE_BUCKET_NAME', 'reporthub-reports')
    
    try:
        client = get_internal_minio_client()
        
        if not client.bucket_exists(bucket_name):
            client.make_bucket(bucket_name)
            
        response_obj = client.get_object(bucket_name, execution.file_path)
        file_data = response_obj.read()
        response_obj.close()
        response_obj.release_conn()
        
        filename = execution.file_path.split('/')[-1]
        response = HttpResponse(file_data, content_type='application/octet-stream')
        response['Content-Disposition'] = f'attachment; filename="{filename}"'
        return response
        
    except Exception as e:
        try:
            objects = client.list_objects(bucket_name, recursive=True)
            existing_keys = [obj.object_name for obj in objects]
            print(f"DEBUG - Requested file_path: {execution.file_path}")
            print(f"DEBUG - Existing objects in bucket: {existing_keys}")
        except Exception as list_err:
            print(f"DEBUG - Could not list bucket objects: {list_err}")

        messages.error(request, f"Failed to download report artifact (File not found in storage): {str(e)}")
        return redirect('reports:report_list')


@login_required
@profile_permission_required("view_all_reports")
def report_status(request, pk):
    report = get_object_or_404(ReportDefinition, pk=pk)
    
    latest_exec = report.executions.order_by('-created_at').first()
    
    status = latest_exec.status if latest_exec else 'PENDING'
    timestamp = latest_exec.completed_at or latest_exec.created_at if latest_exec else None
    error_msg = getattr(latest_exec, 'error_message', None) if latest_exec else None

    if status in ['SUCCESS', 'completed']:
        session_key = f'report_msg_shown_{report.pk}_{timestamp}'
        if not request.session.get(session_key):
            messages.success(request, f"Process complete for '{report.name}'! Artifact generated successfully.")
            request.session[session_key] = True
            
        response = render(request, 'control_plane/components/celery_status.html', {
            'component_id': f'report-status-{report.pk}',
            'status': status,
            'timestamp': timestamp,
            'poll_url': f"/reports/{report.pk}/status/"
        })
        response['HX-Refresh'] = 'true'
        return response

    if status in ['FAILED', 'failed']:
        fail_key = f'report_fail_shown_{report.pk}_{timestamp}'
        if not request.session.get(fail_key):
            messages.error(request, f"Report execution failed for '{report.name}': {error_msg}")
            request.session[fail_key] = True
            
        response = render(request, 'control_plane/components/celery_status.html', {
            'component_id': f'report-status-{report.pk}',
            'status': status,
            'timestamp': timestamp,
            'error_message': error_msg,
            'poll_url': f"/reports/{report.pk}/status/"
        })
        response['HX-Refresh'] = 'true'
        return response

    return render(request, 'control_plane/components/celery_status.html', {
        'component_id': f'report-status-{report.pk}',
        'status': status,
        'timestamp': timestamp,
        'poll_url': f"/reports/{report.pk}/status/",
        'poll_pending': latest_exec is not None,
    })


@csrf_exempt
def email_webhook_receiver(view_request):
    return handle_email_webhook(view_request)