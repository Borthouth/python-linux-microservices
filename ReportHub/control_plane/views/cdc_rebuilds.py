import logging
from uuid import uuid4

from celery import current_app
from django.conf import settings
from django.contrib import messages
from django.contrib.auth.decorators import login_required
from django.core.paginator import Paginator
from django.db import transaction
from django.db.models import OuterRef, Q, Subquery
from django.shortcuts import get_object_or_404, redirect, render
from django.urls import reverse
from django.utils import timezone
from django.views.decorators.http import require_http_methods, require_POST

from control_plane.breadcrumbs import get_breadcrumbs_for_request
from control_plane.access import authorized_source_ids, has_profile_permission, profile_permission_required
from control_plane.models import (
    CdcSourceExternalOperation,
    CdcTableRebuild,
    CdcSourceRebaseline,
    CdcToBatchTransition,
    DbChoice,
    IngestionMode,
    Role,
    SourceProfile,
    SourceTable,
)
from etl import cdc_rebaseline_gate
from etl.tasks import (
    create_cdc_table_rebuild_record,
    rebuild_cdc_table_task,
)


logger = logging.getLogger(__name__)
ACTIVE_REBUILD_STATUSES = (
    CdcTableRebuild.Status.SNAPSHOTTING,
    CdcTableRebuild.Status.CUTOVER_PENDING,
)
ACTIVE_TRANSITION_STATUSES = (
    CdcToBatchTransition.Status.PREPARING,
    CdcToBatchTransition.Status.CUTOVER_PENDING,
)


def _visible_rebuilds(user):
    rebuilds = CdcTableRebuild.objects.select_related(
        "source_table__source"
    ).order_by("-updated_at", "-pk")
    return rebuilds.filter(
        source_table__source_id__in=authorized_source_ids(user),
    )


def _visible_sources(user):
    sources = SourceProfile.objects.all()
    return sources.filter(pk__in=authorized_source_ids(user))


def _visible_rebuild_tables(user):
    return SourceTable.objects.select_related("source").filter(
        source__in=_visible_sources(user),
    ).filter(
        Q(cdc_managed=True) | Q(cdc_rebuilds__isnull=False),
    ).distinct()


def _return_url(request, table):
    location = request.POST.get("return_to", "") if request.method == "POST" else request.GET.get("return_to", "")
    if location == "tables":
        return reverse("control_plane:cdc_rebuild_source_tables", args=[table.source_id])
    if location == "history":
        return reverse("control_plane:cdc_rebuild_table_history", args=[table.pk])
    return reverse("control_plane:cdc_rebuild_list")


def _can_resume_rebuild(user, source_id):
    return has_profile_permission(user, "run_cdc_rebuild") and source_id in authorized_source_ids(
        user, role=Role.ADMIN,
    )


def _manageable_source_tables(user):
    tables = SourceTable.objects.select_related("source")
    if not has_profile_permission(user, "run_cdc_rebuild"):
        return tables.none()
    return tables.filter(
        source_id__in=authorized_source_ids(user, role=Role.ADMIN),
    )


def _manageable_sources(user):
    sources = SourceProfile.objects.all()
    if not has_profile_permission(user, "run_cdc_rebuild"):
        return sources.none()
    return sources.filter(pk__in=authorized_source_ids(user, role=Role.ADMIN))


def _source_rebaseline_block_reason(source):
    if source.ingestion_mode != IngestionMode.CDC:
        return "A source-wide CDC rebaseline requires a source in CDC mode."
    if not source.is_active:
        return "The source must be active before it can be rebaselined."
    if source.db_type == DbChoice.MONGODB:
        return "Source-wide CDC rebaseline is not supported for MongoDB."

    managed_tables = SourceTable.objects.filter(source_id=source.pk, cdc_managed=True)
    eligible_tables = managed_tables.exclude(primary_key_fields=[])
    if not eligible_tables.exists():
        return (
            "The source has no CDC-managed relational tables with discovered primary keys. "
            "Keyless tables remain on the batch path."
        )
    try:
        cdc_rebaseline_gate.require_deployment_fence()
    except cdc_rebaseline_gate.CdcSourceRebaselineDeploymentFenceUnavailable as error:
        return str(error)
    if not getattr(settings, "CDC_EXTERNAL_OPERATION_TRACKING", False):
        return (
            "Enable CDC external-operation tracking before starting a source-wide rebaseline."
        )
    if CdcSourceExternalOperation.objects.filter(source_id=source.pk).exists():
        return "CDC external work is active or has an uncertain outcome for this source."
    if CdcTableRebuild.objects.filter(
        source_table__source_id=source.pk,
        status__in=ACTIVE_REBUILD_STATUSES,
    ).exists():
        return "A CDC table rebuild is already in progress or pending cutover for this source."
    if CdcToBatchTransition.objects.filter(
        source_id=source.pk,
        status__in=ACTIVE_TRANSITION_STATUSES,
    ).exists():
        return "A CDC-to-batch transition is active for this source."
    if CdcSourceRebaseline.objects.filter(
        source_id=source.pk,
        status__in=(
            CdcSourceRebaseline.Status.QUEUED,
            CdcSourceRebaseline.Status.RUNNING,
            CdcSourceRebaseline.Status.BLOCKED,
        ),
    ).exists():
        return "A source-wide CDC rebaseline is already queued or active for this source."
    return ""


def _queue_source_rebaseline(run_pk, source_pk, task_id, request):
    try:
        cdc_rebaseline_gate.require_deployment_fence()
    except cdc_rebaseline_gate.CdcSourceRebaselineDeploymentFenceUnavailable as error:
        CdcSourceRebaseline.objects.filter(
            pk=run_pk,
            source_id=source_pk,
            status=CdcSourceRebaseline.Status.QUEUED,
            task_id=task_id,
        ).update(
            status=CdcSourceRebaseline.Status.BLOCKED,
            last_error=str(error),
            completed_at=timezone.now(),
            updated_at=timezone.now(),
        )
        messages.error(request, str(error))
        return
    try:
        current_app.send_task(
            "etl.tasks.rebaseline_cdc_source_task",
            args=[run_pk],
            task_id=task_id,
            queue="queue_cdc",
        )
    except Exception:
        logger.exception(
            "Could not queue source-wide CDC rebaseline %s for source %s.",
            run_pk,
            source_pk,
        )
        CdcSourceRebaseline.objects.filter(
            pk=run_pk,
            status=CdcSourceRebaseline.Status.QUEUED,
            task_id=task_id,
        ).update(
            status=CdcSourceRebaseline.Status.BLOCKED,
            last_error=(
                "The source-wide CDC rebaseline task's delivery is uncertain; "
                "review worker and broker state before recovery."
            ),
            completed_at=timezone.now(),
            updated_at=timezone.now(),
        )
        messages.error(
            request,
            "Source-wide CDC rebaseline task delivery is uncertain. Check the run status and worker logs.",
        )
    else:
        messages.success(request, "Source-wide CDC rebaseline queued.")


def _startable_source_tables(user, query):
    tables = _manageable_source_tables(user).filter(
        source__ingestion_mode=IngestionMode.CDC,
        source__is_active=True,
        cdc_managed=True,
    ).exclude(
        source__db_type=DbChoice.MONGODB,
    ).exclude(
        primary_key_fields=[],
    ).exclude(
        cdc_rebuilds__status__in=ACTIVE_REBUILD_STATUSES,
    ).exclude(
        source__cdc_to_batch_transitions__status__in=ACTIVE_TRANSITION_STATUSES,
    )
    if query:
        tables = tables.filter(
            Q(source__name__icontains=query)
            | Q(schema_name__icontains=query)
            | Q(table_name__icontains=query)
        )
    return tables.select_related("source").order_by(
        "source__name",
        "schema_name",
        "table_name",
    ).distinct()


def _rebuild_start_block_reason(table):
    source = table.source
    if source.ingestion_mode != IngestionMode.CDC:
        return "CDC table rebuilds require a source in CDC mode."
    if not source.is_active:
        return "The source must be active before a CDC table can be rebuilt."
    if source.db_type == DbChoice.MONGODB:
        return "CDC table rebuilds are not supported for MongoDB."
    if not table.cdc_managed or not table.primary_key_fields:
        return "A CDC rebuild requires a CDC-managed table with a discovered primary key."
    if CdcTableRebuild.objects.filter(
        source_table=table,
        status__in=ACTIVE_REBUILD_STATUSES,
    ).exists():
        return "A rebuild for this table is already in progress or pending cutover."
    if CdcToBatchTransition.objects.filter(
        source_id=source.pk,
        status__in=ACTIVE_TRANSITION_STATUSES,
    ).exists():
        return "A CDC-to-batch transition is active for this source."
    if CdcSourceRebaseline.objects.filter(
        source_id=source.pk,
        status__in=[
            CdcSourceRebaseline.Status.QUEUED,
            CdcSourceRebaseline.Status.RUNNING,
            CdcSourceRebaseline.Status.BLOCKED,
        ],
    ).exists():
        return "A source-wide CDC rebaseline is active for this source."
    return ""


@login_required
@profile_permission_required("view_cdc")
def cdc_rebuild_list_view(request):
    query = request.GET.get("q", "").strip()
    status_filter = request.GET.get("status", "")
    sources = _visible_sources(request.user).filter(
        Q(tables__cdc_managed=True) | Q(tables__cdc_rebuilds__isnull=False),
    )
    if query:
        sources = sources.filter(
            Q(name__icontains=query)
            | Q(db_type__icontains=query)
            | Q(host__icontains=query)
            | Q(database_name__icontains=query)
        )
    if status_filter == "active":
        sources = sources.filter(is_active=True)
    elif status_filter == "inactive":
        sources = sources.filter(is_active=False)
    page_obj = Paginator(sources.distinct().order_by("name", "pk"), 20).get_page(
        request.GET.get("page")
    )
    return render(request, "control_plane/cdc_rebuilds.html", {
        "view_level": "sources",
        "page_obj": page_obj,
        "search_query": query,
        "status_filter": status_filter,
        "filter_options": [
            {"value": "active", "label": "Active"},
            {"value": "inactive", "label": "Inactive"},
        ],
    })


@login_required
@profile_permission_required("view_cdc")
def cdc_rebuild_source_tables_view(request, source_pk):
    source = get_object_or_404(_visible_sources(request.user), pk=source_pk)
    query = request.GET.get("q", "").strip()
    tables = _visible_rebuild_tables(request.user).filter(source=source)
    if query:
        tables = tables.filter(Q(schema_name__icontains=query) | Q(table_name__icontains=query))
    latest = CdcTableRebuild.objects.filter(source_table_id=OuterRef("pk")).order_by(
        "-created_at", "-pk",
    )
    tables = tables.annotate(latest_rebuild_id=Subquery(latest.values("pk")[:1])).order_by(
        "schema_name", "table_name", "pk",
    )
    page_obj = Paginator(tables, 20).get_page(request.GET.get("page"))
    page_tables = list(page_obj)
    latest_by_id = CdcTableRebuild.objects.in_bulk(
        [table.latest_rebuild_id for table in page_tables if table.latest_rebuild_id]
    )
    startable_ids = set(
        _startable_source_tables(request.user, "").filter(
            pk__in=[table.pk for table in page_tables],
        ).values_list("pk", flat=True)
    )
    for table in page_tables:
        table.latest_rebuild = latest_by_id.get(table.latest_rebuild_id)
        table.can_start_rebuild = table.pk in startable_ids
    can_manage_rebaseline_source = (
        has_profile_permission(request.user, "run_cdc_rebuild")
        and source.pk in authorized_source_ids(request.user, role=Role.ADMIN)
    )
    rebaseline_block_reason = (
        _source_rebaseline_block_reason(source) if can_manage_rebaseline_source else ""
    )
    can_rebaseline_source = can_manage_rebaseline_source and not rebaseline_block_reason
    latest_rebaseline = CdcSourceRebaseline.objects.filter(source=source).order_by(
        "-created_at", "-pk",
    ).first()
    return render(request, "control_plane/cdc_rebuilds.html", {
        "view_level": "tables",
        "source": source,
        "page_obj": page_obj,
        "search_query": query,
        "can_rebaseline_source": can_rebaseline_source,
        "rebaseline_block_reason": rebaseline_block_reason,
        "latest_rebaseline": latest_rebaseline,
    })


@login_required
@profile_permission_required("view_cdc")
def cdc_rebuild_table_history_view(request, source_table_pk):
    table = get_object_or_404(_visible_rebuild_tables(request.user), pk=source_table_pk)
    breadcrumbs = get_breadcrumbs_for_request(request)
    breadcrumbs.insert(-1, {
        "name": "Tables",
        "url": reverse("control_plane:cdc_rebuild_source_tables", args=[table.source_id]),
    })
    rebuilds = _visible_rebuilds(request.user).filter(source_table=table).order_by(
        "-created_at", "-pk",
    )
    query = request.GET.get("q", "").strip()
    status_filter = request.GET.get("status", "")
    if query:
        rebuilds = rebuilds.filter(
            Q(source_table__source__name__icontains=query)
            | Q(source_table__schema_name__icontains=query)
            | Q(source_table__table_name__icontains=query)
            | Q(status__icontains=query)
            | Q(last_error__icontains=query)
        )
    if status_filter:
        rebuilds = rebuilds.filter(status=status_filter)
    page_obj = Paginator(rebuilds, 20).get_page(request.GET.get("page"))
    return render(request, "control_plane/cdc_rebuilds.html", {
        "view_level": "history",
        "source_table": table,
        "page_obj": page_obj,
        "search_query": query,
        "status_filter": status_filter,
        "filter_options": [
            {"value": value, "label": label}
            for value, label in CdcTableRebuild.Status.choices
        ],
        "can_resume": _can_resume_rebuild(request.user, table.source_id),
        "breadcrumbs": breadcrumbs,
    })


@login_required
@profile_permission_required("run_cdc_rebuild")
@require_http_methods(["GET", "POST"])
def cdc_rebuild_start_view(request, source_table_pk):
    tables = _manageable_source_tables(request.user)
    table = get_object_or_404(tables, pk=source_table_pk)

    if request.method == "GET":
        block_reason = _rebuild_start_block_reason(table)
        if block_reason:
            messages.error(request, block_reason)
            return redirect(_return_url(request, table))
        return render(
            request,
            "control_plane/cdc_rebuild_confirm.html",
            {
                "source_table": table,
                "return_to": request.GET.get("return_to", ""),
                "cancel_url": _return_url(request, table),
            },
        )

    if request.POST.get("confirm") != "yes":
        messages.error(request, "Confirm the CDC table rebuild before submitting it.")
        return redirect(_return_url(request, table))

    queue_error = False
    with transaction.atomic():
        source = get_object_or_404(
            SourceProfile.objects.select_for_update(),
            pk=table.source_id,
        )
        table = get_object_or_404(_manageable_source_tables(request.user), pk=source_table_pk)
        if table.source_id != source.pk:
            block_reason = "The source table changed while the rebuild was being confirmed."
        else:
            table.source = source
            block_reason = _rebuild_start_block_reason(table)
            if not block_reason:
                rebuild = create_cdc_table_rebuild_record(table)
                try:
                    rebuild_cdc_table_task.apply_async(
                        args=[table.pk, rebuild.pk],
                        queue="queue_cdc",
                    )
                except Exception:
                    logger.exception(
                        "Could not queue CDC rebuild for source table %s.",
                        table.pk,
                    )
                    rebuild.status = CdcTableRebuild.Status.FAILED
                    rebuild.last_error = (
                        "Could not queue the initial CDC rebuild task."
                    )
                    rebuild.save(update_fields=[
                        "status",
                        "last_error",
                        "updated_at",
                    ])
                    queue_error = True

    if block_reason:
        messages.error(request, block_reason)
        return redirect(_return_url(request, table))

    if queue_error:
        messages.error(request, "The CDC rebuild could not be queued. Check the worker logs.")
    else:
        messages.success(
            request,
            f"CDC rebuild queued for {source.name} "
            f"{table.schema_name}.{table.table_name}.",
        )
    return redirect(_return_url(request, table))


@login_required
@profile_permission_required("run_cdc_rebuild")
@require_http_methods(["GET", "POST"])
def cdc_rebuild_source_rebaseline_view(request, source_pk):
    source = get_object_or_404(_manageable_sources(request.user), pk=source_pk)
    tables_url = reverse("control_plane:cdc_rebuild_source_tables", args=[source.pk])

    if request.method == "GET":
        block_reason = _source_rebaseline_block_reason(source)
        if block_reason:
            messages.error(request, block_reason)
            return redirect(tables_url)
        return render(
            request,
            "control_plane/cdc_source_rebaseline_confirm.html",
            {"source": source, "cancel_url": tables_url},
        )

    if request.POST.get("confirm") != "yes":
        messages.error(request, "Confirm the source-wide CDC rebaseline before submitting it.")
        return redirect(tables_url)
    if request.POST.get("workers_drained") != "yes":
        messages.error(
            request,
            "Confirm the CDC worker-drain and maintenance-window prerequisites before submitting.",
        )
        return redirect(tables_url)

    with transaction.atomic():
        source = get_object_or_404(
            _manageable_sources(request.user).select_for_update(),
            pk=source_pk,
        )
        block_reason = _source_rebaseline_block_reason(source)
        if not block_reason:
            task_id = str(uuid4())
            table_ids = list(
                SourceTable.objects.filter(source=source, cdc_managed=True)
                .exclude(primary_key_fields=[])
                .order_by("pk")
                .values_list("pk", flat=True)
            )
            run = CdcSourceRebaseline.objects.create(
                source=source,
                status=CdcSourceRebaseline.Status.QUEUED,
                table_ids=table_ids,
                task_id=task_id,
            )
            transaction.on_commit(
                lambda: _queue_source_rebaseline(run.pk, source.pk, task_id, request)
            )

    if block_reason:
        messages.error(request, block_reason)
    return redirect(tables_url)


@login_required
@profile_permission_required("run_cdc_rebuild")
@require_POST
def cdc_rebuild_resume_view(request, rebuild_pk):
    rebuild = get_object_or_404(_visible_rebuilds(request.user), pk=rebuild_pk)
    source_id = rebuild.source_table.source_id
    if not _can_resume_rebuild(request.user, source_id):
        messages.error(request, "You are not authorized to resume rebuilds for this source.")
        return redirect(_return_url(request, rebuild.source_table))
    if rebuild.status != CdcTableRebuild.Status.CUTOVER_PENDING:
        messages.error(
            request,
            "Only CDC rebuilds pending cutover can be resumed from this page.",
        )
        return redirect(_return_url(request, rebuild.source_table))
    if rebuild.snapshot_batch_inflight or rebuild.cutover_command_inflight:
        messages.error(
            request,
            "This rebuild has an unresolved snapshot batch or cutover command. "
            "Investigate the operation before attempting recovery.",
        )
        return redirect(_return_url(request, rebuild.source_table))

    try:
        rebuild_cdc_table_task.apply_async(
            args=[rebuild.source_table_id, rebuild.pk],
            queue="queue_cdc",
        )
    except Exception:
        logger.exception("Could not queue CDC rebuild %s for resume.", rebuild.pk)
        messages.error(request, "The CDC rebuild could not be queued. Check the worker logs.")
    else:
        messages.success(
            request,
            f"Resume queued for {rebuild.source_table.source.name} "
            f"{rebuild.source_table.schema_name}.{rebuild.source_table.table_name}.",
        )
    return redirect(_return_url(request, rebuild.source_table))
