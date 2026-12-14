from django.contrib.auth.decorators import login_required
from django.core.exceptions import PermissionDenied
from django.shortcuts import render, get_object_or_404, redirect
from django.contrib import messages
from django.core.paginator import Paginator
from django.db.models import Q
from control_plane.metadata_guard import SourceMetadataCutoverPending, source_metadata_write_guard
from control_plane.access import authorized_source_ids, has_profile_permission, profile_permission_required
from control_plane.models import (
    CdcTableRebuild,
    CdcToBatchTransition,
    DbChoice,
    IngestionMode,
    SourceProfile,
    Role,
    WarehouseDatasetMapping,
)

@login_required
@profile_permission_required("view_warehouse")
def warehouse_list_view(request):
    sources = SourceProfile.objects.filter(pk__in=authorized_source_ids(request.user)).order_by('name')
    search_query = request.GET.get('q', '').strip()
    if search_query:
        sources = sources.filter(
            Q(name__icontains=search_query) |
            Q(db_type__icontains=search_query) |
            Q(database_name__icontains=search_query)
        )
    paginator = Paginator(sources, 15)
    page_obj = paginator.get_page(request.GET.get('page'))

    sources_data = []
    for source in page_obj:
        enabled_fields_count = source.warehouse_mappings.filter(is_enabled=True).count()
        
        # Pull the correct attribute for your database name field
        db_identifier = getattr(source, 'db_name', getattr(source, 'database_name', '—'))
        
        sources_data.append({
            'source': source,
            'db_identifier': db_identifier,
            'enabled_fields_count': enabled_fields_count,
        })

    return render(request, 'control_plane/warehouse_list.html', {
        'sources_data': sources_data,
        'page_obj': page_obj,
        'search_query': search_query,
    })

@login_required
@profile_permission_required("view_warehouse")
def warehouse_field_selection_view(request, source_pk):
    """
    Edit page for selecting specific tables and fields for a data source
    using the relational SourceTable and SourceField models.
    """
    source = get_object_or_404(
        SourceProfile, pk=source_pk, pk__in=authorized_source_ids(request.user),
    )
    can_manage = (
        has_profile_permission(request.user, "manage_warehouse")
        and source.pk in authorized_source_ids(request.user, role=Role.ADMIN)
    )
    
    # Fetch related tables and prefetch their fields
    if request.method == 'POST':
        if not can_manage:
            raise PermissionDenied
        try:
            with source_metadata_write_guard(source.pk):
                _save_warehouse_field_selection(source, set(request.POST.getlist('selected_fields')))
        except SourceMetadataCutoverPending as exc:
            messages.error(request, str(exc))
            return redirect('control_plane:warehouse_field_selection', source_pk=source.pk)
        messages.success(request, f"Warehouse schema configuration updated successfully for '{source.name}'.")
        return redirect('control_plane:warehouse_list')

    tables_qs = list(
        source.tables.prefetch_related('fields').all().order_by('table_name')
    )
    active_rebuild_table_ids = set(
        CdcTableRebuild.objects.filter(
            source_table__source=source,
            status__in=[
                CdcTableRebuild.Status.SNAPSHOTTING,
                CdcTableRebuild.Status.CUTOVER_PENDING,
            ],
        ).values_list('source_table_id', flat=True)
    )
    transition_active = CdcToBatchTransition.objects.filter(
        source=source,
        status__in=[
            CdcToBatchTransition.Status.PREPARING,
            CdcToBatchTransition.Status.CUTOVER_PENDING,
        ],
    ).exists()
    source_can_rebuild = (
        source.is_active
        and source.ingestion_mode == IngestionMode.CDC
        and source.db_type != DbChoice.MONGODB
        and not transition_active
    )
    for table in tables_qs:
        table.can_start_cdc_rebuild = (
            source_can_rebuild
            and table.cdc_managed
            and bool(table.primary_key_fields)
            and table.pk not in active_rebuild_table_ids
        )
    # Query currently enabled fields for pre-checking UI inputs
    mappings = source.warehouse_mappings.all()
    enabled_field_keys = set(
        mappings.filter(is_enabled=True).values_list('table_name', 'field_name')
    )
    enabled_set = {f"{tbl}.{fld}" for tbl, fld in enabled_field_keys}
    mapped_field_keys = {
        f"{tbl}.{fld}" for tbl, fld in mappings.values_list('table_name', 'field_name')
    }

    context = {
        'source': source,
        'tables_qs': tables_qs,
        'enabled_set': enabled_set,
        'mapped_field_keys': mapped_field_keys,
        'can_manage': can_manage,
    }
    return render(request, 'control_plane/warehouse_field_selection.html', context)


def _save_warehouse_field_selection(source, selected_fields):
    tables = list(source.tables.prefetch_related('fields').all().order_by('table_name'))
    selection_changes = {}
    for table in tables:
        existing_mappings = source.warehouse_mappings.filter(table_name=table.table_name)
        if existing_mappings.exists():
            previously_selected = set(
                existing_mappings.filter(is_enabled=True).values_list('field_name', flat=True)
            )
        else:
            previously_selected = set(
                table.fields.filter(is_selected=True).values_list('field_name', flat=True)
            )
        newly_selected = {
            field.field_name for field in table.fields.all()
            if f"{table.table_name}.{field.field_name}" in selected_fields
        }
        selection_changes[table.pk] = previously_selected != newly_selected

    source.warehouse_mappings.all().update(is_enabled=False)
    for table in tables:
        for field in table.fields.all():
            field_key = f"{table.table_name}.{field.field_name}"
            WarehouseDatasetMapping.objects.update_or_create(
                source_profile=source,
                table_name=table.table_name,
                field_name=field.field_name,
                defaults={'is_enabled': field_key in selected_fields}
            )
        if selection_changes[table.pk]:
            table.incremental_ready = False
            table.save(update_fields=['incremental_ready'])