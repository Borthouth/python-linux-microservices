import json
import logging
import os
from datetime import timedelta
from uuid import uuid4

from django import forms
from django.contrib import messages
from django.core.exceptions import PermissionDenied
from django.db import transaction
from django.shortcuts import redirect, render
from django.utils import timezone
from django.views.decorators.http import require_http_methods

from operations_plane.breadcrumbs import get_operations_breadcrumbs
from operations_plane.log_store import LogStoreUnavailable, delivery_summary
from operations_plane.models import OperationsLogSources
from operations_plane.source_status import collection_status, control_directory
from operations_plane.views import operations_permission_required
from otel.source_policy import SOURCE_CATEGORIES, SOURCE_CHOICES, default_sources


logger = logging.getLogger(__name__)


class LogSourcesForm(forms.Form):
    enabled_sources = forms.MultipleChoiceField(
        choices=[(key, label) for key, label, _ in SOURCE_CHOICES],
        required=False,
        widget=forms.CheckboxSelectMultiple,
    )


class DeliveryCheckForm(forms.Form):
    hours = forms.IntegerField(
        min_value=1,
        max_value=168,
        initial=24,
        widget=forms.NumberInput(attrs={
            'min': 1,
            'max': 168,
            'class': 'rounded-lg border border-slate-700 bg-slate-950 px-3 py-2 text-sm text-white',
        }),
        label='Event-time lookback (hours)',
    )


def publish_selection(selection):
    directory = control_directory()
    directory.mkdir(parents=True, exist_ok=True)
    temporary = directory / f'desired-{selection.revision}.tmp'
    try:
        temporary.write_text(json.dumps({
            'revision': str(selection.revision),
            'enabled_sources': selection.enabled_sources,
        }))
        os.replace(temporary, directory / 'desired.json')
    finally:
        temporary.unlink(missing_ok=True)


@operations_permission_required('view_log_sources')
@require_http_methods(['GET', 'POST'])
def log_sources_view(request):
    selection = OperationsLogSources.objects.filter(pk=1).first()
    delivery_check_attempted = (
        request.method == 'POST' and request.POST.get('action') == 'delivery-check'
    )
    if request.method == 'POST':
        permission = 'check_log_delivery' if delivery_check_attempted else 'change_log_sources'
        if not request.operations_user.has_permission(permission):
            raise PermissionDenied
    form = LogSourcesForm(
        request.POST if request.method == 'POST' and not delivery_check_attempted else None,
        initial={'enabled_sources': selection.enabled_sources if selection else default_sources()},
    )
    if not request.operations_user.has_permission('change_log_sources'):
        form.fields['enabled_sources'].disabled = True
    delivery_check_form = DeliveryCheckForm(
        request.POST if delivery_check_attempted else None,
        initial={'hours': 24},
    )
    delivery_rows = None
    delivery_check_error = ''
    if delivery_check_attempted and delivery_check_form.is_valid():
        range_end = timezone.now()
        range_start = range_end - timedelta(hours=delivery_check_form.cleaned_data['hours'])
        try:
            delivery_rows = delivery_summary(range_start, range_end)
        except LogStoreUnavailable:
            delivery_check_error = 'ClickHouse log storage is unavailable; no delivery results were produced.'

    if request.method == 'POST' and not delivery_check_attempted and form.is_valid():
        try:
            with transaction.atomic():
                selection, _ = OperationsLogSources.objects.select_for_update().get_or_create(
                    pk=1, defaults={'revision': uuid4()},
                )
                selection.enabled_sources = form.cleaned_data['enabled_sources']
                selection.revision = uuid4()
                selection.updated_by = request.user
                selection.save()
                publish_selection(selection)
        except OSError:
            logger.exception('Could not publish Operations log source selection.')
            form.add_error(None, 'Could not send choices to the Collector. Your changes were not saved; try again.')
        else:
            messages.info(request, 'Source choices saved. Waiting for the Collector to confirm application.')
            return redirect('operations_plane:log_sources')

    status = collection_status(selection)
    applied = status['applied']
    delivery_check_result = None
    if delivery_rows is not None:
        observed = {row['source_category']: row for row in delivery_rows}
        delivery_check_result = {
            'range_start': range_start,
            'range_end': range_end,
            'categories': [
                {
                    'key': key,
                    'label': label,
                    'state': next(category['state'] for category in status['categories'] if category['key'] == key),
                    'event_count': observed[key]['event_count'] if key in observed else 0,
                    'first_event_time': observed[key]['first_event_time'] if key in observed else None,
                    'last_event_time': observed[key]['last_event_time'] if key in observed else None,
                }
                for key, label in SOURCE_CATEGORIES
            ],
        }
    if applied and request.session.get('operations_log_sources_confirmed_revision') != str(selection.revision):
        messages.success(request, 'Collector confirmed these choices.')
        request.session['operations_log_sources_confirmed_revision'] = str(selection.revision)
    return render(request, 'operations_plane/logs/log_sources.html', {
        'operations_user': request.operations_user,
        'breadcrumbs': get_operations_breadcrumbs(request),
        'form': form,
        'source_fields': list(zip(form['enabled_sources'], SOURCE_CHOICES)),
        'applied': applied,
        'pending': status['pending'],
        'status_error': status['status_error'],
        'delivery_check_form': delivery_check_form,
        'delivery_check_attempted': delivery_check_attempted,
        'delivery_check_result': delivery_check_result,
        'delivery_check_error': delivery_check_error,
    })
