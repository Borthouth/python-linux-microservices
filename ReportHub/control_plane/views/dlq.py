import logging
from django.contrib.auth.decorators import login_required, user_passes_test
from django.contrib import messages
from django.core.paginator import Paginator
from django.shortcuts import get_object_or_404, redirect, render
from django.views.decorators.http import require_POST
from control_plane.dlq import DispatchUncertain, REPORT_TASK, RetryRejected, requeue_failure
from control_plane.models import DeadLetterTask
logger = logging.getLogger(__name__)


def is_admin(user):
    return user.is_staff or user.is_superuser


def load_dlq_entries():
    records = list(DeadLetterTask.objects.prefetch_related("attempts"))
    tasks = [
        {
            "id": record.pk,
            "display_name": record.task_name,
            "error_message": record.error_message,
            "traceback": record.error_message or "No error details recorded.",
            "failed_timestamp": record.created_at,
            "status": record.status,
            "status_label": record.get_status_display(),
            "retryable": bool(
                record.target_id and (record.task_name != REPORT_TASK or record.original_execution_id)
            ) and record.status in (
                DeadLetterTask.Status.FAILED, DeadLetterTask.Status.FAILED_AGAIN,
            ),
            "attempts": record.attempts.all(),
        }
        for record in records
    ]
    tasks.sort(
        key=lambda task: task["failed_timestamp"].timestamp() if task["failed_timestamp"] else float("-inf"),
        reverse=True,
    )
    return tasks


@login_required
@user_passes_test(is_admin)
def dlq_list_view(request):
    search_query = request.GET.get("q", "").strip()
    status_filter = request.GET.get("status", "")
    tasks = load_dlq_entries()
    if search_query:
        query_lower = search_query.lower()
        tasks = [
            t for t in tasks
            if query_lower in str(t.get('display_name', '')).lower()
            or query_lower in str(t.get('error_message', '')).lower()
        ]

    if status_filter in DeadLetterTask.Status.values:
        tasks = [task for task in tasks if task["status"] == status_filter]

    paginator = Paginator(tasks, 15)
    page_obj = paginator.get_page(request.GET.get("page", 1))

    context = {
        "page_obj": page_obj,
        "dlq_tasks": page_obj.object_list,
        "search_query": search_query,
        "status_filter": status_filter,
        "filter_options": [
            {"value": value, "label": label} for value, label in DeadLetterTask.Status.choices
        ],
    }

    # Support HTMX partial table swaps on search or pagination
    if request.headers.get("HX-Request"):
        return render(
            request, "control_plane/dlq/components/dlq_table.html", context
        )

    return render(request, "control_plane/dlq_list.html", context)


@login_required
@user_passes_test(is_admin)
@require_POST
def dlq_requeue_view(request, task_id):
    messages.error(request, "This older entry does not contain supported retry details.")
    return redirect("control_plane:dlq_list")


@login_required
@user_passes_test(is_admin)
@require_POST
def dlq_retry_view(request, failure_id):
    failure = get_object_or_404(DeadLetterTask, pk=failure_id)
    try:
        requeue_failure(failure.pk, request.user)
    except (RetryRejected, DispatchUncertain) as exc:
        messages.error(request, str(exc))
    else:
        messages.success(request, "Task submitted for requeueing. Check its status for the outcome.")
    return redirect("control_plane:dlq_list")