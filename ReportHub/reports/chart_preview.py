from contextlib import contextmanager

import clickhouse_connect
from django.conf import settings
from django.db import connection, transaction
from reportlab.graphics import renderSVG

from control_plane.models import CdcSourceExternalOperation, CdcToBatchTransition
from etl.cdc_external_operations import _track_cdc_external_operation
from .charting import build_chart_data, build_pdf_chart
from .query_builder import build_clickhouse_report_query


PREVIEW_ROWS = 500


@contextmanager
def preview_source_guard(source_id):
    # Match the report reader's external-operation and cutover coordination.
    with _track_cdc_external_operation(source_id, CdcSourceExternalOperation.Kind.REPORT):
        with transaction.atomic():
            if connection.vendor != "postgresql":
                raise RuntimeError("Report preview coordination requires PostgreSQL.")
            with connection.cursor() as cursor:
                cursor.execute("SET LOCAL lock_timeout = '5s'")
                cursor.execute(
                    "SELECT pg_advisory_xact_lock_shared(hashtextextended(%s, 0))",
                    [f"reporthub:report-cutover:{source_id}"],
                )
            if CdcToBatchTransition.objects.filter(
                source_id=source_id, status=CdcToBatchTransition.Status.CUTOVER_PENDING,
            ).exists():
                raise RuntimeError("Report preview is unavailable while cutover is pending.")
            yield


def chart_recommendations(config, chart):
    recommendations = []
    columns = config["selectedColumns"]
    value_index = chart["valueIndex"]
    if (
        chart["aggregation"] == "COUNT"
        and config.get("reportType") == "grouped_summary"
        and columns[value_index].get("aggregate")
    ):
        recommendations.append(
            "COUNT counts non-null grouped rows, not their already aggregated values. "
            "For grouped counts or sums, consider SUM; do not sum averages without appropriate weights."
        )
    if chart["type"] == "bar":
        recommendations.append("Use bars to compare categories; avoid too many categories.")
    elif chart["type"] == "line":
        recommendations.append(
            "Use lines for ordered sequences such as time; do not assume categories are sorted. "
            "The chart preserves query order, which is not guaranteed."
        )
    else:
        recommendations.append(
            "Use pie charts for non-negative parts of a meaningful whole; "
            "avoid many slices or values that are not additive."
        )
    return recommendations


def preview_rows(report, config):
    columns = config["selectedColumns"]
    query, headers, _ = build_clickhouse_report_query(report, columns)
    # SETTINGS in the SQL cannot be silently discarded by a client-side setting filter.
    query += (
        f" LIMIT {PREVIEW_ROWS} SETTINGS max_execution_time = 5, "
        "timeout_overflow_mode = 'throw', max_rows_to_read = 100000, "
        "max_bytes_to_read = 50000000, read_overflow_mode = 'throw', "
        "max_memory_usage = 100000000, max_result_bytes = 5000000, "
        "result_overflow_mode = 'throw', join_use_nulls = 1"
    )
    client = clickhouse_connect.get_client(
        host=getattr(settings, "CLICKHOUSE_HOST", "localhost"),
        port=getattr(settings, "CLICKHOUSE_PORT", 8123),
        username=getattr(settings, "CLICKHOUSE_USER", "default"),
        password=getattr(settings, "CLICKHOUSE_PASSWORD", ""),
        connect_timeout=5,
        send_receive_timeout=15,
    )
    try:
        rows = client.query(query).result_rows
    finally:
        client.close()
    return headers, rows[:PREVIEW_ROWS]


def render_preview(config, headers, rows):
    chart = build_chart_data(config["chart"], headers, rows)
    svg = renderSVG.drawToString(build_pdf_chart(chart))
    return {
        "svg": svg,
        "row_count": len(rows),
        "recommendations": chart_recommendations(config, config["chart"]),
    }
