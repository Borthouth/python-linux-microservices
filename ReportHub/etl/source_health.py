from control_plane.models import CdcConnectorHealthSnapshot
from etl.batch_health import batch_source_health
from etl.cdc_health import source_connector_health


def source_health_results(sources):
    snapshot = CdcConnectorHealthSnapshot.objects.filter(pk=1).first()
    return [
        {
            "source": source,
            "cdc": source_connector_health(source, snapshot),
            "batch": batch_source_health(source),
        }
        for source in sources
    ]
