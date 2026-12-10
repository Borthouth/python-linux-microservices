from datetime import timedelta

from django.core.management.base import BaseCommand, CommandError
from django.utils import timezone

from operations_plane.log_store import LogStoreUnavailable, delivery_summary
from operations_plane.source_status import collection_status
from otel.source_policy import SOURCE_CATEGORIES


class Command(BaseCommand):
    help = 'Read bounded per-category arrival counts from Operations log storage.'

    def add_arguments(self, parser):
        parser.add_argument(
            '--hours',
            type=int,
            default=24,
            help='Lookback window in hours (1-168; default: 24).',
        )

    def handle(self, *args, **options):
        hours = options['hours']
        if not 1 <= hours <= 168:
            raise CommandError('--hours must be between 1 and 168.')

        range_end = timezone.now()
        range_start = range_end - timedelta(hours=hours)
        try:
            results = delivery_summary(range_start, range_end)
        except LogStoreUnavailable as exc:
            raise CommandError('Operations log storage is unavailable.') from exc

        status = collection_status()
        self.stdout.write(
            f'Observed event timestamps from {range_start.isoformat()} through '
            f'{range_end.isoformat()} ({hours} hour(s), end exclusive).'
        )
        self.stdout.write(
            'Collector choices: '
            + ('confirmed' if status['applied'] else 'unconfirmed; saved choices may not be active.')
        )

        observed = {row['source_category']: row for row in results}
        for key, label in SOURCE_CATEGORIES:
            category = next(item for item in status['categories'] if item['key'] == key)
            row = observed.get(key)
            if row:
                details = (
                    f"{row['event_count']} event(s); "
                    f"first={row['first_event_time'].isoformat()}; "
                    f"last={row['last_event_time'].isoformat()}"
                )
            else:
                details = '0 events; no arrivals observed (not proof of loss)'
            self.stdout.write(f"- {label} [{category['state']}]: {details}")

        self.stdout.write(
            'Counts use the event timestamp in this window; they do not prove complete '
            'delivery, event-by-event attribution, or recovery.'
        )
