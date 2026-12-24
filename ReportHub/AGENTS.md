# ReportHub Agent Guide

## Product purpose

ReportHub is a dynamic analytical warehouse and reporting platform for
multiple database sources. Its goal is to let authorized users:

- configure PostgreSQL, MySQL, Microsoft SQL Server, MongoDB, and Oracle
  sources without adding a hard-coded Django model for every source schema;
- inspect source metadata and select fields for warehouse tables;
- ingest source data into ClickHouse in batches or, where supported and proven,
  through Debezium/Kafka change data capture;
- build tabular, grouped, charted, JSON, Excel, and PDF reports;
- deliver reports by email or SFTP and retain delivery/audit history;
- manage account access, source permissions, schedules, operations logs,
  executions, failures, and DLQ recovery through the Control Plane and
  Operations Plane.

ReportHub is not a source database write-back system. Source connections are
read-only. It does not currently implement tenant row-level security,
cross-source reporting, source-to-source linking, or safe CDC-to-batch
publication. Production CDC mode changes and cutovers must remain fail-closed.

## The three database roles

PostgreSQL is the Django control-plane database. It stores users, source
profiles, schedules, report definitions, execution records, audit history,
ingestion state, and CDC coordination metadata.

ClickHouse is the analytical warehouse. It stores reflected source tables,
versioned CDC tables, report query results, and Operations log rows.

The polyglot databases in `tests/docker-compose.test.yml` are prefilled source
fixtures for ingestion and reporting. Their volumes persist until reset. They
are not warehouse databases or a substitute for PostgreSQL or ClickHouse.

The local BACS MySQL test dump is stored outside the repository at
`/home/borthouth/.local/share/reporthub/bacs-imports/bacsactive.sql.gz`.
Its checksum, private credentials and import logs are in the same directory.
Keep them private and out of Git. The `reporthub-bacs-mysql-test` container
uses the persistent external `reporthub_bacs_mysql_data` volume and has no
host-published port. An initialized fixture starts with the normal test
database script; see README for explicit, destructive reload instructions.

Host/test database matrix:

| Source | Host port | Container hostname |
| --- | --- | --- |
| PostgreSQL/Chinook | `localhost:5433` | `postgres-test:5432` |
| MySQL/Northwind | `localhost:3307` | `mysql-test:3306` |
| MySQL/BACS | Not published | `bacs-mysql-test:3306` |
| SQL Server/Northwind | `localhost:1434` | `mssql-test:1433` |
| MongoDB/app_analytics | `localhost:27018` | `mongo-test:27017` |
| MongoDB CDC replica set | `127.0.0.1:27019` | `mongo-cdc-test:27017` |
| Oracle/app_user | `localhost:1522` | `oracle-test:1521` |
| Mailpit | `localhost:1025` / `8025` | `mailpit:1025` |
| SFTP | `127.0.0.1:2222` | `sftp-test:22` |

Use container hostnames inside Django, Celery, or disposable probes. Use
host ports for commands running outside the Docker network.

## Application planes

### Control Plane

`control_plane/` is the main configuration and administration layer. It owns
source profiles, schema selection, schedules, audit views, accounts and access
profiles, report configuration, SFTP destinations, CDC rebuild/cleanup views,
and DLQ management.

Operational choices that affect ReportHub belong in the Control Plane.
Do not rely on Django admin for user workflows.

### Operations Plane

`operations_plane/` is a separate realm and account model. It owns operational
log search, source/log health views, AI-assisted log analysis, saved results,
and Operations account authentication. Operations accounts use configurable
profiles backed by an Operations permission catalogue.

Keep Control Plane and Operations Plane accounts, routes, permissions, and
auditing separate. Operations log data is read from ClickHouse
`operations.otel_logs`, not the Django/PostgreSQL database.

### Reporting

`reports/` contains report definitions, query construction, chart/export
rendering, report execution state, MinIO artifacts, email delivery, SFTP
delivery, and report access checks.

Reports execute queries against ClickHouse. Report metadata and execution
history remain in PostgreSQL. Generated artifacts are stored in MinIO.

### ETL and CDC

`etl/` contains batch ingestion, CDC consumption, rebuilds, staging,
cutover/cutover-gate logic, source refresh tasks, and scheduling helpers.

Celery routes work across dedicated queues:

- `queue_ux` for interactive and legacy hot tasks;
- `queue_hot` for source sync;
- `queue_cdc` for CDC ingestion and rebuild work;
- `queue_backfill` for batch refreshes and staging;
- `queue_transfers` for email/SFTP delivery;
- `queue_periodic` for scheduled introspection;
- `queue_operations_logs` and `queue_operations_ai` for Operations work;
- `queue_maintenance` for cleanup and maintenance.

Per-source ingestion locks and source-row serialization are part of the safety
model. Do not replace them with uncorrelated timeouts or queue draining.

## Current safety gates

The following must remain fail-closed unless explicitly proven:

- MongoDB CDC ingestion is not supported. MongoDB sources remain batch-refresh
  sources.
- MongoDB CDC rebuild and snapshot work is experimental and parked behind
  `CDC_TO_BATCH_HANDOFF.md` until snapshot/restart correlation, empty
  collections, replay, and recovery are proven.
- CDC-to-batch switch/cutover remains unavailable. Staging may be used for
  controlled tests, but no staging result is proof of cutover readiness.
- External writer, old-worker, direct-client, and delayed-request fencing for
  cutover is incomplete.
- Uncertain ClickHouse exchange/rename recovery is incomplete.
- Cleanup and CDC resource deletion are guarded and audited. Never run cleanup
  against shared or production resources.

Read [ROADMAP.md](./ROADMAP.md),
[CDC_TO_BATCH_HANDOFF.md](./CDC_TO_BATCH_HANDOFF.md), and
[OPERATIONS_LOGGING_HANDOFF.md](./OPERATIONS_LOGGING_HANDOFF.md) before work
in those areas. Their handoffs describe known limitations that README
high-level prose may not repeat.

## Repository layout

```text
config/             Django settings, URLs, Celery, and ClickHouse configuration
control_plane/      Main configuration UI and control-plane models/views/tasks
operations_plane/   Separate Operations UI, accounts, logs, saved results, AI
reports/            Report query/export/artifact/email/SFTP delivery
etl/                Batch, CDC, rebuild, staging, cutover, and scheduling tasks
warehouse/          Warehouse package placeholders/helpers
tests/              Disposable test databases, SFTP, and infrastructure probes
docker/             Docker data/configuration areas
otel/               OpenTelemetry/collector configuration
alembic/            Separate schema migration assets
```

Tests are distributed across application `tests.py` modules and
`tests/infrastructure/` plus `tests/integration/`.

## Working conventions

- Preserve the existing worktree. It may contain uncommitted work; do not reset,
  checkout, or discard unrelated changes.
- Make the smallest complete change that addresses the requirement.
- Reuse existing patterns and helpers before introducing a new abstraction.
- Keep source database operations read-only.
- Never expose source passwords or MongoDB connection strings. They use
  encrypted model fields and must not be added to logs or templates.
- Do not silently enable experimental CDC, cutover, cleanup, or external
  operation settings.
- Do not infer CDC safety from Kafka drain, a missing notification, row counts,
  table UUID observations, or a successful mock test.
- Prefer bounded task batches and explicit continuation; do not hold workers
  indefinitely.
- Preserve audit and execution state on failures or uncertain outcomes.
- Update README, roadmap, and relevant handoff documents when implementation
  status or operational limitations change.
- Use batched test runs. Re-run focused tests before broad suites.

## Starting and stopping local services

Start ReportHub and its CDC overlay:

```bash
cd /home/GitHub/ReportHub
./reporthub-stack.sh start
```

When the user requests shutdown, check active and reserved Celery tasks before
stopping anything. Allow active work to finish; do not interrupt it silently.
Stop the main stack first, preserving containers and volumes:

```bash
./reporthub-stack.sh stop
```

Start the source, email, and SFTP fixtures:

```bash
./tests/start_test_dbs.sh --start
```

Stop ScanHub separately, then stop the fixture stack (including SFTP and
Mailpit) without deleting containers or volumes:

```bash
./scanhub-antivirus.sh stop
./tests/start_test_dbs.sh --stop
```

Check `docker ps` and address any remaining in-scope containers. Stopping CDC
pauses change capture; confirm that source logs will remain available until
connectors catch up after restart. Never prune images, containers, or volumes
as part of shutdown. If VM shutdown was explicitly requested, issue it only
after service shutdown succeeds; use `sudo -A` if sudo is required.

For restart, run `./tests/start_test_dbs.sh --start` before the main stack if
sources depend on the fixtures. It prepares and starts SFTP too; use
`./tests/start_test_sftp.sh` for SFTP alone. `./reporthub-stack.sh start`
starts ScanHub when its project exists. Never use `--reset` without explicit
approval: it erases fixture volumes.

## Browser login URLs

For the local shared browser, use `ubuntu-vm` rather than `localhost`:

- Control Plane: `http://ubuntu-vm:8000/control-plane/login/`
- Operations Plane: `http://ubuntu-vm:8000/operations/login/`

When `OPERATIONS_HOST` is configured, Operations uses that host instead and
its login path is `/login/`.

## Test commands

Run Django tests inside the app container with a unique test database name.
Never use the default fixed test database in a shared environment: Django can
delete it. Replace the example label as needed:

```bash
docker compose -f docker-compose.yml -f docker-compose.cdc.yml exec -T app \
  python -c 'import os, uuid; os.environ.setdefault("DJANGO_SETTINGS_MODULE", "config.settings"); import django; django.setup(); from django.db import connections; from django.core.management import call_command; connections["default"].settings_dict["TEST"]["NAME"] = "test_reporthub_" + uuid.uuid4().hex; call_command("test", "control_plane.test_accounts", interactive=False)'
```

Check migrations:

```bash
docker compose -f docker-compose.yml -f docker-compose.cdc.yml exec -T \
  app python manage.py makemigrations --check --dry-run
docker compose -f docker-compose.yml -f docker-compose.cdc.yml exec -T \
  app python manage.py showmigrations
```

Run standalone infrastructure discovery:

```bash
python3 -m unittest discover -s tests/infrastructure -t . -v
```

Opt-in infrastructure and live integration tests require their documented
environment variables and disposable stacks. Read the test's skip/cleanup
behavior before running it.

## Documentation map

- `README.md`: architecture, operations, test matrix, and behavior limits;
- `ROADMAP.md`: broad phase and milestone status;
- `CDC_TO_BATCH_HANDOFF.md`: CDC and cutover continuation checklist;
- `OPERATIONS_LOGGING_HANDOFF.md`: logging collection and validation evidence;
- `AGENTS.md`: repository orientation and rules for agents.
