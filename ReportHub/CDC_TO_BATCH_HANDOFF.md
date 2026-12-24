# CDC and CDC-to-batch continuation handoff

Last updated: 2026-12-24

## Goal and current status

This is the working checklist and cross-session source of truth for CDC progress,
CDC-to-batch work and the next task. The current request is switching in both
directions for all database types, including MongoDB. Update its checkboxes and next-task section as
work is completed; reflect overall milestones in [ROADMAP.md](./ROADMAP.md).
Operational details are in [README.md](./README.md). Logging progress and its
separate next steps are tracked in
[OPERATIONS_LOGGING_HANDOFF.md](./OPERATIONS_LOGGING_HANDOFF.md).

The goal is a safe, confirmed control-plane operation to transition a
CDC-managed source to batch ingestion. The experimental executor remains
fail-closed.

The blocking issue is that old workers, direct clients, delayed external
requests and in-flight writes must be fenced and safely recovered before
publication. Cancellation and an absent ClickHouse query do not prove a delayed
request cannot still execute.

Cleanup safety: failed or interrupted deletion attempts mark the source uncertain
(migration `0049`). An administrator may accept that risk per attempt, which is
audited and requires a fresh inventory. The override is not proof that the old
request stopped. Do not use cleanup against production or shared resources.

## Next task

December 22: the private CDC-to-batch pending-cutover primitive now compares
staged rows with the active warehouse table in both directions, including
duplicate counts and CDC tombstone handling. It refuses to proceed if the
values differ, even when row counts match. A real PostgreSQL CDC stream test
reproduced stale staged data, confirmed the rejection, then restaged and
published matching rows through private test-only primitives. Live ClickHouse
checks also covered duplicates, missing rows and tombstones; 38 grouped tests
and two additional edge-case tests passed. The deployment gate remains closed.
Matching the warehouse does not prove that it has caught up with the source or
that a delayed writer cannot change either table after comparison. The full
comparison scans the tables and its large-table cost is unmeasured.

Follow-up: private exchange now repeats the comparison immediately before
committing its in-flight marker. Private generation publication checks the
active table UUID and compares each candidate against the active table before
changing metadata. Live tests first reproduced publication of different
same-count stage/candidate values and changes to the active table after the
initial check; they now reject those cases, as well as a replaced active table.
A grouped run of 56 tests passed, including live ClickHouse and a PostgreSQL
CDC stream. A further live check verified equal NULL values and rejected
adjacent 64-bit integers above the exact floating-point range. This still does
not cover writes after the final comparison,
cross-table snapshot consistency, source lag or delayed external requests.
The deployment fence and UI switch remain closed.

The Control Plane now offers confirmed restaging of all tables during
preparation, retaining old tables and rejecting locked or cutover-related
checkpoints. A PostgreSQL live stream reproduced stale staging, invoked the
Control Plane action, then ran the staging task synchronously against the real
source and ClickHouse before verification; task dispatch itself was mocked.
The grouped 73-test run included a real PostgreSQL checkpoint-lock rejection.
This is not a switch and does not prove freshness or fence delayed writes.

**Continue source-wide switching in both directions for all supported database
types.** Resolve freshness, worker/client fencing and uncertain external
requests before enabling CDC-to-batch; batch-to-CDC also requires a coordinated
snapshot and publication. MongoDB CDC requires its separate parity work below.
Keep all unfinished mode-change gates closed. Check the worktree and service
state before starting.

December 22 stopping checkpoint: changes remain uncommitted, including new
files; preserve them. The 73-test restaging group passed, including a real
PostgreSQL CDC stream and a checkpoint-lock test. The 56-test publication group
passed, and the Help suite passed 23 tests. No tracked shell command is still
running. Services were not stopped or restarted for this checkpoint; check
worker code versions and task state before further live work.

Stopping checkpoint, December 10: changes are uncommitted, including new
files; preserve the existing worktree. Migration `0057` is applied to the
development database, and workers were restarted subsequently. Check service
and migration state before any deployment. Group related tests into a single
run and parallelize independent tasks where practical.

Resume with these unresolved safety problems:

1. Design and validate snapshot-generation correlation across connector
   restart, including the observed `SKIPPED` notification and a notification
   arriving after the drain check. Do not treat queue drain as a publication
   fence.
2. Establish an evidence-backed empty-collection completion barrier; neither a
   collection scan notification nor a missing final record proves it is safe.
3. Address stale workers, lock expiry and delayed external writes with a real
   fence, then exercise actual worker recovery, oplog loss, concurrent writes
   and historical rebuilds using disposable services. The passing outage
   probe covers only a single member and writes outside the pause.

December 13 progress: shared active-ingestion and rebuild consumers now check
all topic assignments and retained offset bounds before warehouse changes.
Relational CDC previously could reset to the earliest retained offset after a
gap; rebuilds also now check the saved publication checkpoint against retention,
even when the rebuild group's committed offset has advanced beyond it. These
checks apply to the experimental MongoDB consumer too. A grouped PostgreSQL
test-database run completed 79 tests with one opt-in Redis test skipped. The
isolated Debezium/Kafka probe also passed, including relational active-consumer
checks for missing, expired committed and expired initial offsets and a rebuild
retention gap against a real broker.
These checks do not fence retention racing consumption, topic recreation,
restarted snapshots, old workers or delayed writes; MongoDB CDC and cutover
remain disabled. The CDC workers were stopped at the user's request; they
will load the changes when restarted.

December 23: the disposable Debezium/Kafka probe expired a real snapshot
publication checkpoint while both consumer-group offsets remained within
retention. The relational and MongoDB rebuild consumer branches rejected it
before creating a staging table, inserting rows or committing either offset.
The relational branch used the disposable MongoDB snapshot topic with the
relational decoder selected, not a relational connector. This verifies a
point-in-time guard, not retention racing consumption or safe cutover.
An additional isolated PostgreSQL/Debezium probe used a real relational
snapshot and a later source event. It also rejected an expired publication
checkpoint while both group offsets remained in retention, without creating
the staging table, changing its ClickHouse sentinel, or committing offsets.
Neither probe establishes safety against retention racing consumption.

December 14 partition-ordering investigation: relational CDC uses the Kafka
partition-local offset plus one as the ClickHouse row version. The installed
Kafka client's keyed Murmur2 partitioner remapped sample keys when partition
count increased from three to four. The actual row decoder assigned version
101 to an older event at offset 100 and version 1 to a later event at offset 0.
In an isolated ClickHouse container, `ReplacingMergeTree ... FINAL` returned
the older row. This demonstrates the failure mechanism, not that any existing
topic has been resized or is already inconsistent. The bundled broker defaults
to three partitions, and the shared retention guard does not detect remapping
or protect recreated topics. A read-only check after restart found 75 topics
with the `reporthub-source-` prefix, all currently with three partitions; this
does not establish their history or include all rebuild-generation topics.
Do not change existing topic partition counts,
recreate topics in place, or assume a broker-default change repairs them.

December 23 topic-history progress: added a durable `CdcTopicHistory` model and
migration `0066`, recording Kafka cluster ID, topic UUID, exact partition IDs
and connector generation for topics created by ReportHub. Connector setup
creates absent topics using broker defaults before registering them; an existing
topic with no recorded history is rejected rather than adopted. Active and
rebuild consumers disable client-side topic auto-creation and validate recorded
history before warehouse writes and offset commits. `kafka-python` now requires
3.0.13 for topic UUID metadata. A disposable Kafka probe verified registration,
stable validation, partition-change rejection and same-name recreation
rejection. A separate disposable Connect probe started successfully and
created its internal topics with broker auto-creation disabled. The focused
82-test CDC run passed, migration consistency passed, and `git diff --check`
was clean.

December 24 integration probe: with disposable Kafka and ClickHouse, a stable
event was consumed, inserted and committed. After the topic gained a partition,
both active and rebuild consumers rejected the changed history without changing
the warehouse/staging rows or committing offsets. The opt-in
[probe test](./tests/infrastructure/test_cdc_topic_history_probe.py) produced
events directly to Kafka; it did not exercise Debezium. It verifies drift
already visible at validation time, not a concurrent change racing a write.

December 24 cutover-failure guard: migration `0067` adds a durable in-flight
marker and ClickHouse query ID before a rebuild's table `EXCHANGE` or `RENAME`.
The table metadata, success state and marker clear now commit together; a lost
command response leaves the marker set and blocks automatic retries. Focused
tests cover a lost response and metadata-publication failure. This is a
fail-closed stop, not recovery: the system cannot yet prove an uncertain
ClickHouse command terminated or safely clear the marker. A stale rebuild
worker also cannot publish success when another worker has an in-flight marker,
or when the active UUID matches staging without a command owned by that task;
the focused 17-test rebuild class covers these guards.

Rebuild batch consumption inserts into staging outside the source ingestion
lock. Migration `0068` adds a durable snapshot-batch marker that blocks another
batch or cutover while a batch has an unresolved outcome. This is a
fail-closed stop, not proof that delayed requests or stale workers have ended;
serial coordinator dispatch alone does not provide that fence.

Staging setup hardening: a rebuild now claims that marker and refreshes the
rebuild record before reading or writing active-table metadata, creating or
altering staging, configuring the connector, or consuming the snapshot. A
worker that finds the rebuild already succeeded stops before those operations.
An exception during setup leaves the marker in place, even if the operation was
only a read; this deliberately sacrifices automatic retry when the outcome is
uncertain. Mocked tests reproduced a stale worker overwriting a successful
worker's recorded UUID before the change, and verify that lost staging or
connector responses retain the marker. The grouped 38-test rebuild,
rebaseline-coordinator and deployment-gate run passed against a uniquely named
disposable test database, as did migration consistency and whitespace checks.
These tests do not exercise actual simultaneous workers or external services.
The marker is not a fence against older code, direct clients or delayed
requests, and no safe procedure to clear it has been established.

Further snapshot ownership hardening conditionally writes checkpoints only for
the current batch ID and expected status. A revoked worker cannot restore or
overwrite checkpoints, clear a failed batch marker, or mark a newer batch
owner failed. Failure recording now locks the rebuild and verifies both batch
and cutover-command ownership before changing status or error. A combined
80-test CDC safety batch was reported passing. Snapshot INSERTs also have
query IDs derived from their batch IDs, unresolved snapshot/cutover IDs are
visible in the Control Plane, and resume cannot be queued with active
markers. INSERT tracing does not cover setup or connector requests, prove
termination, or establish recovery. The latest combined tracing/Control Plane
batch ran 84 tests: 83 passed, including the new marker visibility and resume
tests; the pre-existing
`control_plane.tests.CdcRebuildMonitorTests.test_viewer_can_monitor_but_cannot_resume`
failed because the viewer sees the CDC failure-history navbar link.

December 24 source-wide rebaseline progress: the experimental coordinator was
implemented to queue keyed relational tables sequentially, pause ordinary
legacy CDC ingestion while queued/running/blocked, wait for existing external
operations, stop on child failure, and poll unresolved cutover markers without
advancing. Execution is now explicitly gated as described below. The Control
Plane now exposes the latest run status, progress or recorded error beside the
table list. Focused view/task tests cover the confirmation gate, worker-drain
acknowledgement, queue failure, blocked external work, sequential advancement,
child failure and unresolved cutover polling. `38` recent rebaseline/rebuild
focused tests and the `makemigrations --check` check passed. This work is not
deployed and is not a rollout approval.

Failure handling follow-up: a failed child now leaves the source run blocked
even without an external-operation marker, because earlier tables may already
have been published. An exception while dispatching the initial coordinator or
a child is treated as uncertain delivery: it cannot establish that the broker
rejected the message. The child record is not rewritten on dispatch failure.
Blocked runs continue to prevent normal CDC admission and cannot be replaced
through the UI; there is no verified resume or abandonment procedure. Focused
tests simulate lost dispatch responses and a child already holding an in-flight
cutover marker. These are mocks, not broker/worker recovery evidence.
A focused group of 51 rebuild, rebaseline and external-admission tests passed
against a uniquely named disposable PostgreSQL test database; migration
consistency and `git diff --check` passed.

Continuation visibility follow-up: in-process interruption simulations at
both continuation-reservation and child-dispatch boundaries left the run
`RUNNING` with a new task ID despite no successful mocked dispatch; the latter
also left a reserved child. The source table page now shows the recorded task
ID and last coordinator-record update for queued/running runs, and explicitly
warns that neither is a heartbeat or proof of delivery. A missing ID is also
shown as uncertain. Viewing the page neither changes the run nor dispatches
work. Twenty-five focused view/task tests passed against a uniquely named test
database; migration consistency and `git diff --check` passed. These are
mocked interruptions, not a real worker or broker crash.

Deployment gate: source-wide rebaseline is unconditionally unavailable in the
current code, including when external-operation tracking is enabled. The UI
rejects start, matching queued/running coordinator tasks become blocked, and
matching child tasks are rejected before tracked or untracked external work.
Rebuild external-operation admission also rejects an active rebaseline even
when its child is identified. An independent table rebuild without a rebaseline
ID is rejected while a source run is queued, running or blocked, including
when tracking is disabled. A stale child or coordinator does not block a newer
run. Existing coordinator-behavior tests mock the gate; separate tests exercise
it without mocking. This gate has no setting to enable it. The grouped gate,
rebaseline, rebuild and external-admission regression passed 62 tests on a
uniquely named disposable PostgreSQL test database; migration consistency and
`git diff --check` passed.

The gate is a code-level stop for the updated paths, not a deployment fence:
old workers, previously admitted or delayed work, direct clients and broker
administrators can bypass it. It cannot cancel an in-flight request or prove
termination, and it has not been rolled out to running services. Unblocking
requires an independently designed and verified deployment fence, uncertain
request/continuation recovery, and a reviewed rollout, not a configuration
change. No existing records or external resources were cleared.

Additional application boundaries now reject a rebaseline-tagged external
operation even when tracking is disabled or its run is missing. The
post-commit initial-dispatch callback also checks the gate, blocking its
matching queued run without publishing; a stale callback cannot change the
current task. These are defense-in-depth checks in new code, not a fence for
old processes. The CDC-mode fallback/full-refresh helper also now pauses for
queued, running and blocked rebaselines when tracking is disabled, and reports
the tracked skip reason correctly. A separate 14-test gate/refresh/concurrency
batch was reported passing for that change. A separate grouped run of 37
fence, coordinator and view tests passed against a uniquely named disposable
test database; migration consistency and whitespace checks passed.

An opt-in disposable ClickHouse identity probe now exercises synthetic writer
accounts and an isolated pre-forward proxy. On the local ClickHouse image
`26.10.3.7`, revoking the old identity's table INSERT privilege rejected a
request held by the proxy before ClickHouse admission and a subsequent request
using an existing HTTP session; the new identity could still insert. An
authenticated slow INSERT visible in `system.processes` was also rejected after
revocation, but the probe did not establish that its write had begun before
revocation.

The same probe found the decisive limitation: a streaming INSERT had already
made one row visible when the privilege was revoked, and went on to complete
successfully with all 12 rows. In a separate streaming INSERT, synchronous
`KILL QUERY` stopped the query but left one already-visible row behind.

The expanded probe created separate synthetic live, old-stage and new-stage
tables with distinct UUIDs and table-scoped INSERT grants. While the old
stage contained a partial streaming write and another old-stage INSERT was
held before ClickHouse admission, the new identity wrote its own stage.
After releasing the old INSERT and completing the stream, the old stage held
all 12 streaming rows plus the delayed row; the new stage's two rows, the
live row and all three table UUIDs were unchanged. The old identity was denied
INSERT on the new and live tables. This isolates those specific writes only
when names and permissions are scoped as in the probe; it does not exercise
or alter actual control-plane markers, rebuilds, connectors or offsets.

The separate delayed-DDL test held an old privileged `EXCHANGE TABLES` before
ClickHouse admission. After release it swapped the old stage with live despite
the distinct new stage. Stage isolation therefore does not fence cutover.
Rebuild generation names currently belong to rebuild records, not individual
retries. Independent new-rebuild admission checks active statuses and does
not itself exclude a failed older rebuild with an unresolved marker; with
tracking disabled this needs a fail-closed cross-generation guard as well as a
proven DDL barrier and marker-preserving recovery design. Do not start a
replacement or clear a marker on the strength of the probe.

The latest five in-container probe tests and their Compose wrapper passed.
Their uniquely named internal-only stack was removed; no probe containers,
networks or volumes remain. These experiments establish neither a general
ClickHouse fencing procedure nor safe partial-write recovery. They did not
exercise ReportHub workers, connectors, delayed RENAME, Kafka or PostgreSQL.
Reproduce with
`REPORTHUB_CDC_WRITER_FENCE_PROBE=1 python3 -m unittest tests.infrastructure.test_cdc_writer_fencing_probe -v`.

Before any proposed rollout or gate removal, the deployment owner must:

1. Inventory every old web, beat, CDC, hot, backfill, maintenance and other
   worker, queued producer, direct client and host with access to the control
   database, ClickHouse, Kafka or Connect. Establish a controlled producer and
   scheduler freeze; inspecting empty queues or Celery task lists alone is not
   proof that work cannot arrive later.
2. Provide distinct runtime identities and server-enforced network/permission
   controls that actually prevent old processes and direct clients from using
   each relevant service or writing control metadata. Remove shared fallback
   credentials and handle existing sessions; the current Compose `.env` and
   migration startup configuration do not establish this isolation.
3. Establish, for each service, an enforceable barrier against already
   accepted or delayed writes and requests, including Connect changes, Kafka
   administration and ClickHouse insert/DDL/exchange. Revoking credentials,
   stopping workers, an absent active query or a timeout is not by itself
   proof of termination. Define how unresolved operations remain blocked and
   how a safe reconciliation can be proven without clearing markers by age.
4. Validate the complete upgrade and rollback sequence with disposable real
   workers and services, including delayed requests, stale queued tasks,
   producer races, worker loss, restarted sessions and lost continuations.
   Obtain explicit operational approval before changing real services.

These are unresolved requirements, not an approved or validated procedure.
The unconditional rebaseline gate stays closed.

The source-wide pause is still insufficient as an external-write fence:
coordinator and table tasks use a Redis ingestion lock, but delayed or stale
workers can remain in flight and direct/old external writers are not fenced.
An unresolved child cutover marker or external-operation record blocks a
replacement run and requires manual reconciliation. A blocked run is not
automatically resumable, and no test proves stale-worker termination,
concurrent staging writes, Redis loss, Kafka/ClickHouse recovery or
cross-table/report continuity. A process can also die after recording a
continuation task ID but before publishing it, leaving a run apparently running
without a continuation. A stale record, absent task, or broker/worker
inspection cannot prove that a delayed task or external request will not run;
there is no safe automatic lost-continuation detection, watchdog, retry or
blocked-run recovery. Do not dispatch a live rebaseline or imply that it is
safe.

This is not deployed: migrations `0066` through `0069` have not been applied to
the shared database, and running services/workers were not restarted. Existing
CDC topics have no trustworthy history baseline and will fail closed after
rollout until they are moved through a safe new-generation recovery; do not
record their current state as historical truth. The main broker's
auto-creation setting is still enabled. The registry detects changes observed
at validation time, but does not fence a topic change racing a ClickHouse
write, stale workers running old code, or direct broker administrators. The
probe does not test Debezium.

Selected next step: validate and complete fencing and blocked-run recovery for
the implemented sequential coordinator. Preserve keyless batch behavior and
old Kafka topics and warehouse data; never adopt their current identities. See
[the rebuild view](./control_plane/views/cdc_rebuilds.py) and
[the rebuild task](./etl/tasks.py).

The user approved implementing this direction for the test/development
environment. Implementation approval is distinct from executing the rollout:
migration `0066` has not been applied, services have not been restarted for
this work, and no rebaseline tasks have been dispatched. The coordinator must
pause ordinary consumption of legacy topics while rebaselining. Before live
execution, review the implementation and verify the worker/broker fencing and
failure-recovery procedure.
Before rollout, inspect active/reserved/scheduled tasks, validate recovery with
disposable Kafka, real consumers and ClickHouse, and verify source-log retention
and connector catch-up after any stop. Do not claim partition-history safety
complete until these remaining fences and recovery are proven.

An incremental consumer guard now rejects a mix of committed and missing
offsets within the same topic when no rebuild initialization checkpoint is
provided. This detects some newly added partitions and partially expired group
offsets before warehouse writes; an entirely new topic can still start from its
retained beginning. Rebuild-initialization checkpoints continue to supply
missing offsets. The guard cannot detect a change after validation, an earlier
change whose offsets are all committed, topic recreation or partitioner/key
changes. It is not a durable partition-history fence or a recovery procedure.
The grouped CDC, bounded batch-loading, queue and lock regression passed 73
tests with one opt-in Redis test skipped. An isolated Kafka/Debezium probe
also passed after increasing a disposable topic from one to two partitions:
the relational consumer rejected the partially committed topic before creating
the warehouse table, and the new partition remained uncommitted. This does not
prove detection of changes racing validation or already committed changes.
The CDC worker was stopped for the shutdown checkpoint without being restarted
for this guard.

Agreed replica-set approach: the customer enters the full MongoDB connection
string they already use, including `replicaSet` for replica sets. ReportHub must
not hardcode `rs0` and must not silently rewrite the URI.

Completed so far: the encrypted connection-string field and migration `0050`
(applied), the Debezium URI builder, and MongoDB prerequisite checks on the
source edit page. These check topology, compare server version to the Debezium
3.5 tested versions, open and close a deployment-wide change stream, and check
listing and a one-ID read for up to 10 configured keyed collections. Larger,
missing or incomplete checks report unknown. This is not a full readiness
verdict: full snapshot behavior, connector-network reachability and recovery are
unverified. The disposable probe verified a replica set, standalone, restricted
and unauthorized users, missing collection and unreachable address; it does not
validate connector-network reachability for customer deployments.

In progress: the ingestion consumer routes MongoDB events through the decoder
and maps supported values conservatively. Focused consumer tests cover typed
IDs, unsupported values and write-before-commit behavior. A disposable probe
passed using a URI retrieved from an encrypted database record and real
Debezium, Kafka, the consumer and ClickHouse: it checked snapshot, insert,
update, delete, an injected warehouse-write failure without an offset commit,
and replay. A disposable Celery worker also ran a test-only task calling the
real consumer against those events and confirmed that the normal MongoDB CDC
ingestion task remains blocked. The test-only worker was also terminated after a
warehouse write but before the Kafka commit; after restart, a manually
resubmitted task replayed and committed the event. Kafka group reassignment
temporarily failed during recovery. This does not exercise production ingestion
or prove automatic task recovery.

On December 10, the host-run disposable Debezium probe passed both snapshot/event
shape coverage and a single-member MongoDB source-outage recovery scenario. The
combined probe verified a 32-row idle snapshot, insert/update/delete mapping,
rebuild/replay behavior, a clean stop/resume, skipped-snapshot rejection, queued
notification draining, field-selection gates, Kafka retention gaps, and worker
restart replay. The source-outage probe verified writes before and after a pause
and source/consumer/warehouse recovery. These are disposable integration checks,
not proof of production failover, oplog-retention recovery, cross-topic ordering,
restart correlation, worker fencing, or automated cutover.

The expanded probe also validated rebuild-stage mapping, multi-partition topic
rejection, unknown-field rejection followed by metadata review and replay,
and an update during connector pause captured after resume. Pause/resume is not
a source outage or an oplog-retention recovery test. It now verifies that
selecting a new warehouse field is blocked pending a coordinated rebuild and
that previously selected fields continue updating while deselected. The
consumer also rejects missing or mismatched warehouse types rather than silently
adding columns without historical data. MongoDB ingestion now also rejects
missing or out-of-retention Kafka offsets and incomplete assignments before
creating or modifying a warehouse table. A rebuilt generation may start at its
saved checkpoint only while that checkpoint is retained; this does not prove
retention cannot race with active consumption.

The rebuild consumer now records the Kafka position of the initial snapshot
start notification (migration `0057`), rejects another start at a different
position, and requires valid data and notification partition metadata and
snapshot checkpoints. Aborted, skipped and unobserved starts fail closed.
It also persists a final snapshot marker from the collection topic and waits
for it as well as the completion notification before choosing an end offset;
Kafka retention gaps fail closed. Empty collections do not produce that marker
and cannot yet complete. The marker does not by itself prove safe correlation
across a connector restart or validate the full rebuild/cutover workflow.
The disposable probe verified a 32-row snapshot, rejection of a second start
notification, and rejection after Kafka discarded part of the snapshot. An
additional check waits for a committed, non-snapshot Connect source offset, but
its durability and ordering relative to both topics are not yet proven. A
follow-up probe drained the 32-row snapshot and a subsequent insert after a
non-snapshot offset was observed.

A test-only Celery task also exercised the scheduled ingestion helper against
real services with external-operation tracking disabled; it did not bypass the
normal task's MongoDB gate. A worker killed after its ClickHouse write but
before its Kafka commit left the source ingestion lock in Redis; a restarted
worker queued a retry rather than consuming immediately. Do not clear that lock
without proving old work has ended. Production task execution, tracking,
automatic recovery and fencing remain unvalidated.

Next step: validate production worker failure/restart and snapshot completion,
then implement and test the coordinated rebuild, historical backfill and oplog
recovery. Preserve the MongoDB worker gate in normal deployments.

December 10 checkpoint: the previously interrupted disposable probe passed.
With heartbeats enabled, an idle 32-row snapshot drained into staging and the
empty collection's idle connector checkpoint was observed, although its rebuild
remained gated because it has no final snapshot marker. The probe also repeated
the test-only worker crash and replay checks. This does not establish
cross-topic ordering, safe restart correlation, production worker recovery or
an empty-collection cutover barrier. The isolated test containers were removed;
the existing development services and data were not changed.

December 10 connector recovery follow-up: after draining the 32-row snapshot,
the disposable probe stopped the connector, updated a source document while it
was stopped, then resumed it. An experimental active consumer started from the
saved rebuild checkpoint and applied the update to the staging table. Debezium
also emitted an initial-snapshot `SKIPPED` notification on resume; the rebuild
consumer rejected it without committing that notification. The probe advanced
the disposable notification group manually only to test a separate synthetic
restart notification; this is not a production recovery procedure. Design and
prove safe handling of a resumed connector's notification before enabling
rebuilds. This was a clean stop/resume after snapshot drain, not a crash during
snapshot, production cutover, or proof of cross-topic ordering. The complete
isolated probe passed and cleaned up its own containers.

December 10 notification-drain fix: a rebuild could report that its snapshot
was drained while restart notifications were already queued behind the current
batch. MongoDB rebuilds now also wait for the notification consumer to reach
the current topic end, and reject missing or invalid notification offsets
without committing the batch. The previously failing focused regression and a
grouped run of 68 MongoDB and relational CDC tests passed. The disposable
Debezium/Kafka probe also passed with a backlog followed by a restarted-snapshot
notification. A separate grouped run of 36 task and control-plane tests passed
with an isolated local-memory cache; it did not test Redis behavior. This check
is not a fence: a new notification can still arrive after the end-offset check
and before publication. Connector restart correlation, concurrent cutover and
external-write fencing remain open; the production gate remains closed.

December 10 recovery hardening: the MongoDB connector now requests a 10-second
heartbeat. The isolated snapshot probe passed using the actual connector
configuration, including the idle 32-row snapshot and the gated empty
collection. The MongoDB rebuild consumer validates the snapshot and Kafka
checkpoints before creating its staging table; the wider rebuild task is still
gated.

CDC ingestion and rebuild lock release now uses an atomic owner-token check.
An expired owner cannot delete a successor's Redis or local-memory lock;
unsupported cache backends fail closed and missing or replaced locks are
logged. A disposable Redis 7 test verified acquisition, contention, owner
release and preservation of a successor's lock after actual expiry, using both
default and compressed serialization. This is not a deployment fence: an
expired or paused worker and its delayed external requests can still execute.

An isolated single-member MongoDB outage probe paused and resumed its MongoDB
container without issuing writes during the pause. The warehouse rows and
source checkpoint stayed stable during the pause; after resume, the experimental
consumer applied the subsequent insert and update in Kafka partition order.
The consumer offset advanced from 2 to 4, and the final rows matched. The
source checkpoint changed, but inequality of opaque checkpoints does not prove
the preceding event was durably checkpointed or establish cross-topic ordering.
An earlier timed-out write was observed after resume, demonstrating that a
timeout is not proof the write failed. This probe does not test replica failover,
oplog exhaustion, production-worker recovery or safe cutover. Its disposable
resources were removed.

The final grouped CDC, rebuild, ingestion and lock run passed 108 tests with
two SQLite row-locking tests skipped. Migration consistency was checked with an
in-memory database. MongoDB CDC and CDC-to-batch switching remain disabled.
The grouped run used SQLite and a local-memory cache, except for the opt-in
real-Redis lock check. The row-locking skips require a suitable database for
concurrency validation. A subsequent grouped run of 40 tests passed with both
Redis serialization configurations. To rerun the real-Redis check against a
disposable instance, from `ReportHub/` use:

```bash
DJANGO_SETTINGS_MODULE=tests.integration.mongo_cdc_settings \
REPORTHUB_CDC_LOCK_REDIS_URL=redis://127.0.0.1:PORT/9 \
./venv/bin/python manage.py test etl.test_cdc_ingestion_lock.CdcIngestionRealRedisTests
```

Replace `PORT` with the disposable Redis port; the test uses and deletes only a
unique test key. It is skipped unless the URL is provided.

Debezium 3.5.2 source review: the MongoDB snapshot implementation sends its
successful collection-scan notification without a scanned-row count, including
for an empty collection. The initial-snapshot notification service assigns a
new UUID to each notification rather than sharing a snapshot-run ID. These
fields therefore cannot by themselves prove an empty snapshot or correlate a
restart with the earlier snapshot. See the upstream
[MongoDB snapshot implementation](https://github.com/debezium/debezium/blob/v3.5.2.Final/debezium-connector-mongodb/src/main/java/io/debezium/connector/mongodb/MongoDbSnapshotChangeEventSource.java)
and [notification service](https://github.com/debezium/debezium/blob/v3.5.2.Final/debezium-connector-common/src/main/java/io/debezium/pipeline/notification/InitialSnapshotNotificationService.java).

November 27 checkpoint: the latest grouped run passed 69 focused tests. A
previous disposable MongoDB, Debezium, Kafka, Redis and ClickHouse probe timed
out waiting for the additional source-offset check on an idle snapshot. A
follow-up passed after inserting a post-snapshot event, including an initially
empty collection which remained gated. An idle test with heartbeats also timed
out. Debezium's MongoDB source shows that heartbeat offsets can use a resume
token with no timestamp; validation now recognizes a BSON-encoded token without
logging its contents. A follow-up isolated probe was interrupted for the
requested shutdown before it completed. The cause of the timeout and
source-offset ordering guarantees remain unverified.
The probe's Celery task is test-only and does not prove production ingestion or
automatic retry. Existing services were left running and workers were not
restarted for these incomplete changes. MongoDB CDC and CDC-to-batch switching
remain gated.

November 27 update: existing ReportHub, ScanHub and test containers were
started without resetting volumes. A grouped run passed 64 focused tests and
the expanded disposable probe, including the test-only Celery consumer task
and the real ingestion task's MongoDB rejection. Full worker ingestion remains
gated and untested; no production gate or mode-change behavior was changed.
The in-progress rebuild consumer now uses MongoDB's typed mapper, and both
consumers fail closed if topic partition metadata is unavailable or the topic
does not have exactly one partition. New top-level document fields absent from
discovered metadata fail closed; fields not previously selected remain excluded.
These safeguards do not solve historical backfill when selected fields change,
or prove safe MongoDB rebuild cutover.

Open decisions: whether the customer string should also drive batch ingestion
and whether `mongodb+srv` needs live validation.

Shared-task status: no database type has reached the shared readiness and
switching stage. PostgreSQL, MySQL, SQL Server and Oracle have basic CDC and
single-table rebuilds tested locally, but readiness checks and safe
source-wide switching are incomplete for all four.

CDC-to-batch switching and cleanup recovery remain parked, not completed.
Outstanding delayed requests still need service-specific termination proof or
an explicit audited risk override; a fresh inventory is not proof. Do not
inventory or delete shared resources.

## November 17 operations checkpoint

The Operations logging work improves investigation of CDC failures; it does not
advance the CDC ingestion, readiness, fencing or switching checklists:

- Structured Python and Java stdout records, source attribution and normal-size
  exception/redaction probes are implemented. The separate Operations Plane
  has Live logs, explicit paginated log search, saved history and saved-event AI
  analysis. Logs are diagnostic evidence, not authoritative transition state.
- Search results are saved page snapshots in PostgreSQL, normally up to 25
  events per queried page; older snapshots can contain 100. Historical-entry
  text/level/source filtering and pagination use only that saved snapshot.
  New AI runs also use only its matching saved events, not the entire original
  ClickHouse range. Each run retains its own filters and can be reopened.
- Recorded Debezium messages include MongoDB change-stream/standalone failures.
  Treat these as evidence of the recorded operation, not a current readiness
  assessment or permission to reconfigure a shared MongoDB instance.
  A RUNNING connector/task or successful log query does not prove CDC parity.
- Docker transport-fragment reassembly, broad source coverage and operational
  failure recovery remain open logging work. An AI summary cannot establish
  that a complete exception, source event stream or cutover was captured.

November 22 update: the running Collector's supervisor, source policy and
mounted configuration match the current source files. Live delivery and
attribution remain unverified; follow the current
[logging handoff](./OPERATIONS_LOGGING_HANDOFF.md). The November 18 stopping
checkpoint remains there as historical context.
The user requested host shutdown after saving documentation. Keep OTel;
fragment reassembly and replacement-collector work are parked. None of this
changes the MongoDB parity priority or any CDC switching/cleanup gate.

**Resume CDC work here:** extend validation of the in-progress MongoDB ingestion
mapping beyond the passing disposable consumer/ClickHouse probe, preserving
typed BSON identity, offset/write ordering and existing batch behavior. Exercise
actual workers and recovery scenarios. Extend the Control Plane topology check
to full readiness without silently rewriting URIs or enabling CDC. Resolve the open MongoDB
decisions above before expanding supported behavior. Keep the experimental
CDC-to-batch executor and MongoDB CDC gates closed until their separate safety
and end-to-end requirements are met.

## Database CDC baseline

- PostgreSQL, MySQL, SQL Server and Oracle support relational CDC. Local tests
  have verified insert, update and delete propagation to ClickHouse and
  single-table rebuilds followed by further changes for all four.
- They are not equally validated in every failure scenario: the detailed
  rebuild crash/cutover exercises are MySQL-specific, while the live
  staging-overlap and worker-retry tests are PostgreSQL-specific. Further
  source-specific snapshot, permission, recovery and operational validation
  remains. Shared readiness checks and safe source-wide switching are not
  complete for any of them.
- MongoDB currently uses batch refresh only. A MongoDB connector configuration
  exists, but the control plane and ingestion worker explicitly reject MongoDB
  CDC. The consumer has experimental MongoDB event mapping, but MongoDB rebuilds
  are also blocked. Do not treat the connector configuration as working CDC.
- A separate persistent single-node MongoDB replica-set fixture now starts and
  stops with the test database script. Its change stream has been tested for
  inserts, updates and deletes; restart preserved data and authentication.
  ReportHub verified authenticated replica-set discovery, and Kafka Connect
  verified TCP reachability. This fixture test does not test Debezium, Kafka,
  ClickHouse, replication or failover.

## MongoDB CDC parity checklist

- [x] Add an authenticated, persistent single-node replica-set fixture without
  changing the existing standalone MongoDB data. Its normal start and stop are
  included in [start_test_dbs.sh](./tests/start_test_dbs.sh); the
  `--mongo-cdc-only` option starts only the fixture.
- [x] Run a disposable MongoDB/Kafka/Connect probe with the installed Debezium
  3.5.2 connector. After supplying `replicaSet=rs0` in the probe, it captured and
  checked snapshot, insert, full update and delete events, BSON/nested values,
  and distinct ObjectId and string IDs with the same text. It uses no shared
  services and removes its uniquely named containers.
- [ ] Complete connector configuration and snapshot validation: the connector
  URI comes from the customer connection string, and the read-only `setName`
  check is implemented and tested. The disposable probe verified Debezium using
  the URI from a stored encrypted profile. Still to validate: broader collection
  selection, snapshot completion, `mongodb+srv`, and supported deployment types.
- [ ] Decode MongoDB's observed Debezium format: snapshot/insert/update `after`
  values and keys are Extended JSON strings, while deletes have no before/after
  image and must use the key. Preserve BSON identity across types; an ObjectId
  and a string can contain the same text but identify different documents. The
  user chose type-aware IDs in reports. A decoder now produces canonical Extended
  JSON IDs and checks the key against the document. Unit tests cover malformed
  and mismatched keys; the isolated Debezium probe exercises the decoder on real
  snapshot, insert, update and delete events with distinct ObjectId and string
  IDs sharing the same text. The decoder is wired into the ingestion and
  rebuild consumers; the full MongoDB rebuild workflow and CDC remain disabled.
- [ ] Implement and test snapshot and streaming ingestion for MongoDB
  collections. Define stable `_id` identity and BSON/nested-value mapping,
  including non-ObjectId IDs, schema changes, missing/null fields, updates and
  deletes. Preserve ordering, replay/idempotence and commit offsets only after
  successful warehouse writes. Fail visibly when a value or event cannot be
  represented safely. The in-progress consumer uses canonical Extended JSON for
  `_id` and nested values, handles selected scalar types, and rejects type
  mismatches, non-finite floats and Decimal128 instead of losing precision.
  MongoDB field types are sampled, so mixed types and schema drift still need
  deliberate handling. Unknown top-level fields stop processing rather than
  silently losing schema changes. An existing warehouse keeps consuming
  previously selected fields even if deselected, and adding a field or changing
  its warehouse type fails closed pending a coordinated rebuild and historical
  backfill. Offset-derived versions require exactly one
  Kafka partition per MongoDB collection topic. The disposable probe exercises actual ClickHouse
  ingestion and replay, including a test-only Celery task; it does not exercise
  the gated production ingestion path or all failure scenarios.
- [ ] Add read-only MongoDB CDC readiness checks to the control plane for
  supported topology/version, change-stream access, permissions and
  connector-network reachability where verifiable. Show failed, unknown and
  stale results and actionable customer guidance; never silently change the
  database or enable CDC. Test standalone, healthy, insufficient-permission and
  unreachable cases. The source edit page offers administrator-only topology,
  version, deployment-wide change-stream and bounded collection access checks
  against saved configuration, with ephemeral results and explicit unverified
  prerequisites; it is not a full readiness verdict.
- [ ] Run isolated end-to-end snapshot and insert/update/delete tests through
  Debezium, Kafka, actual workers and ClickHouse. Include concurrent writes,
  restart/replay, failed warehouse writes, source outages and oplog-retention
  recovery. A one-member fixture does not test replica failover.
- [ ] Design, implement and validate MongoDB single-collection rebuilds,
  monitoring, resume and explicit retained-resource cleanup to match the
  relational workflows. Cover MongoDB-specific snapshot and connector
  semantics, permissions and failure recovery; do not assume relational
  rebuild/cleanup behavior is sufficient.
- [ ] Preserve existing MongoDB batch sources and fail-closed mode-change
  behavior. Design and test MongoDB-specific batch/CDC transitions separately
  before including it in source-wide switching; the shared fencing and
  recovery blockers remain unresolved for all databases.
- [ ] Only expose MongoDB CDC after its implementation and end-to-end checks
  establish the intended behavior. Document supported topologies, prerequisites,
  operational limits and remaining parity gaps.

## Completed work

Completed staging, cleanup, migration and probe work is summarised in
[ROADMAP.md](./ROADMAP.md) and recorded in git history. Only open items are
tracked here.

## Remaining work checklist

### Rebuild-resource cleanup

- [x] Reconcile the historical-field migration drift and pass the migration
  consistency check and focused tests in isolation.
- [x] Validate read-only inventory and selected eligibility checks against
  disposable connector, PostgreSQL, Kafka and ClickHouse services. Repeat all
  inventory and deletion scenarios with
  `REPORTHUB_CDC_CLEANUP_INVENTORY_TEST=1 venv/bin/python -m unittest -v tests.infrastructure.test_cdc_cleanup_inventory`
  from the ReportHub directory, with the local `reporthub-app` image available.
- [x] Correct Kafka group/topic deletion client APIs and validate confirmed
  deletion and active-group failure against disposable services with the
  installed kafka-python 3.0.13. The 2.x API shapes are covered by mocks, not
  a live integration test.
- [x] Validate a PostgreSQL slot permission failure and a real solo-worker
  interruption at a controlled read-only boundary, using disposable services.
- [x] Validate a ClickHouse drop permission failure and delayed connector
  deletion following a real worker interruption, using disposable services.
- [ ] Validate remaining service permission failures and interrupted operations.
  Establish automatic proof where possible; a risk override is not proof.
- [ ] Extend uncertainty protection beyond the guarded deletion UI paths to
  direct record deletion, metadata changes and duplicate or recreated source
  profiles; the current source-scoped guard depends on those records.
- [ ] Check the cleanup source and attempt pages in a browser; they have only
  been covered by unit tests.
- [ ] Document verified operating and recovery procedures before using cleanup
  on shared or production resources; never automatically delete retained
  resources.

### Fencing and recovery

- [ ] Design and validate an automated source-scoped fence covering CDC
  ingestion and rebuilds, keyless refreshes, report reads, queued work, old
  workers, direct clients and delayed external requests. A database lock or
  separate credentials alone cannot establish this fence.
- [ ] Prove outstanding requests have terminated and implement safe recovery
  for uncertain external-operation records and interrupted work. An expired
  lease, old record, successful cancellation or missing active query is not
  proof of termination.
- [ ] Implement and test recovery for uncertain ClickHouse exchange/rename
  commands, including lost responses and delayed execution, before retry or
  finalization. UUID checks alone are insufficient; the exchange primitive
  cannot run inside an enclosing database transaction.
- [ ] Coordinate report reads and metadata during publication. Sequential
  exchanges must not expose batch tables to reports still using CDC metadata;
  cover lost PostgreSQL connections and direct ClickHouse readers.
- [ ] Revalidate staging, source/table membership and physical identities
  under the complete fence. Account for untracked metadata writers and future
  mode-switch cycles; mode provenance is not a generation fence.

### Identities and deployment

- [ ] Review an existing PostgreSQL ownership/grant transition: inventory
  multiple owners, schemas, extensions, grants, sessions, shared objects,
  tables, sequences and future-object privileges. The tested single-owner
  candidate is not a production procedure; default privileges are not
  retroactive.
- [ ] Validate the migration gate with actual application web/worker commands
  and deployment paths, including failure, existing processes, and a fresh
  migration job on every deployment.
- [ ] Design and validate coordinated rollout that removes privileged
  credentials from runtime environments and mounted configuration, upgrades
  producers/workers, and retires old clients, identities and sessions. Merely
  selecting `APP_*` credentials does not remove access to legacy credentials.
- [ ] Extend restricted-identity real-worker tests to CDC ingestion/rebuilds
  and all supported source databases. Restricted report/batch worker and
  read-only PostgreSQL source probes already pass; cancellation scenarios still
  use privileged source connections.

### Staging, switch and end-to-end validation

- [ ] Validate staging and interruption recovery for PostgreSQL, MySQL,
  SQL Server and Oracle, including concurrent writes/deletes, other crash
  boundaries, batch-worker overlap and source-specific permissions. Local
  staging matched rows for all four; the verified live CDC overlap and worker
  retry scenarios are PostgreSQL-specific and do not prove full cutover safety.
- [ ] Validate source-driver streaming and large-table performance. Staging
  currently holds a checkpoint transaction for a whole table and restarts that
  table after interruption.
- [ ] Once fencing, recovery and rollout guarantees are enforceable, expose
  confirmed switch and resume actions in the control plane, with visible
  progress, errors and safe recovery. Keep the executor fail-closed until then.
- [ ] Validate the complete workflow with real workers and live CDC streams
  across supported relational databases, including concurrent source writes,
  inserts and deletes, worker interruption, retries and report continuity.
- [ ] Provide operational guidance for lag, restart/replay, failed cutovers and
  retained resources based on the verified workflow.

### Separate optional improvement

- [ ] Design immediate control-plane query cancellation and race handling if
  needed. Existing report/source cancellation is cooperative; immediate
  cancellation would not replace the required external-write fence.

## Safety and continuation notes

- Do not enable the experimental transition setting, remove the executor gate,
  or expose a switch based only on candidate role or cancellation tests.
- Do not run inventory/deletion against shared resources or use production
  credentials for probes. Cleanup requires a fresh reviewed inventory and
  explicit confirmation.
- The maintenance worker runs as the `reporthub_celery_maintenance_worker`
  container. Its response to a ping does not validate cleanup on shared
  resources. Do not use cleanup on shared resources before the remaining safety
  work and validation.
- Schema migrations: before applying one, confirm the maintenance worker has no
  running task (`docker logs --since <time>` should show no received tasks
  without a matching success or failure), stop the container, run
  `venv/bin/python manage.py migrate control_plane <name>` from the host,
  restart the container, and check it with
  `docker exec reporthub_celery_maintenance_worker celery -A config inspect ping`.
  Migrations `0049` and `0050` followed this procedure. Other workers keep old
  code until restarted; `0050` only adds a nullable column, while `0049` needs
  old cleanup workers drained first.
- Preserve the existing uncommitted work across sessions. Inspect `git status`;
  do not reset, commit, rotate credentials, or remove volumes without approval.

## Useful references

- [Operations logging continuation and validation](./OPERATIONS_LOGGING_HANDOFF.md)
- [CDC transition implementation](./control_plane/views/cdc_transition.py)
- [Staging and cutover primitives](./etl/cdc_to_batch.py)
- [CDC task and writer guards](./etl/tasks.py)
- [CDC connector and event processing](./etl/cdc.py)
- [MongoDB CDC fixture test](./tests/infrastructure/test_mongo_cdc_fixture.py)
- [Isolated MongoDB Debezium probe](./tests/infrastructure/test_mongo_cdc_debezium.py)
  and [probe implementation](./tests/integration/mongo_cdc_probe.py)
- [External-operation tracking](./etl/cdc_external_operations.py)
- [Report/cutover coordination](./control_plane/metadata_guard.py)
- [Cleanup view](./control_plane/views/cdc_cleanup.py),
  [cleanup service](./etl/cdc_cleanup.py), and
  [cleanup migration 0047](./control_plane/migrations/0047_cdc_resource_cleanup.py)
- [Cleanup view tests](./control_plane/test_cdc_cleanup.py) and
  [cleanup service tests](./etl/test_cdc_cleanup.py)
- [Restricted-identity probes](./tests/infrastructure/test_service_identities.py)
  and [real-worker cancellation tests](./tests/infrastructure/test_celery_cancellation.py)
- [Disposable cleanup inventory test](./tests/infrastructure/test_cdc_cleanup_inventory.py),
  [Compose stack](./tests/docker-compose.cdc-cleanup.yml) and
  [inventory probe](./tests/integration/cdc_cleanup_inventory_probe.py)
- [Migration-gate tests](./tests/infrastructure/test_migration_gate.py),
  [ClickHouse cutover tests](./tests/integration/test_cdc_to_batch_live.py), and
  [live PostgreSQL CDC stream test](./tests/integration/test_cdc_to_batch_stream_live.py)
