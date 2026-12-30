# Changelog

## 1.14.0 - 2026-12-30

**For a service that adopts this version from 1.13.0: take the version, nothing else.** No
changeset, no column, no index, no property that must be set; the ops OAS fragment is unchanged.
Every service sees 14 new series a pod (failed attempts, wait, send slots, below); every meter of
1.13.0 stays with its tags and values, and without the new `opentmf.outbox.receivers` the gauges are
read by the statements of 1.13.0. A service with `opentmf.outbox.names` gets four more gauges by
itself. A cancel or an unpark refuses in one case more ("Fixed").

### Added

- **The parked rows by receiver and cause** - off unless `opentmf.outbox.receivers` is set. A
  service names its receivers and lists each one's destinations: a topic or any other destination,
  compared exactly, or an http(s) address with nothing behind its host and port, which stands for
  every address there. The new gauge `opentmf.outbox.receiver.parked` counts the parked rows of both
  lanes by `receiver` - a name of the list, or `other` - and `cause`: `refused` (a
  `TerminalOutboxException`: a repeat cannot change the answer), `gaveUp` (any other failure: every
  attempt was used) or `unknown` (the stored text does not begin with a failure's type name). A name
  comes from the configuration only, so an address, a path or an id never becomes a label: 20 names
  and 100 destinations at most, checked at the start. Nothing is added to the table: the cause is
  read from `last_error`, so rows parked before the upgrade count too. It is read after the other
  gauges, on their schedule, and fails alone.
  **Limits, all in README "Parked rows by receiver":** a subclass of `TerminalOutboxException`
  whose name does not end so reads `gaveUp`; a 4xx through the library's own HTTP publisher reads
  `gaveUp` as well, because that publisher retries it.
  Measured: 100,000 parked rows in 0.12 s, 500,000 in 0.42 s, and in up to 3.5 s when each has an
  address of its own; not measured on a table that is not in memory.

- **The waiting rows by name and lane.** With `opentmf.outbox.names` set, four more gauges by
  `name` and `lane` (`ordered`, `concurrent`): `opentmf.outbox.name.lane.due`, `.held`, `.parked`
  and `.relay-lag`, eight series for each name and each pod. The four by name keep their names, tags
  and values; both come from one reading, so the lanes of a name are always its whole. No further
  property, and the index of the names serves it; the statement took 0.14-0.18 s instead of
  0.11-0.12 s over 500,000 open rows.

- **A cancel that takes a row only while it is parked:**
  `OutboxMaintenanceService.cancelParked(id, parkedOn)`. It closes the row only if it is parked and
  has been since exactly the instant the caller read. A row that was given back since, or given back
  and parked again, is refused with the new `OutboxRowNotParkedException`, an
  `IllegalStateException` that carries the row's present `parkedOn`; relayed, cancelled and unknown
  rows are refused as by `cancel(id)`, which stays as it is. Pass `parkedOn` as it was read, to the
  microsecond: a value cut to milliseconds is refused. A Java call only, no ops route.

- **Three meters every service has,** counted in the pod with no database read, 14 series a pod, no
  destination in any label:
  `opentmf.outbox.failed` by `lane` and `outcome` (`retry`, `parked`, `dropped`) counts the failed
  attempts, so a receiver that refuses everything shows before its rows are parked;
  `opentmf.outbox.wait` by `lane` times a row from the instant it was deliverable to the start of
  its send, for rows relayed at their first attempt;
  `opentmf.outbox.send-slots.busy` and `.max` show how many of the CONCURRENT lane's send slots are
  taken, and of how many.

### Fixed

- **A cancel or an unpark went by an old picture of the row when its transaction had read the row
  before** (since 1.1.0, whose lock on the row was to rule this out). A transaction that listed or
  inspected a row and then cancelled it judged the values it had read first: a row relayed, or
  claimed by a relay, between the two - one on hold whose hold had just ended, say - was cancelled
  without a refusal, and the caller was told that nothing had left. Both calls now read the row
  again under its lock - one more read by primary key - and refuse as documented. Calls without an
  earlier read, the ops routes among them, were right and answer as before.

- **`opentmf.outbox.priority.wait` counted a row that had been parked and unparked** (since 1.13.0,
  only with the priority classes on), with all the time it was parked: an unparked row starts at
  attempt zero again. It is left out now, as documented for every row that was sent before.

- **A row whose booking hook throws the same exception object again was never booked** (since
  1.9.0): a hook that rethrows the failure it is given, for example. A failure booking the hook
  refuses is booked once more without the hook, so that the attempt counts and the row's budget ends
  it; with one exception object for both refusals that last booking broke off, and the row was sent
  again after every lease. It is booked now.

### Dependencies

- tmf630-toolkit 3.6.0 → 3.7.0 (an optional dependency, behind the ops endpoints' list filters).
  The ops lists answer as before; the toolkit's new meters are for lists whose total it counts
  itself, and theirs is counted by Spring Data.

## 1.13.0 - 2026-12-28

**For a service that adopts this version: paste the ops OAS fragment again.** It has one new
property, `priority`, on `OutboxRow` - a string (`HIGH`, `NORMAL`, `LOW`) or null, not required.
It is an addition to the service's own contract: a MINOR of it. And regenerate a schema snapshot:
one changeset joins the changelog, `011-outbox-priority`. README "Upgrading to 1.13.0" has the
steps. **Roll at a low backlog:** as the column arrives, a pod of 1.12.0 may send a few rows twice,
at most one for each of its pooled connections, with the same idempotency key. The changeset
waits 5 seconds at most for the table's lock; behind a longer transaction the start fails and the
next one tries again.

### Added

- **A row can carry a priority class, and the relay can serve the classes with a reserved
  share.** `OutboxAppend.withPriority(OutboxPriority)` gives a row its class - `HIGH`, `NORMAL` or
  `LOW`; none is `NORMAL` - stored in the new nullable column `priority` (changeset
  `011-outbox-priority`: no default, no rewrite, no index) and never changed.
  **Off by default:** with `opentmf.outbox.priority.enabled=false` a class is stored and not read,
  and the relay runs the claim statements of 1.12.0, their text unchanged - except while a
  receiver is limited (below, on by default) or a transport paused: the claims then read past the
  rows they leave with statements of their own. With it `true` the CONCURRENT lane's claim serves
  `HIGH` first, then `NORMAL`, then `LOW`, and keeps `priority.reserved-share.normal` percent
  (default 20) of the claimed rows for `NORMAL` and `priority.reserved-share.low` percent (default
  10) for `LOW` while they have rows due - over consecutive claims, so a claim with room for one row
  gives `LOW` every tenth row. No class starves under a standing flood of a more urgent one.
  **The rows of one ordering key keep their order whatever their classes:** a key is served in the
  turn of its most urgent due row, and what leaves is the key's first due row - an urgent row
  brings the earlier rows of its key along and never passes them. The key locks, the re-check
  across pods and the key's run are unchanged and read no class. Pods with the switch on, pods
  with it off and pods of 1.12.0 keep every key's order together on one table.
  **To switch on,** include the new opt-in changelog `db/changelog/opentmf-outbox-priority.sql`
  after the library's own - four partial indexes over the open CONCURRENT rows, built
  `CONCURRENTLY` - and set the property. While an index is missing or invalid the relay claims as
  with the switch off, and goes over by itself once all four stand (below). A service that does
  not switch on includes nothing and pays for no index. A service with a large table may build the
  four itself while it runs: README "Priority classes" has the steps and the statements, and over
  four valid indexes the opt-in changelog is marked ran and rebuilds none. An index of the right
  name that differs from the library's is named in one WARN.
  **Limits, all in README "Priority classes":** the CONCURRENT lane only - an ORDERED row is sent
  in `id` order whatever its class (one WARN per pod says so; the library's Kafka publisher is
  ORDERED unless `opentmf.outbox.kafka.lane=CONCURRENT`); the class orders the claims, so a row
  already claimed is not overtaken and an urgent row still waits for the hand-off queue and a free
  slot; the share counts rows, not send time; each pod keeps its own account of the shares; the
  urgency and the shares hold only in the pods that have the switch on.
  **Measured** on 5,000,000 relayed rows with 120,000 open: the four indexes built in 11 s and
  took 9 MB; a row's append, lease and booking wrote 15-30 % more write-ahead log; a claim of 8
  rows read 406 buffers in 3-5 ms (111 in about 1 ms without classes). `OutboxPriorityPlanIT`
  pins the plans, under custom and generic plans and in three states of the statistics, and that
  no statement of the relay without classes ever reads a class index.

- **A receiver that hangs or fails slowly holds one CONCURRENT slot per pod - on by default.**
  A send holds its slot until it ends, so a backlog for a receiver that never answers, or
  answers its error after seconds, took every slot of every pod, and the rows of the receivers
  that answer waited behind it (measured on 1.12.0: 2,000 rows for a receiver failing after
  11 s, two pods of eight slots - the rows of a healthy receiver waited a median of 279 s). Now,
  after `opentmf.outbox.concurrent.slow-receiver.after-failures` (3) sends to one receiver in a
  row that failed only after holding their slot longer than `slow-receiver.slower-than` (1 s),
  that receiver's rows hold ONE slot of the pod; its other rows are left by the claim - not
  leased, not attempted, no attempt paid, due as before, their keys' order kept - and the other
  receivers keep the slots. However large that backlog, with ordering keys or without, the claims
  read past it, window by window, and the sweep of a quiet pod reads on, 500 rows at most. Every
  send that succeeds, or that fails at once and so holds no slot, doubles the slots it may hold, and
  with all of them the limit is gone; the rows left are due at once. A send that never returns stops
  counting against its receiver at its send bound. A receiver is what the publisher names by the new
  default method `OutboxPublisher.receiver` (null = never limited): the library's HTTP publisher
  names the address's origin (the scheme's default port left out, so `https://h` and `https://h:443`
  are one), its Kafka publisher none; a publisher of the service's own is covered once it names its
  receivers. The new gauge `opentmf.outbox.receivers.limited` counts the receivers a pod limits (0
  from the start), and a WARN line names each. `after-failures: 0` switches it off.
  **Limits, all in README "A receiver that hangs or fails slowly":** the limited receiver's
  rows go out one at a time per pod and park far later than before; a receiver that mostly
  fails slowly is held too, also when it answers now and then; the first slow sends still take
  the slots once, for one send's length; a send that does not hear its interrupt keeps its thread
  and one slot until the pod restarts, so give the client a read timeout; per pod and in memory;
  one origin is one receiver, so a hung backend behind a gateway that otherwise answers is not
  limited, and an installation with all its receivers behind one gateway address has one limit for
  all of them; the CONCURRENT lane only.
  **Measured** (the invariants suite's F6, the two cases that were red and switched off since
  they were written): 2,000 rows due for a receiver failing after 11 s - the rows of a healthy
  receiver beside them waited 116 ms at the median and 5.3 s at most, none past the bound of
  11 s, the slow receiver holding two of sixteen slots after the first 20 s; 178 ms and 1.3 s
  with a receiver that never answered. A receiver failing one request in ten was not held.

- **Six meters by priority class,** only with the classes on: `opentmf.outbox.priority.pending`,
  `.parked`, `.in-flight`, `.relay-lag` (gauges), `.relayed` (counter) and `.wait` (timer), each
  three series by `priority` = `high`, `normal`, `low`. They count the CONCURRENT lane's rows
  only, each row in its own class; the meters by lane keep their names, tags and values.
  `relay-lag` by class leaves parked rows out, so it grows only while a class is not served;
  `wait` is the time from the instant a row became deliverable to the start of the send that
  relayed it, for rows relayed at their first attempt.

- **The waiting rows by names a service gives** - off unless `opentmf.outbox.names` is set. A
  name lists the `aggregateType`s that count under it; every other row counts under `other`. Four
  gauges by `name` over both lanes: `opentmf.outbox.name.due`, `.held` (its hold or its backoff
  has not passed), `.parked` and `.relay-lag` (the oldest due row's wait); with the priority
  classes on, the same four by `name` and `priority` for the CONCURRENT lane,
  `opentmf.outbox.name.priority.*`. Measuring only: the order in which rows leave does not
  change. No column is added, so rows written before count too. At most 20 names, checked at the
  start. The figures are read after the gauges by lane and fail alone.
  **To switch on,** include the new opt-in changelog `db/changelog/opentmf-outbox-names.sql` after
  the library's own - one partial index over the open rows, built `CONCURRENTLY` - and set the
  names; while the index is missing, invalid or of another shape the meters read NaN and nothing
  is read. A service without names has no index, no statement and no meter. The index holds the rows of BOTH
  lanes: ORDERED rows pay for it too. README "Waiting rows by name" has the steps, a way to build
  the index while the service runs, and the cost as measured: 100,000 open rows in a table of
  12 GB were counted in about 40 ms, 1,000,000 in about half a second; right after a fifth of the
  1,000,000 had been updated and not yet vacuumed it took 10 to 24 seconds, past the limit of 5,
  and the meters read NaN until a vacuum.

- **A missing opt-in index never refuses a start.** With the priority classes or the names
  switched on, each pod looks for their indexes at its start and at every `metrics-refresh`; the
  feature waits while one is missing or invalid, and goes over - or back - by itself, without a
  restart. A WARN says what is missing, once for each change, and the new gauge `opentmf.outbox.indexes.missing`, by
  `feature` (`priority`, `names`), counts it: 0 when the feature runs. With neither switched on
  there is no look, no statement and no gauge. README "The indexes of an opt-in" also has the
  steps for a service that builds them from its own code.

- **The ops row view carries the class:** `OutboxRowView.priority` and the fragment's
  `OutboxRow.priority`, null for a row without a class - every row an earlier version wrote. The
  record keeps its constructor of 1.12.0.

### Changed

- `OutboxAppend` has one more component, `priority`, and `OutboxRowView` has one more component,
  `priority`. Both keep their constructors of 1.12.0, so code that builds them compiles and runs
  unchanged; code that destructures either record in a pattern names one more component. A test
  that compares a served row's JSON exactly sees `"priority":null` at its end.

- **A record too large for Kafka is parked at its first attempt, with its size.** The library's
  Kafka publisher now answers Kafka's `RecordTooLargeException` - the producer's, against its
  `max.request.size`, or the broker's, against the topic's `max.message.bytes` - with a
  `TerminalOutboxException`: the row reaches its exhaustion outcome at that attempt (parked, by
  default), and its `last_error` names the record's size - key, value and headers in bytes,
  computed from the record - the producer's `max.request.size`, and Kafka's own words. Sizes and
  names only: never the payload, the key or a header's value. Up to 1.12.0 the row was retried
  through its whole budget (ten attempts, about half an hour with the defaults) and parked with
  `KafkaException: Send failed`; no retry could have made the record fit. Every other failure
  keeps its retry path. A publisher of the service's own is not touched. README "A record too
  large for Kafka".

### Fixed

- **CONCURRENT rows without an ordering key, over a paused transport, no longer hide the rows
  behind them.** While a transport was paused (`claim-pause`, 1.11.0) its rows without a key were
  read from the first one on every claim: a backlog of them larger than the skip window (ten
  times the claim's room) hid every other CONCURRENT row of the pod until its rows had been due
  for `claim-pause.max` (1 minute by default). The claims now read on from where the last one
  got, as they always did for keys. **The order of a paused pod's claims changes with it:** rows
  with a key are taken in key order from the cursor and take turns with the rows without one, where
  both were taken in `id` order. A key's own rows keep their order. Such a claim reads up to ten
  times its room of EACH kind, where it read that of both together, but 1,000 rows in all at most
  (twice its room when that is more). The ORDERED lane is not touched.
- **Changeset `010-outbox-aggregate-lookup` (1.12.0) no longer drops an index that is already
  there.** For a large table README advised to build `ix_outbox_aggregate` out of band before the
  upgrade, but the changeset dropped it and built it again at the start. Over a valid index of the
  same three columns it is now marked ran. Its SQL and its checksum are unchanged, and a database
  that recorded it is not touched. The advice in README "Upgrading to 1.12.0" is corrected.
- A send failure whose chain of causes leads back into itself no longer holds the Kafka
  publisher's thread for good.

### Dependencies

- spring-boot-starter-parent 4.2.0 → 4.2.1: the library is compiled and tested against Boot
  4.2.1; a consumer's own parent wins at runtime. The requirement stays Spring Boot 4.1+.

### Build (contributors)

- pitest-maven 1.30.2 → 1.31.1 (the mutation profile only).
- maven-enforcer-plugin 3.7.0 → 3.8.0 (build only).
- The build requires Maven 3.10.2 or a later 3.10.x (3.9.x before); an older one stops at the
  enforcer.
- The invariants suite's two cases of a slow receiver's backlog beside a healthy receiver's
  rows, switched off since they were written, run with every build, and a third holds a
  receiver that mostly answers, then fails every request slowly, then answers again; ten
  scenarios (thirteen cases) cover the priority classes and the roll-out over 1.12.0.
  `-Dit.slow-receiver.after-failures=0` and `-Dit.priority.enabled=false` run them without the
  limit and without the classes.
- `OutboxSkippedRowsIT` counts, on PostgreSQL, the claims a row waits behind a backlog that is
  left - a limited receiver's or a paused transport's, with keys and without, with the classes
  off and on - and the claims a pass spends on classes with nothing to serve.
- `OutboxOnboardingIT` has cells for a database the released 1.12.0 changelog migrated, for a
  table locked while 011 waits, and for indexes built before the changeset that builds them.

## 1.12.0 - 2026-11-24

### Added

- **A row appended inside a span stores its trace context** (OUTBOX-AN-APPEND-CARRIES-THE-CURRENT-TRACE-1):
  an append that gives no `traceparent` header stores the current trace context - the W3C
  `traceparent`, and `tracestate` when there is one - as the application's Micrometer
  `Propagator` writes it for the current span of its `Tracer`. The relay then sends the event in
  that trace, through the `outbox relay` span. Up to 1.11.0 only a caller that put a
  `traceparent` on the row by hand kept its trace; an event appended while a message was
  processed left on a new trace. A `traceparent` the caller gives is stored as it is; an
  unsampled span is stored too; baggage is never stored. Nothing is stored without Micrometer
  Tracing (a new optional dependency), without a `Tracer` or `Propagator` bean or without a
  current span. **A service's test that compares a row's stored headers exactly will now see
  `traceparent` (and `tracestate`) on a row appended inside a span:** adjust the test, or set
  `opentmf.outbox.stamp-trace-context=false` (default `true`) to store only the headers the caller
  gives, as before. No signature changed; a new `OutboxWriter` constructor takes the trace
  context, the old ones store none.

- **A lookup of an aggregate's rows has an index** (OUTBOX-THE-LOOKUP-BY-AGGREGATE-HAS-A-PLAN-ON-A-LOADED-TABLE-1):
  changeset `010-outbox-aggregate-lookup` builds `ix_outbox_aggregate (aggregate_type,
  aggregate_id, id)` `CONCURRENTLY`, with its rollback. A service that looks up the newest row of
  an aggregate, or its newest row above an id, read the table by walking the primary key back over
  every newer row - every row for an aggregate not written yet: 250 ms at 1,000,000 rows and
  1.4 s at 5,000,000 on a seven-day table; 0.1 ms with the index. It costs about 80 bytes a row,
  1-6 % on an append's time and up to about twice the write-ahead log per append on a quiet table;
  the relay's statements keep their plans. The first 1.12.0 start builds it while the service
  runs (about 10 s at 5,000,000 rows; appends and the relay are not stopped), and the start
  lasts as long as the build: **a start-up probe shorter than the build kills the pod mid-build
  and every restart builds again** - with millions of rows give the probe the time, or apply the
  two statements out of band first (README "Upgrading to 1.12.0", item 5). Nothing to change
  in a service's code; a changelog run out of band applies the two statements outside a
  transaction (README "Upgrading to 1.12.0", item 5). **A service that keeps a schema snapshot,
  or a list of the changesets it expects, regenerates or extends it with `009-outbox-key-token`
  and `010-outbox-aggregate-lookup`** (README "Upgrading to 1.12.0", the third lead step). `OutboxAggregateLookupPlanIT` pins the lookup's plan
  and the relay's on a 1,000,000-row table.

- **The rows the retention prune deletes are counted as each batch commits**
  (OTMF-OUTBOX-PRUNE-STATEMENT-BOUNDED-AND-PLANNED-1): a new counter `opentmf.outbox.pruned`,
  tagged `state` = `relayed` | `cancelled` - the kind of row deleted, not an outcome of the prune.
  A prune call whose later batch fails (a statement cancelled by a timeout) answers with the
  exception and no count; the rows its earlier batches deleted are on the counter. Additive: one
  new meter and an internal event; no signature, statement, default, result or existing meter
  changed. The README's "The prune at scale" now says what bounds a call (one statement at most
  `maintenance.batch-size` rows; one call runs batches until `maintenance.time-budget` is spent -
  not one batch per call; a service with a statement or call limit under the budget sets the
  budget below it), what a cancelled batch leaves (rolled back whole, the earlier batches
  deleted, Spring's `QueryTimeoutException`), and that a batch's plan needs the table's
  statistics (on a never-analysed table PostgreSQL sorts the whole expired backlog per batch:
  `ANALYZE outbox` after a bulk load or a logical restore).

- **A row's sensitive text has a path of its own, and the views can leave it out**
  (OUTBOX-OPS-PAYLOAD-OWN-PATH-1). `GET /ops/outbox/{id}/payload` serves a row's stored payload
  and its full `lastError` - the failure's message, which for an HTTP 4xx or 5xx carries the
  receiver's whole response body. With the new `opentmf.outbox.ops.sensitive-in-views=false` the
  row views - inspect and the three lists - no longer carry them: `payload` is null and
  `lastError` holds the failure's kind only (the exception's type name, `unclassified` for any
  other text - also for a consumer's own exception named neither `...Exception` nor `...Error`),
  so a consumer's path rules can give the payload path a stricter role than the views. The default, `true`, leaves every response exactly as it was; `OutboxRowView` keeps its
  shape. The ops OAS fragment gains the operation (`getOutboxRowPayload`, schema
  `OutboxRowPayload`): re-paste it.

- **A service gives its rows' failure text itself**
  (OUTBOX-A-ROWS-LAST-ERROR-CAN-BE-GIVEN-BY-ITS-SERVICE-1). A failed attempt's `last_error` - served by the ops surface and printed in the relay's retry,
  park, drop and cancel log lines - is the failure's own message, and that can quote a
  receiver's response body or an address with its path. A consumer that declares an
  `OutboxFailureText` bean now gives that text: the bean is called in the failed attempt's
  booking with a read-only `OutboxFailureText.Row`, never the stored row; the library cuts the
  text to 4,000 characters, and a null or blank text or a bean that throws stores the failure's
  type name alone without rolling the booking back. `OutboxFailureText.typed` keeps the failure's
  kind for the views without the sensitive text. Without a bean the stored text is exactly the
  text up to 1.11.0; no schema, statement, view, metric or ops fragment changed.

### Changed

- **A key's consecutive rows leave as one unit, by default** (OUTBOX-A-KEYS-CONSECUTIVE-ROWS-ARE-RELAYED-AS-ONE-UNIT-1):
  one CONCURRENT claim now takes a key's head and up to seven due rows of its key right behind
  it, and one slot sends them in `id` order - a key's rows no longer wait a claim and a relay
  pass each. New property `opentmf.outbox.concurrent.key-run`, default `8`; **set it to `1` to
  relay one row of a key per claim, as up to 1.11.0.** What an adopter sees differ by default:
  - **a cancel of a row inside a claimed run is refused (409, `OutboxRowInFlightException`) and
    the row is relayed in order** - the run has leased it, as for any leased row. Up to 1.11.0
    only the key's head was leased, and the rows behind it could be cancelled until their own
    claim. The ops contract already declares this 409; the cancel operation's description now
    names a row waiting in its key's run.
  - the in-flight gauge counts the leased rows of a run while they wait for their send.
  Each row is still booked on its own, and its booking renews the next row's lease in the same
  transaction, so a crash mid-run redelivers only the row whose booking it interrupted. A run ends
  at the first row behind its head that is not due, at a failed send (the rows after it are
  released, due at once - a failed row may then be passed, as before) and at a row lost to
  another holder. Rows of one key are never in flight together, within a pod and across pods; a
  paused transport's probe stays one row; the rows of all runs of one claim stay within the
  lane's room. Two new claim statements, both plan-pinned under custom and generic plans; no
  schema change. The invariants suite's `KeyRunsIT` runs every cell at a run length of 1 and 8,
  and `-Dit.key-run=<n>` runs the whole suite at one.

### Fixed

- **A restore or a recreated table no longer makes new events look like duplicates**
  (OUTBOX-IDEMPOTENCY-KEY-REPEATS-AFTER-RESTORE-1). Up to 1.11.0 the `x-idempotency-key` was
  `<service>:outbox:<id>`, and the `id` repeats once the outbox table is recreated or the database
  is restored to a point in time: every new row then carried a key the consumer already held, and
  the consumer dropped the new event as a duplicate - no error, no lag, nothing in a log (measured
  on PostgreSQL with a real point-in-time recovery: 100 of 100 rows booked after the restore).
  Now the writer mints a random key token per row at booking, and the key is
  `<service>:outbox:<id>:<key_token>`. Upgrade notes (README "Upgrading to 1.12.0"):
  - **schema:** changeset `009-outbox-key-token`, one statement,
    `alter table outbox add column if not exists key_token uuid;` - nullable, no default, no
    rewrite. Nothing to do where the changelog is included by reference. Where it runs out of
    band, apply that statement before this version starts: a pod started on the 1.11.0 schema
    refuses to start, with one error naming changeset 009 and the statement;
  - **rows booked before the upgrade keep their 1.11.0 key**, so a retry across the upgrade is
    still recognised, and a row pending at a restore point and sent again keeps its key;
  - **the key is about 37 characters longer** (at most the service name + 64);
  - **a rolling start costs at most one duplicate per row**, and only for a row a new pod booked
    and both versions sent; roll at a low backlog;
  - **`OutboxHeaders.idempotencyKey(serviceName, id)` is deprecated**, unchanged; a consumer's own
    publisher switches to the new `idempotencyKey(serviceName, event)`, which builds the row's
    key (the 1.11.0 key for a row without a token). A consumer that parses the key must stop: it
    is opaque.

- **A stopping relay no longer uses the database while the application's pool closes**
  (OUTBOX-SHUTDOWN-THREADS-BEFORE-DATASOURCE-1). Up to 1.11.0 the relay stopped in its
  `@PreDestroy` without waiting for its threads: a send woken by the stop's interrupt (a Kafka send
  blocked on a dead broker, say) was still running after the context had closed, and the send
  heartbeat's renewal and the gauges' refresh went on and borrowed connections while the pool
  closed. Now:
  - the relay and the gauges' refresher are `SmartLifecycle`s in a phase after the web server's
    stop and before Spring Kafka's producers', so they stop before any bean is destroyed;
    `@PreDestroy` stays as the safety net and runs the same stop once;
  - one deadline: `shutdown-grace` for the claims, the ORDERED batch and the sends in flight
    together, then NOTHING more is booked (a send that returns later is redelivered once its lease
    lapses), what still runs is interrupted, and the stop waits for every thread of the library to
    end, up to the new **`opentmf.outbox.shutdown-join`** (default 5 s), with one warning naming a
    thread still running;
  - **the worst-case stop is now `shutdown-grace + shutdown-join` = 15 s with the defaults**, its
    threads ended; up to 1.11.0 it was up to three graces in turn, 30 s with the defaults, and its
    threads were not waited for. A consumer who sets nothing gets every other default unchanged;
  - **a send that completes at the instant of shutdown can be delivered twice** (its booking is
    not made; at-least-once, unchanged in kind).

  **What a consumer can notice:** the relay and the refresher now START when the context starts
  (its lifecycle start, after every singleton is created) instead of in their `@PostConstruct`. A
  bean whose own `@PostConstruct` appends a row still has it relayed - the relay's first pass picks
  it up once started - but nothing is relayed, and the gauges read NaN, until the context has
  started. A bean that relied on the relay already running during its own initialisation (a
  readiness check that waits for a row to be relayed inside `@PostConstruct`, say) must wait for
  the context's start instead (an `ApplicationReadyEvent` listener). A context that is stopped and
  started again restarts the relay and the refresher on new threads, Spring's test-context cache
  among the callers: it pauses a cached context when a test class switches to another one and
  restarts it when a later class reuses it. The restart waits for nothing: it runs only once every
  thread of the previous run has ended, and while one still runs (a blocking call that ignored the
  stop's interrupt) the start is refused with an ERROR naming it. A paused context with sends in
  flight waits for them as a real stop does, up to `shutdown-grace + shutdown-join`. The new gauge
  **`opentmf.outbox.relay.running`** reads 1 while this pod's relay runs, else 0.
- **The plain HTTP client follows no redirect on Jetty either** (OUTBOX-JETTY-FOLLOWS-NO-REDIRECT-1).
  Jetty's client follows a 3xx by default and Spring's factory left it so: for a consumer with
  Jetty (and no Apache HttpClient) on its classpath a redirect was followed into a second request,
  whose 2xx booked the row RELAYED although the receiver never processed the first - the 1.9.0
  promise "a 3xx is never followed" held only for the JDK's and Reactor's clients. The library now
  builds the Jetty client itself (`jetty-client` is an optional dependency of the library; a
  consumer brings it, as before): redirects off, its timeouts as before, `concurrent.max-in-flight`
  connections per destination.
- **A send that outran its bound now counts towards the claim pause**
  (OUTBOX-INTERRUPTED-SEND-COUNTS-FOR-PAUSE-1). The send heartbeat interrupts a send still
  running at its bound; the Kafka publisher then fails with Kafka's `InterruptException`, which
  is neither retriable nor a timeout, so `transportDown` said no and the failure never counted:
  a pod whose Kafka sends hung - a starved host, a client that does not return - went on taking
  the transport's rows instead of leaving them to the other pods (in 1.11.0, four counted
  failures and an interrupted fifth left the pod unpaused until the next retry). The relay now
  counts a send it interrupted itself, whatever the publisher makes of the interrupt. An
  interrupt it did not make - the lanes' own at shutdown - still counts nothing, and so does
  the lapsed lease the interrupted send leaves (the pod that books it never sent the row).
- **A transactional Kafka send is no longer interrupted while its producer is within its limits**
  (OUTBOX-TRANSACTIONAL-SEND-BOUND-1). With a `transaction-id-prefix` a send blocks up to
  `max.block.ms` in each of `initTransactions` (a new producer: the first send, or the next one
  after a failure closed it), the record's `send` and `commitTransaction`, but the Kafka
  publisher's send bound counted `max.block.ms` once. With a lowered `delivery.timeout.ms` and a
  slow transaction coordinator, the heartbeat interrupted sends that were going to succeed, and
  every retry - its producer closed by the failure, so new - paid the initialisation again: the
  row never got through (measured: three calls of 4 s each under a 5 s `max.block.ms` against a
  9 s bound, interrupted on every attempt). The transactional bound now counts `max.block.ms`
  three times; with Kafka's defaults it grows from 181 s to 301 s. A non-transactional producer's
  bound is unchanged. **Who was exposed:** a healthy transactional send could pass the 1.11.0
  bound only when `2 × max.block.ms` exceeds `delivery.timeout.ms + linger.ms + 1 s` (and
  `send-timeout`), and `3 × max.block.ms` the row's lease - Kafka's defaults miss it by one
  second; a producer with a lowered `delivery.timeout.ms` or a raised `max.block.ms` can meet
  it. **The cost:** a transactional send that truly hangs holds its row, its lease renewed, up
  to the longer bound before it is interrupted (README, "The Kafka publisher waits for its
  producer's own verdict").
- **A dispatch's trace no longer ends at the outbox** (OUTBOX-SEND-OBSERVATION-PARENT-1). The
  relay copies a row's stored headers onto the record, and with
  `spring.kafka.template.observation-enabled=true` Spring Kafka's send observation then replaced a
  stored `traceparent` with its own producer span's - a new trace's root, since nothing was current
  on a relay thread. The event a consumer read could not be joined to the request that appended
  it. The same held for an HTTP profile client built with an `ObservationRegistry`. A row whose
  stored headers carry a `traceparent` is now sent inside an `outbox relay` span, the stored span's
  child, so the producer or client span is its child and the header that leaves continues the
  stored trace. The span covers the row's whole round on its lane's thread - a queued lease's
  renewal, the send and the booking transaction - so the database statements of that round join
  the request's trace, with the claim's duration (`outbox.claim.ms`) and the wait from the claim's
  commit to the send (`outbox.queued.ms`) as attributes (OUTBOX-A-RELAY-PASS-THAT-MOVES-ROWS-IS-ONE-
  TRACE-1); the claim itself is not traced, so an idle pod's sweeps open nothing. Its start after
  the stored span's shows how long the row waited (README, "Trace continuity"). It opens for a
  consumer's own publisher too; `outbox.destination` is a Kafka topic as it is, a URL as its
  scheme, host and port only. A row without a stored `traceparent` is relayed exactly as before;
  the plain HTTP client, which has no observation, still forwards the stored header as it is.
  Where the application's `ObservationRegistry` has a meter handler, the span is also the timer
  `opentmf.outbox.relay`, for those rows only: it times the row's round (renewal, send, booking),
  not the send alone.
- **The HTTP publisher's plain client ends within the send bound, the connect included**
  (OUTBOX-HTTP-CONNECT-TIMEOUT-WITHIN-SEND-BOUND-1). Its read timeout was kept below the bound
  (the larger of `lease` and `send-timeout`), but its connect timeout only had to be positive: a
  connect plus a read could outlast the bound, where the send heartbeat interrupts the send and
  lets its lease lapse. With **Apache HttpClient 5** on the classpath it was worse: Spring 7's
  factory takes the read timeout only, so the connect ran Apache's own three minutes, past the
  default bound, and its blocking connect ignores the interrupt on a platform thread - the lease
  lapsed while the connect went on, another relay sent the row, and the first could still POST
  it: the row delivered twice, two sends to one receiver in flight at once. The JDK's and Jetty's
  clients were not exposed (their read timeout is a total from the request's start). Now:
  - the library builds the Apache client itself, with the connect timeout set on its connections
    (`httpclient5` is an optional dependency of the library; a consumer brings it, as before). Its
    read timeout remains per read: README, "Timeouts".
  - and turns off three of Apache's own defaults, each a 1.11.0 defect for every consumer with
    Apache on its classpath (the library's plain client was Apache's system client): **a 503 or a
    429 was sent twice inside one attempt** (Apache's retry strategy; the relay's budget never
    counted the second POST), **a 3xx was followed** into a second request whose 2xx booked the row
    RELAYED, and **at most five sends per receiver host were in flight** (Apache's pool), the lane's
    other slots waiting for a connection inside their send. Now no redirect is followed, Apache
    never retries (the relay does), and the pool holds `concurrent.max-in-flight` connections per
    route and in all. A profile client the consumer builds on Apache must do the same (README,
    "Timeouts").
  - **The default connect timeout scales down with a short bound**: unset, it is 10 s or a
    quarter of the bound, the shorter (a fixed 10 s before).
  - **The plain client's default read timeout is shorter by the connect time**: the bound less the
    connect timeout and a tenth of the bound - **98 s on the defaults (108 s before)**.
  - **Refused at boot now**: explicitly SET timeouts that cannot end before the bound - an
    `http.connect-timeout` at or past the bound, an `http.connect-timeout` plus an
    `http.read-timeout` (set, or derived from a set connect) at or past it, or an
    `http.read-timeout` set so close to the bound that the derived connect timeout no longer fits
    (a 30 s bound with a 29 s read timeout: 7.5 s + 29 s). The rejected value names the figures.
    Every configuration that leaves both timeouts unset boots as before.

### Dependencies

- spring-boot-starter-parent 4.1.2 → 4.2.0: the library is compiled and tested against Boot
  4.2.0; a consumer's own parent wins at runtime. The library's code is unchanged and uses
  nothing that 4.1 lacks, so the requirement stays Spring Boot 4.1+.
- sonar-maven-plugin 5.8.0.7211 → 5.9.0.7382 (build only).
- tmf630-toolkit 3.5.1 → 3.6.0 (an optional dependency, behind the ops endpoints' list
  filters): its case-insensitive filter operators no longer depend on the JVM's default locale.

### Build (contributors)

- **Snapshot normalization is off for every build of this repository**: `.mvn/maven.config` carries
  `-Daether.artifactResolver.snapshotNormalization=false`, and the enforcer stops a build at
  `validate` when the line is missing or overridden. Two builds beside each other no longer
  rewrite each other's `-SNAPSHOT.jar` base file. The jar is unchanged.
- The local SonarQube token goes only through the `SONAR_TOKEN` environment variable, never as
  `-Dsonar.token` on a command line (pom comment and README).
- Every dependency and plugin is current (OTMF-OUTBOX-BUMPS-BEFORE-THE-BATCH-1): pitest-maven
  1.30.2 (tmf630-toolkit: see Dependencies). The pitest 1.19.6 hold is lifted. PIT
  now runs without incremental history - from 1.20 it needs the commercial arcmutate plugin, and
  the bare `withHistory` flag fails the run - so every run is a full run. On 1.30.2 the daemon flag
  of the relay's, the metrics' and the ORDERED lane's thread factories is a killed mutant, and a
  new unit test asserts that the heartbeat's thread is a daemon too: the README's survivor review
  no longer lists these four.

## 1.11.0 - 2026-11-03

A pod that cannot reach its transport leaves that transport's rows to the pods that can. Two
new default methods on `OutboxPublisher`, two new properties, one new gauge; no schema change.

### Fixed

- **A pod whose every send fails no longer takes rows from the healthy pods**
  (OUTBOX-FAILING-RELAY-CLAIMS-1). Its transport down - the broker unreachable from that pod, an
  expired client credential, a broken egress - such a pod kept claiming: each row it took paid
  a failed attempt and waited out its backoff (5 s, then doubling), while another pod could have
  sent it at once. With instant failures (a refused connection) it was the fastest claimer, its
  send slots freeing at once; with the defaults (10 attempts, 10 min cap) about half an hour of
  it parked rows a healthy pod would have sent. The behaviour is as old as the claim by lease
  (1.3.0). 1.10.0's CONCURRENT claim made it likelier when the healthy pods hold their heads
  locked: a pass that came back short now moves past those heads instead of wrapping round, so a
  failing pod's pass walks on to the keys beyond them. A consumer's two-pod integration test found
  it beside a cached test context whose producer pointed at a dead broker. Measured with
  `OutboxFailingRelayIT` (a healthy relay and a failing one, 300 rows over 100 keys): the failing
  relay took 102 rows on 1.10.0 and 98 on 1.9.1's claim rule (20 and 12 when each failure took a
  second), and some rows waited past 90 s; since 1.11.0 it takes 8 and leaves the rest to the
  healthy pod.

### Added

- **The claim pause, per transport** (`opentmf.outbox.claim-pause.*`): `OutboxPublisher` gains
  two default methods, `transport(event)` (default none) and `transportDown(event, failure)`
  (default true). After `after-failures` (default 5) failures over one named transport in a row
  that say it was out of reach, with no success over it between them, a pod leaves that
  transport's rows to the other pods - not leased, not attempted, no backoff - except one probe
  row (a fresh one, never a row that already failed), the first `backoff-base` after the
  pause, each next one twice as long after the one before, up to `max` (default 1 min); one
  successful send over it ends the pause. The library's
  Kafka publisher names `kafka` (a producer timeout or another retriable error is the
  transport's; a refused record is not); its HTTP publisher names none, so a dead receiver pauses
  nothing - a lane-wide pause let 354 of 1,000 healthy rows through in a minute beside one dead
  subscriber. While paused the claim reads up to 10 times its limit and claims again at once only
  when it filled its room; a paused row due longer than `max` (no pod is sending the transport's
  rows) is taken as before. `after-failures: 0` switches it off.
- **`opentmf.outbox.claims.paused`**, a gauge by `transport`: 1 while this pod leaves the
  transport's rows to the others, else 0; a series per transport from its first pause. A WARN
  line marks each pause and resume.

### Changed (the OAS fragment - re-paste it)

- **The list filters are declared** on all three list operations (`/ops/outbox`,
  `/ops/outbox/state/{state}`, `/ops/outbox/parked`): the equality filters `aggregateType`,
  `aggregateId`, `eventType`, `destination`, `clientProfile` and `reference` as query parameters
  (new components `outboxFilter*`). `/ops/outbox/parked` always took the list's TMF630 filter, but
  its operation named neither the filter nor its fields; the other two named them in prose only.
  The toolkit's operator forms (`createdOn.gte=` and the like) stay in the descriptions. No
  behaviour change; the fragment's `info.version` is 1.11.0.

### Build (contributors)

- Every dependency and plugin is current; pitest-maven stays at 1.19.6, the deliberate hold
  (1.30.1 is out).

## 1.10.0 - 2026-11-02

One relay fix, the ops OAS fragment's security declaration, and the build. Nothing changes
in the API, configuration or schema; a consumer that pastes the fragment re-pastes it.

### Changed (the OAS fragment - re-paste it)

- **Every `/ops/outbox` operation declares its security** (OAS-LINT-CLEAN-1):
  `security: [{ bearerAuth: [] }]` on each of the eight operations, and the scheme
  `components.securitySchemes.bearerAuth` (HTTP bearer, JWT). It is on the operations, not the
  document root, because a consumer pastes operations and components. The scheme is
  `x-opentmf-refinable: true`: a consumer with another scheme keeps its own definition under
  the name `bearerAuth`, and the paths stay verbatim. A drift test that follows the README rule
  is red until the consumer re-pastes: the paths changed, and `bearerAuth` is a new component.
  Under `redocly lint` (recommended) the fragment's only error is `no-empty-servers`, since a
  fragment has no servers of its own. Its `info.version` is 1.10.0. The routes still carry no
  security of their own.

### Fixed

- **A CONCURRENT claim no longer skips a block of keys for a whole cursor cycle.** With
  two or more pods, a pass whose heads another pod's claim held locked (`SKIP LOCKED`) came
  back short and was read as "the keys above the cursor ran out": it wrapped round and moved
  its cursor back to the first keys, so every key above it - due all along - waited a full
  cycle. On a slow host a contiguous block of rows waited minutes. A short pass now reads
  the head keys it walked (one extra statement, bounded like the claim); with as many as it
  asked for, it does not wrap and its cursor moves past the last of them. The invariants
  suite's D3 asserts that no pass wraps while due heads remain above its cursor.

### Build (contributors)

- jacoco-maven-plugin 0.8.15 → 0.8.16, maven-enforcer-plugin 3.6.3 → 3.7.0. pitest-maven stays
  at 1.19.6, the deliberate hold (1.30.1 is out).

## 1.9.1 - 2026-10-26

Dependencies and the build only: nothing a consumer can see in the API, configuration or
schema. A drop-in upgrade from 1.9.0.

### Dependencies

- spring-boot-starter-parent 4.1.1 → 4.1.2: the library compiles and is tested against
  the Boot line its consumers run; their own parent wins at runtime.
- Held by name: pitest-maven 1.19.6 (latest 1.30.1), Gökhan's hold. Every other
  property and plugin is current.

### Build (contributors)

- **Two builds.** `mvn clean verify` is the fast loop (about 7 minutes): the unit tests and
  the functional ITs, with the JaCoCo report written but not checked. The gate is
  `mvn -Pmutation,sonar,invariants clean verify`. The `invariants` profile adds the
  invariants suite, the load ITs (`OutboxRelayThroughputIT`, `OutboxPruneAtScaleIT`,
  `OutboxBacklogIT`) and the JaCoCo 90/90/90 check. A release runs it: the release
  plugin passes `-Pinvariants`, and the `release` profile refuses a build without it.
- **The absolute rows/s bars sit behind `-Dit.absolute-bars`** (default `true`). They are
  `OutboxRelayThroughputIT` and the invariants suite's G3, calibrated on the gate's box. On
  a slower host, `false` prints the figures instead of asserting them, and every functional
  check still asserts.
- Tests that read the host's clock or scheduling now run on simulated or strictly
  advancing time (`OutboxClockTests`, `OutboxRelayWorkerTests`). `OutboxLeaseIT`'s
  no-connection-during-a-send probe measures the sending thread.

## 1.9.0 - 2026-10-16

The release of the relay invariants suite (OUTBOX-RELAY-INVARIANTS-IT-1): 39 scenarios that
drive two or three real pods, a database behind a toxic proxy and a real broker through lane,
lease, policy, outage, lifecycle and production shapes, and check six invariants against the
table and the receiver at the end of every one (README "The invariants suite"). Everything the
suite found is fixed here. Several fixes CHANGE BEHAVIOUR a consumer can see - read "Changed"
before upgrading.

### Changed

- **A lease is a liveness lease; a running send renews it** (`LeasesIT` B4). Up to 1.8.0 nothing renewed a running send, so the lease had to exceed the publisher's
  longest call, and a send of three times its lease on a live pod was taken over and delivered
  twice. Now a heartbeat thread per pod (`opentmf-outbox-heartbeat`) renews the lease of every
  send in flight once a third of it has run - one guarded statement for every renewal due - up
  to the send's BOUND: the larger of its lease and its send timeout (`send-timeout`, or the
  publisher's new `sendTimeout(event)`). A pod that dies stops renewing, and its rows are
  taken over once their leases lapse, as before. A send still running at its bound is presumed
  hung: the heartbeat interrupts its thread once (best effort) and leaves the lease to lapse.
- **A lapsed lease counts as a failed attempt - when its send was under way**
  (`LanesIT` A2b, A4b). Up to 1.8.0 a lapse was never counted: a send that always outlived its
  lease was re-sent every lease, forever (35 sends in a minute, attempts 0), and its ORDERED
  lane or its ordering key stalled behind it (0 of 6 rows behind it sent). The row now carries
  `sending_since` (changeset 007) once its send is known to be under way - set by the renewal
  right before the send, or by the heartbeat a third of the lease in; every booking and every
  claim clears it. The next claim of a row whose lease lapsed while it was set books the lapse
  like any failure - `OutboxLeaseLapsedException`, the publisher's backoff, then its budget
  parks or drops the row, the booking hook sees it - and does not send on that claim. A lease
  that lapses on a row held UNSENT (queued for a slot, behind an ORDERED head, dropped by a
  graceful stop) costs the row nothing.
- **Leases, retries and holds keep the database's time, never a pod's own clock**
  (OutboxClock, `LeasesIT` B5). Up to 1.8.0 every pod used its JVM clock: a pod 5 min ahead took
  rows under another pod's live lease, a pod 5 min behind stamped leases that had already
  lapsed for every other pod, and a row appended by a pod ahead was not due for 5 min. The
  library now keeps time as the JVM clock plus an offset measured against the database
  (`select clock_timestamp()`, the fastest of five round trips; an offset within that trip's
  own uncertainty is taken as none, so a pod on the database's clock is never "corrected" by a
  slow round trip) at relay start and every 30 s - for
  every lease, due time, booking instant, cancel test and the append's `created_on`. A skew
  above a second is logged as a WARN. Not a literal `now()` in each statement: the holder must
  know the exact stamp it guards on, which would cost a round trip on every stamp, renewal and
  booking.
- **Anything a publisher, a booking hook or a relayed listener throws is a failed attempt**
  (`PoliciesIT` C5). Up to 1.8.0 an `Error` (a `StackOverflowError`, a `LinkageError`) escaped
  the relay: it killed the ORDERED lane's thread or a CONCURRENT worker on every attempt,
  booked nothing, and the row was re-sent every lease, forever. A booking hook that threw on
  every booking was redelivered forever too: the failure booking called the hook again and
  booked nothing. Now an `Error` is booked as the cause of an `OutboxSendError`, under the
  publisher's policy; a failure booking whose hook throws again is booked once more WITHOUT
  the hook, so the attempt counts. No throwable leaves a relay, lane or heartbeat thread, and
  the sweep can no longer be cancelled by one.
- **The HTTP publisher's plain client has timeouts** (`HttpIT` F4): `opentmf.outbox.http
  .connect-timeout` (default 10 s) and `opentmf.outbox.http.read-timeout` (default: the larger
  of `lease` and `send-timeout`, less a tenth - 108 s with the defaults; when set it must be
  below that larger value, validated at startup). Up to 1.8.0 it had none: a receiver that
  never answered held the send - and its lease - for as long as it liked, and the row was taken
  over unbooked. The client is the one `RestClient.create()` picks from the classpath (Apache
  HttpClient 5, Jetty, Reactor Netty, else the JDK's), its timeouts set; Apache takes the read
  timeout only. A profile's client keeps its own timeouts - set them below its rows' lease.
- **Only a 2xx relays an HTTP row** (`HttpIT` F5). A 3xx was booked RELAYED although the
  receiver never processed the request; it now fails the attempt (`RestClientResponseException`
  naming the status and the `Location`) and is never followed into a second POST.
- **A row naming an unknown client profile parks** (`HttpIT` F1). It went out through the plain
  client, without the profile's authentication. A row that names a profile the resolver does
  not know - or names one while no `OutboxClientProfileResolver` exists - is refused with a
  `TerminalOutboxException` naming the profile and parks at once. A row that names no profile
  keeps the base-url match and the plain fallback.
- **The Kafka publisher waits for its producer's own verdict** (`KafkaIT` E1b). Up to 1.8.0 the
  wait for the acknowledgement ended at `send-timeout` while the record stayed in the
  producer's buffer: the row backed off, its key's next row passed it from another pod's
  producer, and the buffered record landed later - after a 20 s broker outage one aggregate
  reached the topic as `[..60, 90, 75..]` on `kafka.lane: CONCURRENT`, and "never in flight
  together" was not true. The acknowledgement is now awaited for the producer's
  `delivery.timeout.ms` plus `linger.ms` (at least `send-timeout`), and the publisher declares
  the whole send - `max.block.ms` included - as its `sendTimeout`, which the heartbeat keeps the
  lease for: the key stays in flight until the broker or the producer answers. **The cost:**
  during a broker outage each Kafka send holds its slot up to the producer's delivery timeout
  (120 s by default, plus 60 s of `max.block.ms`) - lower them on the producer to fail faster.
- **"In flight" means claimed** (`PoliciesIT` C3, `OpsIT` H1). Since 1.6.0's hand-off queue a
  live lease covers a row waiting for a slot (about a second at most) as well as a row being
  sent, and the database cannot tell them apart. The cancel refusal (`OutboxRowInFlightException`,
  409) now says so - "claimed by a relay ... queued for its send or sending; cancellable once
  it is booked" - instead of "its send may be delivering now"; the inspect's `inFlight` and the
  OAS fragment's cancel description read the same way.

- **Sonar:** the relay's catch-alls (an `Error` is a failed attempt, nothing leaves a relay
  thread) suppress `java:S1181` at nine sites by decision of Gökhan, 2026-10-16 - listed with
  their reason in the README's "Sonar suppressions".
- **Throughput:** unchanged at 8 slots (`OutboxRelayThroughputIT`, alternating A/B on a quiet
  box: 548-559 rows/s against 526-569 for 1.8.0's code); at 64 slots 7.6 % lower (1,449 against
  1,568 rows/s; 10,000 rows in 6.8 s, the bar 15 s) - the per-send bookkeeping of the heartbeat
  and the live-slot depth.
- **Pool sizing:** the send heartbeat's renewal (or a give-back) can hold a connection beside
  the claim, an ORDERED booking, the gauges and every slot's booking. Size the pool above
  `concurrent.max-in-flight` + 4 (was + 3).

### Added

- **Changeset 007** (`sending_since`, nullable, no index - read only on rows a claim holds).
- **Changeset 008** (rebuilds `ix_outbox_concurrent_keyed` and `ix_outbox_concurrent_unkeyed` on
  "open" as one expression, `CONCURRENTLY`).
- **`OutboxPublisher.sendTimeout(event)`** (default null = `send-timeout`): how long one send
  may run before it is presumed hung.
- **`OutboxLeaseLapsedException`** and **`OutboxSendError`** - the failures a booking hook sees
  for a counted lapse and for an `Error`.
- **`OutboxClock`** - the outbox's time as a bean; a consumer's own bean replaces it (the
  invariants suite skews a pod's clock through it).
- **`opentmf.outbox.http.connect-timeout`, `opentmf.outbox.http.read-timeout`.**
- **The invariants suite** (`org.opentmf.outboxinvariants`, failsafe; about 45 min).

### Fixed

- **The CONCURRENT claim stays bounded whatever the statistics say** (changeset 008,
  `LifecycleIT` G3, `OutboxClaimPlanIT`). An outbox is usually analysed while its open set is
  nearly empty; when a backlog then piles up - an outage - the planner believes the open set is
  one row, and every partial index over open rows looks free. The first-pass claim then walked
  the keys through `ix_outbox_pending` (on a table never analysed: through the relay-lag gauge's
  `ix_outbox_open_since_concurrent`) and sorted the whole backlog for every key: about 354,000
  buffers and 36 s for one claim of 100 rows over a 100,000-row backlog; in G3 one of two pods
  relayed 8 of 100,000 rows. The cross-pod re-check's earlier-due probe, a `not exists`, became an
  anti-join that scanned the whole keyed index once per candidate on a table never analysed: 10
  million buffers, 35 s for 100 candidates. Now:
  - the CONCURRENT claim states "open" as ONE expression, `coalesce(relayed_on, cancelled_on,
    parked_on) is null` - the same rows - and 008 rebuilds its two indexes
    (`ix_outbox_concurrent_keyed`, `ix_outbox_concurrent_unkeyed`) on that predicate. The other
    open-row indexes state the three `is null`s separately, so the planner cannot prove their
    predicate from the claim and never picks them for it. `ix_outbox_pending` and the relay-lag
    indexes stay as they are;
  - the earlier-due probe is a correlated scalar subquery: it runs per candidate, its key and id
    bound an index condition;
  - measured on both statistics shapes, custom and generic plans alike: the claim of 100 reads
    about 1,315 buffers in 7-8 ms, the re-check 415 buffers in 2.3 ms. `OutboxClaimPlanIT` pins
    every statement on statistics taken while the open set was empty and on a table never
    analysed, beside the fresh statistics it always used;
  - **while 1.8.x pods still run** in a rolling upgrade, their CONCURRENT claim (three `is
    null`s) has no index of its own after 008 - roll at a low backlog.
- **The ORDERED claim reads its own index under a generic plan too** (`OutboxClaimPlanIT`). It
  was JPQL that bound the lane test as a parameter (`lane <> :concurrent`). Once pgjdbc
  server-prepares the statement (after five executions) and PostgreSQL switches to a generic
  plan, the planner cannot prove `ix_outbox_ordered_claim`'s predicate from `lane <> $1`: it read
  `ix_outbox_pending` and sorted the due ORDERED rows - 1,864 buffers and 92-109 ms per claim over
  20,000 due ORDERED rows, growing with the backlog, on every pass of every pod (since 1.3.0). It
  is now native SQL with the literal `'CONCURRENT'`, pinned under custom and generic plans on
  `ix_outbox_ordered_claim`: 104 buffers, about 1 ms. `ix_outbox_pending` stays.
- **A short-lease CONCURRENT row no longer starves in the hand-off queue behind slow sends**
  (OUTBOX-QUEUED-LEASE-STARVATION-1). Since 1.6.0 the claim ran up to `batch-size` rows ahead
  of the slots, and a row's lease - stamped at the claim - ran while the row waited in the
  queue. With every slot held by slow sends, a short-lease row waited, its lease lapsed, the
  next pass claimed it AGAIN and queued it at the tail, and its old place was dropped as lost.
  On a flow service no Kafka row (15 s lease) went out for six minutes behind HTTP sends of
  about 36 s; one urgent row waited 256 s. Now:
  - **the queue runs only as deep as the slots start within about a second**: the LIVE slots
    × 1 s / the moving average of a send, at most `batch-size` - a slot busy with a send older
    than a second is not live, whatever the average says. With fast sends that is the 1.6.0
    queue; with sends slower than a second per slot it is none - the claim takes only the free
    slots, and no row waits behind a busy one. Nothing is claimed ahead before a send has been
    measured;
  - **a queue stranded behind slots that turned slow is given back**: rows claimed in the second
    before every slot became busy with a send older than a second leave the queue unsent, their
    leases released in one guarded statement, due at once for any pod with a free slot. A lane
    that mixes fast Kafka rows with 30-40 s HTTP legs (`ProductionShapesIT` K1, the flow's
    shape) thus never parks a row behind its slow sends while another pod is idle: the longest
    wait with a free slot anywhere fell from 32 s to under half a second;
  - **a pod never claims a row it still holds queued**, not even once its lease lapsed there:
    the row keeps its place, and it is leased again when it leaves the queue (guarded on its
    stamp, as before for a row that waited a tenth of its lease).
  - Measured by `OutboxQueuedLeaseIT` (red on 1.8.0: the waiting row was claimed again): eight
    sends hold the slots and a row with a one-second lease waits three seconds behind them. It
    is never stamped while it waits, and goes out about 40 ms after one slot frees, once.
  - **Why not "only the free slots" always:** measured, `OutboxRelayThroughputIT` then fell to
    74–86 rows/s at 8 slots and 466–559 at 64 (from about 560 and 1,500) - back to the 1.5.x
    cadence of one claim per freed slot. The depth that follows the sends keeps the fast
    regime's queue and takes the slow regime's away.
- **Still in claim order:** a short row behind slow ones waits for its key's turn in the
  claim's round-robin over keys - bounded by the keys ahead of it and the slots, no longer by
  the depth of a queue it can be pushed to the back of.
- **The `opentmf.outbox.in-flight` gauge reads lower behind slow sends:** rows are no longer
  leased into a queue behind busy slots, so with every slot held it counts the sending rows
  alone (`OutboxHttpLaneIT`'s burst: 8 leased, where 1.6.0 to 1.8.0 leased 20). Re-check
  dashboards and alerts on it.

## 1.8.0 - 2026-10-16

A slow ORDERED receiver no longer stalls the CONCURRENT lane, the unpark by filter no longer
coerces a wrongly typed field, and a consumer whose error model is not RFC 9457 can paste the ops
fragment's paths verbatim.

### Fixed

- **The CONCURRENT lane no longer waits behind an ORDERED batch**
  (OUTBOX-CONCURRENT-CLAIM-INDEPENDENT-1). Since 1.3.0 the relay thread claimed both lanes and
  then sent the ORDERED batch itself, row after row. The CONCURRENT rows already handed over
  went on sending, but the lane's next claim waited until the last ORDERED row of the batch was
  booked. With a slow ORDERED receiver that is a long stall: in an end-to-end run, the
  CONCURRENT lane relayed nothing for 26 s while ORDERED HTTP legs went out at about one a
  second, then sent over 200 rows in two seconds.
  - The ORDERED batch now goes to the **ORDERED lane's own thread** (`opentmf-outbox-ordered`),
    and the relay thread only claims. A CONCURRENT row appended while an ORDERED batch sends is
    claimed at once.
  - The ORDERED lane keeps its guarantees: one batch in flight per pod (the relay claims it
    only while the lane is idle, and the lane nudges the relay when a batch is done), rows one
    at a time in `id` order, each under its short lease renewed by the booking of the row
    before it.
  - Measured by `OutboxLaneIndependenceIT`: 100 ORDERED rows to a receiver answering in 150 ms
    (a 15 s batch) are sending when a CONCURRENT row is appended. It is delivered within two
    seconds, while the ORDERED batch is still going. On 1.7.0 it waited for the batch.
- **The unpark by filter types its body strictly** (OUTBOX-UNPARK-FILTER-STRICT-TYPES-1). It
  bound `destination` as a plain string through the consumer's mapper, and a default mapper
  coerces scalars: `{"destination": false}` became the destination "false", passed the blank
  check and answered 200 (a black-box suite's negative test found it). The library now reads
  the JSON object itself, whatever the consumer's mapper does, and never coerces: `destination`
  and `reference` take a string or null, `parkedFrom` / `parkedTo` an RFC 3339 date-time with
  an offset or null. A boolean, a number, an object or an array - and a date-time without an
  offset, or a number read as epoch seconds - is a 400 naming the field; nothing is unparked.
  A sent offset is now kept as sent rather than normalised to UTC (the instant is the same).
  `OutboxOpsUnparkFilterStrictTypesTests` sends `false`, `true`, `0`, `1`, `1.5`, `{}` and
  arrays on every field; `OutboxOpsProblemDetailsIT` shows the 400 through the application's
  own mapper (it was a 200).
- **Pool sizing:** the relay thread's claim and an ORDERED booking can now hold a connection at
  the same moment. Size the pool above `concurrent.max-in-flight` + 3 (was + 2).
- **Shutdown:** the relay thread, then the ORDERED batch, then the CONCURRENT sends each get
  `shutdown-grace` in turn; what is not booked by then is redelivered once its lease lapses, as
  before.

### Changed (the OAS fragment - re-paste it)

- **Every error is a refinable component; the paths are verbatim for every error model**
  (OUTBOX-FRAGMENT-ERROR-MEDIA-TYPE-REFINABLE-1). The 1.7.0 fragment documented the library's
  own refusals - which the consumer renders - as `application/problem+json`, in four inline
  path responses and three unmarked components. A consumer whose single advice answers every
  error as `application/json` in its own error shape could not paste it without promising a
  wrong media type. Now:
  - the four inline responses are components: `outboxInspectBadRequest` (the inspect GET's
    400), `outboxUnparkConflict` and `outboxCancelConflict` (the 409s), and
    `outboxUnparkFilterBadRequest` (the bulk unpark's 400). Every error in the paths is a
    `$ref`, so the paths are pasted verbatim, whatever the consumer's error model;
  - the library's refusals are marked **`x-opentmf-refinable: content`**: `outboxBadRequest`,
    `outboxRangeNotSatisfiable`, `outboxRowIdOutOfRange`, `outboxRowNotFound` and the four
    new ones. Their `description` (when the answer happens) and `headers` are the library's and
    stay verbatim; their `content` is the consumer's rendering, media types and schemas alike.
    What ships is the default (Spring's RFC 9457 rendering and the toolkit's `Tmf630Error`),
    and no such description names a media type any more;
  - `x-opentmf-refinable: true` is unchanged: exactly the six consumer answers and
    `OutboxProblem`, redefinable whole.
  - A drift test compares the paths exactly, `content` components by description and headers,
    `true` components by name, and everything else exactly (README "OAS fragment").
    `OutboxOpsFragmentDriftRuleTests` is that rule as code: a verbatim paste and a consumer
    that answers every error as its own JSON both pass with the paths untouched.
- **Consumers:** re-paste the fragment (the paths changed: four inline error responses are
  `$ref`s now). A drift test written for 1.7.0 keeps passing after the re-paste for a consumer
  that refines only the `true` components; a consumer that refines a refusal's content adds
  the `content` rule.

## 1.7.0 - 2026-10-15

The ops surface's contract, as the first black-box suites run against a pasted fragment found
it: the shipped OAS fragment says what the routes really do, a verbatim paste of it is
complete, and a literal sibling segment is never read as a row id.

### Changed (behaviour - read before upgrading)

- **The row routes take an id of digits only** (OUTBOX-OPS-ID-PATH-DIGITS-1). `GET
  /ops/outbox/{id}` and the `{id}/unpark` and `{id}/cancel` POSTs were mapped without a
  constraint, so `GET /ops/outbox/unpark` reached the inspect route and answered 400 ("not a
  whole number"), and `OPTIONS /ops/outbox/unpark` advertised GET. They are `{id:\d+}` now:
  - `GET /ops/outbox/unpark` is a 405 (the path serves POST only), and `OPTIONS` on it names
    POST alone;
  - any other segment that is not digits (`/ops/outbox/state`, `/ops/outbox/-1`,
    `POST /ops/outbox/abc/cancel`) matches no route: a 404 where it was a 400;
  - digits beyond a `long` are still Spring's binding refusal, a 400.

  Every valid request answers as before. Only a check that expected the 400 on a wrong path
  sees a different code.

### Changed (the OAS fragment - re-paste it)

`META-INF/openapi/opentmf-outbox-ops.oas.yaml`, `info.version` 1.7.0. The paths and the
2xx shapes are unchanged; the fragment loses one bound and gains the error answers.

- **`limit` declares no `maximum`** (OUTBOX-OAS-LIMIT-CLAMP-1). The parameter said
  `maximum: 500` while its description, and the toolkit, CLAMP a larger value to
  `paging.max-limit` (`limit=501` is a 200). A black-box suite read the bound as "501 must be
  refused". The clamp stays; the schema now agrees with it.
- **Every error is documented, with its body** (OUTBOX-OAS-FRAGMENT-SECURITY-RESPONSES-1).
  Before, the fragment named only the library's own 4xx, some without a body, and every
  consumer layered its security and transport answers by hand, which broke exact-equality
  drift tests. Now:
  - every operation names, by `$ref`, the answers the consumer gives before it runs: 401
    `outboxUnauthorized`, 403 `outboxForbidden`, 405 `outboxMethodNotAllowed`, 406
    `outboxNotAcceptable`, 503 `outboxServiceUnavailable`, and 415
    `outboxUnsupportedMediaType` on the bulk unpark's JSON body;
  - every error the consumer renders carries `OutboxProblem`, a generic RFC 9457 problem
    (`type`, `title`, `status` as a number, `detail`, `instance`; other members allowed), as
    `application/problem+json` - what Spring writes with problem details on. The library's
    own refusals gain it too: `outboxRowNotFound` (404) and `outboxRowIdOutOfRange` (400) on
    the three row routes, the 409s, the bulk unpark's 400;
  - `outboxBadRequest` on the three lists documents both renderings: the toolkit's
    `Tmf630Error` (`application/json`) and the unknown state leg's problem;
  - `outboxRowId` says digits only (`minimum: 0`);
  - tmf630-toolkit's undeclared-query-parameter guard (3.5.0, opt-in, `IGNORE` by default):
    where a consumer switches it to `REJECT`, its 400s are documented too - Spring's
    `page` / `size` on the three lists (`outboxBadRequest`, `Tmf630Error`) and a query
    parameter the inspect GET does not take (its 400 now lists `Tmf630Error` beside
    `OutboxProblem`).

  `OutboxOpsProblemDetailsIT` measures the media types on the real app, with the real toolkit,
  `spring.mvc.problemdetails.enabled=true` and the guard on `REJECT`: the toolkit's own 400
  and 416 stay `application/json` beside Boot's problem handler; the state leg's 400 and the
  406 are `application/problem+json`.
- **Refinable by name.** The six consumer answers and `OutboxProblem` carry
  `x-opentmf-refinable: true`. A consumer may redefine a marked component under the SAME name
  (its wording, headers such as `Retry-After`, its own problem schema - e.g.
  `OutboxProblem: { $ref: '#/components/schemas/ProblemDetail' }`) and paste everything else
  verbatim. A drift test compares the paths exactly and the components exactly unless
  marked (README "OAS fragment" shows one).
- **Consumers:** re-paste the fragment. Hand-layered 401/403/405/406/415/503 on the ops
  routes are now part of it, and a named waiver for the `limit` bound or for
  `/ops/outbox/unpark` can go.

### Dependencies

- tmf630-toolkit 3.4.0 → 3.5.1: the opt-in undeclared-query-parameter guard (default
  `IGNORE`: nothing changes until a consumer switches it on; the fragment documents its
  `REJECT` answers, above).
- central-publishing-maven-plugin 0.11.0 → 0.12.0 (release profile only).
- Held by name: pitest-maven 1.19.6 (latest 1.30.1), Gökhan's hold. Every other
  property and plugin is current; the parent spring-boot-starter-parent 4.1.1 is the latest
  GA.

### Added (tests)

- `OpsFragmentConformance`: a black-box check in miniature. A request answers the expected
  status, the fragment documents it on that operation, and names the media type it was
  written in. `OutboxOpsWireConformanceTests` (standalone, Spring's RFC 9457 advice) and
  `OutboxOpsProblemDetailsIT` (the real application) use it.
- `OutboxOpsRoutingTests` and `OutboxRoundTripIT` pin the digits-only row routes;
  `OutboxOpsOpenApiTests` pins the per-operation codes, a body on every error, the refinable
  set and that every `$ref` resolves.

## 1.6.0 - 2026-10-13

The relay's claim cadence: one pod moves an order of magnitude more CONCURRENT rows, and
`concurrent.max-in-flight` finally governs the lane's throughput.

### Changed (behaviour - read before upgrading)

- **The CONCURRENT claim runs ahead of the slots** (OUTBOX-RELAY-CLAIM-CADENCE-1). On the
  load box (dnms-flow at 25 req/s, about 400 outbox rows/s produced), one pod relayed about
  110 rows/s whatever `concurrent.max-in-flight` said: 8 and 64 slots gave the same rate.
  Kafka answered in 1.5 ms, every statement took under 10 ms, and GC was idle. With intake
  off the same relay drained at 250 rows/s. The relay thread was the limit. For every row
  it claimed it paid two statements: a `pg_try_advisory_xact_lock` call per key and a
  flushed update per stamped row. It also claimed only as many rows as there were free
  slots. Throughput was therefore about 1 / (2 × statement time).
  - The relay now claims CONCURRENT rows into the lane's **hand-off queue**. Whenever the
    queue is at most half full, it tops it back up to `batch-size` rows. `max-in-flight`
    workers send the rows in claim order, so the slots bound the sends, not the claim.
  - **One statement per claim**, whatever the row count:
    - one tries every candidate key's advisory lock (`OutboxClaimSql.KEY_LOCKS`);
    - one re-checks the locked candidates, as before;
    - one stamps every lease of the same length (`OutboxClaimSql.STAMP`).

    The lock statement unnests an array and reads no table. It takes the same lock ids
    as before (`hashtext` of the key, same namespace), so 1.5.x and 1.6.0 pods contend
    for the same locks during a rolling deploy.
  - A **RELAYED booking is one guarded statement** (`OutboxClaimSql.BOOK_RELAYED`, an
    `update … returning` in a data-modifying `with`). Before, it was a locking read plus a
    flushed update. The booked row still comes back managed, for the booking hook and the
    relayed listeners, which now also see `relayed_on` in the database inside the booking
    transaction.
  - Measured by `OutboxRelayThroughputIT`: 10,000 pending CONCURRENT rows over 5,000
    keys, a 1 ms publisher, ONE relay, and every statement answered 5 ms late (a Toxiproxy
    latency toxic on the database link). Every run also checks that no key had two sends
    overlapping and that each key's rows went in `id` order.

    | `max-in-flight` | 1.5.0 | 1.6.0 |
    |---|---|---|
    | 8 (the default) | 49 rows/s (202.8 s) | 562 rows/s (17.8 s) |
    | 64 | 79 rows/s (127.3 s) | 1,520 rows/s (6.6 s) |
- **A queued row's lease.** A row waiting in the hand-off queue holds its lease. One that
  waited **a tenth of its lease or longer is renewed right before its send**, guarded on
  its stamp like the ORDERED lane's renewal:
  - a row another relay took meanwhile is not sent;
  - a cancelled row is released unsent.

  Every CONCURRENT send therefore starts with at least nine tenths of its lease. On the
  fast path, where the queue drains in milliseconds, nothing extra happens.
- **The ORDERED claim runs only when ORDERED rows may be due.** That means: after a row of
  that lane (or of no known lane) was appended or unparked in this pod, after an ORDERED
  claim that came back full, on the first pass, and on every sweep. A CONCURRENT-only
  deployment pays one claim per pass instead of two. The sweep picks up what no nudge
  announces: an ORDERED retry come due, a lapsed ORDERED lease, a row another pod appended
  and could not relay. Under load these are now picked up within `sweep-interval`
  (default 5 s) rather than on the next pass. Nudges coalesce as before: any number during
  a pass make ONE follow-up pass, and `OutboxRelayTests` now pins that.
- **Isolation: the CONCURRENT lane's bookings and renewals run at the application's
  default isolation.** The claims and the ORDERED bookings keep the READ COMMITTED pin
  (coordinator ruling, 2026-10-13):
  - The pin exists for the claim's re-check, which must see, in a new snapshot, leases
    another pod committed.
  - An ORDERED booking renews the next row in the same transaction, so a serialization
    error there would roll back a delivered row's booking.
  - The pin cost a `SHOW TRANSACTION ISOLATION LEVEL` round trip per transaction: the
    driver reads the current level from the server before setting it. That was a third
    of a CONCURRENT row's booking.

  The default is READ COMMITTED on PostgreSQL. A consumer that runs another default
  pays a serialization-error path on a lease race (a relay re-taking the row after its
  lease lapsed), never a wrong booking: the booking falls through to the failure path,
  which finds the lease gone and books nothing. `OutboxLaneBookingStatementsIT` reads
  PostgreSQL's statement log and pins both sides:
  - a CONCURRENT booking is `BEGIN`, one `update … returning`, `COMMIT`;
  - the claim still opens with the `SHOW`.
- **The `in-flight` gauge reads higher under load.** `opentmf.outbox.in-flight` (lane
  `concurrent`) now also counts the CONCURRENT rows waiting in a hand-off queue, since they
  hold a lease: up to `batch-size` more per pod than on 1.5.x. Re-check dashboards and alerts
  that read `opentmf.outbox.in-flight` - a threshold tuned to `max-in-flight` will now fire
  under ordinary load.
- **Shutdown** drops the rows still queued unsent. Like any send that outlives the
  shutdown grace, they are redelivered once their leases lapse.

### Added

- `OutboxRelayThroughputIT` (the figures above), `OutboxLaneBookingStatementsIT`, and pins
  in `OutboxClaimPlanIT` for:
  - a full 100-row claim: 7 ms, 1,314 buffers under both plan modes;
  - the one-statement key locks: 0.5 ms, no table read;
  - the stamp: 2–3 ms;
  - the RELAYED booking: 0.4 ms, 15 buffers.
- Test-scoped `org.testcontainers:testcontainers-toxiproxy` (BOM-managed).

**Compatibility.**
- No schema change, no new changeset.
- No property added or renamed:
  - `batch-size` now also sizes the CONCURRENT hand-off queue;
  - `concurrent.max-in-flight` is now the lane's throughput lever. Each sending slot holds
    a connection while it books, so size the connection pool above `max-in-flight` + 2.
- Mixed 1.5.x / 1.6.0 pods share the lock ids and the lease columns, so per-key order
  holds across them during a rolling deploy.

## 1.5.0 - 2026-10-09

Per-aggregate Kafka order across several relays.

### Added

- **`opentmf.outbox.kafka.lane: ORDERED | CONCURRENT`** (OUTBOX-KAFKA-PER-KEY-ORDER-1).
  The library's default Kafka publisher was fixed to the ORDERED lane. With several pods
  that lane interleaves: two pods never take one row twice, but one aggregate's rows could
  reach Kafka out of order. An adapter's `delivered` could then land ahead of its
  `accepted`, and a consumer reading "no accept, so not sent" recorded a sent message as
  not sent.
  - On `CONCURRENT`, a Kafka row is keyed by `opentmf.outbox.kafka.ordering-key`
    (`AGGREGATE_ID`, the default). One aggregate's rows are never in flight together on
    any pod and go in `id` order on the happy path, while different aggregates relay in
    parallel. `NONE` drops the order (every row independent).
  - The record key stays the raw `aggregateId`, as before, so partitioning does not move
    and partition order matches. A key over 255 characters is still sent as is; only its
    stored ordering key is hashed.
  - `opentmf.outbox.kafka.lease` (default 15 s, validated to exceed `send-timeout`) is the
    lease of a Kafka row on `CONCURRENT`. It is short, like the ORDERED lease, so a pod
    stop delays redelivery by seconds.
  - The header contract (`x-idempotency-key`, `x-event-type`, `x-producer`, `traceparent`)
    is unchanged.
  - `OutboxKafkaTwoPodsIT` proves it on two Spring contexts (two relays, two producers)
    over one PostgreSQL and one broker: 40 aggregates × 3 lifecycle rows, appended
    alternately from both pods and released at one instant, with every send slowed at
    random. Every aggregate's rows arrive in order and every row exactly once. On
    `ORDERED` (`-Dit.kafka.lane=ORDERED`) the same IT fails.

**Compatibility.** Nothing changes until a consumer sets `kafka.lane: CONCURRENT`; the
default stays `ORDERED`.
- The lane is stamped at APPEND, so after the switch only rows written from then on ride
  `CONCURRENT`. Rows pending at the restart keep `ORDERED` and drain as before. While the
  two overlap, one aggregate's old ORDERED row and new CONCURRENT row are not ordered
  against each other.
- During a rolling deploy, rows written by a 1.4.x pod still ride `ORDERED`. A row written
  by a 1.5.0 pod carries its lane and ordering key, and a 1.4.x relay honours them, since
  the CONCURRENT claim has read them since 1.3.0. Per-aggregate order is therefore complete
  once every pod that APPENDS runs 1.5.0 with the setting.
- On `CONCURRENT`, Kafka rows share the lane's `concurrent.max-in-flight` slots (default
  8 per pod) with HTTP rows. Keys are taken round-robin, so a slow subscriber cannot
  starve them, but raise the slot count if a pod relays many Kafka rows and slow HTTP
  rows at once.
- The gauges count such rows under `lane="concurrent"`.

## 1.4.0 - 2026-10-08

A cancel no longer accepts a row whose send is in flight, the ops list takes `?state=`,
and the outbox gauges carry a `lane` label.

### Changed

- **The outbox gauges are per lane** (OUTBOX-LANE-GAUGES-1). This changes the METRIC
  SHAPE: re-point dashboards and alerts that read these gauges.
  - `opentmf.outbox.pending`, `in-flight`, `parked` and `relay-lag` each carry a `lane`
    tag, `ordered` or `concurrent`: the lane stamped on the row at append, a row written
    before 1.3.0 counting as `ordered`. Each gauge is now two series instead of one, so
    an alert can name the lane and a slow HTTP subscriber's backlog no longer hides in
    the Kafka lane's numbers (or behind them).
  - The 1.3.0 value is `sum without (lane) (...)`, or `max without (lane) (...)` for
    `relay-lag`. A bare-name query or panel now returns two series; a threshold alert
    such as `opentmf_outbox_parked > 0` keeps working and fires per lane.
  - `metrics-age` and the counters are unchanged.
  - Each refresh still runs four queries; each now answers both lanes in one statement,
    so the two series of a gauge come from one snapshot. Each lane is read through its
    own partial index over the open rows. `OutboxClaimPlanIT` pins every index under
    custom and generic plans, and a case with open rows on both lanes was added.
  - Changeset `006-outbox-lane-gauge-indexes` builds `ix_outbox_parked_lane`,
    `ix_outbox_open_since_ordered` and `ix_outbox_open_since_concurrent` CONCURRENTLY,
    each after a drop-if-exists as in 004/005. It drops `ix_outbox_open_since` (005),
    whose only reader was the lane-less relay-lag gauge. Pending and in-flight need
    nothing new: pending counts the three claim indexes of 004, whose predicates split
    the open rows by lane. An IT proves a database migrated by the released 1.3.0
    changelog upgrades with its checksums intact.

### Added

- **`?state=` on `GET /ops/outbox`** (OUTBOX-STATE-QUERY-1). The plain list now takes
  the derived-state leg as a query parameter (`pending`, `parked`, `relayed`,
  `cancelled`; an unknown value is a 400), the same code path as
  `/ops/outbox/state/{state}`, which stays. The toolkit's filter grammar reads the
  whole query string, so the handler passes `state` through it with
  `@Tmf630PassThrough` (tmf630-toolkit 3.4.0): the exact name only, so `state.eq=` is
  still a filter key (a 400), and every other unknown name is still rejected. The OAS
  fragment documents the parameter.

### Fixed

- **`cancel` accepted a row whose send was in flight** (OUTBOX-CANCEL-REFUSES-LIVE-LEASE-1).
  Since 1.3.0 the relay holds no lock across a send, so a cancel under a live lease
  returned success at once, and a send that then succeeded was booked
  sent-but-cancelled. A caller that took the success as "it will not go out" (dnms-681's
  subscription DELETE did, as it had under 1.2.x, where the cancel waited for the send
  and then refused) was told the effect was withdrawn while it was being delivered.
  - `OutboxMaintenanceService.cancel(id)` now refuses a row under a live lease, on both
    lanes, with the new `OutboxRowInFlightException`. It is an `IllegalStateException`,
    so `POST /ops/outbox/{id}/cancel` answers **409** like the other wrong-state
    refusals; `claimedUntil()` names the lease end. Nothing waits: the refusal is
    immediate.
  - Cancel again once the send is booked: a failed send in backoff is cancellable, a
    delivered one refuses "already relayed".
  - Unclaimed rows and rows whose lease has lapsed stay cancellable. Should a lapsed
    lease's send still book, the booking honours the cancel as before (retires a failed
    send cancelled; books a delivered one sent-but-cancelled), so that state remains,
    narrowed to the lapsed-lease case.

## 1.3.0 - 2026-10-07

OUTBOX-HTTP-LANE-1: HTTP rows leave the ordered relay, and every row is claimed
by **lease**. Until now the relay was one thread that published up to
`batch-size` rows one after another inside ONE transaction. A slow HTTP
subscriber delayed every Kafka row behind it, and a database connection plus
the batch's row locks were held across every backend call.

### Fixed

- **The metrics gauges read the whole table on every scrape.** `pending`, `parked` and
  `relay-lag` ran unindexed queries over every row, relayed history included. On
  3.5–4.8 M-row tables that took 7–20 s per query and about 3 PostgreSQL cores with no
  traffic. Scrapes outlasted their 10 s timeout, so flow and 681 read `up=0` exactly
  under load (load test 2026-10-06, F-2).
  - The gauges now read a snapshot that a daemon thread refreshes every
    `opentmf.outbox.metrics-refresh` (default 15 s), so a scrape never touches the
    database. Before the first refresh, and after a failed one, they read NaN.
  - Each refresh query has a 5 s query timeout, so a database that does not answer
    becomes a failed refresh, not a hung refresher with stale values standing. A new
    gauge `opentmf.outbox.metrics-age` gives the seconds since the last successful
    refresh; alert on it beside `parked`.
  - Each refresh query is served by a partial index over the OPEN rows only
    (`ix_outbox_pending`, `ix_outbox_parked`, `ix_outbox_open_since`,
    `ix_outbox_claimed_until`). Pinned in `OutboxClaimPlanIT` over 1,000,000 relayed
    rows, under both plan-cache modes.
- **The retention prune could not prune a large table.** `prune()` ran one transaction
  around Spring Data derived deletes. It loaded every expired row as an entity, found
  them by a full scan (`relayed_on` had no index), and removed them one by one. The
  nightly job ran dnms-681 and dnms-flow out of CPU and memory, failed liveness twice
  each, and pruned nothing (load test 2026-10-06, F-1).
  - The prune now deletes set-based in batches (`opentmf.outbox.maintenance.batch-size`,
    default 5,000), oldest first. Each batch is its own short transaction
    (`REQUIRES_NEW`, so a caller already in a transaction neither holds the batches in
    it nor undoes them with its rollback), driven by
    `ix_outbox_relayed_on` / `ix_outbox_cancelled_on`, with no entity loaded.
  - A call is bounded by `opentmf.outbox.maintenance.time-budget` (default 10 s). The
    endpoint answers `{"outboxRowsPruned": n, "moreToPrune": bool}`: the 1.0.0 key is
    unchanged, `moreToPrune` is new, and the caller calls again while it is true.
  - `OutboxMaintenanceService.pruneExpired()` returns an `OutboxPruneResult`.
    `prune()` / `pruneRelayed()` still return the count but are no longer one
    transaction, and a call may leave expired rows for the next one.
- Changeset `005-outbox-gauge-and-prune-indexes` adds the four indexes. They are built
  `CONCURRENTLY` (the changeset runs outside a transaction), so a deploy onto a large
  table does not block the appends of the pods still running. Each build is preceded by
  `drop index concurrently if exists`, so a failed build's INVALID index is rebuilt,
  not skipped. `ix_outbox_relayed_on` is about 107 MB on 5,000,000 relayed rows.

### Changed (behaviour - read before upgrading)

- **A publisher's own database write moves from `publish` to the booking
  hook.** `publish` now runs in NO transaction. The 1.1.0 contract (a write
  inside `publish` commits with `relayed_on`, the claim transaction) is
  replaced by `OutboxPublisher.onBooked(event, OutboxBooking)`. The hook runs
  inside the short booking transaction for EVERY outcome: `RELAYED` with the
  result `deliver` returned, `RETRY`, `EXHAUSTED` (PARK/DROP), `CANCELLED`. Its
  writes commit with the row's bookkeeping and roll back with it.
  `OutboxRelayedListener.onRelayed` keeps its guarantee on both lanes: it runs
  in the transaction that stamps `relayed_on`, after the hook.
- **HTTP rows are no longer in `id` order against other rows.** The library's
  `HttpOutboxPublisher` rides the new CONCURRENT lane. An HTTP row keeps no
  order against Kafka (ORDERED) rows, nor against HTTP rows to other
  receivers. Rows to the SAME receiver keep their `id` order on the happy path
  (the destination is the ordering key; a failed row backs off, and later rows
  may pass it).
- **Cancel of a row in flight succeeds at once.** It used to block behind the
  claim and then refuse with "already relayed". The booking honours the
  cancel: a send that fails retires the row cancelled (no retry, no park), and
  a send that succeeds is booked **sent-but-cancelled**. Both `relayed_on` and
  `cancelled_on` are set, the row is listed under both states, and the relayed
  listeners fire, because the effect did leave.
- **A crash between send and booking redelivers once the lease lapses**, not
  on the next pass: up to 15 s on the ORDERED lane, up to the CONCURRENT
  lease (2 min by default).
- A booking refused by a hook or listener now books one failed attempt
  (`attempts++`). The send ran outside the booking, so the rollback cannot
  pretend the attempt never happened.
- **The lane and ordering key are stamped at APPEND**, frozen like the
  headers: the writer asks the row's publisher through the relay's router.
  The stamped lane wins at claim time, so changing a publisher's lane affects
  only rows appended afterwards. A row not written through `OutboxWriter`
  (raw SQL, migrated data, rows from before 1.3.0) has no lane and rides
  ORDERED.
- While a 1.3.0 relay holds a row's lease, the row's `next_attempt_on` reads
  as the lease end (the claim moves it there; every booking sets it again).
  This is what keeps a 1.2.x pod off leased rows during a rolling upgrade.
  While old and new pods overlap, sends are not duplicated, but per-key order
  is not guaranteed.

### Added

- **The `/ops/outbox` OAS fragment, shipped in the jar** (PR #4).
  `META-INF/openapi/opentmf-outbox-ops.oas.yaml`, read through
  `OutboxOpsOpenApi.fragment()`, documents the eight ops routes ONCE.
  - It includes 1.3.0's unpark by filter, `moreToPrune` / `moreToUnpark`, and
    `inFlight` / `claimedUntil` on the row, and names the meters (`metrics-age`,
    `in-flight` among them).
  - It documents the TMF630 paging the toolkit actually answers: 200 / 206 / 416,
    `X-Total-Count`, `X-Result-Count`, a 1-based `Content-Range`, `Link`, `limit`
    clamped at `max-limit` rather than rejected, and the toolkit's own error object
    on 400 and 416.
  - Four consumers were describing this surface four different ways, none with the
    paging. Each now pastes the fragment and may pin itself with a drift test
    (README "OAS fragment").
- **Guards for the fragment.** `OutboxOpsOpenApiTests` fails when the fragment and
  `OutboxOpsController` disagree on a route, or when the `OutboxRow` schema and
  `OutboxRowView` disagree on a field. `OutboxRoundTripIT` pins the paging contract
  against the real tmf630-toolkit (partial page, past-the-end, clamp, empty result),
  so a toolkit bump that changes it fails here first.
- **Unpark by filter** (OUTBOX-BULK-UNPARK-1). `POST /ops/outbox/unpark` (JSON body)
  and `OutboxMaintenanceService.unpark(destination, parkedFrom, parkedTo, reference)`
  return every parked row of ONE destination to delivery. The destination is required;
  a `parked_on` range and a `reference` are optional.
  - Each row ends as the single unpark leaves it, under the same waiting-lock guard.
  - Set-based and bounded like the prune (`opentmf.outbox.maintenance.batch-size` /
    `time-budget`). The answer is `{"outboxRowsUnparked": n, "moreToUnpark": bool}`
    (`OutboxUnparkResult`).
  - The resend stays bounded by the lanes. A parked row is never leased, so no
    unparked row carries a lease.
  - Served by `ix_outbox_parked (destination, parked_on, id)` in changeset 005.
- **Two lanes, chosen by the publisher:** `OutboxPublisher.lane(event)` is
  `ORDERED` (the default: the single relay thread, `id` order) or `CONCURRENT`
  (parallel sends, at most `opentmf.outbox.concurrent.max-in-flight`, default
  8, per pod). The Kafka publisher stays ORDERED and the HTTP publisher is
  CONCURRENT.
- **Ordering key** for the CONCURRENT lane: `OutboxPublisher.orderingKey(event)`.
  Rows sharing a non-null key are never in flight together, within a pod and
  across pods, and are taken in `id` order on the happy path. Across pods, a
  keyed candidate is claimed only after its key's transaction-scoped PostgreSQL
  advisory lock is taken (`pg_try_advisory_xact_lock`, never waited for) and a
  re-check in a fresh snapshot confirms it; the claim transactions run READ
  COMMITTED. A key over 255 characters is stored as `sha256:<hex>`.
- **Claim by lease.** New nullable column `claimed_until`. A short claim
  transaction stamps `now + lease` and commits, the send runs in no
  transaction and holds no database connection, and a short booking
  transaction writes the outcome, guarded on the stamped value. A holder whose
  lease lapsed books nothing. The lease is per publisher
  (`OutboxPublisher.lease(event)`), with lane defaults `opentmf.outbox.lease`
  (2 min, CONCURRENT) and `opentmf.outbox.ordered.lease` (15 s, ORDERED;
  validated to exceed `send-timeout`). Each ORDERED row's lease is renewed by
  the booking of the row before it, so it covers one send.
- **Virtual threads where available.** The CONCURRENT lane runs on Spring's
  `SimpleAsyncTaskExecutor`: virtual threads on a JDK 21+ runtime with
  `spring.threads.virtual.enabled=true`, platform threads otherwise. The claim
  takes the slot before it stamps the row, so `max-in-flight` is also the
  platform-thread bound. The library's bytecode stays on Java 17.
- `OutboxPublisher.deliver(event)` (returns a result for the booking; the
  default calls `publish`), `OutboxBooking` (outcome, result, failure,
  exhaustion).
- `opentmf.outbox.shutdown-grace` (default 10 s): on stop, sends in flight get
  this long to finish and book; the rest lapse by lease.
- Gauge `opentmf.outbox.in-flight` (pending rows under a live lease, across
  pods); `OutboxRowView` gains `inFlight` and `claimedUntil`. The `pending`
  gauge still counts in-flight rows.
- Changeset `004-outbox-claim-lease`: `claimed_until`, `lane` and
  `ordering_key`, plus the partial indexes `ix_outbox_claimed_until`,
  `ix_outbox_ordered_claim`, `ix_outbox_concurrent_keyed` and
  `ix_outbox_concurrent_unkeyed`. It is additive
  and `if not exists`, so it applies to an onboarded pre-library table too.
  001–003 are untouched (their checksums hold, pinned against the released
  1.2.1 changelog). Its four indexes are built `CONCURRENTLY` (the changeset
  runs outside a transaction), each preceded by `drop index concurrently if
  exists`, so a deploy does not block the appends of the pods still running and
  a failed build's INVALID index is rebuilt, not skipped. With 005's four, the
  eight builds take about 2.3 s per million rows (7.2 s on 3.1 M rows / 2.5 GB);
  the consumer's startup probe must allow for the first start.

### Dependencies

- tmf630-toolkit 3.3.0 → 3.4.0; archunit 1.5.0 → 1.5.1. Parent
  `spring-boot-starter-parent` 4.1.1 is the latest release.
- **Named hold:** pitest-maven stays at 1.19.6 (1.30.0 available). Free
  incremental history (`withHistory`) moved behind the commercial arcmutate
  plugin from 1.20, and the bare flag fails the run there. Decided by Gökhan;
  the standing hold of this repo.

### Internal

- Each lane claims over its own query and partial indexes with
  `FOR UPDATE SKIP LOCKED`, each in its own short transaction on the relay
  thread (the CONCURRENT one only when a lane slot is free). Neither reads
  relayed rows or the other lane's backlog.
- The CONCURRENT claim is native SQL (`OutboxClaimSql`).
  - It reads the in-flight keys through the lease index (a live lease holds
    its key even on a cancelled row).
  - It steps key by key through `(ordering_key, id)`, round-robin from a
    per-pod cursor, with one head probe per key not in flight, and stops at
    the free slots.
  - Its cost is bounded by those slots plus the keys stepped over. It does not
    grow with the table or with one key's backlog: 0.5–1.3 ms with 5,000,000
    relayed rows, including a 100,000-row one-key backlog and 10,000 keys.
  - Two statement texts: the first pass with a plain lower key bound, and a
    wrap-around pass with a plain upper bound. No parameter-dependent `OR`.
    The in-flight keys are an array tested with `<> all(...)`, not a join.
    So the shape holds under a custom and a generic plan alike; the library
    never sets `plan_cache_mode`.
  - The locked row is re-checked against the WHOLE eligibility predicate
    (hold and due legs included). A row another pod booked into backoff
    since the snapshot is not taken again.
  - `ordering_key` is `collate "C"`, so the database's key order and the
    relay's cursor order agree.
  - `OutboxClaimPlanIT` pins the plan shape, filter-free key scans and the
    buffer count under both plan modes.
  - What still grows with the data: rows that are pending but not yet due
    (held or in backoff) on the claim's lane, about 17–18 ms per 100,000.
    The README states it.
- The relay's nudges coalesce, and a freed CONCURRENT slot nudges the relay.
- The ITs run twice over the lane: on JDK 17 (platform threads) and, for
  `OutboxHttpLaneVirtualIT`, in a failsafe execution forked on a JDK 21+
  toolchain (virtual threads).

## 1.2.1 - 2026-09-21

### Fixed

- **A consumer without `spring-kafka` could not start.** `OutboxAutoConfiguration`
  named `KafkaTemplate` in a bean-method signature; the method-level
  `@ConditionalOnClass` did skip the bean, but Spring still introspects the
  auto-configuration class reflectively to resolve its other factory methods,
  and the missing type threw `NoClassDefFoundError: org/springframework/kafka/core/KafkaTemplate`
  before any context came up. The Kafka publisher now lives in a nested,
  name-guarded member class (`KafkaPublisherConfiguration`), so a Kafka-less
  consumer starts with the HTTP publisher only and nothing Kafka-typed is
  linked. Found on dnms-catalog 1.2.0 (Yusuf, 2026-09-11) — the first consumer
  without Kafka; the six Kafka consumers were never affected. A consumer that
  worked around it by adding `spring-kafka` and excluding
  `KafkaAutoConfiguration` can drop both at its next touch.

### Changed

- **The HTTP publisher's guard is name-based and nested** for the same reason
  (`HttpPublisherConfiguration`, `@ConditionalOnClass(name =
  "org.springframework.web.client.RestClient")`): a web-less consumer (a pure
  Kafka relay) also starts. No behaviour change for any consumer that has
  spring-web.
- Neither nested class is `@Configuration`: a stereotype would make it a
  component-scan candidate, and a consumer whose scan root covers
  `org.opentmf.outbox` would register it ahead of the auto-configuration
  order, where `@ConditionalOnBean(KafkaTemplate)` evaluates before
  `KafkaAutoConfiguration` exists and the publisher silently vanishes. Lite
  member classes are processed only through the outer auto-configuration.
- Compiled against `tmf630-toolkit-all` 3.3.0 (was 3.1.1) — the line the
  opentmf-versions BOM pins for consumers; the dependency stays optional.
- `KafkaLessStartupTests` pins all of it: a child-first test classloader that
  DEFINES the library classes without the hidden package (Boot's
  `FilteredClassLoader` cannot reproduce the reflective failure), a signature
  scan of the outer class, and the no-stereotype rule on the nested ones.

## 1.2.0 - 2026-08-27

The last gap-closing release: the union of the consumer audits (dnms-flow,
dnms-681, the email and inbox adapters) and the library's own, plus the
release gate that turns a future consumer gap into a red library build.
Additive throughout — a 1.0.0 or 1.1.0 consumer upgrades unchanged; the
included changelog applies `003-outbox-policy-reference-onboarding` on the
next start.

### Added

- **Per-publisher failure policy.** `OutboxPublisher` gains three default
  methods — `maxAttempts(event)` (0 = library `max-attempts`),
  `backoff(event, attempt)` (null = library backoff) and `onExhausted(event)`
  → `PARK` (default) or `DROP`. The worker resolves the publisher first and
  books every failure with its policy. DROP stamps `relayed_on`, keeps
  `last_error`, increments `opentmf.outbox.dropped{destination}` and logs a
  WARN; no relayed listener fires and `relayed` is not incremented. A publisher
  throws `TerminalOutboxException` to reach the exhaustion outcome immediately.
- **Explicit park stamp.** `parked_on timestamptz` (nullable): stamped at
  exhaustion-PARK, cleared by `unpark` (which also resets attempts). The claim
  predicate reads the stamp instead of an attempt count (`parked_on is null`
  replaces `attempts < max-attempts`), so per-publisher budgets are honoured
  by the claim itself; the `parked` gauge, `OutboxStateFilter.PARKED` and
  `OutboxRowView.parked` read the column. A row parked under 1.1.0 (no stamp)
  becomes claimable again and parks with the stamp on its next failure.
- **Private per-row `reference`** (`varchar(128)`, frozen at write):
  `OutboxAppend.withReference`, `OutboxRowView.reference`, filterable on the
  ops list — never forwarded to the wire by either built-in publisher. The
  rule: `headers` = wire, `reference` = private.
- **`OutboxHeaders`** — the three relay header names and
  `idempotencyKey(serviceName, id)` are public: the key format is a
  cross-service contract.
- **Onboarding of a pre-library `outbox` table, in the library.** `001` is
  `onFail:MARK_RAN` when the table exists, `002` when either of its columns
  exists, and `003` adds every library column that is missing
  (`add column if not exists`) and recreates `ix_outbox_pending` to the 1.2.0
  predicate. The guards live outside the SQL bodies, so already-recorded
  checksums are unchanged (`OutboxOnboardingIT` upgrades a database migrated
  by the released 1.1.0 changelog). Consumer-specific deltas — a `NOT NULL` /
  `DEFAULT` on `release_at`, columns the library does not know — stay the
  consumer's; the README section "Adopting with an existing `outbox` table"
  replaces the former "no onboarding shims".
- **Ops wire contract.** The library controller maps `IllegalArgumentException`
  → 404 and `IllegalStateException` → 409 (`ResponseStatusException`, no
  advice bean). `GET /ops/outbox/state/{state}` narrows the list to one
  derived-state leg (`pending|parked|relayed|cancelled`, unknown → 400) with
  the TMF630 attribute filters and paging still applying on top;
  `/ops/outbox/parked` stays as its alias. The state rides the path because
  tmf630-toolkit 3.1.1 rejects any non-reserved query parameter before the
  handler runs (a `?state=` form is a toolkit backlog item).
- **The release gate**: per-publisher policy tests (incl. drop-fires-no-
  listener), reference-absent-from-both-wires, header-collision-replaces on
  both legs, crash-window redelivery and SKIP LOCKED contention ITs, the
  onboarding IT (fresh / 1.0.0-shaped / 681-shaped / upgrade-from-1.1.0), and
  three consumer-conformance ITs kept in the library — `Profile681HubIT`,
  `ProfileFlowHttpSideEffectIT`, `ProfileAdapterKafkaOrderIT`.

### Consumer action

- **Global exception handlers must honour Spring `ErrorResponse`.** The
  library controller now answers 404/409/400 through
  `ResponseStatusException` (the Spring contract, pinned by
  `OutboxOpsControllerTests` independent of any mapper). A service whose
  global exception handler swallows `ErrorResponse` — the dnms template
  `GlobalExceptionMapper` before its fix — turns them into a generic 500, and
  for an unknown row id that is a regression from the 400 such a service
  answered on 1.1.0. Adopt the template fix in the same release as this
  upgrade.
- **Test fixtures that seed parked rows must set `parkedOn`.** Attempts alone
  no longer park a row (B): a row seeded with `attempts = max-attempts` and no
  `parked_on` is pending and claimable, and `OutboxRowView.parked` is false
  for it.

### Fixed

- **HTTP header collision.** The HTTP publisher appended a stored header that
  collided with a relay header (`x-event-type` went out twice); it now replaces
  it, as the Kafka leg always did.

### Changed

- Contracts now stated as supported (Javadoc + README): a publisher may write
  to the database inside the claim transaction; listeners run in bean order
  after the stamp; per-pod id order vs cross-pod SKIP LOCKED interleave; the
  Kafka value is the stored JSON string (string-compatible serializer);
  `traceparent` is the consumer's `spring.kafka.template.observation-enabled`;
  held rows count as pending and not as relay-lag; cancel guards on relayed;
  `cancel`/`unpark` block (no lock timeout) for one in-flight publish.
- README corrections from the audit: `backoff-factor` is a double;
  `ops-endpoints` is a conditional key, not a bound field; the
  auto-configuration is unconditional (no `DataSource` guard); HTTP
  destinations need `spring-web`; retention prunes relayed AND cancelled; the
  public-contract list names `OutboxAppend`, `OutboxHeaders`,
  `OutboxRelayedListener`, `TerminalOutboxException`; the `unknown`
  service-name fallback; `EntityManager` as the only seal-safe test seeding;
  the unverifiable PIT figure removed.
- `OutboxRowView` gains `reference` and `parkedOn` (record components — the
  canonical constructor changes; `of` was never public).
- `OutboxAppend` gains `reference` (record component — the canonical
  constructor changes; `of` + withers are the API).

## 1.1.0 - 2026-08-27

Additive — a 1.0.0 consumer upgrades with zero changes; the included changelog
applies changeset `002-outbox-hold-and-cancel` (two nullable columns) on the
next start.

### Added

- **Scheduled sends.** A row can carry a hold: `release_at` (nullable), set
  through the new request-shaped `OutboxWriter.append(OutboxAppend)`
  (`OutboxAppend.of(...).withReleaseAt(...)`; the positional overloads keep
  their meaning — no hold). A held row is not claimable before that instant and relays normally
  afterwards. The hold is frozen at write time — a delivery failure's backoff
  reschedules `next_attempt_on` only and can never move `release_at` (the
  mapping is `updatable = false`; regression test
  `backoff_neverTouchesTheReleaseHold`).
- **Cancellation of an unreleased effect.** `cancelled_on` (nullable), set by
  the guarded `OutboxMaintenanceService.cancel(id)` and
  `POST /ops/outbox/{id}/cancel`: only a row that is neither relayed nor already
  cancelled is cancellable — a relayed row refuses with an
  `IllegalStateException` ("already relayed"). Cancelled rows are never
  relayed, are retained for audit, and are pruned on the same retention as
  relayed rows. The state model gains its fourth derived leg, `cancelled`
  (`OutboxStateFilter.CANCELLED`; `pending` and `parked` now exclude cancelled
  rows); `OutboxRowView` carries `releaseAt` and `cancelledOn`.
- The ops actions (`cancel`, `unpark`) read their row under a waiting
  `FOR UPDATE`, so an action racing a relay claim in flight sees the row as the
  relay left it — a cancel never silently marks a delivered effect cancelled.
- `OutboxMaintenanceService.prune()` — prunes relayed and cancelled rows;
  `pruneRelayed()` stays as its alias.

### Changed

- The `pending` and `parked` gauges exclude cancelled rows; `relay-lag` now
  measures how long the oldest *released* pending row has been deliverable — a
  held row does not register as lag until its hold passes.

## 1.0.0 - 2026-08-26

Initial release.
