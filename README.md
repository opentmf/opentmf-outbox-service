# OpenTMF Outbox Service

Transactional outbox pattern as a Spring Boot starter, using the client
application's JDBC datasource and Kafka/HTTP infrastructure.

The business transaction writes its state change AND one outbox row in the same
local transaction; an in-service relay then delivers the event at-least-once —
so "state changed AND the platform heard it" never has a crash window, in either
order. The payload is serialized at write time: the event is a fact frozen at
commit, never re-read later.

The library auto-configures itself unconditionally (there is no `DataSource`
guard — a JPA datasource is a hard requirement, and a consumer without one fails
at boot by name). The consumer supplies the datasource, the Liquibase include,
security rows for the `/ops` endpoints, and optionally its own publisher /
client-resolver / relayed-listener beans.

## Created Database Table

This library owns ONE table, created by its bundled Liquibase changelog
(consumers include the changelog by reference and never copy or edit it —
schema evolution arrives by library version bump):

| Table Name | Description                                                            |
|------------|------------------------------------------------------------------------|
| OUTBOX     | Events frozen at commit, relayed at-least-once, claimed by lease        |

```mermaid
erDiagram
    OUTBOX {
        bigint      id              PK "identity; the relay order — publishes ascend by id"
        varchar(64) aggregate_type     "aggregate kind, e.g. party-interaction"
        varchar(128) aggregate_id      "aggregate identity; becomes the Kafka message key"
        varchar(100) event_type        "payload event type; copied into x-event-type"
        varchar(200) destination       "Kafka topic name, or http(s):// URL"
        varchar(64) client_profile     "optional named HTTP client profile (nullable)"
        varchar(128) reference         "optional PRIVATE correlation, never on the wire (nullable, 1.2.0)"
        text        payload            "serialized JSON, frozen at write time"
        text        headers            "optional serialized WIRE header map (nullable)"
        timestamptz created_on         "feeds the relay-lag gauge"
        smallint    attempts           "failed deliveries; at the publisher's budget the row parks or drops"
        timestamptz next_attempt_on    "earliest next delivery (the publisher's backoff)"
        timestamptz release_at         "scheduled-send hold, frozen at write (nullable, 1.1.0)"
        timestamptz parked_on          "exhaustion stamp, outcome PARK (nullable, 1.2.0)"
        timestamptz relayed_on         "delivery completion (or DROP exhaustion); null while pending/parked"
        timestamptz cancelled_on       "cancellation of an unreleased effect (nullable, 1.1.0)"
        timestamptz claimed_until      "the relay's lease; future = in flight (nullable, 1.3.0)"
        timestamptz sending_since      "the holder's send is under way; a lapse while set counts (nullable, 1.9.0)"
        varchar(16) lane               "ORDERED | CONCURRENT, stamped at append; null = ORDERED (1.3.0)"
        varchar(255) ordering_key      "CONCURRENT rows sharing it are never in flight together (1.3.0)"
        text        last_error         "last failure, truncated — ops forensics (nullable)"
    }
```

State is **derived** — there is no status column to corrupt. Four legs —
pending, parked, relayed, cancelled — plus two pending sub-states: **held**
(a future `release_at`) and **in flight** (a future `claimed_until`: a relay
holds the row's lease and its send is not booked yet, 1.3.0):

```mermaid
flowchart LR
    P["PENDING\nrelayed_on is null\nAND cancelled_on is null\n(held while release_at > now)"] -->|"relay succeeds"| R["RELAYED\nrelayed_on set"]
    P -->|"budget exhausted,\npublisher says PARK"| K["PARKED\npending AND parked_on set"]
    P -->|"budget exhausted,\npublisher says DROP"| D["DROPPED\nrelayed_on set, last_error kept\n(a relayed row for the state model)"]
    K -->|"POST /ops/outbox/{id}/unpark\n(operator break-glass)"| P
    P -->|"POST /ops/outbox/{id}/cancel"| C["CANCELLED\ncancelled_on set"]
    K -->|"POST /ops/outbox/{id}/cancel"| C
    R -->|"retention passes\n(prune)"| G(("deleted"))
    D --> G
    C -->|"retention passes\n(prune)"| G
    K -.->|"never auto-pruned"| K
```

A pending row whose `release_at` lies in the future is **held**: it is not
claimable until that instant. The hold is frozen at write time — the retry
backoff moves `next_attempt_on` only and can never move `release_at` (the
mapping itself is `updatable = false`; a named regression test,
`backoff_neverTouchesTheReleaseHold`, guards the property). A cancelled row is
never relayed, is retained for audit, and is pruned on the same retention as
relayed rows.

A partial index (`ix_outbox_pending` on `next_attempt_on where relayed_on is
null and cancelled_on is null and parked_on is null`) keeps the relay's claim
query cheap regardless of the terminal backlog. Since 1.3.0 each lane claims
over its own partial indexes: `ix_outbox_ordered_claim` for the ORDERED lane;
`ix_outbox_claimed_until` (leased unrelayed rows), `ix_outbox_concurrent_keyed`
and `ix_outbox_concurrent_unkeyed` for the CONCURRENT lane, whose claim reads
neither relayed rows nor more than one row per key. **The CONCURRENT claim
stays bounded whatever the statistics say (1.9.0, changeset 008).** An outbox
is usually analysed while its open set is nearly empty; when a backlog piles
up, the planner believes it is one row and every partial index over open rows
looks free — up to 1.8.0 the claim then walked the keys through
`ix_outbox_pending` (never analysed: the relay-lag index) and sorted the
backlog for every key, about 36 s for one claim over a 100,000-row backlog.
The claim now states "open" as ONE expression, `coalesce(relayed_on,
cancelled_on, parked_on) is null`, which only its own two indexes carry (008
rebuilds them on it); the other open-row indexes state the three `is null`s
separately, so no claim can pick them. `OutboxClaimPlanIT` pins every
statement on statistics taken while the open set was empty and on a table
never analysed: a claim of 100 reads about 1,315 buffers in 7–8 ms on either.
The ORDERED claim is native SQL with a literal lane test (1.9.0): as JPQL it
bound the lane as a parameter, and under a generic plan it could not use
`ix_outbox_ordered_claim` and sorted the due ORDERED rows through
`ix_outbox_pending` (about 100 ms over 20,000 of them); now about 1 ms under
both plan modes.

`relayed` and `cancelled` overlap in exactly one case: a row cancelled after
its lease LAPSED while its send was still running, whose send then succeeded —
booked **sent-but-cancelled**, both stamps set, listed under both states (see
the lease below). Under a live lease the cancel is refused (1.4.0).

## How It Works

```mermaid
sequenceDiagram
    participant B as Business code
    participant W as OutboxWriter
    participant DB as outbox table
    participant T as OutboxRelayTrigger
    participant R as OutboxRelay (1 thread)
    participant L as CONCURRENT lane (queue → ≤ max-in-flight)
    participant Pub as OutboxPublisher SPI
    participant K as Kafka / HTTP endpoint

    B->>W: append(...) — propagation MANDATORY
    W->>DB: INSERT (same local transaction)
    B-->>DB: COMMIT (state change + outbox row, atomically)
    DB-->>T: AFTER_COMMIT event
    T->>R: poke (normal path, milliseconds)
    Note over R: a fixed-delay sweep (default 5s)<br/>is the safety net for missed pokes
    R->>DB: CLAIM tx — one statement stamps claimed_until = now + lease, COMMIT
    R->>L: CONCURRENT rows into the hand-off queue (≤ batch-size)
    R->>Pub: ORDERED rows, one by one, id order
    L->>Pub: ≤ max-in-flight workers, one send at a time each
    Pub->>K: deliver — NO transaction, NO connection held
    K-->>Pub: ack
    Pub->>DB: BOOKING tx — guarded on the stamped lease:<br/>relayed_on + publisher hook + listeners, COMMIT
```

- **Two lanes, chosen by the publisher (1.3.0) AT APPEND.** `OutboxPublisher.lane(event)`
  is `ORDERED` (the default) or `CONCURRENT`. The writer asks the row's
  publisher (through the relay's own router) and stamps `lane` and
  `ordering_key` on the row, **frozen like the headers**. The stamped lane
  wins at claim time even if the publisher would now say otherwise, so
  changing a publisher's lane affects only rows appended afterwards. A row
  not written through `OutboxWriter` (a raw SQL insert, migrated data, a row
  from before 1.3.0) has no lane and rides ORDERED. An append never fails on
  this account: a row no publisher supports, or whose publisher throws while
  naming its lane, is stored without one and the relay books it as before.
  The **ORDERED** lane is one thread per pod: rows go one by one in `id`
  order — the 1.2.x behaviour (its own thread since 1.8.0, so an ORDERED batch
  never holds back a CONCURRENT claim; the relay thread only claims); the
  Kafka publisher rides it by default (`opentmf.outbox.kafka.lane`, 1.5.0,
  below). The **CONCURRENT** lane sends rows
  in parallel, one per thread, at most `concurrent.max-in-flight` (default 8)
  at a time; the HTTP publisher rides it, so a slow subscriber never delays a
  Kafka row again. CONCURRENT rows keep **no order** against ORDERED rows, nor
  against CONCURRENT rows with another **ordering key**. Rows sharing a key
  are never in flight together and go in `id` order on the happy path (a
  failed row backs off, and later rows of its key may pass it). Since 1.12.0
  one claim takes up to `concurrent.key-run` (default 8) consecutive due rows
  of a key together and one slot sends them in order (see "A key's run"). The HTTP
  publisher's key is the destination, so rows to one receiver keep their order.
  A key over 255 characters is stored as `sha256:<hex>`. **Each lane claims
  over its own query and index**, so no backlog of one lane can hide a row of
  the other: an ORDERED row relays within seconds behind 1,500 pending rows of
  one slow subscriber (`OutboxBacklogIT`).
- **Claimed by lease, not by a lock held across the send.** A short claim
  transaction stamps `claimed_until = now + lease` on the rows it takes and
  commits. The send runs in **no transaction and holds no database
  connection**. A short booking transaction then writes the outcome, guarded
  on `id = ? and claimed_until = <the value this holder stamped>`. If the lease
  lapsed (the pod died, or the send outran its bound) any relay may claim the
  row again, and the late holder books nothing. **The lease is a liveness
  lease (1.9.0)**: how long a claimed row stays its holder's without a word
  from it (`lease(event)`, or the lane default: `opentmf.outbox.lease` 2 min
  for CONCURRENT, `opentmf.outbox.ordered.lease` 15 s for ORDERED, which must
  exceed `send-timeout`). Each ORDERED row's lease is renewed in the booking of
  the row before it, so it covers one send, never the batch.
- **The send heartbeat (1.9.0).** While a pod SENDS a row, one daemon thread
  per pod (`opentmf-outbox-heartbeat`) renews the row's lease once a third of
  it has run — one guarded statement for every renewal due — so a long send
  of a live pod is never taken over. The renewals are bounded: a send is kept
  up to its **bound**, the larger of its lease and its send timeout
  (`send-timeout`, or the publisher's `sendTimeout(event)` — the Kafka
  publisher declares its producer's whole verdict, below). A send still
  running at its bound is presumed hung: the heartbeat interrupts its thread
  once (best effort; a blocking call that ignores interrupts keeps its thread
  until it returns) and leaves the lease to lapse. Up to 1.8.0 nothing renewed
  a running send, and the lease had to exceed the publisher's longest call.
- **A lapse counts — when the send was under way (1.9.0).** A row carries
  `sending_since` once its send is known to be under way (the renewal right
  before the send, or the heartbeat a third of the lease in); every booking
  and every claim clears it. The next claim of a row whose lease lapsed while
  it was set books the lapse as a FAILED ATTEMPT —
  `OutboxLeaseLapsedException`, the publisher's backoff, then its budget parks
  or drops the row, the booking hook sees it — and does not send on that
  claim. A send that never ends thus exhausts its row instead of being re-sent
  every lease forever (up to 1.8.0: 35 sends a minute, attempts 0, its ORDERED
  lane or its key stalled behind it). A lease that lapses on a row held
  UNSENT — waiting for a slot, behind an ORDERED head, dropped by a graceful
  stop — costs it nothing.
- **The outbox keeps the database's time (1.9.0).** Every lease, due time,
  booking instant, cancel test and the append's `created_on` is the JVM clock
  plus an offset measured against the database (`select clock_timestamp()`,
  the JVM's instant taken half-way through the round trip, the fastest of five
  round trips kept), at relay start and every 30 s (`OutboxClock`; a
  consumer's own bean replaces it). An offset within the fastest trip's own
  uncertainty (half of it plus a millisecond) is taken as none, so a pod that
  shares the database's clock is never "corrected" by a slow round trip. A pod whose
  clock is off thus neither takes a row under another pod's live lease, nor
  stamps a lease that has already lapsed for the others, nor appends a row due
  minutes late (all three up to 1.8.0). A skew above a second is logged. The
  offset is good to half the fastest round trip — milliseconds, against leases
  of seconds. **Deliberately not a literal `now()` in each statement**: the
  holder must know the exact stamp it guards on, so a database-side stamp
  would cost a `RETURNING` or a round trip on every stamp, renewal and
  booking.
- **The CONCURRENT claim runs ahead of the slots (1.6.0), as far as the sends
  allow (1.9.0).** The relay claims CONCURRENT rows into the lane's **hand-off
  queue**, and `max-in-flight` workers take them one after another in claim
  order, so the slots bound the **sends**. How deep the queue runs follows the
  sends: it holds no more rows than the slots start within about a second
  (the LIVE slots × 1 s / the moving average of a send, at most `batch-size`;
  a slot busy with a send older than a second is not live, whatever the
  average says). With fast sends that is the full `batch-size` queue of 1.6.0;
  with sends that take longer than a second per slot it is **none** — the
  claim takes only the free slots, and no row waits behind a busy slot. Until
  a send has been measured nothing is claimed ahead. **A queue stranded behind
  slots that turned slow is given back**: rows claimed in the second before
  every slot became busy with a send older than a second leave the queue
  unsent, their leases released in one guarded statement, due at once for any
  pod with a free slot (checked on the heartbeat's tick). A lane mixing fast
  Kafka rows with 30–40 s HTTP legs thus never parks a row behind its slow
  sends while another pod is idle. **The lease and the queue:** a row's lease
  is stamped when it is claimed; one that waited in the queue **a tenth of its
  lease or longer is leased again when it leaves the queue**, right before its
  send, guarded on its stamp like the ORDERED renewal: a row another relay took
  meanwhile is not sent, and a cancelled one is released unsent. So every send
  starts with at least nine tenths of its lease. **A pod never claims a row it
  still holds queued** — not even after its lease lapsed there: the row keeps
  its place. Up to 1.8.0 the queue always ran `batch-size` deep, so behind slow
  sends a short-lease row (a Kafka row's 15 s behind HTTP sends of half a
  minute) waited, its lease lapsed, the next pass claimed it again and queued
  it at the **tail**, and its old place was dropped: no Kafka row went out for
  minutes. Until 1.5.x the claim took
  only free slots. A slot freed by a fast send then made a claim of a row or
  two, and the relay thread paid two statements per row it claimed — the
  cadence that capped a pod at about 110 rows/s whatever `max-in-flight` was
  (see "Relay throughput"). Threads: on a JDK 21+ runtime with
  `spring.threads.virtual.enabled=true` the workers run on virtual threads. Any
  other runtime uses platform threads, which is safe because each permit is one
  worker thread (Spring's `SimpleAsyncTaskExecutor` has no bound of its own),
  so `max-in-flight` is also the thread bound. The library's bytecode stays on
  Java 17.
- **Relay passes (1.6.0).** One single-threaded relay per pod. Nudges coalesce:
  however many arrive during a pass — after-commit pokes, room in the hand-off
  queue — they make ONE follow-up pass. A pass keeps claiming while a lane's
  claim comes back full (the CONCURRENT lane only while its queue has room).
  **The ORDERED claim runs only when ORDERED rows may be due**: after a row of
  that lane (or of no known lane) was appended or unparked in this pod, after
  an ORDERED claim that came back full, and on every sweep. The sweep picks up
  what no nudge announces: an ORDERED retry come due, a lapsed lease, a row
  another pod appended and could not relay. A CONCURRENT-only deployment
  therefore pays one claim per pass, not two, and an ORDERED retry is picked
  up within `sweep-interval` of coming due (as on an idle relay before).
- **Ordering at one replica** therefore means: ORDERED rows in `id` order,
  CONCURRENT rows in `id` order per ordering key. **Across replicas**
  `FOR UPDATE SKIP LOCKED` plus the lease is the guard: two pods never take
  one row twice. A row another pod is claiming is skipped, and once that claim
  commits the row carries a live lease. Pods still interleave ORDERED rows, so
  strict order across pods is not promised — for Kafka rows that need it, set
  `opentmf.outbox.kafka.lane: CONCURRENT` (next item). Rows of one ordering key are
  **never in flight together, within a pod and across pods**. Each keyed
  candidate is claimed only after its key's transaction-scoped **PostgreSQL
  advisory lock** (`pg_try_advisory_xact_lock`, tried, never waited for) is
  taken and a re-check in a fresh snapshot still finds it the key's head with
  nothing of its key in flight. A pod that loses the lock skips the key for
  one pass and sees the other pod's committed lease on the next. The claim
  transactions (and the ORDERED bookings, which renew the next row in the same
  transaction) run READ COMMITTED whatever the application's default. **The
  CONCURRENT lane's bookings and renewals run at the application's default
  isolation (1.6.0)**: each is one guarded statement whose snapshot starts with
  it, and the pin cost a round trip per row (the driver asks the server for
  the current level before setting it). The default is READ COMMITTED on
  PostgreSQL. A consumer that runs another default pays a serialization-error
  path on a lease race — a relay re-taking the row after its lease lapsed —
  never a wrong booking: the booking falls through to the failure path, which
  finds the lease gone and books nothing, exactly as READ COMMITTED would.
- **Running several relays with Kafka (1.5.0).** With more than one pod, the
  default Kafka publisher's ORDERED lane can publish one aggregate's rows out
  of order: pod A sends row 3 while pod B sends row 7 of the same aggregate,
  and 7 may land first (an adapter's `delivered` ahead of its `accepted`).
  `opentmf.outbox.kafka.lane: CONCURRENT` moves the default Kafka publisher
  onto the CONCURRENT lane, keyed by `opentmf.outbox.kafka.ordering-key`
  (`AGGREGATE_ID`, the default): one aggregate's rows are never in flight
  together on any pod and go in `id` order, while different aggregates relay
  in parallel. The record key stays the raw `aggregateId`, so the partitioning
  does not move and partition order matches. `ordering-key: NONE` drops the
  order altogether (every row independent). A Kafka row on CONCURRENT holds a
  `kafka.lease` (default 15 s, > `send-timeout`) and shares the lane's
  `max-in-flight` slots with HTTP rows; keys are taken round-robin, so a slow
  subscriber cannot starve it. `OutboxKafkaTwoPodsIT` runs two real pods on one
  database and one broker: every aggregate's rows arrive in order, every row
  exactly once. **The lane is stamped at append**: the setting applies to rows
  written after the restart; rows pending at that moment keep ORDERED.
  **The Kafka publisher waits for its producer's own verdict (1.9.0):** the
  acknowledgement is awaited for the producer's `delivery.timeout.ms` plus
  `linger.ms` (at least `send-timeout`), and the publisher declares the whole
  send — `max.block.ms` included — as its `sendTimeout`, which the heartbeat
  keeps the lease for. The key stays in flight until the broker or the
  producer answers. Up to 1.8.0 the wait ended at `send-timeout` while the
  record stayed in the producer's buffer: the row backed off, its key's next
  row passed it from another pod, and the buffered record landed later (one
  aggregate on the topic as `[..60, 90, 75..]` after a 20 s broker outage).
  **The cost:** during a broker outage each Kafka send holds its slot up to
  the producer's delivery timeout (120 s by default, plus 60 s of
  `max.block.ms`) — lower them on the producer to fail faster.
  **A transactional producer (`transaction-id-prefix`) counts `max.block.ms`
  three times (1.12.0):** `initTransactions` (a new producer — the first send,
  or the next one after a failure closed it), the record's `send` and
  `commitTransaction` each block up to it on their own. Up to 1.11.0 the bound
  counted it once, so with a lowered delivery timeout a slow transaction
  coordinator made the heartbeat interrupt sends that were going to succeed —
  and every retry, its producer new, paid the initialisation again
  (`KafkaTransactionalSendBoundIT`: three calls of 4 s under a 5 s
  `max.block.ms` against a 9 s bound, never delivered; delivered on the first
  attempt since). **When 1.11.0 is exposed:** a healthy transactional send
  could pass its bound only if `2 × max.block.ms` exceeds `delivery.timeout.ms
  + linger.ms + 1 s` (and `send-timeout`), and `3 × max.block.ms` the row's
  lease. Kafka's defaults (60 s, 120 s) miss it by one second; a producer that
  lowers `delivery.timeout.ms` — as advised above — or raises `max.block.ms`
  can meet it. **The cost of the longer bound:** a transactional send that
  truly hangs now holds its row — its lease renewed, its ordering key in
  flight — up to 301 s with Kafka's defaults (181 s up to 1.11.0) before the
  heartbeat interrupts it; no other pod takes the row meanwhile, and the claim
  pause's unattended rule does not shorten that (a leased row is not due).
  Since the pause counts such an interrupt, a pod whose transactional sends
  all hang pauses after about one bound on the CONCURRENT lane (the slots hang
  together) but after `claim-pause.after-failures` bounds on the ORDERED lane
  (one send at a time: 25 minutes with the defaults). Lower `max.block.ms`
  and `delivery.timeout.ms` together to shorten both.
- **At-least-once, consumer-dedupable.** A crash between delivery and booking
  means redelivery once the row's lease lapses (seconds on the ORDERED lane,
  up to the lease on the CONCURRENT lane); `x-idempotency-key =
  <spring.application.name>:outbox:<id>:<key_token>` makes consumer dedup
  trivial. The key token is a random value minted per row at booking (1.12.0),
  so an `id` that repeats - a recreated table, a restore to a point in time -
  never repeats a key; a row booked before 1.12.0 has none and keeps
  `<spring.application.name>:outbox:<id>`. **The key is a cross-service
  contract** (downstream dedup tables key on it): store and compare it as an
  opaque string, never parse it; the constants and the formatter
  (`OutboxHeaders.idempotencyKey(serviceName, event)`) are public. Set
  `spring.application.name`: without it the prefix (and `x-producer`) is the
  literal `unknown`.
- **Backoff, then park — or drop — by the publisher's policy.** A failed row
  books `attempts++`, `last_error`, and the next attempt (the library's
  exponential backoff, or the publisher's own). At the budget (the library's
  `max-attempts`, or the publisher's own) the row is **exhausted**: the
  publisher's `onExhausted` says PARK (default: `parked_on` stamped, excluded
  from claims, the `parked` gauge alerts, unparking is an explicit ops action,
  never auto-pruned) or DROP (`relayed_on` stamped so the row leaves the
  pending set, `last_error` kept, the `dropped` counter books it, a WARN — no
  relayed listener fires and `relayed` is not incremented: nothing was
  delivered). A publisher throws `TerminalOutboxException` to reach exhaustion
  immediately — from `publish` only: thrown by a *listener* it is an ordinary
  retry like any listener failure. Two consequences worth knowing: a DROP
  publisher paired with a persistently failing listener ends in DROP although
  the effect itself was delivered on every attempt (the listener, not the
  delivery, kept failing — the destination saw N idempotent copies); and the
  001/002 onboarding preconditions probe `information_schema` for
  `current_schema()`, i.e. the outbox lives in the consumer's own schema.
- **Claim eligibility lives in ONE place**, the two lane claims (one
  repository, side by side):
  `relayed_on is null and cancelled_on is null and parked_on is null and
  (release_at is null or release_at <= now) and next_attempt_on <= now and
  (claimed_until is null or claimed_until <= now)`, in `id` order, `FOR UPDATE
  SKIP LOCKED` (no attempt-count leg: the budget is per publisher). The
  ORDERED claim adds `lane is null or lane <> 'CONCURRENT'`. The CONCURRENT
  claim adds `lane = 'CONCURRENT'` and, for a keyed row, the ordering-key
  rule: no row of its key with a lower id is due, and no row of its key at all
  is in flight. A live lease holds its key even if its row was cancelled
  meanwhile, because the send is still running. A row in backoff lets later
  rows of its key pass. A held row waits for its hold; a cancelled or parked
  row never comes back on its own.
- **A key's run (1.12.0, `concurrent.key-run`, default 8).** Up to 1.11.0 a
  claim took ONE row of a key, its head: a key's three rows left as three
  rounds of claim, send and booking, each next claim of the key waiting for
  the booking before it, plus the relay's next pass. Since 1.12.0 the claim
  also takes up to `key-run - 1` due rows of the key right behind its head and
  leases them with it; one slot sends them in `id` order. `key-run: 1` takes
  one row of a key per claim again.
  - **Why 8.** A run holds one slot for its sends, one after another; eight
    bounds that to eight sends, about the lane's default slot count, so a key
    with a backlog never holds a slot much longer than a full claim's worth
    of other keys would, and the round-robin across keys goes on: one slot,
    a key of 40 rows and four keys of one row each - every one of the four is
    sent before the big key's 20th row (`KeyRunsIT` K9, at 1 and at 8).
  - **One booking per row, chained.** Each row is booked on its own, right
    after its send, and the booking's transaction renews the next row's
    lease, as the ORDERED lane renews its next row. So the key never stands
    without a live lease between two sends, every send starts with its full
    lease, and a row's RELAYED booking, hook and listeners do not wait for the
    rows after it. A crash mid-run redelivers only the row whose booking it
    interrupted, never a row already booked. What a run saves is the claims
    and the passes between the rows, not their bookings.
  - **Where a run ends.** At the first row behind the head that is not due
    (backing off, held by `releaseAt`, leased), whose last send lapsed while it
    was under way, or that another transaction holds locked (an operator's
    cancel, say). At a row whose send failed, or that another holder took
    meanwhile: the rows after it are released in that booking's transaction,
    due at once, and the next claim takes them as the rule above says - a
    failed row backs off, and the rows behind it may pass it. A row found
    cancelled at its turn is released unsent, and the run goes on behind it.
  - **What stays as before.** Rows of one key are never in flight together,
    within a pod and across pods: the run's rows are leased, so the key is in
    flight until the run's last booking. The rows of all runs of one claim
    never exceed the lane's room, so with a full lane a run shrinks back to
    its head and other keys keep their turn. While a transport is paused on
    the pod (see "A pod whose transport is down") its rows take no run: the
    probe stays one row. A cancel of a row its run has leased is refused, as
    for any leased row (`OutboxRowInFlightException`, 409).
  - **The gauges.** A run's rows are leased from its claim on, so the
    in-flight gauge counts them while the run waits for them.
- **What a claim costs.** Both claims run on the relay thread, each in its own
  short transaction: ORDERED first (when ORDERED rows may be due), then
  CONCURRENT, when the lane's queue has room. The ORDERED sends start after
  both. Neither claim reads relayed rows or the other lane's backlog. **The
  statements a claim issues do not grow with the rows it takes (1.6.0)**: one
  claim query (two with the wrap, or with the head-key read of a short pass),
  ONE statement that tries every candidate
  key's advisory lock, ONE re-check, ONE stamp per distinct lease length
  (usually one), and the commit. 1.5.x paid a lock statement per key and a
  flushed update per row on the relay thread. **While the pod leaves rows** - a
  transport is paused or a receiver limited (1.13.0) - a claim costs more: up to
  five reads before the key locks (the keys, the head-key read, the keys' wrap,
  the rows without a key and their wrap; one with the priority classes on), and
  it locks and loads, payloads included, up to 20 times its room of rows, 1,000
  at most (twice the room when that is more), however few it takes; it tries the
  advisory lock of every key among them, up to 500 in its one transaction, 1,000
  with the priority classes on. With large
  payloads that is the memory to count on. A paused claim of 1.12.0 read 10
  times its room, without a bound.
  - The ORDERED claim reads its batch from its own index in `id` order.
  - The CONCURRENT claim reads the keys in flight through the lease index. It
    steps from key to key through the keyed index, **round-robin from a
    per-pod cursor**, and probes one head row per key not in flight. It stops
    as soon as it holds as many rows as the lane has room for (at most
    `batch-size`).
  - A pass that comes back short wraps round to the first keys only when the
    keys above the cursor ran out (1.10.0). Heads another pod's claim holds
    locked also make a pass short; it then reads the head keys it walked and
    moves the cursor past the last of them, without wrapping. Before 1.10.0 it
    wrapped, and every key above the cursor lost its turn for a whole cycle.
  - So the CONCURRENT claim's cost is bounded by the rows it takes plus the
    keys it steps over: those in flight (at most `batch-size` +
    `max-in-flight` per pod) and those whose rows are all backing off or held.
    It does not grow with the table, with the lane's backlog, or with one
    key's backlog.
  - Measured with 5,000,000 relayed rows (`EXPLAIN (ANALYZE, BUFFERS)`):
    idle 0.5 ms; 100,000 pending rows of one key, in flight 1.0 ms, not in
    flight 0.9 ms; 10,000 keys × 10 rows 1.3 ms. The same under a custom and
    a generic plan: the statements carry no parameter-dependent `OR` and no
    join the planner could turn into a full read. `OutboxClaimPlanIT` pins
    the shape under both plan modes.
  - A FULL claim since 1.6.0, measured with 1,000,000 relayed rows (both plan
    modes alike): 100 heads from 10,000 keys × 10 rows 7 ms (1,314 buffers,
    linear in the rows taken); the locks of their 100 keys, one statement,
    0.5 ms and no table read; the stamp of the 100 leases, one statement,
    2–3 ms; one RELAYED booking 0.4 ms (15 buffers). `OutboxClaimPlanIT` pins
    these too.
  - **What does grow: rows that are pending but not yet due**, on the claim's
    own lane. Held rows (`release_at` in the future) and rows in backoff are
    stepped over on every pass: about **17–18 ms per 100,000 such rows**
    (ORDERED: 100 due rows behind 100,000 held, 17.9 ms; CONCURRENT: 100,000
    unkeyed rows in backoff, 17.1 ms). A key whose rows are all in backoff or
    held costs a step too, plus a walk over its not-due rows: 10,000 keys ×
    10 rows all in backoff cost 376 ms per pass (about 38 µs per key). The
    released 1.2.x claim paid more for the same rows (it read the whole
    pending set). A consumer that keeps very large scheduled sets, or a
    receiver whose rows all sit in backoff (a dead subscriber), should know
    it; suspending or dropping such a receiver's rows bounds the cost.
  - Keys are served round-robin, so across keys the claim order follows the
    cursor, not `id`. The library promises no order between keys.
- **The claim moves `next_attempt_on` to the lease end**, and every booking
  sets it again: the publisher's backoff on a failure, the booking time
  otherwise. Two consequences. A **pre-1.3.0 relay**, which knows no lease,
  sees a leased row as not due and leaves it alone during a rolling upgrade.
  The row view's `nextAttemptOn` of an in-flight row reads as its lease end.
  The retry schedule is still computed from `attempts`, and `release_at` is
  never touched.
- **Ops actions against a row in flight.** `cancel` and `unpark` read their row
  under a waiting `FOR UPDATE`. Since 1.3.0 that serialises only against the
  short claim and booking transactions, never against a send (the claims skip
  a row an ops action holds). Since 1.4.0 a **cancel of a row in flight is
  refused at once**, on both lanes, with `OutboxRowInFlightException` (an
  `IllegalStateException`; 409 on `/ops`, its `claimedUntil()` names the
  lease end): the send may be delivering right now, so "cancelled" would be a
  promise the library cannot keep. Cancel again once the send is booked — a
  failed send in backoff is cancellable, a delivered one refuses "already
  relayed". **"In flight" means CLAIMED (1.9.0 wording):** since 1.6.0's
  hand-off queue a live lease covers a row waiting for a slot — about a
  second at most — as well as a row being sent, and the database cannot tell
  them apart, so both are refused ("claimed by a relay … queued for its send
  or sending; cancellable once it is booked"); the inspect's `inFlight` reads
  the same. A row whose lease has LAPSED is cancellable; should its stale send
  still book, the booking honours the cancel: a send that fails retires the
  row cancelled (no retry, no park; the booking hook sees `CANCELLED`), a send
  that succeeds is booked **sent-but-cancelled** — both stamps, listed under
  relayed and cancelled, the relayed listeners fire because the effect did
  leave, and a WARN names it. An ORDERED row cancelled before its turn is
  released unsent. An `unpark` never meets a live lease:
  only a booking parks a row, and that booking clears the lease.
- **Anything thrown is a failed attempt (1.9.0).** A publisher, a booking hook
  or a relayed listener that throws anything — an `Error` included, booked as
  the cause of an `OutboxSendError` — fails the attempt under the publisher's
  policy. A failure booking whose hook throws again is booked once more
  WITHOUT the hook, so the attempt counts and the budget ends the row. No
  throwable leaves a relay, lane or heartbeat thread. Up to 1.8.0 an `Error`
  killed the sending thread and booked nothing, and a hook that threw on every
  booking booked nothing either: both rows were re-sent every lease, forever.
- **Shutdown (one deadline, every thread joined, since 1.12.0).** The relay and
  the gauges' refresher are `SmartLifecycle`s in a phase after the web server's
  stop (nothing new is appended over HTTP meanwhile) and before Spring Kafka's
  producers' (still open while the sends drain), so they stop in the context's
  lifecycle stop, BEFORE the DataSource is destroyed. The relay stops claiming,
  drops the rows still queued unsent, and gives the claims, the ORDERED batch and
  the sends in flight `shutdown-grace` (default 10 s) - together, one deadline -
  to finish and book. Then it books nothing more: a send that returns later
  leaves its row to its lease, redelivered once it lapses (the dropped queued
  rows were never sent, so their lapse costs them no attempt). What still runs
  is interrupted, and the stop waits `shutdown-join` (default 5 s) for every
  thread of the library to END - the heartbeat's tick and a gauge query in
  flight included - so none holds or borrows a connection while the pool
  closes; a thread a blocking call keeps past that is named in one warning.
  **At most `shutdown-grace + shutdown-join`, 15 s with the defaults** - keep it
  under `spring.lifecycle.timeout-per-shutdown-phase` (30 s by default) and the
  pod's termination grace less the web server's drain. Up to 1.11.0 the stop
  took up to three graces in turn (30 s with the defaults: the relay thread,
  the ORDERED lane, the CONCURRENT lane) and then returned without waiting for
  its threads: a send woken by the interrupt was still running after the
  context had closed, and the heartbeat's renewal and the refresher's query
  borrowed connections while the pool closed. **A send that completes at
  the instant of shutdown can therefore be delivered twice** - it reached its
  receiver, its booking did not happen, its row is redelivered: at-least-once,
  unchanged in kind, the idempotency key as ever. **Counters
  booked during the drain:** Spring Boot closes the meter registry at
  `ContextClosedEvent`, before the relay's beans stop, so a `relayed` counter
  first created for a destination during the drain is not kept (the
  invariants suite measured 8 to 65 of 1,100 rows in a graceful stop under
  load; the `attempts` summary, registered earlier, has them all). A push
  registry's final push misses them; a scrape never sees them anyway. No
  change — recorded so a dashboard's dip at a restart is understood.
- **A stop is not the end (1.12.0).** A context that is stopped and started
  again (`stop()`/`start()`, or Spring's test-context cache, which pauses a
  cached context when a test class switches to another and restarts it when a
  later class reuses it) restarts the relay and the gauges' refresher on new
  threads. The restart runs only once every thread of the previous run has
  ended; while one still runs - a blocking call that ignored the stop's
  interrupt, already named in the stop's warning - the start is refused with an
  ERROR naming it, so no send of the old run returns into the new one, and a
  later start tries again. The bean's destruction is the end: a start after it
  is refused with an ERROR. **The one cost:** a context paused with sends in
  flight waits for them as a real stop does, up to `shutdown-grace +
  shutdown-join` - a test suite that switches contexts under load pays it at
  the switch. `opentmf.outbox.relay.running` reads 1 while the relay runs.
- **Publisher routing.** Everything that is not an `http(s)://` URL is a Kafka
  topic (the Kafka publisher registers at lowest precedence as the default).
  HTTP destinations are POSTed the payload with the relay headers. Consumers
  may contribute their own `OutboxPublisher` beans — first `supports()` wins,
  so `@Order` a consumer publisher ahead of the defaults (e.g. an `adapter:`
  scheme). A consumer without Kafka on the classpath gets the HTTP publisher
  only; nothing Kafka-typed is linked (and a web-less consumer, conversely,
  gets only the Kafka one). **A publisher's own database write** (flow's "mark
  recorded", 681's subscription suspension) belongs in its **booking hook**
  `onBooked(event, booking)`. The hook runs inside the booking transaction for
  every outcome (`RELAYED` with `deliver`'s result, `RETRY`, `EXHAUSTED`,
  `CANCELLED` with the failure), so the write commits and rolls back with the
  row's bookkeeping. Until 1.2.x such a write lived in `publish`, inside the
  claim transaction. Since 1.3.0 `publish` runs in no transaction.
- **Wire headers vs private reference.** Both built-in publishers forward
  every stored header, then stamp `x-idempotency-key`, `x-event-type` and
  `x-producer`, **replacing** a stored header of the same name (both legs,
  since 1.2.0 — HTTP used to append). The row's `reference` is private
  correlation (a subscription id, say): filterable on the ops list, visible on
  the row view, never a header.
- **Kafka specifics.** The record value is the stored JSON **string** — the
  consumer's value serializer must be string-compatible (a `JsonSerializer`
  double-encodes it). `traceparent` on the wire is Micrometer's Kafka
  observation, which the consumer enables with
  `spring.kafka.template.observation-enabled=true`; the library stamps nothing
  home-grown. That observation replaces a stored `traceparent` with its own
  producer span's; the relay span (next point) is what keeps it in the stored
  trace.
- **Trace continuity: the `outbox relay` span (1.12.0).** A row whose stored
  headers carry a W3C `traceparent` (any letter case) is relayed inside a
  CONSUMER-kind span named **`outbox relay`**, the child of the stored span.
  The send's own observation opens inside it - Spring Kafka's template
  observation, or the observation of an HTTP profile client the consumer built
  with an `ObservationRegistry` - so the producer or client span is its child
  and the `traceparent` that leaves is that span's: one trace from the request
  that appended the row to the consumer that reads the event. The writer
  stores the current span's `traceparent` on a row appended without one (see
  "The trace of an append" under "Append events"). **What it
  measures:** the row's whole round on its lane's thread - the renewal of a
  lease that waited in the hand-off queue, the send, and the booking
  transaction with the publisher's hook and the relayed listeners - so every
  statement of that round the application traces (database spans kept under a
  current observation) is a span of the request's trace. A failed send ends it
  in error; the failure is booked inside it. The gap between the stored span
  and its start is the time the row waited in the outbox; two attributes say
  where: `outbox.claim.ms`, how long the claim that took the row ran, and
  `outbox.queued.ms`, the wait from that claim's commit to the start of the
  send (milliseconds, three decimals). The claim itself is not traced: an idle
  pod's sweeps claim nothing and open nothing. A retried row has one `outbox
  relay` span per round, all in the same trace. It also carries `outbox.id`,
  `outbox.event-type`, `outbox.destination` - a Kafka topic as it is, a URL as
  its scheme, host and port only (no user, path or query) - and
  `outbox.transport` (`kafka`, `http`, or a consumer publisher's own
  `transport()`, else `other`). No attribute carries the payload or a header's
  value. The span opens for a consumer's own publisher too. The registry is the
  application's unique `ObservationRegistry`, as `KafkaTemplate` finds its own;
  nothing is opened without one. A row with no stored `traceparent` opens no
  span and is relayed exactly as before; a malformed one makes the relay span a
  root. The plain HTTP client has no
  observation and forwards the stored header as it is. **Up to 1.11.0** the
  send's observation found nothing current on a relay thread and started a new
  trace: with `observation-enabled` the dispatch's trace ended at the outbox.

## Relay throughput

What one pod's relay moves, measured by `OutboxRelayThroughputIT` (1.6.0): 10,000
pending CONCURRENT rows over 5,000 ordering keys, a publisher that takes 1 ms, ONE relay,
and a database that answers every statement **5 ms late** — a Toxiproxy latency toxic on
the link, the per-statement time measured on a loaded box. Each run also checks that no
key ever had two sends overlapping and that each key's rows went in `id` order.

| `max-in-flight` | 1.5.0 | 1.6.0 |
|---|---|---|
| 8 (the default) | 49 rows/s (202.8 s) | 562 rows/s (17.8 s) |
| 64 | 79 rows/s (127.3 s) | 1,520 rows/s (6.6 s) |

- **Why 1.5.x was flat.** Its relay thread paid two statements for every row it claimed
  (one advisory-lock call per key, one flushed update per stamped row), and it claimed
  only as many rows as there were free slots. Throughput was about 1 / (2 × statement
  time), whatever `max-in-flight` said: on the box under load ~110 rows/s per pod, the
  same at 8 and at 64 slots.
- **Since 1.6.0** a claim costs the same handful of statements for 1 row or 100. It runs
  ahead of the slots into the hand-off queue, and each CONCURRENT row costs its booking:
  `BEGIN` + one guarded `update … returning` + `COMMIT` (no isolation round trip; see the
  ordering bullet above). So **`max-in-flight` is the lever**: one slot moves about
  1 / (send + 2 × statement time) rows a second. Each sending slot holds a database
  connection while it books, so size the pool above `max-in-flight` + 4 (the relay
  thread's claim, the ORDERED lane's booking - concurrent with the claim since 1.8.0 - the
  gauges, and since 1.9.0 the send heartbeat's renewal or give-back, a short statement only
  while a send runs past a third of its lease).
- **`batch-size` is the claim-side lever**: a claim tops the queue up to it, so with many
  slots and slow statements a larger batch keeps them fed.
- The ORDERED lane is unchanged in kind: its rows go one by one on one thread (its own
  since 1.8.0), and one send plus its booking sets its pace.
- **The bars are absolute, and the release build's (1.12.0).** `OutboxRelayThroughputIT`
  (500 rows/s at 8 slots, 10,000 rows in under 15 s at 64) and the invariants suite's G3
  (500 rows/s for two pods on a 100k backlog) are calibrated on the gate's box - Linux,
  native Docker - on a quiet machine, so another build beside them moves them. The
  `release` profile asserts them (`it.absolute-bars=true`); every other build, the everyday
  gate included, prints the figures and asserts what load cannot move: the **JDBC round
  trips per relayed row** (at most 2.5; 2.10 measured at 8 slots, 2.06 at 64), and every
  functional check (the key contract, exactly-once, no starved pod). `-Dit.absolute-bars=true`
  asserts the bars in any build.

## Requirements

- Java 17+ (Java 21+ with `spring.threads.virtual.enabled=true` puts the
  CONCURRENT lane on virtual threads; platform threads otherwise)
- Spring Boot 4.1+
- A JPA datasource and Liquibase. **PostgreSQL** is the shipped DDL dialect (the
  changelog's precondition probes for it), and the CONCURRENT claim relies on
  PostgreSQL advisory locks and `hashtext` for its cross-pod ordering-key guard
- Kafka destinations: `spring-kafka` + `spring-boot-kafka` (both optional here)
- HTTP destinations: `spring-web` on the classpath (the HTTP publisher rides
  `RestClient`; without spring-web an `http(s)://` row is unroutable and parks)

## Supported Configuration Properties

Everything lives under the `opentmf.outbox` namespace and is optional — the
defaults below are what you get without any configuration:

```yaml
opentmf:
  outbox:
    sweep-interval: 5s       # fixed-delay relay sweep (timers are for the tail)
    batch-size: 100          # rows one claim takes per lane; also the CONCURRENT hand-off queue
    max-attempts: 10         # the LIBRARY delivery budget (a publisher may declare its own)
    backoff-base: 5s         # first retry delay
    backoff-factor: 2.0      # exponential multiplier (a double)
    backoff-cap: 10m         # delay ceiling
    retention: 7d            # relayed AND cancelled rows older than this are pruned
    send-timeout: 10s        # the shortest bound a send has before it is presumed hung (1.9.0)
    lease: 2m                # CONCURRENT lane default lease - renewed while a send runs
    shutdown-grace: 10s      # how long a stopping relay lets sends in flight finish
    shutdown-join: 5s        # then how long it waits for its threads to end (1.12.0)
    metrics-refresh: 15s     # how often the gauges are re-read (a scrape never queries)
    stamp-trace-context: true  # a row appended without a traceparent stores the current one (1.12.0)
    claim-pause:             # a pod whose transport is down leaves its rows to others (1.11.0)
      after-failures: 5      # failed sends over a transport in a row that pause it; 0 = never
      max: 1m                # longest wait between two probe rows; a row due longer is taken
    priority:                # priority classes on the CONCURRENT lane (1.13.0)
      enabled: false         # false = the relay of 1.12.0; a class is stored and not read
      reserved-share:
        normal: 20           # percent of the claimed rows kept for NORMAL while it has rows due
        low: 10              # percent kept for LOW
    names: {}                # count the waiting rows by names of your own (1.13.0), e.g.
                             #   orders: [productOrder, serviceOrder]   - a name: its kinds
    receivers: {}            # count the parked rows by receivers you name (1.14.0), e.g.
                             #   archive: ["https://archive.example.com"]  - its destinations
    maintenance:             # the bounded bulk operations: prune, unpark by filter
      batch-size: 5000       # rows per batch - each its own short transaction
      time-budget: 10s       # one call stops after this and says more remain
    ordered:
      lease: 15s             # ORDERED lane default lease - short, > send-timeout
    concurrent:
      max-in-flight: 8       # CONCURRENT sends at once per pod (also the thread bound) - the
                             # send-side lever; size the connection pool above it
      key-run: 8             # rows of one ordering key one claim takes and one slot sends in
                             # order (1.12.0); 1 = one row of a key per claim, as up to 1.11.0
      slow-receiver:         # a receiver that hangs or fails slowly holds one slot (1.13.0)
        after-failures: 3    # slow failures to one receiver in a row that limit it; 0 = never
        slower-than: 1s      # how long a failed send held its slot to count as slow
    kafka:                   # the default Kafka publisher (1.5.0)
      lane: ORDERED          # ORDERED | CONCURRENT - CONCURRENT for per-key order across pods
      ordering-key: AGGREGATE_ID  # on CONCURRENT: AGGREGATE_ID | NONE
      lease: 15s             # on CONCURRENT: a Kafka row's lease, > send-timeout
    http:                    # the HTTP publisher's plain client (1.9.0)
      connect-timeout:       # unset: 10 s, or a quarter of max(lease, send-timeout) if shorter
      read-timeout:          # unset: that bound less the connect and a tenth (98 s here)
    ops-endpoints: true      # serve the /ops surface (see below) - a conditional switch,
                             # not a field of OutboxProperties
    ops:
      sensitive-in-views: true  # false: views drop the payload, lastError = the kind only (1.12.0)
```

| Property         | Type       | Default | Notes                                                                 |
|------------------|------------|---------|-----------------------------------------------------------------------|
| `sweep-interval` | `Duration` | `5s`    | The safety-net timer; the after-commit poke is the normal path.       |
| `batch-size`     | `int`      | `100`   | Rows one claim takes per lane; a full claim triggers an immediate follow-up (drain). Since 1.6.0 also the CONCURRENT lane's hand-off queue at most; since 1.9.0 the queue runs only as deep as the slots start within about a second (none behind sends slower than that). |
| `max-attempts`   | `int`      | `10`    | The library budget; a publisher's `maxAttempts(event)` > 0 overrides it per row. |
| `backoff-base`   | `Duration` | `5s`    | Delay after the first failure.                                        |
| `backoff-factor` | `double`   | `2.0`   | `delay = base * factor^(attempts-1)`, capped; a publisher's `backoff(event, attempt)` overrides. |
| `backoff-cap`    | `Duration` | `10m`   | Ceiling for the exponential delay.                                    |
| `retention`      | `Duration` | `7d`    | Used by the prune (`OutboxMaintenanceService.prune()`): relayed AND cancelled rows. |
| `send-timeout`   | `Duration` | `10s`   | A send's bound is the larger of its lease and this (or its publisher's `sendTimeout(event)`): the heartbeat renews a running send's lease up to it, then the send is presumed hung (1.9.0). The Kafka publisher awaits at least this long. |
| `lease`          | `Duration` | `2m`    | Lease of a CONCURRENT row when its publisher declares none: how long a claimed row stays its holder's without a word from it. Renewed every third of it while a send runs (1.9.0); up to 1.8.0 it had to exceed the lane's longest call. |
| `http.connect-timeout` | `Duration` | unset | The HTTP publisher's plain client (1.9.0; none before). Unset (1.12.0) = 10 s, or a quarter of the send bound - the larger of `lease` and `send-timeout` - when that is shorter; a fixed 10 s up to 1.11.0. Positive when set (validated at boot). |
| `http.read-timeout` | `Duration` | unset | The plain client's read timeout (1.9.0; none before). Unset = the send bound less the connect timeout and a tenth of the bound (at least 1 s) - 98 s on the defaults (1.12.0; 108 s up to 1.11.0). When set it must be below the bound, and **the connect and read timeouts together must end before it** (1.12.0; validated at boot - see "Timeouts"). A profile's client keeps its own. |
| `ordered.lease`  | `Duration` | `15s`   | Lease of an ORDERED row when its publisher declares none. Short on purpose: after a pod stop the row waits this long. Must exceed `send-timeout` (validated at boot). |
| `concurrent.max-in-flight` | `int` | `8` | CONCURRENT sends in flight per pod (also the thread bound). Since 1.6.0 the claim runs ahead of the slots, so this is the lever for the lane's throughput; each send holds a connection while it books, so the pool must exceed it. |
| `concurrent.key-run` | `int` | `8` | Consecutive due rows of one ordering key that one claim takes and one slot sends in `id` order (1.12.0; see "A key's run"). `1` = one row of a key per claim, as up to 1.11.0. Positive (validated at boot). |
| `kafka.lane`     | `ORDERED`/`CONCURRENT` | `ORDERED` | The default Kafka publisher's lane (1.5.0). `CONCURRENT` = per-aggregate order across pods (see "Running several relays with Kafka"). Stamped at append. |
| `kafka.ordering-key` | `AGGREGATE_ID`/`NONE` | `AGGREGATE_ID` | On `CONCURRENT`: what orders a Kafka row. Ignored on `ORDERED`. The record key is the `aggregateId` either way. |
| `kafka.lease`    | `Duration` | `15s`   | On `CONCURRENT`: a Kafka row's lease. Must exceed `send-timeout` (validated at boot). Ignored on `ORDERED`. |
| `shutdown-grace` | `Duration` | `10s`   | On stop: the time the relay thread, the ORDERED batch and the in-flight CONCURRENT sends get, together, to finish and book (one deadline since 1.12.0; each in turn before); the rest lapse by lease. |
| `shutdown-join`  | `Duration` | `5s`    | On stop, after the grace (1.12.0): how long the relay waits for its interrupted threads - the lanes, the heartbeat, the gauges' refresher - to end, so none uses the pool while it closes. The whole stop takes at most `shutdown-grace + shutdown-join`. |
| `metrics-refresh` | `Duration` | `15s`  | How often the gauges are re-read from the database; a scrape reads the last values. |
| `stamp-trace-context` | `boolean` | `true` | A row appended without a `traceparent` header stores the trace context current at the append (1.12.0; see "Append events"). `false` stores only the headers the caller gives, as up to 1.11.0. |
| `claim-pause.after-failures` | `int` | `5` | Failed sends over one transport in a row (the publisher says the transport was out of reach), with no success between them, after which this pod leaves that transport's rows to the other pods (1.11.0; see "A pod whose transport is down"). `0` switches the pause off. |
| `claim-pause.max` | `Duration` | `1m` | While paused, the pod takes one probe row: the first `backoff-base` after the pause, each next one twice as long after the one before, never longer apart than this. A paused transport's row due for longer than this is taken anyway - no pod is sending it. Positive (validated at boot). |
| `concurrent.slow-receiver.after-failures` | `int` | `3` | Sends to one receiver in a row that failed slowly, with no successful send between them, after which that receiver's rows hold ONE CONCURRENT slot of this pod (1.13.0; see "A receiver that hangs or fails slowly"). `0` switches the limit off: the lane of 1.12.0. |
| `concurrent.slow-receiver.slower-than` | `Duration` | `1s` | How long a failed send held its slot to count as slow. A faster failure never brings a limit about; while a receiver is limited it doubles its slots, as a success does. |
| `priority.enabled` | `boolean` | `false` | Whether the CONCURRENT lane's claim reads the rows' priority classes (1.13.0; see "Priority classes"). `false` = the claim of 1.12.0, a class stored and ignored. `true` needs the indexes of `db/changelog/opentmf-outbox-priority.sql`: while one is missing or invalid the relay claims as with `false`. The ORDERED lane never reads a class. |
| `priority.reserved-share.normal` | `int` | `20` | Percent of the claimed rows kept for `NORMAL` while it has rows due, over consecutive claims. 1-99 (validated at boot). |
| `priority.reserved-share.low` | `int` | `10` | The same for `LOW`. 1-99, and the two together below 100: the rest is `HIGH`'s (validated at boot). |
| `names.<name>` | list of `String` | none | The `aggregateType`s whose waiting rows are counted under `<name>` (1.13.0; see "Waiting rows by name"). At most 20 names. Needs the index of `db/changelog/opentmf-outbox-names.sql`: without it the meters read NaN. None = no meter, no query, no index. |
| `receivers.<name>` | list of `String` | none | The destinations whose parked rows are counted under `<name>`, by cause (1.14.0; see "Parked rows by receiver"). An http(s) address with nothing behind its host and port stands for every address there; anything else is compared exactly. At most 20 names and 100 destinations. None = no meter, no query. |
| `maintenance.batch-size` | `int`    | `5000`  | Rows per batch of a bulk operation (prune, unpark by filter); each batch is its own transaction, no entity loaded. |
| `maintenance.time-budget` | `Duration` | `10s` | One bulk call runs batches until none are left or this is spent - it is not one batch per call; the answer says `moreToPrune` / `moreToUnpark` and the caller calls again. Set it below any statement or call limit on the prune's path. |
| `ops-endpoints`  | `boolean`  | `true`  | `false` removes the library's `/ops` controller entirely. A `@ConditionalOnProperty` key read at boot, not a bound field. |
| `ops.sensitive-in-views` | `boolean` | `true` | Whether the row views (inspect and the three lists) carry the row's sensitive text (1.12.0). `false`: `payload` null and `lastError` the failure's kind only, the full text on `GET /ops/outbox/{id}/payload` - see "Ops endpoints". |

## Metrics

Library-stable names — one name across every consumer; the emitting service is
distinguished by the registry's common tags / scrape identity, never by a
per-service metric prefix. Without a `MeterRegistry` bean the relay still works
(a local simple registry, no exporter).

**A scrape never touches the database (1.3.0).** The gauges read the last values that a
daemon thread (`opentmf-outbox-metrics`) refreshes every `metrics-refresh` (default
15 s, first refresh at start). Each refresh runs four queries, each answering both lanes
in one statement and each lane served by its own partial index over the OPEN rows; none
reads the relayed history. With the priority classes on (1.13.0) it runs four more, one for
each gauge by class, each over a class index.
- **Per lane (1.4.0).** `pending`, `in-flight`, `parked` and `relay-lag` carry a `lane`
  tag, `ordered` or `concurrent`: the lane the row was stamped with at append, a row
  written before 1.3.0 counting as `ordered`. Each is two series, so a slow HTTP
  subscriber's backlog no longer hides inside, or behind, the Kafka lane's numbers.
  `sum without (lane) (opentmf_outbox_pending)` is the 1.3.0 value (for `relay-lag`,
  `max without (lane)`). `metrics-age` stays one series.
- **A database that does not answer cannot hang the refresher**: each refresh query has a
  5 s query timeout, so it becomes a failed refresh. `metrics-age` (seconds since the last
  successful refresh) keeps growing meanwhile; alert on it beside `parked`.
- **Before the first refresh, and after a failed one**, the gauges read NaN: no value,
  never a misleading zero.
- `relay-lag` is computed at read time from the oldest open row's instant, so it keeps
  growing between refreshes.
- **By priority class (1.13.0), only with `opentmf.outbox.priority.enabled=true`:** six
  more meters under `opentmf.outbox.priority.*`, each three series by `priority` =
  `high`, `normal`, `low`, there from the start. **They count the rows of the
  CONCURRENT lane only** - the lane the classes are read on - so they are never the
  whole table: the meters by lane stay the whole picture, with their names, tags and
  values unchanged. Each row counts in its OWN class (none = `normal`), also when a more
  urgent row of its key pulled it forward. The four gauges are read in the same refresh
  by four more statements over the class indexes; a failed one fails the refresh as a
  whole. With the switch off none of these meters exists and none of these statements
  runs.
- **By name (1.13.0), only with `opentmf.outbox.names` set:** the waiting rows under names
  the service gives to groups of `aggregateType`s - "Waiting rows by name". They are read
  after the gauges above, in the same schedule, and fail alone.
- **Failed attempts, the wait and the send slots (1.14.0):** `failed`, `wait` and
  `send-slots.*` are counted in the pod as it works, with no database read, so each pod shows its
  own and they never read NaN. They are there from the start: fourteen series a pod. No label
  carries a destination - for an HTTP receiver that is a whole address.
  - *A receiver refuses everything:* `rate(opentmf_outbox_failed_total[5m])` rises at the first
    refusals. `parked` rises only once a row's attempts are used up, and `attempts` counts a row
    only once it is relayed.
  - *Rows leave late:* `wait` has every row that was relayed at its first attempt; `relay-lag`
    shows the oldest open row at a refresh and misses a backlog that comes and goes between two.
  - *Why they leave late:* with `send-slots.busy` at `send-slots.max` the receivers are slow or
    `concurrent.max-in-flight` is too low; with slots free and a growing `relay-lag` the claim or
    the database is slow, or the rows wait behind earlier ones of their key.
- **By receiver (1.14.0), only with `opentmf.outbox.receivers` set:** the parked rows by
  the receiver they wait for and why they were given up - "Parked rows by receiver". Read
  last, in the same schedule; it fails alone too.
- **Measured** with 1,000,000 relayed rows: idle, each query 0.1–0.9 ms. With 100,000
  rows pending, the pending count reads its index in about 7 ms (it grows with the
  OPEN rows only); the other three stay under 1 ms. Those were the 1.3.0 figures; the
  per-lane statements of 1.4.0 read the same number of open rows, split over the lanes'
  indexes (`OutboxClaimPlanIT` pins every one of them, under custom and generic plans).
- Up to 1.2.1 every scrape ran these queries over the whole table: 7–20 s each on
  3.5–4.8 M-row tables, which put the scrape past its timeout.

| Metric                     | Type    | Meaning                                            |
|----------------------------|---------|----------------------------------------------------|
| `opentmf.outbox.pending`   | gauge by `lane` | Rows not yet relayed nor cancelled (held, parked and in-flight included) |
| `opentmf.outbox.in-flight` | gauge by `lane` | Pending rows under a live lease, across pods — claimed, send not booked yet (1.3.0); since 1.6.0 that includes CONCURRENT rows waiting in a hand-off queue - since 1.9.0 only as many as the slots start within about a second, so behind slow sends it counts the sending rows alone; since 1.12.0 also the rows of a key's run waiting behind its earlier rows |
| `opentmf.outbox.parked`    | gauge by `lane` | Rows with `parked_on` stamped — **alert when > 0** |
| `opentmf.outbox.metrics-age` | gauge | Seconds since the gauges were last refreshed successfully — **alert when above a few refresh periods** (e.g. > 60 s with the default 15 s): the values above are stale or NaN |
| `opentmf.outbox.relay-lag` | gauge by `lane` | Seconds the lane's oldest *released* pending row has been deliverable (a held row is not lagging) |
| `opentmf.outbox.relay.running` | gauge | 1 while THIS pod's relay runs, else 0 (1.12.0) — read in the pod, no database; 0 while the context is stopped or paused, and after a stop whose restart was refused (an ERROR names the thread of the previous run still running); **alert when it reads 0 in a running service** |
| `opentmf.outbox.claims.paused` | gauge by `transport` | 1 while THIS pod leaves the transport's rows to the other pods after failed sends in a row, else 0 (1.11.0) — read in the pod, no database; a series per transport from its first pause (`kafka` for the library's Kafka publisher); **alert when it stays 1** on one pod while others relay: that pod cannot reach the transport |
| `opentmf.outbox.receivers.limited` | gauge | How many receivers THIS pod holds to one CONCURRENT send slot after sends in a row that failed slowly (1.13.0) — read in the pod, no database; 0 while every receiver answers, from the start; **alert when it stays above 0**: a receiver hangs or answers its errors late, and its rows go out one at a time per pod (a WARN line names it) |
| `opentmf.outbox.priority.pending` | gauge by `priority` | CONCURRENT rows of the class not yet relayed nor cancelled, parked and in-flight included (1.13.0, classes on) |
| `opentmf.outbox.priority.parked` | gauge by `priority` | CONCURRENT rows of the class parked (1.13.0, classes on) |
| `opentmf.outbox.priority.in-flight` | gauge by `priority` | CONCURRENT rows of the class under a live lease, send not booked yet (1.13.0, classes on) |
| `opentmf.outbox.priority.relay-lag` | gauge by `priority` | Seconds the class's oldest pending CONCURRENT row that is NOT parked has been deliverable (1.13.0, classes on) - **the starvation signal**: it grows while a class is not served. Unlike `relay-lag` by lane it leaves parked rows out, so a parked row never reads as a class that waits |
| `opentmf.outbox.priority.relayed` | counter by `priority` | CONCURRENT rows of the class relayed (1.13.0, classes on) - the shares as they were served: `rate()` of one class over the sum |
| `opentmf.outbox.priority.wait` | timer by `priority` | From the instant a CONCURRENT row became deliverable (its hold's end, if later) to the start of the send that relayed it, for rows relayed at their FIRST attempt (1.13.0, classes on) - what the class bought; a row that was sent before is left out, its wait is its backoff's - since 1.14.0 also one that was parked and unparked |
| `opentmf.outbox.indexes.missing` | gauge by `feature` | Indexes a feature that is switched on, `priority` or `names`, waits for - missing or invalid; for `names` also of another shape (1.13.0): 0 when the feature runs, above 0 while it waits - worth an alert; NaN before the first look has succeeded. Absent for a feature that is off |
| `opentmf.outbox.name.due` | gauge by `name` | Rows of the name's kinds, both lanes, that are deliverable now and not parked - a row being sent included until it is booked (1.13.0, names given) |
| `opentmf.outbox.name.held` | gauge by `name` | Rows not deliverable yet and not parked: their hold (`releaseAt`) or their backoff has not passed (1.13.0, names given) |
| `opentmf.outbox.name.parked` | gauge by `name` | Rows parked (1.13.0, names given) |
| `opentmf.outbox.name.relay-lag` | gauge by `name` | Seconds the name's oldest DUE row has been deliverable, counted from its append or the end of its hold; 0 without one (1.13.0, names given). Unlike `relay-lag` by lane it leaves parked rows and rows backing off out |
| `opentmf.outbox.name.lane.due`, `.held`, `.parked`, `.relay-lag` | gauges by `name` and `lane` | The same four for each lane, `ordered` and `concurrent` (1.14.0, names given): the two lanes of a name are always its whole, both come from one reading |
| `opentmf.outbox.name.priority.due`, `.held`, `.parked`, `.relay-lag` | gauges by `name` and `priority` | The same four for the CONCURRENT rows of each class (1.13.0, names given and classes on) |
| `opentmf.outbox.receiver.parked` | gauge by `receiver` and `cause` | Rows parked, both lanes, by the name the service gives the receiver (`other` = no name lists it) and why they were given up: `refused`, `gaveUp` or `unknown` (1.14.0, receivers given) |
| `opentmf.outbox.relayed`   | counter | Successful relays, tagged by `destination`         |
| `opentmf.outbox.dropped`   | counter | Rows given up by a publisher's DROP policy, tagged by `destination` (never counted as relayed) |
| `opentmf.outbox.attempts`  | summary | Delivery attempts a relayed row took               |
| `opentmf.outbox.failed`    | counter by `lane` and `outcome` | Failed attempts THIS pod booked (1.14.0), by what became of the row: `retry` (its backoff, then again), `parked` or `dropped`. Counted once the booking has committed; a send that outran its lease and a row no publisher takes count too. Not counted: a row cancelled while it was sent, which retires, and a booking another pod's lease has overtaken |
| `opentmf.outbox.wait`      | timer by `lane` | From the instant a row became deliverable (its hold's end, if later than its append) to the start of the send that relayed it (1.14.0), for rows relayed at their FIRST attempt: a row that was sent before, an unparked one included, is left out |
| `opentmf.outbox.send-slots.busy`, `.max` | gauges | The CONCURRENT lane's send slots of THIS pod that are taken, and how many it has, `concurrent.max-in-flight` (1.14.0) - read in the pod, no database |
| `opentmf.outbox.pruned`    | counter by `state` | Rows the retention prune deleted (1.12.0), every committed batch's rows as it commits - so a call that ends in an error still has its earlier batches counted. `state` is the kind of ROW deleted, `relayed` or `cancelled` (a row withdrawn by `cancel`), not an outcome of the prune: `state="cancelled"` does not count cancelled prunes |
| `opentmf.outbox.relay`     | timer   | The `outbox relay` span's observation (1.12.0) - a row's round: renewal, send, booking - tagged by `outbox.transport` and `error`: recorded only when the application's `ObservationRegistry` has a meter handler, and only for rows that stored a `traceparent` - a trace aid, not a throughput figure |

## Usage

### Import opentmf-versions

```xml
<dependencyManagement>
  <dependencies>
    <dependency>
      <groupId>org.opentmf</groupId>
      <artifactId>opentmf-versions</artifactId>
      <version>RELEASE</version>
      <type>pom</type>
      <scope>import</scope>
    </dependency>
  </dependencies>
</dependencyManagement>
```

### Add Maven Dependency

```xml
<dependency>
  <groupId>org.opentmf.util</groupId>
  <artifactId>opentmf-outbox-service</artifactId>
</dependency>
```

### Include the Liquibase changelog

From your master changelog — by reference, never copied:

```xml
<include file="db/changelog/opentmf-outbox.sql" relativeToChangelogFile="false"/>
```

The changelog is ONE clean create (changeset `001-outbox`) plus additive
evolution: `002-outbox-hold-and-cancel` (1.1.0: `release_at`, `cancelled_on`)
and `003-outbox-policy-reference-onboarding` (1.2.0: `parked_on`, `reference`,
the onboarding adds below, the index recreated to the 1.2.0 predicate),
`004-outbox-claim-lease` (1.3.0: `claimed_until`, `lane`, `ordering_key` and the
lanes' claim indexes), `005-outbox-gauge-and-prune-indexes` (1.3.0) and
`006-outbox-lane-gauge-indexes` (1.4.0: the per-lane gauge indexes),
`007-outbox-sending-since` and `008-outbox-claim-plan-fences` (1.9.0),
`009-outbox-key-token` (1.12.0: `key_token`, part of the idempotency key) and
`010-outbox-aggregate-lookup` (1.12.0: `ix_outbox_aggregate` on
`(aggregate_type, aggregate_id, id)`, for a service's lookup of an aggregate's
rows) and `011-outbox-priority` (1.13.0: `priority`, the row's priority class -
one nullable column). 004–006, 008 and 010 build their indexes `CONCURRENTLY`.

A second changelog, `db/changelog/opentmf-outbox-priority.sql`, is OPT-IN: the
four indexes of the priority classes, for a service that switches them on (see
"Priority classes"). It is included after the one above and never by it. A
third, `db/changelog/opentmf-outbox-names.sql`, is OPT-IN too: the one index of
the count by name, for a service that gives names ("Waiting rows by name"). The
two opt-ins need each other in no way and are included in any order.

**Upgrading** needs no consumer change at any step: the included changelog
applies the missing changesets on the next start (nullable columns only, no
rewrite; the recorded checksums of 001/002 are unchanged — an IT proves the
released 1.1.0 changelog upgrades cleanly), the existing `append` overloads keep
their meaning, and existing rows are unaffected — new columns are null, so rows
stay eligible exactly as before. A row that was parked under 1.1.0 (attempts at
the old max, no `parked_on`) becomes claimable again once on 1.2.0 and, failing
again, parks with the stamp — unpark semantics are otherwise identical.

#### Adopting with an existing `outbox` table

A service that already carries a hand-written `outbox` table (its own
changesets created it) includes the library changelog **as is** — no
hand-seeding of `DATABASECHANGELOG`, no schema rebuild:

- `001-outbox` is guarded `onFail:MARK_RAN` on *the table does not exist* —
  over a pre-existing table it is marked ran and creates nothing;
- `002-…` is guarded the same way on *neither `release_at` nor `cancelled_on`
  exists*;
- `003-…` adds every library column that is missing (`add column if not
  exists`: `client_profile`, `release_at`, `cancelled_on`, `parked_on`,
  `reference`) and recreates `ix_outbox_pending` — so both a 1.0.0-shaped table
  and one that already grew its own `release_at` / `cancelled_on` arrive at the
  1.2.0 shape. This holds on a **fresh** database too, where the consumer's
  own pre-library changesets run first.

What stays the consumer's (a changeset of its own, after the include):
constraints and defaults the library does not have — in particular a
`release_at NOT NULL DEFAULT now()`: the writer sets `release_at` explicitly
(null for an ordinary append), so a column default never applies and the insert
fails until **both** the NOT NULL and the default are dropped — and columns the
library does not know, which it never drops. `OutboxOnboardingIT` runs all of
these shapes; `Profile681HubIT` boots over a 681-shaped table end to end.

### Append events

Inside your business transaction (the writer demands one — propagation
`MANDATORY`, so a dual-write can never compile into existence):

```java
// Kafka destination: any name that is not an http(s):// URL is a topic
outboxWriter.append("party-interaction", partyInteractionId,
    "comm.outcome.v1", "comm.outcome.v1", outcomeFact);

// HTTP destination — POSTed with the relay headers
outboxWriter.append("hub-subscription", subscriptionId,
    "hub.event.v1", "https://subscriber.example/callback", eventFact);

// HTTP destination through a NAMED client profile (authenticated subscriber)
outboxWriter.append("hub-subscription", subscriptionId,
    "hub.event.v1", callbackUrl, "hub-subscriber-7", eventFact, Map.of());

// Scheduled send: the request shape carries the HOLD - not deliverable before
// releaseAt (every optional selector is a wither; null hold = deliverable now)
outboxWriter.append(
    OutboxAppend.of("comm-schedule", scheduleId, "comm.send.v1", "comm.send.v1", sendFact)
        .withReleaseAt(releaseAt));

// A private correlation (never a wire header) - filter the ops list by it later
outboxWriter.append(
    OutboxAppend.of("hub-subscription", eventId, "hub.event.v1", callbackUrl, eventFact)
        .withReference(subscriptionId));
```

The hold is frozen at write time and has no reschedule API — to move a
scheduled send, cancel the row (`OutboxMaintenanceService.cancel(id)` or the
`/ops` endpoint) and append a new one. Cancelling is possible only while the
effect has not left: a relayed row refuses with an `IllegalStateException`
("already relayed"), as does an already-cancelled one, and a row whose send
is in flight refuses with `OutboxRowInFlightException` (1.4.0).

Pass the payload as a fact object — it is serialized at write time. Extra
**wire** headers frozen at write time ride the `Map<String,String>` overload or
`withHeaders`; the relay stamps `x-idempotency-key`, `x-event-type` and
`x-producer` on top, replacing same-named stored ones on both legs. Anything
that must NOT reach the wire goes in `withReference`.

**The trace of an append (1.12.0).** A row appended without a `traceparent`
header (in any letter case) stores the trace context current at the append:
the W3C `traceparent` - and `tracestate`, when the context has one - exactly as
the application's Micrometer `Propagator` writes them for the current span of
its `Tracer` (the beans Spring Boot registers once a tracing bridge is on the
classpath). The relay then sends the event inside the `outbox relay` span,
the child of that span (see "Trace continuity" under "How It Works"), so an
event appended while a request or a message is processed leaves in that
trace. An unsampled span is stored too: its flags say it is not sampled, and
the trace id carries on with sampling off.

- **A `traceparent` you give is stored as it is** - give a stored context of
  your own (a late event of an earlier request) this way; a `tracestate` you
  give is never replaced either.
- **Nothing is stored** without Micrometer Tracing on the classpath (it is an
  optional dependency of the library), without a `Tracer` or a `Propagator`
  bean, without a current span, or with a propagator that writes no
  `traceparent` (B3 propagation only: the relay continues a W3C context only).
  A propagator that fails is logged and stores nothing; tracing never fails an
  append.
- **Baggage is never stored.** It is the application's own data: the row would
  keep it until the prune and every built-in publisher would forward it as a
  header of the event. Give it as a header where the event should carry it.
- **What changes for a service:** the stored headers - and so the ops views
  and the headers the built-in publishers forward - gain `traceparent` (and
  `tracestate`); each such row's round opens the `outbox relay` span and, with
  a meter handler, records the `opentmf.outbox.relay` timer. A service whose
  tests compare a row's stored headers exactly, or that wants none of this,
  sets `opentmf.outbox.stamp-trace-context=false`. A bean of your own of type
  `OutboxTraceContext` replaces the library's.

### Publisher failure policy (`OutboxPublisher`)

A consumer publisher decides its own retry budget, backoff and exhaustion
outcome — three default methods, so an existing publisher is unaffected:

```java
@Bean
@Order(Ordered.HIGHEST_PRECEDENCE)   // ahead of the library's HTTP/Kafka defaults
OutboxPublisher hubSender(RestClient hub) {
  return new OutboxPublisher() {
    public boolean supports(OutboxEvent e) { return e.getDestination().contains("/hub/"); }
    public void publish(OutboxEvent e) { /* POST, attaching OutboxHeaders.idempotencyKey(app, e) */ }
    public int maxAttempts(OutboxEvent e) { return 3; }                     // 0 = library max-attempts
    public Duration backoff(OutboxEvent e, int attempt) { return Duration.ofMinutes(1); } // null = library backoff
    public ExhaustionOutcome onExhausted(OutboxEvent e) { return ExhaustionOutcome.DROP; }  // default PARK
  };
}
```

The worker resolves the publisher **first**, then books every failure with that
publisher's policy. `TerminalOutboxException` from `publish` skips straight to
the exhaustion outcome (the destination said retrying is pointless); any other
`RuntimeException` is a retry. A DROP is booked as `relayed_on` + `last_error`
+ the `dropped` counter — no relayed listener fires and `relayed` is not
incremented.

#### A record too large for Kafka (1.13.0)

The library's Kafka publisher throws `TerminalOutboxException` for one failure of its own: a
record Kafka refuses as too large - the producer against its `max.request.size`, or the broker
against the topic's `max.message.bytes`. No retry makes the record fit, so the row reaches its
exhaustion outcome (parked, by default) at that first attempt, and its `last_error` says how
large the record is and what the producer's limit is:

```
TerminalOutboxException: Outbox row 4711 is too large for Kafka topic comm.delivery.v1 and is
not retried: key 36 bytes, value 2000011 bytes, 3 headers 87 bytes; the producer's
max.request.size is 1048576, the topic's max.message.bytes is the broker's.
RecordTooLargeException: The message is 2000222 bytes when serialized which is larger than
1048576, which is the value of the max.request.size configuration.
```

(one line in the row; wrapped here.) The sizes are computed from the record as UTF-8 - what a
string serializer writes; the text carries sizes and names only, never the payload, the key or
a header's value. The producer's limit is the one this pod knows: the topic's own limit is the
broker's, and when the broker is the one that refuses, Kafka's words at the end name no figure.
Up to 1.12.0 such a row was retried through its whole budget - ten attempts, about half an hour
with the defaults - and parked with `KafkaException: Send failed`.

Unparking the row sends the same record again: raise the limit that refused first, or cancel the
row. A service with an `OutboxFailureText` bean gives the stored text itself, as for every
failure; the failure it is handed is the `TerminalOutboxException`, its cause chain ends in
Kafka's `RecordTooLargeException`. This is the second line of defence - a service that can
produce a large payload measures it before it appends.

#### A pod whose transport is down (1.11.0)

A pod that cannot reach its transport - its Kafka broker out of reach from that pod while
the other pods reach it, an expired client credential, a broken egress - fails every row it
takes, while another pod might send the same rows at once. Up to 1.10.0 it kept taking them:
every row paid an attempt and waited out its backoff, and with instant failures (a refused
connection) it was the FASTEST claimer, its slots freeing at once. With the defaults, about
half an hour of it parked rows a healthy pod would have sent.

Since 1.11.0 a publisher may name the TRANSPORT a row goes over (`OutboxPublisher.transport`)
and say whether a failure means the transport was out of reach (`transportDown`). After
`claim-pause.after-failures` (5) such failures over one transport in a row, with no success
over it between them, the pod PAUSES that transport: its rows the claim finds are left - not
leased, not attempted, no backoff - for the other pods, except one PROBE row, the first
`backoff-base` after the pause, each next one twice as long after the one before, up to
`claim-pause.max` (1 min). One successful send over the transport ends the pause. A WARN line
marks the pause and the resume; `opentmf.outbox.claims.paused{transport}` reads 1 meanwhile.

- **Who names a transport.** The library's Kafka publisher names `kafka`, and counts a failure
  as the transport's when the producer gave up waiting (metadata, delivery, acknowledgement)
  or met another retriable error; a record the cluster refused (an unauthorised topic) is the
  record's, and one refused as too large is terminal (above). Its HTTP publisher names none:
  a receiver that is down is down for every pod, and pausing would hold back every other
  receiver's rows (a lane-wide pause let 354 of 1,000 healthy rows through in a minute beside
  one dead subscriber; without, all 1,000). A consumer publisher names one only where a failure
  can be one pod's.
- **A send that outran its bound counts (1.12.0).** The send heartbeat interrupts a send
  still running at its bound (the larger of its lease and its send timeout); that failure
  counts towards the pause whatever the publisher makes of the interrupt - the transport did
  not answer in time. Up to 1.11.0 it counted only when `transportDown` said so, and the Kafka
  publisher's `InterruptException` is neither retriable nor a timeout: a pod whose sends hung
  never paused. An interrupt the heartbeat did not make - the lanes' own at shutdown - counts
  nothing.
- **What never counts.** A `TerminalOutboxException` (the receiver answered), a failed booking,
  a lapsed lease - the pod that books it claimed the row next and never sent it; the pod that
  did send it counted its own interrupt.
- **The probe is a fresh row** - one that never failed. A row that already failed is left for
  the pods that can send it: probing with it would pay this pod's failure on the same row at
  every probe, its attempts climbing towards PARKED (measured: 5 attempts on one row in 90 s
  before the rule, at most 1 since).
- **Rows behind are not starved, the claim does not loop.** While a transport is paused the
  claim reads up to 10 times its limit, so the paused rows it leaves do not hide the rows
  behind them, and it comes back "full" (claim again at once) only when it filled its room -
  never on a pass of skipped rows. A paused transport's row due longer than `claim-pause.max`
  is UNATTENDED - no pod is sending the transport's rows, it is down for all of them - and is
  taken as before 1.11.0: its attempt fails and its backoff moves it aside. So a backlog of a
  transport down everywhere holds the rows behind it back by at most `claim-pause.max`.
- **A consumer's test against a broker that is down.** The pause lives in the pod, so it
  outlives one test: in a suite whose Spring context is cached, the failing rows that earlier
  tests left behind can pause the transport before a later test appends its row. Do NOT
  assume that every row gets its attempt promptly when sends fail. While the transport is
  paused, a fresh row waits for a probe, and a row nobody is sending waits for up to
  `claim-pause.max`. So a test that waits for ITS row's first failed attempt passes or fails
  depending on how many failing rows came before it, and that is easy to misread as a second
  relay. Set the state the test needs instead: switch the pause off for that suite
  (`opentmf.outbox.claim-pause.after-failures: 0`), or write the row's state directly
  instead of waiting for the relay. Or wait for the pause's own signal:
  `opentmf.outbox.claims.paused{transport=kafka}` reads 1, and a WARN line marks the pause.
- **Measured** (`OutboxFailingRelayIT`): beside a healthy pod, a pod whose transport is down
  took 102 of 300 rows on 1.10.0 (98 on 1.9.1's claim rule), 8 since; one dead HTTP
  receiver beside a healthy one holds nothing back (1,000 of 1,000); 30 rows behind a
  300-row backlog of a transport down everywhere were sent within `claim-pause.max` (3 s
  there), and no pass of skipped rows claimed again at once. Without the window the relay
  claimed again at once over skipped rows (33 times in 4 s); without the unattended rule the
  30 starved.

#### A receiver that hangs or fails slowly (1.13.0)

A send holds its CONCURRENT slot until it ends. A receiver that answers at once - a 2xx, or
an error - frees the slot in milliseconds; one that accepts the connection and never answers,
or answers its error after seconds, keeps it for the whole send. Up to 1.12.0 a backlog for
such a receiver took every slot of every pod, and the rows of the receivers that answer
waited behind it: with 2,000 rows queued for a receiver that failed after 11 s, the rows of a
healthy one waited a median of 279 s (two pods, eight slots each); 318 s with a receiver that
never answered. A receiver that refuses at once does nothing of the kind.

Since 1.13.0 a pod limits such a receiver:

- **When.** A send that fails only after holding its slot longer than
  `concurrent.slow-receiver.slower-than` (1 s) is a slow failure. After
  `concurrent.slow-receiver.after-failures` (3) slow failures to one receiver in a row, with
  no successful send to it between them, the receiver is limited on that pod. A fast failure
  counts nothing towards the limit: a receiver that refuses at once is never limited by it,
  and a receiver that answers is never limited.
- **What.** A limited receiver's rows hold ONE slot of the pod, queued or sending - that one
  send is also its probe. Its other rows are left by the claim: not leased, not attempted,
  no attempt paid, no backoff; they stay due, each the head of its key, so the rows of their
  keys keep their order. The claim reads past them and takes the other receivers' rows: it
  reads a skip window of ten times its room of keys and as many rows without a key - 500 of
  each at most, or its room when that is more - each on from where the last claim got. The
  two kinds take turns, and a turn ends with a row TAKEN: the rows left on the way do not
  use it up (since 1.13.0 the claim pause of a transport reads its CONCURRENT rows the same
  way). A row of a limited receiver rides no
  key's run, and as a head it runs alone.
- **How it ends.** Every successful send to the receiver doubles the slots it may hold - one,
  two, four - and when that reaches `max-in-flight` the limit is gone: three successes in a
  row on the default eight slots. A fast failure doubles them too: a receiver that refuses at
  once holds no slot, and its rows are claimed as many at a time as those of any receiver that
  refuses. A slow failure meanwhile puts it back to one, so a receiver
  that answers one request in many never gets the slots back. The rows the limit left were
  never attempted: they are due at once when the receiver answers again. A limited receiver
  the pod holds no row for and has sent nothing to for 15 minutes is limited no more.
- **Who is a receiver.** What the publisher names (`OutboxPublisher.receiver`, a default
  method returning null = never limited). The library's HTTP publisher names the address's
  ORIGIN - scheme, host and port, the scheme's default port left out - so one host is one
  receiver whatever the paths; its Kafka
  publisher names none (a broker out of reach is the claim pause's). A service's own
  CONCURRENT publisher is limited only once it names its receivers. Its names are compared as
  they are given, whatever its scheme: the lower case and the default port (80 for http, 443
  for https) are the HTTP publisher's own, so `sftp://h` and `sftp://h:22` would be two
  receivers. Name what answers, or hangs, together:

  ```java
  public String receiver(OutboxEvent e) { return clientNameOf(e); }  // null = never limited
  ```
- **What tells.** `opentmf.outbox.receivers.limited` counts the receivers the pod limits now
  (0 from the start); a WARN line names the receiver when it is limited and when it is not
  any more.

What the limit costs, and where it ends:

- **The limited receiver's rows go out one at a time per pod.** They reach their attempt
  budget, and park, far later than up to 1.12.0 - thousands of rows for a dead receiver in
  days, where they took about half an hour - and are open and overdue meanwhile:
  `relay-lag` and `pending` show them. Alert on `receivers.limited`, not on the parked rows.
- **A receiver that mostly fails slowly is held too,** also when one request in a few
  succeeds: it then moves between one slot and two. That is the limit doing its work - its
  slow failures are what took the slots - and it is less throughput for that receiver than up
  to 1.12.0. A receiver that mostly answers is not touched. Measured (two pods of eight
  slots, the invariants suite's F6): a receiver failing one request in ten after 2 s was not
  held - its rows waited 25 ms at the median, 330 ms at p99; through 45 s in which it failed
  every request after 5 s both pods held it to one slot, and the rows of a healthy receiver
  beside it never waited longer than 4.7 s; when it answered again, the 1,501 rows appended
  for it up to then were all relayed 7 s later, and the limit was gone.
- **A receiver that is slow and answers is not limited.** Only failures count: a receiver
  that takes seconds for its 2xx holds its slots as before - raise `max-in-flight`, or give it
  a publisher and a lane of its own.
- **The first slow sends still take the slots once.** A pod learns from three slow failures,
  so a backlog for a receiver that just began to hang holds the pod's slots for one send's
  length before the limit is there; the other receivers' rows wait that once.
- **A send that never returns costs its slot, not its receiver.** At its send bound (the lease
  or the send timeout, the larger: 2 minutes on the defaults) the heartbeat presumes a send
  hung and interrupts it; from then on it no longer counts against a limited receiver, the
  receiver's next row goes out as its probe, and the hung row's lapse is booked as a failed
  attempt. A blocking call that does not hear the interrupt still keeps its thread, and with it
  one slot of the lane, until the pod restarts: a limited receiver that keeps hanging that way
  costs a pod about one more slot per send bound, where it could take all of them within one
  bound up to 1.12.0. When such a call does return after all, its thread goes on with the rest
  of its key's run, which no longer counts against the receiver either: for that moment a
  limited receiver can hold one run more than its slots. The remedy is a read timeout on the
  client.
- **Per pod, in memory.** Every pod learns by its own sends, and a restarted pod learns
  again. A limited receiver holds one slot on each pod.
- **One origin is one receiver.** Several backends behind one gateway address are one
  receiver to the HTTP publisher: while the others answer through it, a hung one among them
  is not limited - their successes come between its failures - and holds slots as up to
  1.12.0. An installation that puts ALL its receivers behind one gateway address has one
  limit for all of them: the limit then tells nothing apart, and when the gateway itself
  fails slowly every row behind it is held to the one slot. A publisher of the service's own
  can name each backend: `receiver` is asked for every row, so one publisher whose rows go to
  different services names each row's own.
- **The rows left stay due.** Every claim of that pod reads its skip window while a receiver
  is limited, and another receiver's row behind a large backlog of the limited one is found
  when the claims have read past that backlog: one window of it a claim - ten times the
  claim's room, 500 rows at most - for rows with a key and for rows without one, and also
  while healthy rows of the other kind fill the room, even a room of one. Healthy rows of its
  OWN kind ahead of it are sent before it, in their turn, as ever. With the priority classes
  on, one window (1,000 rows at most) is divided among the three classes and, inside a class,
  between its keys and its rows without a key; a part that is not used goes to the others. A
  backlog of the same class is then read past in about six times as many claims, ten times in
  a room of one, counted over the claims in which the class has its turn - and a backlog of
  ANOTHER class costs no claim: each class has its own part of every window. The bound of
  1,000 rows a claim is for the memory: the rows are loaded with their payloads. Its price: in
  a room of 100, the default `batch-size`, a backlog of one kind is read past at 500 rows a
  claim, not at 1,000.
  A busy pod claims after every send; a quiet one, which nothing nudges, claims at its sweep, every
  `sweep-interval` (5 s). So while rows are left, the sweep claims again and reads on past them,
  500 rows a sweep at most, unless its first claim alone reads more. A pod that leaves nothing -
  no receiver limited, no transport paused - claims as before. Measured on a busy machine with
  10,000 keys of a limited receiver due and claims of 7 rows: another receiver's row behind them
  went out after 21 sweeps, under two minutes, against 119, ten minutes, with one claim a sweep.
  Such a sweep read 490 rows instead of 70; it took 0.2 s instead of 0.09 s with payloads of 200
  bytes, and 0.26 to 0.36 s instead of 0.05 s with payloads of 64 KB, for which it allocated 65
  MiB instead of 9. In a room of 100 the first claim reads 500 rows by itself (1,000 with the
  classes on), and the sweep adds none.
  Measured (F6, on a machine busy with other work): with 2,000 rows due for a receiver
  failing after 11 s, the rows of a healthy receiver appended beside them at 20 a second
  waited 116 ms at the median and 5.3 s at most - the first sends, before the limit - none
  past the bound of 11 s; after the first 20 s the slow receiver held two of the sixteen
  slots. With a receiver that never answered (a read timeout of 6.5 s): 178 ms at the median,
  1.3 s at most. The longest wait varies from run to run with the instant the slow sends begin.
- **The CONCURRENT lane only.** An ORDERED row is sent in `id` order by the lane's one
  thread, as before; a receiver that hangs there holds that lane for its sends, as before.
- `concurrent.slow-receiver.after-failures: 0` switches the limit off: the lane of 1.12.0.

### Lanes, lease and the booking hook (`OutboxPublisher`, 1.3.0)

Five more default methods. Leave them all alone and a publisher stays on the
ORDERED lane exactly as in 1.2.x, except for where a database write must live
(below):

```java
return new OutboxPublisher() {
  public boolean supports(OutboxEvent e) { return e.getDestination().startsWith("hub:"); }
  public void publish(OutboxEvent e) { deliver(e); }
  public Lane lane(OutboxEvent e) { return Lane.CONCURRENT; }          // default ORDERED
  public String orderingKey(OutboxEvent e) { return e.getDestination(); } // null = independent
  public Duration lease(OutboxEvent e) { return Duration.ofSeconds(30); } // > the longest call; null = lane default
  public Object deliver(OutboxEvent e) { return hub.post(e); }         // runs in NO transaction
  public void onBooked(OutboxEvent e, OutboxBooking b) {              // runs IN the booking transaction
    if (b.outcome() == OutboxBooking.Outcome.EXHAUSTED) subscriptions.suspend(e.getReference());
  }
};
```

- `deliver` is the relay's entry point. By default it calls `publish` and
  returns `null`; override it when the booking needs something from the
  answer (an id the receiver assigned).
- `onBooked` sees **every** booked attempt: `RELAYED` (with `deliver`'s
  result), `RETRY`, `EXHAUSTED` (with `PARK`/`DROP`) and `CANCELLED`, each
  with its failure. It runs inside the booking transaction, after the row's
  own bookkeeping and before the relayed listeners. Its writes commit with
  that bookkeeping and roll back with it. When it throws, the booking rolls
  back. A refused `RELAYED` booking is then booked as an ordinary failure, and
  the hook sees that outcome too. A refused failure booking books nothing, and
  the row is redelivered once its lease lapses.
- A publisher that wrote to the database inside `publish` (1.1.0's documented
  contract) must move the write into `onBooked`. In `publish` it would now
  commit on its own, or fail for want of a transaction.

### Priority classes (1.13.0)

A row can carry a priority class - `HIGH`, `NORMAL` or `LOW` - given at
append and never changed afterwards:

```java
outboxWriter.append(
    OutboxAppend.of("order", orderId, "order.confirmed.v1", callbackUrl, fact)
        .withPriority(OutboxPriority.HIGH));
```

A row without a class is served as `NORMAL`. The class is stored in the
`priority` column (changeset `011-outbox-priority`: one nullable column, no
default, no rewrite).

**Nothing changes until you switch it on.** While
`opentmf.outbox.priority.enabled` is `false` - the default - the relay claims
with the statements of 1.12.0, their text unchanged, and a class given at
append is stored and not read. A service can therefore write classes first and
switch on later.

**Switching on takes two steps:**

1. include the changelog of the class indexes, after the library's own:

   ```xml
   <include file="db/changelog/opentmf-outbox.sql" relativeToChangelogFile="false"/>
   <include file="db/changelog/opentmf-outbox-priority.sql" relativeToChangelogFile="false"/>
   ```

   It builds four partial indexes over the open rows of the CONCURRENT lane,
   `CONCURRENTLY`: `ix_outbox_priority_keyed`, `ix_outbox_priority_unkeyed`
   (the claim), `ix_outbox_priority_since` and `ix_outbox_priority_parked`
   (the gauges by class). A service that never switches the classes on never
   includes it and pays for none of them.
2. set `opentmf.outbox.priority.enabled: true`.

With the switch on and an index missing or invalid, the service starts and the
relay claims as with the switch off - without the indexes every claim by class
would read the whole backlog. The gauges by class read NaN meanwhile; the counter
and the timer by class count from the start. The pod goes over by itself once
all four stand: "The indexes of an opt-in" below.

**On a large table, without a build at a start.** The first start that includes
the changelog lasts as long as the build, and a start-up probe that ends sooner
kills the pod in the middle of it. A service that cannot give it the time
builds the indexes itself, while it runs - a supported way:

1. Roll 1.13.0 with the classes off and WITHOUT the second changelog. The
   library's own changelog adds the column the indexes read.
2. Run these four statements, one by one and outside a transaction (`psql`
   does; a migration tool may open one). They take no lock that stops the
   appends or the relay:

   ```sql
   create index concurrently ix_outbox_priority_keyed on outbox ((case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end), ordering_key, id) include (priority) where lane = 'CONCURRENT' and ordering_key is not null and coalesce(parked_on, cancelled_on, relayed_on) is null;
   create index concurrently ix_outbox_priority_unkeyed on outbox ((case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end), id) include (priority) where lane = 'CONCURRENT' and ordering_key is null and coalesce(parked_on, cancelled_on, relayed_on) is null;
   create index concurrently ix_outbox_priority_since on outbox ((case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end), (greatest(created_on, coalesce(release_at, created_on)))) where lane = 'CONCURRENT' and coalesce(cancelled_on, parked_on, relayed_on) is null;
   create index concurrently ix_outbox_priority_parked on outbox (priority) where lane = 'CONCURRENT' and parked_on is not null and relayed_on is null and cancelled_on is null;
   ```

   One that fails leaves an INVALID index of its name: `drop index concurrently`
   it and run the statement again. The file's four `comment on index` statements
   only describe the indexes; run them too if your databases are compared with
   one another - the changeset does not, once it is marked ran.
3. Set `opentmf.outbox.priority.enabled: true`, before the build or after it.
   The pod asks for the four names, valid - not for who built them.

The second changelog may be included at that start, later, or never: over four
valid indexes of these names its changeset is marked ran and touches none.
Include it once they are there, so that a new database gets them too. While one
is missing or invalid, it drops and builds all four.

**Copy the statements exactly: an index built by hand is yours to correct.** The
changeset goes by the names and does not heal it. The start goes on, because no
order and no row depends on it - but a claim may read the whole backlog. The
likely mistake is the order of the three columns in the `coalesce`: PostgreSQL
matches the condition by its text, the order differs from the older claim
indexes' on purpose, and with another one the index is never read. One WARN per
index says that it differs from the library's, what was found and what the
changelog builds. It compares the columns in order, uniqueness and the
condition's parts - the lane, the null tests, the order in the `coalesce` - not
the class expression; a condition with a part more than the library's is not
noticed. It is proven on PostgreSQL 18.1. To have the library build them again,
drop the four indexes and, if the changeset was marked ran, its record too -
then the next start with the changelog included runs it:

```sql
delete from databasechangelog
 where author = 'opentmf-outbox' and id = 'priority-001-claim-and-gauge-indexes';
```

**What the relay does then, on the CONCURRENT lane:**

- A claim fills its room with `HIGH` rows first, then `NORMAL`, then `LOW`.
- **A reserved share keeps the two lower classes moving.** While `NORMAL` has
  rows due, `reserved-share.normal` percent of the rows claimed are its own
  (default 20); `reserved-share.low` percent are `LOW`'s (default 10). The
  share is kept over consecutive claims, not inside each one: a claim with room
  for one row gives `LOW` every tenth row. A share a class does not use goes to
  the others. Under a standing flood of `HIGH` rows, `NORMAL` and `LOW` rows
  still leave at their shares; without `HIGH` rows, `NORMAL` takes what `LOW`
  is not owed. While the pod leaves rows (a limited receiver, a paused
  transport), the share counts the rows taken, never the rows left.
- Inside a class nothing changes: its keys take turns round-robin (each class
  keeps its own cursor), its rows without a key go in `id` order.

**The class never reorders the rows of one ordering key.** It decides which
KEY is served next, never which row of a key. A key is served in the turn of
its most urgent due row, and what leaves is the key's FIRST due row, whatever
that row's own class. An urgent row therefore pulls the earlier rows of its key
forward with it; it never passes them. Everything that guards a key's order -
one row of a key in flight at a time, in one pod and across pods, the key's
run - is as before and reads no class. When the rows of one key carry several
classes, the lower rows in front of an urgent one leave in the urgent class's
turn and do not count against their own class's share.

**What the classes do not do** - read this before relying on them:

- **CONCURRENT lane only.** An ORDERED row is sent in `id` order whatever its
  class; the class is stored and ignored. The library's Kafka publisher rides
  ORDERED unless `opentmf.outbox.kafka.lane=CONCURRENT`. The first row with a
  class that is stamped ORDERED while the switch is on logs one WARN per pod.
- **A claimed row is not overtaken.** The class orders the CLAIMS. A row
  already claimed - in the hand-off queue or in a slot - keeps its place, and
  one claim hands its rows over most urgent first. An urgent row appended now
  waits for the queue ahead of it (as deep as the slots start within about a
  second) and for a free slot. More slots (`concurrent.max-in-flight`) shorten
  that wait; the class cannot.
- **The share counts rows, not time.** A `LOW` row to a slow receiver holds its
  slot for as long as its send takes.
- **Each pod keeps its own account of the shares**, in memory. A restarted pod
  starts it again; over many claims the shares hold per pod and so for all.
- **Pods may differ while you roll out.** A pod with the switch off, and a pod
  of an earlier version, claim by key round-robin whatever the classes. Every
  key's order holds across such pods (the invariants suite runs a pod with the
  classes on, one with them off and one of the previous release on one table);
  the urgency and the shares hold only in the pods that have the switch on.
- **Many keys with rows of two classes cost the lower class a walk.** Such a
  key belongs to its more urgent class, so the lower class steps over it. One
  claim steps over at most `max(200, 4 x room)` keys per class and goes on from
  there at once in the next claim - for at most 50 such claims in one pass of
  the relay, then in its next pass - so a lower class's key behind tens of
  thousands of such keys is reached after some claims, not in the first.
- A row that backs off, is held (`releaseAt`) or parked is not due, exactly as
  before; the claim pause of a transport that is down works as before and
  reads no class.
- A value in the column that the library does not know - written by hand, or
  by a later version - is served as `NORMAL`.
- With the switch on, the claim is one statement that PostgreSQL plans once per
  connection and then reuses (its plan cache). A pool or proxy that keeps no
  server-side prepared statements (pgjdbc `prepareThreshold=0`, a
  transaction-pooling proxy) plans it for every claim - 12-13 ms each on the
  table measured below, against 7 ms for the claim without classes.
- **A class none of whose keys can be served** - tens of thousands of keys all
  backing off against a receiver that is down, say - is walked once round per
  pass of the relay, in steps of `max(200, 4 x room)` keys, one statement a
  step for all three classes together: a pass takes as many claims as the
  LARGEST such class has steps (26 for 5,100 keys at a small room), and never
  more than 50 in a row - a longer round goes on in the next pass, so the
  relay's other work, the ORDERED lane's claim included, waits for 50 claims at
  most. The claim without classes does the same order of work in one statement.
- **Both claims first read the keys in flight** - the rows under a lease: as
  many as the pods' slots and hand-off queues hold, some hundreds. With 50,000
  rows under a lease, forced for the measurement, the class claim read 20,000
  buffers and took 0.7 s; the claim without classes reads them the same way.

**What it costs - measured** on a table of 5,000,000 relayed rows of seven
days with 120,000 CONCURRENT rows open (10,000 keys of ten rows and 20,000
rows without a key, in three classes), PostgreSQL 18.1, on a busy developer
machine - compare each pair, not the absolute values:

- **The four indexes** were built in 11 s together (3.3, 2.9, 2.9 and 1.9 s;
  each build reads the whole table) and took 9 MB. The start that first
  includes the changelog lasts that long.
- **A row's life** - the append, the lease stamp and the booking, three
  transactions - wrote 1.9-2.1 kB of write-ahead log without the class indexes
  and 2.3-2.6 kB with them (15-30 % more): the row enters two of them at its
  append and again at its lease. Its time, 1.1-1.6 ms a transaction without
  and 1.3-1.6 ms with, stayed inside that machine's run-to-run spread.
- **A claim of 8 rows** read 406 buffers in 3.1-4.4 ms, a claim of 100 rows
  5,101 buffers in 14-20 ms. The claim without classes read 111 and 1,317
  buffers in 0.7-1.1 and 2.1-3.6 ms - and was planned for every claim (7 ms
  there), which the class claim is not once its plan is cached. The class
  claim reads more because each of the three classes looks for a full claim
  of its own before the rows are picked.
- **Between two vacuums** both claims read the index entries of rows relayed
  since. After 109,000 rows relayed with autovacuum switched off for the
  measurement, the claim of 8 read 2,503 buffers in 18 ms (without classes:
  521 in 4.6 ms); after a vacuum both were back at the figures above. A table
  with a long relayed history reaches autovacuum's default threshold (a fifth
  of the table) rarely - as for the claim without classes, a lower
  `autovacuum_vacuum_scale_factor` on the `outbox` table keeps the claims
  cheap.
- **The claim is never compiled by PostgreSQL's JIT**: its estimated cost
  stays far below `jit_above_cost` whatever the table's size (6,000-22,000
  measured, against the default 100,000).

The meters by class are in "Metrics"; `OutboxPriorityPlanIT` pins the plans of
the claim and of the gauges by class - and that no statement of the relay
without classes ever reads a class index - under custom and generic plans, on
fresh statistics, on statistics taken while nothing was open and on a table
never analysed.

### Waiting rows by name (1.13.0)

The gauges by lane say that rows wait, not which: an order confirmation behind
100,000 reports looks like the reports. A service can give names to groups of
its `aggregateType`s and see the waiting rows of each:

```yaml
opentmf:
  outbox:
    names:
      orders: [productOrder, serviceOrder]
      print: [document]
```

- **What is counted.** Every open row once, on both lanes, under the name that
  lists its `aggregateType`: as `due`, `held` (its hold or its backoff has not
  passed) or `parked`; and how long the oldest due row has waited
  (`relay-lag`). A row being sent is `due` until it is booked, so a receiver
  that hangs shows in both. A row whose kind no name lists counts under `other`, so the
  names together are always the whole. Rows written before the upgrade are
  counted too: nothing is stored on a row. The meters are in "Metrics",
  `opentmf.outbox.name.*`; the ones by lane keep their names, tags and values.
- **By lane too (1.14.0):** `opentmf.outbox.name.lane.*` give the same four by
  name and lane, `ordered` or `concurrent`, a row stamped before 1.3.0 counting
  as `ordered`. They come from the reading behind the figures by name, which are
  their sum (the lag: the longer one), so the two never disagree. Eight series
  for each name and each pod, `other` included. It is the same one statement over
  the same index, with the lane in its grouping: over 500,000 open rows it took
  0.14-0.18 s instead of 0.11-0.12 s.
- **With the priority classes on,** `opentmf.outbox.name.priority.*` give the
  same four by name and class, for the CONCURRENT lane, the one whose claim
  reads a class.
- **Measuring only.** No name changes which row leaves next, on either lane.
- **The names are fixed at the start,** checked there, and never taken from a
  row: 20 at most; a lower-case letter, then lower-case letters, digits and
  `-`, 40 characters at most; not `other`. Each lists at least one kind,
  written exactly as the rows carry it (`Order` is not `order`), and a kind is
  listed once. A list that breaks a rule refuses the start, saying which.
- **It fails alone.** The figures are read after the gauges by lane, on their
  schedule (`metrics-refresh`), each statement under a time limit of 5 seconds.
  A reading that fails or runs into the limit leaves these meters NaN until the
  next one succeeds, writes a WARN line, and changes no other gauge's value. It
  can make them older: all are read by one thread, so a slow count delays the
  next refresh of every gauge (`metrics-age` shows it). A scrape never reads the
  database.

**Switching on takes two steps:**

1. include the changelog of the index, after the library's own:

   ```xml
   <include file="db/changelog/opentmf-outbox.sql" relativeToChangelogFile="false"/>
   <include file="db/changelog/opentmf-outbox-names.sql" relativeToChangelogFile="false"/>
   ```

   It builds one partial index over the open rows, `ix_outbox_names`,
   `CONCURRENTLY`.
2. set `opentmf.outbox.names`.

With names given and the index missing or invalid, the service starts, the
meters by name read NaN and their statement is not run; the pod reads them by
itself once the index stands ("The indexes of an opt-in" below). A service that
gives no name includes nothing: no index, no statement and no meter.

**On a large table, without a build at a start.** The build reads the whole
table, and the start that first includes the changelog lasts as long as it
does. Appends and the relay of the running pods go on meanwhile, but a start-up
probe that ends sooner kills the pod in the middle, and the next start begins
again. Give the probe the time - or roll 1.13.0 without this changelog, run this
statement yourself, while the service runs and outside a transaction, and
include the changelog at a later start:

```sql
create index concurrently ix_outbox_names on outbox (aggregate_type, parked_on, next_attempt_on, claimed_until, release_at, created_on, lane, priority) where coalesce(cancelled_on, relayed_on) is null;
```

Over a valid index of this name the changelog is marked ran and builds nothing.
A build that fails leaves an INVALID index: `drop index concurrently` it and run
the statement again. Copy it exactly: PostgreSQL matches the condition by its
text, and over an index that differs the count would read the whole table. So an
index of another shape is not used: the meters stay NaN and one WARN names it.

**What it costs - measured** on PostgreSQL 18.1 with 1 GB of memory, its default
settings and rows of about 1 kB. The table was eleven times the memory; the open
rows lay scattered over all of it, two thirds of them ORDERED:

| Open rows | In a table of | Index | Built in | By name | By name and class | The gauges by lane, beside them |
|---|---|---|---|---|---|---|
| 100,000 | 11,000,000 rows, 12 GB | 6.6 MB | 32 s | 30-44 ms | 32-59 ms | 25-144 ms |
| 1,000,000 | 10,000,000 rows, 11 GB | 64 MB | 31 s | 0.41-0.53 s | 0.52-0.61 s | 0.12-0.26 s |
| either, without the index | | | | 12-17 s | 12-17 s | |

- **Its bad case is a large backlog on a table that is not vacuumed.** The index
  alone answers only for pages a vacuum has marked; for the others PostgreSQL
  reads the rows. Right after a fifth of the open rows had been updated, with
  autovacuum off, 100,000 open rows took 0.5 s once and 0.1 s after that, but
  1,000,000 took 24 s, then 10 s - past the limit of 5 seconds, so the meters by
  name read NaN until a vacuum had run. The count behind the gauges by lane had
  the same trouble there: 27 s, then 16 s. Keep autovacuum on for this table.
- **Every pod reads them,** at every `metrics-refresh`: with a very large backlog
  and many pods, lengthen it.
- **Writes:** 20,000 ORDERED rows - append, lease, booking - wrote about 4 MB more
  write-ahead log with the index, some 200 bytes a row: 406 MB instead of 402 in
  one round, 535 instead of 531 in the other, most of it whole pages logged after
  a checkpoint. No difference in time could be told from the noise of the machine.
- **Not measured:** other hardware, a backlog that lies together in the table
  (it should be cheaper), and a table under full load at the same time.

`OutboxPriorityPlanIT` pins both statements to this one index, under custom and
generic plans, on fresh statistics, on statistics taken while nothing was open
and on a table never analysed (there the open rows are read beside it) - and that
no other statement of the library ever reads it.

### Parked rows by receiver (1.14.0)

`opentmf.outbox.parked` says that rows are parked, not where they were going or
why they stopped. A service can name its receivers and see both:

```yaml
opentmf:
  outbox:
    receivers:
      archive: ["https://archive.example.com"]
      events: [comm.delivery.v1, comm.outcome.v1]
      party: ["adapter:party"]
```

That is one gauge, `opentmf.outbox.receiver.parked`, by `receiver` and `cause`,
over both lanes. Nothing else is needed: no index, no changeset, no column.
Rows parked before the upgrade are counted too.

**The receiver** is a name from this list and never anything of a row, so an
address with its path, its query or an id in it cannot become a label.

- An http(s) address with **nothing behind its host and port** stands for every
  address there, whatever the path: `https://archive.example.com` counts
  `https://archive.example.com/documents/4711`. Upper or lower case, user info
  and the scheme's default port make no difference; another scheme or another
  port is another receiver.
- **Anything else is compared exactly:** a topic, a destination of a publisher
  of the service's own, or a whole address with its path. A whole address on the
  list goes before its host's entry.
- **Every other row counts under `other`,** so the names together are always
  every parked row.
- **The bound:** 20 names and 100 destinations at most. A name follows the rules
  of "Waiting rows by name", and a destination is listed once. A list that breaks
  a rule refuses the start, saying which. With `other` and three causes that is
  63 series for a pod at most, all there from the start.

**The cause** is read from the type name of the failure that parked the row. The
relay stores it at the start of `last_error`, in the booking that parks the row.

| `cause` | The row was parked because |
|---|---|
| `refused` | a repeat cannot change the answer: a `TerminalOutboxException`, or a type of the service's own whose name ends so (`ShopTerminalOutboxException`) |
| `gaveUp` | every attempt was used: any other failure |
| `unknown` | the stored text does not begin with a failure's type name |

- **A subclass of `TerminalOutboxException` with another ending reads `gaveUp`:**
  only the name is stored. End its name in `TerminalOutboxException`.
- **A 4xx through the library's own HTTP publisher reads `gaveUp`,** not
  `refused`: that publisher retries every answer that is not a 2xx, a 400 as
  well, until the attempts are used. Only a publisher that throws
  `TerminalOutboxException` tells the two apart.
- **`unknown` appears** when a service's own `OutboxFailureText` stores a text
  without the type name - `OutboxFailureText.typed` keeps it -, when a failure's
  type is named neither `...Exception` nor `...Error`, or when a row was parked
  by hand. The ops views call the same texts `unclassified`.

**It fails alone.** It is read last, after the gauges by lane and by name, on
their schedule (`metrics-refresh`) and under the same limit of 5 seconds. A
reading that fails or runs into the limit leaves this meter NaN until the next
one succeeds, writes a WARN line, and changes no other gauge's value;
`opentmf.outbox.parked` still shows the total by lane. A scrape never reads the
database.

**What it costs - measured** on PostgreSQL 18.6 with its default settings, on a
developer machine whose memory held most of the table: 3,000,000 rows of about
1 kB, 3.9 GB. The first run after the change, then the range of four more:

| Parked rows | Their addresses | First | Then |
|---|---|---|---|
| 100 | ten at most | 3 ms | about 1 ms |
| 100,000 | ten at most | 0.16 s | 0.12 s |
| 500,000 | ten at most | 0.47 s | 0.41-0.42 s |
| 500,000 | each row its own | 3.5 s | 3.1-3.3 s |

- **It reads the parked rows themselves,** because no index holds `last_error`:
  500,000 of them were 1.4 GB of pages. It finds them through the index over the
  parked rows, so the cost grows with them and never with the relayed history.
- **Not measured: a table that is not in memory,** on a disk of any kind. It is
  slower there. A very large parked backlog can then pass the limit of 5
  seconds: this meter reads NaN, while the total by lane still shows.
- **Every pod reads it,** at every `metrics-refresh`, as the other gauges.

`OutboxClaimPlanIT` pins the statement to an index over the parked rows, under
custom and generic plans, on a table without a parked row and with 20,000.

### The indexes of an opt-in (1.13.0)

The priority classes and the count by name each read indexes of their own. A
feature that is switched on **never refuses a start** for a missing or invalid
one; it waits:

- **The pod looks** at its start and again at every `metrics-refresh`: one small
  query of the catalogue, and only while one of the two is switched on.
- **While an index is missing or invalid,** the relay claims with the statements
  it uses without the classes, and what would read the index reads NaN. A WARN
  names the missing and the invalid ones and the changelog, once for each change:
  four indexes built one after the other can say it several times. An index that
  is still being built is invalid too.
- **An index of the right name and another shape** is named in a WARN as well.
  The priority classes run all the same - a claim may cost more, nothing else -
  while the count by name waits for the right one.
- **Once all of them stand,** the pod goes over by itself, without a restart, and
  says so in one INFO line. It goes back the same way when one is dropped. Pods
  that have gone over and pods that have not work on one table: a key's order
  does not depend on it.
- **`opentmf.outbox.indexes.missing`,** tagged by `feature` (`priority`,
  `names`), counts the indexes it waits for: 0 when the feature runs, NaN
  before the first look has succeeded. It exists only for a feature that is
  switched on, and is worth an alert: a feature that waits for long is one
  somebody believes to be on.
- A look that fails changes nothing: the last answer stays.

A missing COLUMN is another matter: without the library's own changelog the
start is still refused.

**Building them from the service's own code,** for a service that may not build
in its start and has nobody to run SQL by hand. After the start, on a thread of
its own:

1. take a connection of its own in auto-commit mode - `CREATE INDEX
   CONCURRENTLY` refuses to run inside a transaction;
2. let one pod at a time do it: `select pg_try_advisory_lock(<a number of your
   own>)`; when it answers `false`, leave, or try again later. **Not
   `pg_advisory_lock`:** a pod that waits inside that statement holds a snapshot,
   the concurrent build waits for every older snapshot, and the two wait for each
   other;
3. for each index, look at `pg_index.indisvalid`: valid - leave it; there and
   invalid - it is still being built, by a migration or a person, or its build
   failed: while `pg_stat_progress_create_index` has a row for the table, leave
   and try again later, else `drop index concurrently`; then run the changelog's
   `create` statement, copied exactly;
4. `select pg_advisory_unlock(<the number>)` on the same connection, and close
   it. The connection must keep its session: not through a pooler in transaction
   mode.

An invalid index is never read, and still costs every write until it is dropped.
A build waits for the transactions open when it starts; a long one makes it
long, and stops nothing else. The changelog included at a later start finds the
valid indexes and is marked ran.

### Beside JSqlParser (1.13.0)

Spring Data JPA parses every native query of every repository with JSqlParser as
soon as an application has that parser on its class path, whoever brought it, and
refuses to start with a query the parser cannot read. The library's own
repository is kept out of this: it never uses the parser. Nothing has to be set,
and the application's repositories keep the behaviour they have. A context that
creates the library's repository without its auto-configuration, a test slice for
example, still parses the queries; all of them are written so that JSqlParser 5.3
and 5.4 read them.

### Named HTTP clients (`OutboxClientProfileResolver`)

The library deliberately does NOT depend on any HTTP-client stack beyond
Spring's `RestClient`. A consumer that needs authenticated deliveries (e.g.
TMF640 hub subscribers with OAuth) implements the resolver over its own named
clients — per-row `client_profile` first, destination base-url longest-prefix
match second, plain POST otherwise:

```java
@Bean
OutboxClientProfileResolver outboxClientProfileResolver(MyNamedClients clients) {
  return (clientProfile, destination) -> clients.byProfileOrBaseUrl(clientProfile, destination);
}
```

With no profile on the row, returning `null` falls back to the plain default
client. **A row that NAMES a profile the resolver does not know (1.9.0)** —
`null` for a named profile, or no resolver at all — is refused with a
`TerminalOutboxException` naming the profile and parks at once: it never
goes out through the plain client, without the profile's authentication (up
to 1.8.0 it did).

**Timeouts (1.9.0; within the send bound since 1.12.0).** The plain client has
a connect timeout (`opentmf.outbox.http.connect-timeout`) and a read timeout
(`opentmf.outbox.http.read-timeout`), and **together they end before the send
bound**, the larger of `lease` and `send-timeout`: at the bound the send
heartbeat interrupts the send and lets its lease lapse, and a client that
ignores the interrupt would go on while another relay sends the row. Unset,
the connect timeout is 10 s, or a quarter of the bound when that is shorter,
and the read timeout is the bound less the connect timeout and a tenth of the
bound (at least 1 s): 10 s + 98 s against the default 2 min. A configuration
that SETS them so that they cannot end before the bound is refused at
startup; the rejected value names the figures (`connect PT10S + read PT25S is
not below the send bound PT30S`). It is the client `RestClient.create()` picks
from the classpath, its timeouts set:

| Client (picked in this order) | Connect timeout | Read timeout | Past the send bound | Redirects, retries, connections |
|---|---|---|---|---|
| Apache HttpClient 5 | set on its connections (1.12.0; Apache's own 3 min before) | **per read** (inactivity) | the connect and each read end in time; a receiver that drips its response slower than the read timeout but never stops can outlast the bound, and on a platform thread the blocking read ignores the interrupt - virtual threads (Boot's `spring.threads.virtual.enabled`) honour it | the library builds it (1.12.0): a 3xx is **not followed**, Apache **never retries** (the relay does), and its pool holds `concurrent.max-in-flight` connections per route and in all |
| Jetty | set | a **total** from the request's queueing, the connect included | ends in time | the library builds it (1.12.0): a 3xx is **not followed** (Jetty's own default follows it), it never retries, and it holds `concurrent.max-in-flight` connections per destination |
| Reactor Netty | set | after the request is sent | the two add up, and the check above keeps the sum in the bound | Reactor's defaults (no redirect, no retry) |
| the JDK's (none of the above present) | set | a **total** from the request's start, the connect included | ends in time | the JDK's defaults (no redirect, no retry, no pool limit) |

**Apache HttpClient 5's own defaults, up to 1.11.0** (the client
`HttpClients.createSystem()` builds, which Spring's factory used), were each a
defect for a consumer with Apache on its classpath: a 503 or a 429 was **sent
twice inside one attempt** (its retry strategy re-sends them once, and the
relay's budget never counted the second POST); a 3xx was **followed** into a
second request, whose 2xx booked the row RELAYED although the receiver never
processed it; and **at most five sends per receiver host** were in flight
(its pool's per-route limit), the rest of the lane's slots waiting for a
connection inside their send, lease and slot held. **A profile's client built
on Apache must do the same**: `disableRedirectHandling()`,
`disableAutomaticRetries()`, and a pool of at least `concurrent.max-in-flight`
per route - the library cannot reach a client the consumer builds.

Up to 1.11.0 the default read timeout did not leave room for the connect (a
30 s lease: 10 s + 27 s), and with Apache the connect ran Apache's own three
minutes, past the default bound: the lease lapsed while the connect went on,
another relay sent the row, and the first could still POST it - the row
delivered twice, and two sends to one receiver in flight at once. Up to 1.8.0
the plain client had no timeout: a receiver that never answered held its send
and its lease. **A profile's client keeps its
own timeouts — set them below its rows' lease**, or a hung call runs to the
send's bound and its lapse counts as a failed attempt.

**Only a 2xx relays (1.9.0).** A 4xx or 5xx fails the attempt (RestClient's
own exceptions), and so does a 3xx — a `RestClientResponseException` naming
the status and the `Location`; a redirect is never followed into a second
POST (up to 1.8.0 a 3xx was booked RELAYED). Up to 1.11.0 that held for the
JDK's and Reactor's clients only: Apache HttpClient and Jetty, the plain
client's other two, followed a 3xx by their own defaults; since 1.12.0 the
library builds both with redirects off.

### Post-relay bookkeeping (`OutboxRelayedListener`)

Consumer bookkeeping that must commit **atomically with the delivery** — e.g.
stamping a business record's state together with `relayed_on` — registers an
`OutboxRelayedListener` bean (any number; invoked in bean order):

```java
@Bean
OutboxRelayedListener recordStateStamp(RecordRepository records) {
  return event -> records.markInProgress(event.getAggregateId());
}
```

The listener runs **inside the transaction that stamps `relayed_on`**, on both
lanes. Since 1.3.0 that is the short booking transaction, after the
publisher's `onBooked` hook, with `relayedOn` already set on the managed
entity; several listeners run in bean order. A thrown exception rolls the
booking back (the stamp and every hook and listener write go with it) and
books an ordinary delivery failure under the row's publisher policy — the publish then repeats, so the
destination dedups via the idempotency key as for any at-least-once redelivery
— and a listener that keeps failing exhausts the row only after that many
republishes, so make it idempotent and reliable. Listeners never fire for a
DROPPED row (nothing was delivered); they DO fire for a sent-but-cancelled
row (the effect left). Keep implementations same-database and fast: the
booking holds the row lock while they run.

### Ops endpoints

Served under `/ops` on the main port (disable with
`opentmf.outbox.ops-endpoints=false`). The endpoints carry no security of their
own — the consumer's deny-by-default posture governs, and its security config
must gate them as admin-class (payloads and `last_error` travel on this
surface):

| Method | Path                          | What                                                                  |
|--------|-------------------------------|-----------------------------------------------------------------------|
| POST   | `/ops/outbox/maintenance/prune` | Deletes relayed + cancelled rows past retention, BOUNDED: answers `{"outboxRowsPruned": n, "moreToPrune": bool}`; wire to a CronJob that calls again while `moreToPrune` |
| POST   | `/ops/outbox/{id}/unpark`     | Break-glass after the root cause is fixed: `parked_on` cleared, attempts reset, due now |
| POST   | `/ops/outbox/unpark`          | Unpark by FILTER (JSON body `{"destination": …, "parkedFrom": …, "parkedTo": …, "reference": …}`, destination required), BOUNDED: answers `{"outboxRowsUnparked": n, "moreToUnpark": bool}`. Gate it like the single unpark |
| POST   | `/ops/outbox/{id}/cancel`     | Withdraws an unreleased effect: never relayed, retained for audit     |
| GET    | `/ops/outbox`                 | TMF630 triage list (attribute filtering + paging), payloads omitted; `?state=` (1.4.0) narrows it to one derived-state leg like the path form below |
| GET    | `/ops/outbox/state/{state}`   | The list narrowed to one derived-state leg (`pending`, `parked`, `relayed`, `cancelled`; unknown → 400), same filtering + paging on top |
| GET    | `/ops/outbox/parked`          | Runbook alias of `/ops/outbox/state/parked`                           |
| GET    | `/ops/outbox/{id}`            | One row in full — payload + `last_error`, the pre-unpark forensic read (behind the consumer's admin role, by ruling); without them under `ops.sensitive-in-views=false` |
| GET    | `/ops/outbox/{id}/payload`    | The row's sensitive text alone, on its own path (1.12.0): `{"id", "payload", "lastError"}` - the stored payload and the full failure text; never the stored headers |

**The sensitive text on its own path (1.12.0).** A row's payload is the customer's data, and so
is its `lastError`: it is the failure's message, and for an HTTP 4xx or 5xx Spring puts the
receiver's whole response body into it - a receiver that echoes the request echoes the
customer. Up to 1.11.0 an administrator who could read the views read both: the payload on the
inspect, `lastError` on every list. `GET /ops/outbox/{id}/payload` now serves them on a path of
their own, and with `opentmf.outbox.ops.sensitive-in-views=false` **the views no longer carry
them**: `payload` is null, and `lastError` holds the failure's kind only - the exception's type
name, the leading token of the stored text when it names a throwable (`unclassified` for any
other text, never a piece of it), so list triage still sees what failed. A token that merely
looks like a type name - a receiver's word or a person's name before a colon - is not shown: the
name must end in `Exception` or `Error`, or be one of Spring's HTTP-status exceptions
(`BadRequest`, `ServiceUnavailable`, ...). An exception of the consumer's own that is named
neither `...Exception` nor `...Error` therefore shows as `unclassified`, its full text on
`GET /ops/outbox/{id}/payload`. The values are not in
the response record at all, so a `fields=` selection cannot bring them back. The default,
`true`, leaves every view exactly as it was. The library adds no security: the consumer gives
the payload path its stricter role in its own rules, **matching `/ops/outbox/*/payload` before
`/ops/outbox/*`** (Spring Security takes the first match).

**The failure's text is the service's to give (1.12.0).** What a failed attempt stores as
`last_error` - and what the relay's retry, park, drop and cancel log lines print - is the
`OutboxFailureText` bean's text. Without a bean of its own a service stores exactly the text up
to 1.11.0: the failure's simple type name, `": "` and its own message. A service that keeps a
receiver's body, an address's path or a peer's echo out of its rows declares one:

```java
@Bean
OutboxFailureText failureText() {
  return (row, failure) -> OutboxFailureText.typed(failure, "refused by " + row.destination());
}
```

The bean is called inside the failed attempt's booking with a read-only `OutboxFailureText.Row`
(id, aggregate type and id, event type, destination, the attempts so far with this one) - never
the stored row, its payload or its headers. The library cuts the text to the column's 4,000
characters; a null or blank text, or a bean that throws, stores the failure's type name alone
(a throw is logged by its type, not its message), and the booking stands. The views without the
sensitive text read the failure's kind from the text's leading throwable name: `typed(failure,
text)` keeps it, and a text that does not start so shows as `unclassified` there.

The row routes take an id of **digits only** (`{id:\d+}`, 1.7.0). A literal sibling segment
is never read as an id: `GET /ops/outbox/unpark` is the 405 of a path that serves POST only
(up to 1.6.0 it reached the inspect route and answered 400, "not a whole number"), `OPTIONS`
on it names POST alone, and any other segment that is not digits (`/ops/outbox/state`,
`/ops/outbox/-1`) matches no route and is a 404. Digits beyond a `long` are still Spring's
binding refusal, a 400.

**The prune at scale (1.3.0).**
- **How it deletes.** Batches of `maintenance.batch-size` terminal rows, oldest first, found
  through `ix_outbox_relayed_on` / `ix_outbox_cancelled_on` and deleted by id in one
  set-based statement per batch, each its own short transaction. No entity is loaded.
  Parked rows are never pruned.
- **Independent of the caller.** Each batch runs in its OWN transaction
  (`REQUIRES_NEW`), even when the caller is inside one: a consumer calling `prune()` from
  its own `@Transactional` service does not hold every batch in one long transaction,
  and its rollback does not undo them. While a batch runs, the caller's connection
  stays checked out beside the batch's, so the pool needs one connection to spare. The
  same holds for the unpark by filter.
- **Bounded twice** (the two facts adopters get wrong):
  - ONE STATEMENT deletes at most `opentmf.outbox.maintenance.batch-size` rows (default 5000).
  - ONE CALL (`pruneExpired()`, `prune()`, `POST /ops/outbox/maintenance/prune`) is NOT one
    batch: it runs batches until none are left or `opentmf.outbox.maintenance.time-budget`
    (default 10 s) is spent, then answers `moreToPrune: true`. The CronJob loops while it is
    true, and a request thread never works through the whole backlog.
  - **A service whose statement or call limit on the prune's path is under the budget** (a
    `statement_timeout`, a query timeout, a timeout around the call) **must set
    `opentmf.outbox.maintenance.time-budget` below that limit** - and, if its limit is per
    statement, keep one batch well under it (`opentmf.outbox.maintenance.batch-size`).
- **A batch the database cancels** (a `statement_timeout`, a cancel: SQLSTATE 57014) ends the
  call with Spring's `org.springframework.dao.QueryTimeoutException`. That batch is rolled back
  whole (its own transaction); the batches before it in the same call stay deleted, and the
  next call continues with the oldest expired rows. The call answers no count then: the rows it
  did delete are on the `opentmf.outbox.pruned` counter (1.12.0), every committed batch's rows
  as it commits. `OutboxPruneBoundedIT` pins all of this.
- **Planned on the table's statistics.** With statistics (autovacuum's, or an `ANALYZE`) a
  batch takes its rows from `ix_outbox_relayed_on` / `ix_outbox_cancelled_on`, never from a scan
  of the table: in index order (about 70 ms per 5,000-row batch from 200,000 to 1,000,000 rows,
  whatever the physical order of the rows), or - where the batch is a large share of the
  expired rows - by reading just those rows through the index and sorting them in memory
  (`OutboxPrunePlanIT`, both plan modes). A table that has NEVER been analysed is different:
  PostgreSQL's custom plan then scans the table and sorts the whole expired backlog for every
  batch - measured 0.12 s at 10,000 rows, 0.4 s at 100,000, 1.8 s at 500,000, 2.7 s at 700,000
  (PostgreSQL 18.1). Autovacuum analyses a table within about a minute of a bulk load (31 s
  measured for 200,000 rows), so this meets a prune that runs right after a bulk load or a
  logical restore, or a database with autovacuum off. **After such a load, run
  `ANALYZE outbox` before the first prune**; a smaller `maintenance.batch-size` (500) also
  keeps the index without statistics. The library sets no plan mode and runs no `ANALYZE`.
- **Measured.** 305,000 expired rows in one 479 ms call in the IT. A 5,000-row batch on
  a 5,000,000-row table takes about 70 ms.
- **What it costs.** `ix_outbox_relayed_on` is about as large as the primary key:
  107 MB on 5,000,000 relayed rows.
- **Why a B-tree on `relayed_on`.** It is exact and ordered: each batch starts at the
  oldest expired row and never walks retained, parked or pending rows. A BRIN index
  relies on physical order, which updates and vacuum reuse destroy. An id-ordered walk
  would step over every parked and retained row on each call.
- **Up to 1.2.1** the prune loaded every expired row as an entity in one transaction.
  On 3.5–4.8 M-row tables it ran the pods out of CPU and memory and pruned nothing.
- **The CronJob side** (`concurrencyPolicy: Forbid`, `backoffLimit: 0`) is the
  deployment's.

**Unpark by filter (1.3.0)**, for after a receiver's outage that outlasted its
publisher's budget. With the defaults (10 attempts, 5 s doubling to 10 min) every row
older than about 31 minutes is then parked. Use it **once the receiver is back**:
`POST /ops/outbox/unpark` (or `OutboxMaintenanceService.unpark(destination, from, to,
reference)` from your own ops code).
- **What it unparks.** Every parked row of that destination, optionally within a
  `parked_on` range and of one `reference`. The destination is required: there is no
  "unpark everything".
- **Typed strictly (1.8.0).** The library reads the JSON body itself, not through the
  consumer's mapper, and never coerces: `destination` and `reference` take a string or null,
  `parkedFrom` / `parkedTo` an RFC 3339 date-time with an offset or null. A boolean, a number,
  an object or an array is a 400 naming the field (`destination: expected a string, got a
  boolean`) - up to 1.7.0 a default mapper turned `{"destination": false}` into the
  destination "false" and answered 200. Other members are ignored.
- **What each row looks like after.** Exactly as the single unpark leaves it: parked
  stamp cleared, attempts reset, due now, `last_error` kept. It runs under the same
  guard: a row an ops action holds is waited for and re-checked.
- **Bounded.** It works in batches of `maintenance.batch-size` within
  `maintenance.time-budget`. Call again while `moreToUnpark`.
- **The resend stays bounded by the lanes.** At most `concurrent.max-in-flight`
  CONCURRENT sends at a time, at most `batch-size` ORDERED rows per pass.
- **A row parked by a `TerminalOutboxException`** (a refused body, say) comes back
  parked on its first attempt unless the cause was fixed.

**Cancel a row only while it is parked (1.14.0)**, for an administrator who has looked at a
parked row and decides that it is not to be sent any more. Between the look and the decision
somebody else can give the row back; `cancel(id)` would then close a row that is due again.
`OutboxMaintenanceService.cancelParked(id, parkedOn)` closes the row only if it is parked and has
been since exactly the instant the caller saw:

```java
OutboxRowView seen = maintenance.inspect(id);          // or a row of maintenance.list(...)
maintenance.cancelParked(seen.id(), seen.parkedOn());  // later, perhaps in another request
```

- **What it refuses.** A row that is not parked any more, or that was given back and parked again,
  with `OutboxRowNotParkedException`; its `parkedOn()` is the present value, null when the row is
  not parked. A relayed, a cancelled and an unknown row as `cancel(id)` does. The new exception is
  an `IllegalStateException` too, so code that maps those to 409 needs nothing.
- **Pass `parkedOn` as you read it.** The database keeps microseconds and the comparison is exact.
  Through JSON, carry the string unchanged: a JavaScript `Date`, an epoch in milliseconds or a
  floating-point number cuts it, and the row is then refused. The offset it is written with does
  not matter.
- **`cancel(id)` stays what it was:** it closes a row that waits for its next attempt as well.
- **In Java only.** The ops surface has no route for it, so the OAS fragment is unchanged; a
  service that offers it over HTTP maps a route of its own to the call.

**What an action on one row goes by (1.14.0).** `cancel`, `cancelParked` and `unpark` lock the row
and then judge it as it is, also when the caller's own transaction has listed or inspected it
before. From 1.1.0 to 1.13.0 such a transaction acted on what it had read: a row relayed or claimed
in between was cancelled without a refusal. A caller that already handles the refusals changes
nothing.

**The list's total count on a large table.** The TMF630 list pages with a total count
over its filter. Measured on 5,000,000 rows (120,000 open):

| List | Count |
|---|---|
| `/ops/outbox` without a filter | ~90 ms |
| `/state/relayed` | ~95–100 ms |
| `/state/pending` | ~8 ms |
| `/ops/outbox/parked` | ~165 ms (a scan: the state filter is broader than `ix_outbox_parked`) |
| `/state/cancelled` | ~2 ms |

A 20-row page itself takes ~3 ms. None of these is seconds, so they stay as they are.

One wire contract for the estate: an unknown row id answers **404**, an action
on a row not in the state it needs (cancel/unpark a relayed row, unpark a row
that is not parked) answers **409** — mapped inside the library controller, no
advice bean, so the consumer's own exception handling is untouched.

Both list endpoints render through the TMF630 toolkit (bare array + count
headers); an unknown filter field is a strict 400. The state legs on the list
are the toolkit's null-filtering over `relayedOn` / `cancelledOn` / `parkedOn`
(`reference` is filterable too); each row carries `releaseAt`, `parkedOn`,
`cancelledOn` and `reference`, and `parked` stays the one derived flag. The
derived-state legs ride either the PATH (`/state/{state}`, since 1.2.0) or,
since 1.4.0, a `?state=` query parameter on the plain list — one code path. The
toolkit's predicate resolver reads the whole parameter map, so `state` is
passed through its grammar with `@Tmf630PassThrough` on that one handler: the
exact name only (`state.eq` is still a filter key, and a 400), and every other
unknown name is still rejected.

The `tmf630-toolkit-all` dependency is **optional, honestly**: without it on
the classpath the `/ops` controller is not registered at all (a guarded,
documented absence — never a silently degraded endpoint). A toolkit-less
consumer keeps the full `OutboxMaintenanceService` API and can wire its own
endpoints.

### OAS fragment (1.3.0; complete since 1.7.0)

The ops surface is documented ONCE, in the jar:
`META-INF/openapi/opentmf-outbox-ops.oas.yaml` (`OutboxOpsOpenApi.fragment()` returns its
text). It carries the nine routes above — the unpark by filter included, with the bounded
prune's and unpark's `moreTo…` flags and the row view's `inFlight` / `claimedUntil` — with
the TMF630 paging the toolkit really answers —
200 / 206 / 416, `X-Total-Count`, `X-Result-Count`, a 1-based `Content-Range`, `Link`, the
clamp of `limit` at `max-limit` (so `limit` declares no `maximum` since 1.7.0), and the
toolkit's own error object on its 400/416 (which does NOT pass through the consumer's
problem-detail mapper).

**Every error is documented, with its body (1.7.0)**, so a verbatim paste is complete:

| Code | On | Answered by | Component |
|---|---|---|---|
| 400 | the three lists | the toolkit (`Tmf630Error`, application/json) - with its undeclared-query-parameter guard on REJECT also for Spring's `page` / `size`; an unknown state leg: the library, rendered by the consumer (problem) | `outboxBadRequest` |
| 400 | the four row routes | Spring's binding: digits beyond int64 (problem); on the two GETs (inspect, payload) also the toolkit guard on REJECT: an undeclared query parameter (`Tmf630Error`) | `outboxRowIdOutOfRange` on the POSTs, `outboxInspectBadRequest` on the GETs |
| 400 | the bulk unpark | the library (no destination) or Spring (unreadable body) | `outboxUnparkFilterBadRequest` |
| 404 | the four row routes | the library (no such row); an id that is not digits matches no route | `outboxRowNotFound` |
| 409 | the single unpark and cancel | the library (the row is not in the state the action needs) | `outboxUnparkConflict`, `outboxCancelConflict` |
| 416 | the three lists | the toolkit (`Tmf630Error`) | `outboxRangeNotSatisfiable` |
| 401, 403, 503 | every operation | the consumer's security | `outboxUnauthorized`, `outboxForbidden`, `outboxServiceUnavailable` |
| 405, 406 | every operation | the consumer's web layer (Spring MVC) | `outboxMethodNotAllowed`, `outboxNotAcceptable` |
| 415 | the bulk unpark | the consumer's web layer (Spring MVC) | `outboxUnsupportedMediaType` |

Every error the consumer renders carries the generic RFC 9457 body `OutboxProblem`
(`type`, `title`, `status` as a number, `detail`, `instance`; other members allowed) as
`application/problem+json` — what Spring writes for these answers when problem details are
on (`spring.mvc.problemdetails.enabled=true`, or an advice extending
`ResponseEntityExceptionHandler`). `OutboxOpsProblemDetailsIT` measures it on the real app
with the real toolkit: the toolkit's 400/416 stay `application/json` beside Boot's handler,
the state leg's 400 and the 406 are problem+json; with the toolkit's undeclared-query-parameter
guard switched to REJECT (opt-in since 3.5.0) its refusals are `Tmf630Error` too, on the lists
and on the inspect GET. The fragment documents that rendering: a
consumer still on Boot's default error JSON (`application/json`, `{timestamp, status, error,
path}`) turns problem details on, or renders Spring's `ErrorResponse`s as problems in its own
advice - or, if its error model is not RFC 9457 at all, refines the content as below.

**Refinable by name.** Every error the paths name is a `$ref` to a component marked
`x-opentmf-refinable`, so the pasted PATHS are verbatim for every consumer, whatever its error
model. The marker has two values:

- **`true`** — the consumer's own answers: the six of its security and web layer
  (`outboxUnauthorized`, `outboxForbidden`, `outboxMethodNotAllowed`, `outboxNotAcceptable`,
  `outboxUnsupportedMediaType`, `outboxServiceUnavailable`), the `OutboxProblem` schema and
  (1.10.0) the `bearerAuth` security scheme. A
  consumer may REDEFINE such a component under the SAME name — its own wording, headers such
  as `Retry-After` or `WWW-Authenticate`, its own problem schema.
- **`content`** (1.8.0) — the library's refusals, which the consumer RENDERS: the 400s, 404,
  409s and 416 (`outboxBadRequest`, `outboxRangeNotSatisfiable`, `outboxRowIdOutOfRange`,
  `outboxRowNotFound`, `outboxInspectBadRequest`, `outboxUnparkConflict`,
  `outboxCancelConflict`, `outboxUnparkFilterBadRequest`). Their `description` (when the
  answer happens) and `headers` are the library's and stay verbatim; their `content` is the
  consumer's error rendering, which may replace the media types and the schemas. What ships is
  the default: Spring's RFC 9457 rendering and the toolkit's own `Tmf630Error`. Their
  descriptions name no media type, so they stay true under any rendering.

A problem+json consumer typically refines only `true` components; a consumer whose single
advice answers every error as `application/json` in its own error shape refines the
`content` of the refusals as well:

```yaml
components:
  schemas:
    OutboxProblem: { $ref: '#/components/schemas/ProblemDetail' }   # the consumer's problem
  responses:
    outboxServiceUnavailable: { $ref: '#/components/responses/SigningKeysUnavailable' }
    outboxRowNotFound:          # `content`: the library's description, the consumer's body
      x-opentmf-refinable: content
      description: >-
        No row with this id - the library's `ErrorResponse`, rendered by the consumer. ...
      content:
        application/json:
          schema: { $ref: '#/components/schemas/Error' }
```

**The list filters are declared (1.11.0).** The three list operations (`/ops/outbox`,
`/state/{state}`, `/parked`) declare the equality filters `aggregateType`, `aggregateId`,
`eventType`, `destination`, `clientProfile` and `reference` as query parameters (components
`outboxFilter*`, verbatim). `/parked` took them all along; up to 1.10.0 its operation did not
say so. The toolkit's operator forms (`createdOn.gte=` and the like) stay in the descriptions.

**Security is declared (1.10.0).** Every operation carries `security: [{ bearerAuth: [] }]`,
on the operation and not the document root, so every pasted path says it is authenticated.
The scheme `components.securitySchemes.bearerAuth` (HTTP bearer, JWT) is marked
`x-opentmf-refinable: true`: a consumer that authenticates differently (OAuth 2, an API key,
its own `bearerAuth`) keeps its own definition under the name `bearerAuth`, and the paths stay
verbatim. A consumer with no scheme of its own pastes the default as it is. The library's routes still carry no security of their own; the consumer's security
answers them. Under `redocly lint` (recommended ruleset) the fragment reports one error,
`no-empty-servers`, because a fragment has no servers of its own. It also reports two
`no-ambiguous-paths` warnings: `/ops/outbox/state/{state}` against `/ops/outbox/{id}/unpark`
and `/{id}/cancel`. Those paths never actually collide (`{id}` is an integer, `{state}` one of
four words), and renaming them would change the contract for every consumer.

Everything unmarked (parameters, request bodies, 2xx, headers, the other schemas) is the
library's and is pasted verbatim. Consumers paste the `paths` and `components` into their own
OAS under their own server URL, keep the component names, and pin themselves with
a drift test that honours both values (`OutboxOpsFragmentDriftRuleTests` is this rule as code,
with a verbatim paste, an every-error-as-JSON consumer and a drifting one):

```java
@Test
void theOpsSurfaceIsPastedAsTheLibraryDescribesIt() {
  Map<String, Object> mine = new Yaml().load(myOasText());
  Map<String, Object> theirs = new Yaml().load(OutboxOpsOpenApi.fragment());
  assertThat(opsPaths(mine)).isEqualTo(opsPaths(theirs)); // paths starting /ops/outbox
  components(theirs).forEach((kind, name, definition) -> {
    Object marker = definition.get("x-opentmf-refinable");
    Map<String, Object> ours = components(mine, kind).get(name);
    assertThat(ours).as(name).isNotNull(); // under the library's name, always
    if ("content".equals(marker)) { // the library's meaning, the consumer's body
      assertThat(ours.get("description")).isEqualTo(definition.get("description"));
      assertThat(ours.get("headers")).isEqualTo(definition.get("headers"));
    } else if (!Boolean.TRUE.equals(marker)) {
      assertThat(ours).isEqualTo(definition); // verbatim
    }
  });
}
```

The library's own guard (`OutboxOpsOpenApiTests`) keeps the fragment equal to the
controller's mappings and its `OutboxRow` schema equal to `OutboxRowView`'s fields, and pins
the per-operation error codes, a body on every error, that every error is a `$ref` to a
marked component (`true` or `content`, nothing inline), the refinable sets and that every
`$ref` resolves. `OutboxRoundTripIT` pins the paging behaviour against the real toolkit, and
`OpsFragmentConformance` (used by `OutboxOpsWireConformanceTests` and
`OutboxOpsProblemDetailsIT`) checks each provoked answer's status AND media type against
the fragment — a toolkit or Spring bump that changes them turns THIS build red, not the
consumers' OAS files silently wrong.

### Seal rule (ArchUnit)

The public contract is the `org.opentmf.outbox` package: `OutboxWriter` +
`OutboxAppend`, `OutboxMaintenanceService`, `OutboxEvent` / `OutboxRowView`,
`OutboxStateFilter`, `OutboxProperties`, `OutboxHeaders`, the SPI types
(`OutboxPublisher` + `TerminalOutboxException`, `OutboxClientProfileResolver`),
the post-relay seam `OutboxRelayedListener` and `OutboxArchRules` itself.
Everything under `org.opentmf.outbox.internal`
(relay, repository, publishers, auto-configuration, ops controller) is
implementation with no compatibility promise. One line in the consumer's
ArchUnit suite keeps business code on the contract side:

```java
@ArchTest
static final ArchRule outbox_isTouchedOnlyThroughTheSeams =
    OutboxArchRules.consumersUseOnlyTheSeams();
```

It forbids any dependency on `org.opentmf.outbox.internal..` from outside the
library, and consumer-owned Spring Data repositories over the `OutboxEvent`
entity — the one misuse the package boundary cannot see. Requires ArchUnit ≥ 1.5.0 on Java 25 bytecode (older ASM
parses nothing and the rule silently checks NOTHING).

### Testing your integration

The library is self-contained for consumer testing — no test-jar needed:

- **Unit**: mock the concrete public `OutboxWriter` and verify the
  `append(...)` call — "my business action emitted this fact" is the consumer's
  test seam; the relay machinery beyond it is the library's own tested
  responsibility.
- **Integration**: the real auto-configuration, changelog and relay run in your
  own Testcontainers IT. Seed rows (e.g. a parked one) by persisting the public
  `OutboxEvent` entity through the `EntityManager` — the ONLY seal-safe seeding
  (a consumer-owned repository over `OutboxEvent` is exactly what the seal
  rule rejects; a seeded row fires no after-commit nudge, the sweep picks it up).
  A seeded **parked** row must set `parkedOn` (since 1.2.0 attempts alone do
  not park: a row with `attempts = max-attempts` and no stamp is pending and
  claimable):

  ```java
  OutboxEvent parked = new OutboxEvent();
  parked.setAggregateType("t"); parked.setAggregateId("a"); parked.setEventType("e.v1");
  parked.setDestination("topic"); parked.setPayload("{}");
  parked.setCreatedOn(now); parked.setNextAttemptOn(now);
  parked.setAttempts(10); parked.setLastError("boom");
  parked.setParkedOn(now);            // the stamp is what makes it parked
  entityManager.persist(parked);
  ```
- **Conformance**: the library carries one IT per real consumer profile
  (`Profile681HubIT`, `ProfileFlowHttpSideEffectIT`,
  `ProfileAdapterKafkaOrderIT`) plus the crash-window, SKIP LOCKED contention,
  lease, lane, backlog and onboarding ITs — the contracts above are pinned there, so a consumer gap
  is a red library build, not a discovery after the cut.

### Upgrading to 1.14.0

**From 1.13.0 there is nothing to do but take the version:** no changeset, no
column, no index, no new property that must be set, and the ops OAS fragment is
the one of 1.13.0. Pods of both versions work on one table.

- **Every service** sees fourteen new series a pod: `opentmf.outbox.failed`,
  `opentmf.outbox.wait` and `opentmf.outbox.send-slots.*` ("Metrics"). Every
  meter of 1.13.0 stays, with its tags and values, and the statements behind the
  gauges are the same. A rule or a test that takes in every meter by a prefix
  (`opentmf_outbox_.*`) sees the new ones as well.
- **A cancel or an unpark refuses in one case more:** when the calling
  transaction had read the row before and the row was relayed, claimed or
  cancelled since ("What an action on one row goes by"). The refusals are the
  ones those calls always had.
- **A service with names** gets four more gauges by itself,
  `opentmf.outbox.name.lane.*`: eight series for each name and each pod, `other`
  included. The gauges by name keep their names, tags and values, so an alert
  rule or a dashboard over them reads what it read. A rule or a test that takes
  in every meter by a prefix (`opentmf_outbox_name_.*`) sees the new ones as well.
- **To see the parked rows by receiver and cause,** set
  `opentmf.outbox.receivers` - "Parked rows by receiver".

**A service that keeps a list of the library's loggers** adds
`org.opentmf.outbox.internal.OutboxReceiverMetrics` once it names receivers.

A service that comes from before 1.13.0 follows the steps below too.

### Upgrading to 1.13.0

Two things change in the relay by themselves; the priority classes and the
count by name change nothing until a service switches them on.

- **A receiver that hangs or fails slowly holds one CONCURRENT slot per pod**
  ("A receiver that hangs or fails slowly"), for the library's HTTP publisher
  by the address's origin. A deployment whose receivers answer sees nothing of
  it. One whose receiver fails slowly sees that receiver's rows go out one at
  a time per pod, the other receivers' rows no longer waiting behind them, and
  a new gauge, `opentmf.outbox.receivers.limited`, above 0. A test that waits
  for the fourth and later rows of a slow-failing receiver to be attempted
  waits longer: switch the limit off there
  (`opentmf.outbox.concurrent.slow-receiver.after-failures: 0`). A service's
  own CONCURRENT publisher is covered once it names its receiver
  (`OutboxPublisher.receiver`).
- **A record too large for Kafka is parked at its first attempt** ("A record
  too large for Kafka"), where it was retried through its whole budget.

Four things to do, the third only for a service that wants the classes and the
fourth only for one that wants to count its waiting rows by name.

**First: re-paste the ops OAS fragment.** A service that publishes the ops
routes pastes `META-INF/openapi/opentmf-outbox-ops.oas.yaml` into its own OAS
(see "OAS fragment"); take this version's text verbatim. It changes in 1.13.0:
- `info.version`;
- **one new property of `OutboxRow`: `priority`** - a string, `HIGH`, `NORMAL`
  or `LOW`, or null; not required. The three lists and the inspect serve it on
  every row, null for a row without a class, which is every row an earlier
  version wrote. It is an addition to the service's own contract: a MINOR of
  it.

A service whose tests compare its served OAS with the fragment goes red until
it re-pastes. A service without such a test serves a property its contract
does not declare. A test that compares a served row's JSON exactly sees
`"priority":null` at the end of it.

**Second: regenerate a schema snapshot.** One changeset joins the library's
changelog: `011-outbox-priority` (a column, `priority varchar(16)`, nullable,
no default, no index). A service that keeps a copy of its schema, or a list of
the changesets it expects, regenerates or extends it. A service that includes
the changelog by reference gets the column at its next start. A service that
runs the changelog out of band applies the one statement before the first
1.13.0 pod starts - the start is refused without the column, naming the
statement:

```sql
begin;
set local lock_timeout = '5s';
alter table outbox add column if not exists priority varchar(16);
commit;
```

**The change is short at any size, but it waits for the table's lock**, behind
every transaction that is open on the table, and every writer waits behind it
meanwhile. The changeset gives that wait up after 5 seconds: the start fails,
nothing is left behind, and the next start tries again. A start that keeps
failing with a lock timeout has a long transaction (or a vacuum against
wraparound) on the table to end first. The changesets of earlier versions that
add columns - 003, 004, 007 and 009 - wait without a limit, and stay so: they
are released. A service that comes from before 1.12.0 runs some of them at the
same start.

The column goes first and the pods roll after it. Pods of 1.12.0 keep relaying
on the table with the column - **and may send a few rows twice as it
arrives.** They do not use the column, but their claims and their booking read
the whole row, and a pooled connection holds these statements prepared for the
table without it. PostgreSQL refuses each such statement once per connection
("cached plan must not change result type"): a claim that is refused runs
again, but a booking refused behind a send that succeeded leaves the row to its
lease, and it is sent once more, with the same idempotency key. Measured with a
1.12.0 pod relaying 1,500 rows while the column was added: nine rows, one for
each connection that had booked before, were sent twice; none was lost. The
columns that came with 1.9.0 and 1.12.0 had the same exposure (by reading, not
measured). **Roll at a low backlog.**

**Third, only to use the classes:** give rows a class at append
(`OutboxAppend.withPriority`), include
`db/changelog/opentmf-outbox-priority.sql` and set
`opentmf.outbox.priority.enabled: true` - "Priority classes" has the steps,
what the relay does then and what it does not. The indexes are built
`CONCURRENTLY` at the start that first includes the file, and that start lasts
as long as the build: with a large table give the start-up probe the time, or
build them while the service runs ("On a large table, without a build at a
start" under "Priority classes").
The indexes hold open CONCURRENT rows only, so they stay small; their build
still reads the whole table, as every index build does.

**Fourth, only to count the waiting rows by name:** include
`db/changelog/opentmf-outbox-names.sql` and set `opentmf.outbox.names` -
"Waiting rows by name" has the steps, the meters and the cost. Its one index is
built like those of the classes, with the same word on the start-up probe; it
holds the open rows of BOTH lanes, so ORDERED rows pay for it too.

**A service that keeps a list of the library's loggers** adds
`org.opentmf.outbox.internal.OutboxSlowReceivers` (the receivers limited, on by
default) and, with the classes or names switched on,
`org.opentmf.outbox.internal.OutboxOptInIndexes`; with names also
`org.opentmf.outbox.internal.OutboxNameMetrics`.

API: `OutboxAppend` has one more component, `priority`, and keeps its
nine-argument constructor; `OutboxRowView` has one more component, `priority`,
and keeps its nineteen-argument constructor. Code that builds either with the
old arguments compiles and runs unchanged; code that DESTRUCTURES either record
in a pattern names one more component.

### Upgrading to 1.12.0

**First: one behaviour changes by default, and one property switches it
back.** A key's consecutive due rows now leave as one unit (item 7); a
service that wants the relay of 1.11.0 sets
`opentmf.outbox.concurrent.key-run: 1` (no schema change, nothing else to
undo).

**Second: re-paste the ops OAS fragment.** A service that publishes the ops
routes pastes `META-INF/openapi/opentmf-outbox-ops.oas.yaml` into its own OAS
(see "OAS fragment"); take this version's text verbatim. It changes in
1.12.0:
- `info.version`;
- one new operation, `GET /ops/outbox/{id}/payload` (`getOutboxRowPayload`),
  and its schema `OutboxRowPayload`;
- descriptions only, no contract change:
  - the inspect operation (`GET /ops/outbox/{id}`) and its 200;
  - the cancel operation (`POST /ops/outbox/{id}/cancel`): among the rows it
    refuses with 409 it now also names a row waiting behind the earlier rows of
    its key's run;
  - the row's `lastError` and `payload`.

A service whose tests compare its served OAS with the fragment goes red until
it re-pastes. A service without such a test serves the old text unnoticed.

**Third: regenerate a schema snapshot.** Two changesets join the library's
changelog: `009-outbox-key-token` (a column, `key_token`) and
`010-outbox-aggregate-lookup` (an index, `ix_outbox_aggregate`); items 2 and
5. A service that keeps a copy of its schema, or a list of the changesets it
expects (a schema-snapshot test, a baseline list of a wipe script), goes red
until it regenerates or extends it with these two.

1. **The idempotency key names the row.**
   Up to 1.11.0 the key was `<service>:outbox:<id>`, and an `id` repeats once
   the table is recreated or the database is restored to a point in time: a
   consumer that already held the key dropped the NEW event as a duplicate,
   without a word. A row booked from 1.12.0 on carries a random key token, and
   its key is `<service>:outbox:<id>:<key_token>` (about 37 characters
   longer: `dnms-email-adapter:outbox:123:<36-character uuid>` is 66 characters;
   at most the service name + 64, for a 19-digit id). A row booked before keeps
   its 1.11.0 key, so a retry across the upgrade is still recognised; a row
   pending at the restore point and sent again keeps its key too.
2. **The schema: changeset `009-outbox-key-token`**, ONE statement,
   `alter table outbox add column if not exists key_token uuid;` - nullable,
   no default, no table rewrite (6 ms on a million rows).
   - **Changelog included by reference** (the documented way, above):
     **nothing to do** - Liquibase applies 009 at the first start of 1.12.0,
     before anything reads the table.
   - **Changelog run out of band** (a migration job, `spring.liquibase.enabled=false`):
     **apply that one statement before 1.12.0 starts.** A 1.12.0 pod that starts
     on the 1.11.0 schema refuses to start, with one error naming changeset 009
     and the statement - the column is mapped, so every read and every booking
     would fail otherwise.
3. **A rolling start costs at most one duplicate per row, and only for rows a
   1.12.0 pod booked and both versions sent** (a retry or a lapsed lease that
   crosses versions): a 1.11.0 pod sends such a row under `<service>:outbox:<id>`,
   a 1.12.0 pod under the token key. A row a 1.11.0 pod booked has no token and
   both versions key it alike. Roll at a low backlog.
4. **A publisher of your own** that calls `OutboxHeaders.idempotencyKey(serviceName,
   id)` still sends the 1.11.0 key and stays exposed to the repeat: switch to
   `OutboxHeaders.idempotencyKey(serviceName, event)` (the old method is
   deprecated, unchanged). A consumer that PARSES the key - the last segment
   as the id, say - must stop: the key is opaque.
5. **The schema: changeset `010-outbox-aggregate-lookup`**, one index,
   `ix_outbox_aggregate (aggregate_type, aggregate_id, id)`, built
   `CONCURRENTLY` - nothing to change in your service's code (a schema
   snapshot gains the index: see "Third" above). It serves a lookup of
   an aggregate's rows, newest first and optionally above an id
   (`where aggregate_type = ? and aggregate_id = ? [and id > ?] order by id desc
   limit 1`): without it PostgreSQL walks the primary key back over every newer
   row - every row of the table for an aggregate not written yet - measured at
   250 ms on 1,000,000 rows and 1.4 s on 5,000,000; with it 0.1 ms at every size.
   - **What it costs:** about 80 bytes a row (394 MB at 5,000,000 rows), 1-6 %
     on an append's time, and up to about twice the write-ahead log per append
     on a quiet table (full-page images of the index's leaves after a
     checkpoint; less under a steady stream of appends). The relay's claim,
     re-check, stamp, heartbeat, give-back and booking statements keep their
     plans - none of them filters on the aggregate.
   - **At the upgrade, on an existing large table:** the index is built
     `CONCURRENTLY` at the service's first start on 1.12.0, and the start lasts
     as long as the build: about 2 s at 1,000,000 rows and about 10 s at
     5,000,000 (it reads the table twice), plus the wait for transactions
     already open on the table.
     - Pods already running keep appending and relaying: the build takes no
       lock that stops them.
     - A second pod starting meanwhile waits on Liquibase's changelog lock.
     - The disk grows about 80 bytes a row.
     - A build that fails leaves an INVALID index and the changeset unmarked;
       the next start drops it and builds it again.
     - **A start-up probe shorter than the build kills the pod mid-build,
       leaves an INVALID index, and every restart builds again.** With millions
       of rows, either give the start-up probe the time, or build the index
       before the upgrade, while the old version runs: `create index
       concurrently ix_outbox_aggregate on outbox (aggregate_type,
       aggregate_id, id);`, outside a transaction (the changeset's comment on
       the index is then not set; it only describes it). **Corrected in 1.13.0:** that
       holds for an upgrade straight to 1.13.0 or later, whose changeset leaves
       a valid index of these columns as it is. The changeset of 1.12.0 itself
       drops it and builds it again at the start, whoever built it.
     - What is measured and what is not: the times above were measured on one
       machine and no test asserts them. A build while other pods append, and a
       build behind a long open transaction, are not tested.
   - **Changelog run out of band:** apply the two statements (`drop index
     concurrently if exists ix_outbox_aggregate;` then the `create index
     concurrently ...`) outside a transaction, before or after 1.12.0 starts -
     1.12.0 runs without the index too, only the lookup stays slow.
6. **A row appended inside a span stores its trace context.** With Micrometer
   Tracing in the service (a `Tracer` and a W3C `Propagator` bean), a row
   appended without a `traceparent` header stores the current span's, and its
   event leaves in that trace (see "The trace of an append" under "Append
   events"). Nothing to change; a service whose tests compare stored headers
   exactly, or that wants rows as before, sets
   `opentmf.outbox.stamp-trace-context=false`.

7. **A key's consecutive rows leave as one unit, by default.** One claim now
   takes a key's head and up to seven due rows of its key behind it, and one
   slot sends them in `id` order, each booked on its own (see "A key's run").
   What an adopter can see differ: a **cancel** of a row that its key's run has
   already leased - the run is queued or sending - is **refused with 409**
   (`OutboxRowInFlightException`) and the row is relayed in order, as for any
   leased row; up to 1.11.0 only the key's head was leased, so the rows behind
   it could be cancelled until their own claim. The in-flight gauge counts a
   run's leased rows. To switch back, set
   `opentmf.outbox.concurrent.key-run: 1`. No schema change: the claim reads the
   rows behind a head over the keyed index it already has.

### Upgrading to 1.9.0

1. Changeset `007-outbox-sending-since` adds one nullable column (no index, no
   table rewrite). Changeset `008-outbox-claim-plan-fences` rebuilds the two
   CONCURRENT claim indexes `CONCURRENTLY` (allow about 1 s per million outbox
   rows per index in the startup probe, as for 004 to 006). **While 1.8.x pods
   still run**, their CONCURRENT claim has no index of its own after 008 —
   roll the upgrade at a low backlog.
2. **A lapsed lease can cost an attempt.** A row whose send was under way when
   its lease lapsed (its pod died mid-send, or the send outran its bound) is
   booked as a failed attempt on its next claim — `OutboxLeaseLapsedException`,
   backoff, the budget. A booking hook that maps failures sees it.
3. **The lease no longer has to exceed the longest call** — a running send's
   lease is renewed up to the larger of the lease and `send-timeout` (or the
   publisher's new `sendTimeout(event)`). A publisher whose call legitimately
   takes longer than both declares `sendTimeout(event)`; one that relied on a
   long lease alone keeps working (the lease is the bound).
4. **HTTP:** the plain client now times out (`opentmf.outbox.http.*`; the
   default read timeout is 108 s with the default lease), a 3xx fails the
   attempt, and a row naming an unknown client profile parks instead of going
   out plain. Check that every profile your rows name resolves.
5. **Kafka:** a send waits for the producer's own verdict — during a broker
   outage a slot is held up to `delivery.timeout.ms` (+ `max.block.ms`);
   lower those on the producer to fail faster.
6. **Time:** the library keeps the database's clock; a host whose clock is off
   by more than a second logs a WARN at startup and every 30 s it stays off.
7. The cancel refusal's message says "claimed by a relay" (a caller matching
   the old "in flight" text in the message should match the exception type).

### Upgrading to 1.4.0

1. **The outbox gauges are per lane.** `opentmf.outbox.pending`, `in-flight`,
   `parked` and `relay-lag` each become two series, tagged `lane="ordered"` and
   `lane="concurrent"`. Re-point what reads them:
   - a total: `sum without (lane) (opentmf_outbox_pending)`, and
     `max without (lane) (opentmf_outbox_relay_lag_seconds)` for the lag;
   - an alert per lane needs nothing: `opentmf_outbox_parked > 0` now fires once
     per lane that has parked rows, naming it.
   A dashboard that plots the bare name now draws two lines. `metrics-age` and the
   counters are unchanged.
2. Changeset `006-outbox-lane-gauge-indexes` builds three partial indexes
   `CONCURRENTLY` and drops 005's `ix_outbox_open_since`, which only the lane-less
   relay-lag gauge read. Each build reads the table once, as in 1.3.0: allow about
   1 s per million outbox rows per index in the startup probe.
3. **A cancel of a row in flight is refused** with `OutboxRowInFlightException`
   (409 on `/ops`), instead of being accepted and possibly booked sent-but-cancelled.
   A caller that cancels and treats success as "it will not go out" gets that
   guarantee back; a caller that must retire the row retries once the send is booked.
4. `GET /ops/outbox?state=` is additive; the path form stays.

### Upgrading to 1.3.0

1. Take the version. Changeset `004-outbox-claim-lease` adds three nullable
   columns (`claimed_until`, `lane`, `ordering_key`) and three partial indexes
   (`if not exists`, so it applies to a library-created table and to an
   onboarded pre-library one alike). Rows pending at the upgrade have no lane
   and ride ORDERED once, including any pending HTTP backlog, which drains on
   one thread as it would have under 1.2.x.
   **What the first start costs on a large table.** Changesets `004` and `005`
   build eight indexes `CONCURRENTLY`, so the appends of pods still running are
   never blocked. Each build still reads the whole table once. Measured: 0.7–1.8 s
   per build, about 7.2 s for all eight, on 3,100,000 rows / 2.5 GB, i.e. roughly
   2.3 s per million rows; a busier database takes about twice that. Liquibase
   runs before the service is ready, so the consumer's **startup probe must allow
   for it** (say 5 s per million outbox rows, plus its usual start).
2. **Rolling deploys are safe for sends.** A 1.3.0 claim moves
   `next_attempt_on` to the lease end, so a 1.2.x pod still running sees a
   leased row as not due and never sends it twice. While old and new pods
   overlap, **per-key order is not guaranteed**: an old pod knows no ordering
   key.
3. **A publisher that writes to the database inside `publish`** moves that
   write into `onBooked(event, booking)`. This is the one stated contract that
   changes: `publish` runs in no transaction now.
4. **Order changes for HTTP rows.** The library HTTP publisher is CONCURRENT:
   an HTTP row no longer keeps `id` order against Kafka (ORDERED) rows, nor
   against HTTP rows to other receivers. Rows to one receiver still go in
   order on the happy path. A flow that relied on "the Kafka row before the
   HTTP row" through the relay must get that order elsewhere, or ride its own
   ORDERED publisher.
5. A consumer's own publisher stays ORDERED unless it says otherwise. Moving it
   to CONCURRENT means declaring `lane`, usually an `orderingKey`, and a
   `lease` longer than its longest call. Rows it appended before the change
   keep the lane they were stamped with.
6. Ops: a cancel of a row in flight returns at once (it used to wait for the
   send); since 1.4.0 it is refused with `OutboxRowInFlightException` (409)
   rather than accepted. Watch the new `opentmf.outbox.in-flight` gauge and
   the `inFlight` / `claimedUntil` fields on the row view. A crash after a send
   redelivers once the lease lapses, not on the next pass.

Kafka-only consumers change nothing but the version.

### Migrating from a hand-written outbox

1. Include the library changelog **after** your own `outbox` changesets (see
   "Adopting with an existing `outbox` table" above): the library onboards the
   table in place; only your own constraints/defaults and extra columns need a
   cut-over changeset of yours. Prefer that over a schema rebuild. A rebuild
   restarts the identity at 1; since 1.12.0 the rows the library books carry a
   key token, so their keys never repeat, but rows a hand-written writer booked
   had `<service>:outbox:<id>` keys, and a consumer that still remembers them
   would drop a new row whose key matched one. After a table rebuild in an
   environment with live consumers, restart the identity above the used range
   all the same:
   `alter table outbox alter column id restart with <safely-high-value>;`
2. Replace your writer/relay/park classes with `OutboxWriter` + configuration.
   The idempotency-key format is `<spring.application.name>:outbox:<id>:<key_token>`
   (`OutboxHeaders.idempotencyKey(serviceName, event)`).
3. Move dashboards and alerts to the library-stable metric names above.
4. Point ops runbooks at the `/ops` surface; direct DB reads are a
   missing-module smell.
5. Wire the seal rule into your ArchUnit suite.

## Development

Quality gates on this repo:

- **Two builds.** `mvn clean verify` is the fast loop: the unit tests and the
  functional ITs, the JaCoCo report written but not checked. The gate is
  `mvn -Pmutation,sonar,invariants clean verify` (JDK 17, Docker, the local
  SonarQube): the `invariants` profile adds the invariants suite, the load ITs
  (`OutboxRelayThroughputIT`, `OutboxPruneAtScaleIT`, `OutboxBacklogIT`) and the
  JaCoCo check. It runs before every merge and in every release:
  `release:prepare` and `release:perform` pass `-Pinvariants`, and the `release`
  profile refuses to build without it. **Which asserts what (1.12.0):** the everyday
  gate prints the rows/s figures and asserts the round trips per row, so it needs no
  quiet machine; the release build (`release:perform`, the `release` profile) also asserts
  the absolute rows/s bars, on the quiet machine a release is given (see "Relay
  throughput").
- JaCoCo bundle gate **90/90/90** (line/instruction/branch), unit + IT
  execution merged, checked under `-Pinvariants`; generated Querydsl classes
  excluded from the denominator.
- SonarQube (`mvn -Psonar clean verify` against a local server on
  `localhost:9000`): zero open findings is the bar. The token goes ONLY through the
  `SONAR_TOKEN` environment variable, never as `-Dsonar.token=` on a command line (it shows
  in the process list and in any log that echoes the command).
- **Snapshot normalization is off** (`.mvn/maven.config`:
  `-Daether.artifactResolver.snapshotNormalization=false`, Maven 3.10.2 or a later 3.10.x - the
  enforcer's range). A resolved timestamped snapshot stays its own file instead of being copied over the
  shared `<artifactId>-<base>-SNAPSHOT.jar`, which a second build beside this one would
  rewrite under the first one's running JVM. The enforcer stops every build at `validate`
  when the line is missing or overridden.
- **Prerequisite: a JDK 21+ Maven toolchain.** The ITs run twice over the
  lane: on the build JDK (17, platform threads), and `OutboxHttpLaneVirtualIT`
  in failsafe's `virtual-threads-it` execution, forked on a JDK 21+ toolchain
  for virtual threads. Without a matching entry in `~/.m2/toolchains.xml`, the
  build **fails** there instead of quietly testing one executor. A minimal
  file (paths are examples):

  ```xml
  <toolchains>
    <toolchain>
      <type>jdk</type>
      <provides><version>17</version></provides>
      <configuration><jdkHome>/usr/lib/jvm/openjdk-17</jdkHome></configuration>
    </toolchain>
    <toolchain>
      <type>jdk</type>
      <provides><version>25</version></provides>
      <configuration><jdkHome>/usr/lib/jvm/openjdk-25</jdkHome></configuration>
    </toolchain>
  </toolchains>
  ```
- **CI runs no build.** The repository has no CI workflows; the SonarCloud
  check on a pull request is SonarCloud's automatic analysis, which compiles
  and tests nothing. The gate above (unit tests, every IT execution, JaCoCo,
  local SonarQube) is run locally before every merge and cut.
- **The invariants suite (1.9.0)** — `org.opentmf.outboxinvariants`, under
  failsafe in the `invariants` profile. 60 scenarios in eleven classes (A lanes, B leases,
  C policies, D database, E Kafka, F HTTP, G lifecycle, H ops, K production
  shapes and key runs, P priority classes) drive two or three real pods (`PodApp`, a consumer-shaped
  application; a child JVM for SIGKILL), PostgreSQL behind Toxiproxy (outages)
  and a real broker (paused), with a scripted receiver per destination prefix.
  Every scenario ends by driving the relay to quiescence and checking six
  invariants against the table and the receiver: I1 every row relayed exactly
  once per lease (each extra delivery explained by a lapse, a killed pod or an
  outage); I2 order (ORDERED one at a time per pod, a key never twice in
  flight); I3 no starvation (no row waits longer than a sweep plus its lease
  while some pod has a free slot); I4 the gauges and counters equal the table;
  I5 no thread dies and every relay thread still runs a task; I6 no live lease
  after quiescence, holds and parks justified. I3 reads a pod's busy slots from
  the scripted receiver, which knows the pod of every send; a send to a real
  HTTP receiver (the F scenarios) does not name its pod on the wire, so I3 does
  not see the slots such sends hold - the two F6 cases of a slow receiver and
  the degraded one skip I3 and measure the waits of a healthy receiver's rows
  themselves. Findings are collected, never
  the first only, and written to `target/invariants-report.tsv`; a scenario's
  seed is printed (`-Dit.seed=` re-runs it). Run one class or scenario with
  `-Dit.test=LeasesIT#b4*`; B5 with `-Dit.clock-corrected=false` shows the
  1.8.0 clock.
- PIT (`mvn -Pmutation test-compile org.pitest:pitest-maven:mutationCoverage`)
  on pitest-maven 1.31.1 with pitest-junit5-plugin 1.2.3, without incremental history:
  from 1.20 history needs the commercial arcmutate plugin, so every run is a full run.
  No mutation threshold: survivor review is the unit of work.

### Sonar suppressions

One rule is suppressed, at eight sites, by a deliberate decision taken for 1.9.0 - never a quiet
workaround: the relay's threads catch `Throwable`, not only `Exception`.

| Rule | Where | Why |
|---|---|---|
| `java:S1181` (catch `Exception` instead of `Throwable`) | `OutboxRelayWorker.route`, `relayConcurrent`, `relayOrdered`, `send`, `book`; `OutboxConcurrentLane.work`; `OutboxOrderedLane.run`; `OutboxRelay.relayPass` | Since 1.9.0, an `Error` a publisher, a booking hook or a relayed listener throws is a failed attempt like any exception, and nothing may leave a relay, lane or heartbeat thread - up to 1.8.0 an `Error` killed the sending thread, booked nothing, and the row was re-sent every lease, forever (`PoliciesIT` C5). Each method carries `@SuppressWarnings("java:S1181")` with the reason on its line. |

### PIT survivor review

Run PIT locally for the current figures (the report is not committed).
Accepted survivors, each reviewed:

| Where | Mutant | Verdict |
|---|---|---|
| `OutboxMaintenanceService.pruneExpired` / `unpark` (by filter) | the "anything to log" guard and the "more remain" message ternary (negations, boundaries) | Log-only; the counts and `moreTo…` flags are asserted by the unit tests and the ITs |
| `OutboxMaintenanceService.pruneExpired` / `unpark` (by filter) | `nanoTime() < deadline` boundary | Equivalent: `<` vs `<=` on a nanosecond clock |
| `OutboxRelayWorker.truncate` | `<=` vs `<` boundary | Equivalent mutant at exactly 4000 chars |
| `OutboxRelayWorker.relayBatch` | negated `!lane.submit(...)` and `!orderedLane.submit(...)` | Log-only: a send or a batch the closing lane refuses keeps its leases, which lapse |
| `OutboxRelayWorker.waitedLong` | `>=` vs `>` boundary | Equivalent: the two differ only when the wait equals a tenth of the lease to the nanosecond |
| `OutboxRelayWorker.bookRelayed` / `bookFailure` | removed `logLapsed`; negated cancelled check before the WARN | Log-only; the lapse and sent-but-cancelled outcomes are asserted by the worker tests and `OutboxLeaseIT` |
| `OutboxLaneStamper.stamp` | removed `setOrderingKey(null)` in the failure path | Equivalent: the key is never set before the throw it recovers from |
| `OutboxConcurrentLane` | removed `setVirtualThreads`; `isVirtual` → false | Equivalent on the JDK 17 unit-test run; `OutboxHttpLaneVirtualIT` (JDK 21+) asserts the virtual threads, and PIT runs unit tests only |
| `OutboxConcurrentLane.close` | the dropped-rows count (increment; `> 0` boundary and negation) | Log-only |
| `OutboxConcurrentLane.startWorkers` | removed `release` after a refused worker start (no coverage) | Unreachable in sequence: `close` sets `closed` before the executor refuses; a race-only guard |
| `OutboxConcurrentLane.work` | removed the `startWorkers()` re-check after the release | Race-only: a send queued between a worker's last empty poll and its release. `noQueuedSend_isEverStranded_whileWorkersComeAndGo` exercises the window under load; a unit test cannot force it |
| `OutboxRelay.stop` | awaitTermination conditional | Shutdown-timing leg; a kill needs a grace-long hanging-task test for no insight |
| `OutboxRelay.poke` | removed `passQueued.set(false)` after a rejection | Reachable only after shutdown, when no further pass can run anyway |
| `OutboxRelay.stop` / `OutboxOrderedLane.close` | removed `interrupt()` after an interrupted wait (no coverage) | Reached only when the stopping thread is itself interrupted mid-wait; restores the flag for the caller |
| `OutboxClock.measure` / `measureIfDue` / `warnOnSkew` | the fastest-trip, uncertainty, re-measure and skew boundaries; the negated "back within" message | Equivalent at the exact nanosecond; the message is log-only |
| `OutboxProperties.sendBound` / `httpReadTimeout`, `KafkaOutboxPublisher.longer`, `OutboxSendHeartbeat.bound` | `>=` vs `>` | Equivalent: equal durations give the same answer either way |
| `OutboxConcurrentLane.liveSlots`, `OutboxSendHeartbeat.dueRenewal` | the horizon and two-thirds boundaries | Equivalent at the exact nanosecond |
| `OutboxConcurrentLane.evictStranded` | `rowId >= 0` vs `> 0` | Equivalent: no row has id 0 (only a row-less send is `-1`) |
| `OutboxRelayWorker` | removed `setSendingSince(null)` on the detached mirror, the cancelled release and the failure booking | Equivalent: every claim's stamp clears the column, and a lapse is counted only on a row that carries a lease AND the mark - every booking clears the lease |
| `OutboxRelayWorker.book` / `giveBackStranded` | removed `addSuppressed`; the released count | Forensics- and log-only |
| `OutboxRelay.start` / `stop`, `OutboxRelayWorker.send` | removed the send heartbeat's wiring (`onBeat`, `start`, `stop`, `started`, `finished`) | The heartbeat's own tests use it directly; the wiring is the invariants suite's (B1, B4, K1 assert renewals, the bound and the give-back) - PIT runs unit tests only |
| `OutboxRelay.start` | removed `passQueued.set(false)` / `orderedDue.set(true)` of a second start | Bounded by the first sweep, which claims both lanes whatever the two flags say; only a restart's first nudges are at stake |
| `OutboxRelay.stop` / `relayThreadAlive` | removed the wait for the grace; the join's end computed backwards; the negated "still running" check and the relay thread's name in it | Shutdown timing and log-only: the leases of a send cut short lapse, and the row is redelivered |
| `OutboxRelayWorker.renew` | a lapsed ORDERED row's `return true` → `false` | Harmless: the booking then renews the NEXT row one turn early - nothing is sent out of turn, and the lapsed row is still counted, never sent |
| `OutboxSendHeartbeat.finished` | removed `unlock` | Equivalent: a finished row leaves the sending set and is never locked by the heartbeat again |
| `OutboxHttpClients` | the Jetty and Reactor branches (no coverage); the clients' read timeouts; `present` → false | Neither client is on the unit-test classpath, by design; Apache's (picked here since 1.12.0) and the JDK's connect timeouts are the stalled-connect cells of `OutboxHttpClientsTests`, their read timeouts the suite's F4 on both clients |
| `OutboxSlowReceivers` (1.13.0) | `succeeded` / `failedFast` / `widened` / `endUnlessHeardSince` returning true; `failed`'s `failures > 0` boundary | Log-only: the return value decides the WARN line and a recount of the gauge, which counts the same receivers again. `widened` also starts a limited receiver's run of slow failures over, which nothing reads before the limit ends, and its end starts the run over too |
| `OutboxSlowReceivers` (1.13.0) | `heardSince` / `endUnlessHeardSince` `>` vs `>=`; `forgetTheSilent` `<=` vs `<` | Equivalent: the two differ only when a receiver was heard of at the very nanosecond the silence ends, or with exactly 1,000 receivers kept |
| `OutboxOptInIndexes.priorityShapes` (1.13.0) | returns an empty map | Read once, as the enum of the features loads - before PIT puts the mutant in. `OutboxOptInIndexesTests` asserts the four names and their shapes |
| `OutboxReceiverAddress.forms` (1.14.0) | `>` vs `>=` where an entry's port is looked for | Equivalent: a colon never stands where the `//` or the `]` of the same address does |

`NO_COVERAGE` entries (the Kafka publisher bean method, the lambda of the Kafka publisher's
transactional send) are exercised by the Testcontainers ITs, which the posture deliberately
keeps out of PIT (unit tests only) - so is the whole of `OutboxSchemaCheck`, whose refusal
`OutboxSchemaCheckIT` asserts against a real database; the other auto-configuration bean methods are covered by
`KafkaLessStartupTests` since 1.2.1, and the ops controller's mutants are all
killed by `OutboxOpsRoutingTests` since 1.7.0.

## Version History

See [CHANGELOG.md](CHANGELOG.md) for detailed version history.
