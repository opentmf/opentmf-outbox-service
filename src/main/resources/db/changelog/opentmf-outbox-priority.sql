--liquibase formatted sql

--changeset opentmf-outbox:priority-001-claim-and-gauge-indexes runInTransaction:false
--validCheckSum 9:e035439579463133b93adc1251f5a4ec
--preconditions onFail:MARK_RAN onError:HALT onFailMessage:the four indexes of the priority classes are there already and valid - this changeset marked ran, they stay as they are.
--precondition-sql-check expectedResult:0 SELECT CASE WHEN count(*) = 4 THEN 1 ELSE 0 END FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid = to_regclass('outbox') AND i.indisvalid AND c.relname IN ('ix_outbox_priority_keyed', 'ix_outbox_priority_unkeyed', 'ix_outbox_priority_since', 'ix_outbox_priority_parked')
-- 1.13.0, OPT-IN: the indexes of the priority classes (opentmf.outbox.priority.enabled=true).
-- A service that switches the classes on includes this file AFTER db/changelog/opentmf-outbox.sql
-- (whose changeset 011 adds the priority column); a service that does not, never includes it and
-- pays for none of these indexes. With the switch on, the relay claims without the classes while
-- one is missing or invalid.
-- The classes are read on the CONCURRENT lane only, so every index here holds CONCURRENT rows
-- only: a row of the ORDERED lane never enters one.
-- The RANK of a row is (case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end): null and
-- every value the library does not know rank as NORMAL, so no row is outside every class. The
-- claim's statements state the very same expression.
-- ix_outbox_priority_keyed - open rows with an ordering key, by rank, key and id: one class's
--   key walk steps from key to key inside its own rank and never reads through another class's
--   backlog; the probe "has this key a due row of this class" reads it too.
-- ix_outbox_priority_unkeyed - open rows without a key, by rank and id.
-- ix_outbox_priority_since - open, not parked rows by rank and the instant they became
--   deliverable: each class's relay-lag gauge reads its first entry.
-- ix_outbox_priority_parked - the parked rows by class: the parked gauge per class. A row enters
--   it only when it parks.
-- "Open" is written coalesce(parked_on, cancelled_on, relayed_on) is null here - the same rows as
-- the claim indexes of changeset 008, in ANOTHER argument order, on purpose: the planner proves a
-- partial index's predicate from the statement's text, so no statement of the library up to
-- 1.12.0 can pick one of these indexes, and a class statement picks them only where it says so.
-- The two claim indexes INCLUDE the column, so a count per class is answered from the index alone.
-- Built CONCURRENTLY (hence runInTransaction:false), each preceded by a DROP ... IF EXISTS, as in
-- the library's other index changesets: appends and the relay go on while they build, and a
-- failed concurrent build leaves an INVALID index and this changeset unmarked - the next run
-- rebuilds it. A service that may not build them at a start runs the statements below itself, one
-- by one and outside a transaction, while it runs; this changeset is then marked ran.
drop index concurrently if exists ix_outbox_priority_keyed;
create index concurrently ix_outbox_priority_keyed on outbox ((case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end), ordering_key, id) include (priority) where lane = 'CONCURRENT' and ordering_key is not null and coalesce(parked_on, cancelled_on, relayed_on) is null;
drop index concurrently if exists ix_outbox_priority_unkeyed;
create index concurrently ix_outbox_priority_unkeyed on outbox ((case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end), id) include (priority) where lane = 'CONCURRENT' and ordering_key is null and coalesce(parked_on, cancelled_on, relayed_on) is null;
drop index concurrently if exists ix_outbox_priority_since;
create index concurrently ix_outbox_priority_since on outbox ((case priority when 'HIGH' then 1 when 'LOW' then 3 else 2 end), (greatest(created_on, coalesce(release_at, created_on)))) where lane = 'CONCURRENT' and coalesce(cancelled_on, parked_on, relayed_on) is null;
drop index concurrently if exists ix_outbox_priority_parked;
create index concurrently ix_outbox_priority_parked on outbox (priority) where lane = 'CONCURRENT' and parked_on is not null and relayed_on is null and cancelled_on is null;

comment on index ix_outbox_priority_keyed is 'Priority classes (1.13.0, opt-in): open CONCURRENT rows with a key, by rank, key and id - one class''s key walk and its due probe.';
comment on index ix_outbox_priority_unkeyed is 'Priority classes (1.13.0, opt-in): open CONCURRENT rows without a key, by rank and id.';
comment on index ix_outbox_priority_since is 'Priority classes (1.13.0, opt-in): open, not parked CONCURRENT rows by rank and the instant they became deliverable - the relay-lag gauge per class (first entry).';
comment on index ix_outbox_priority_parked is 'Priority classes (1.13.0, opt-in): parked CONCURRENT rows by class - the parked gauge per class.';
--rollback drop index concurrently if exists ix_outbox_priority_parked;
--rollback drop index concurrently if exists ix_outbox_priority_since;
--rollback drop index concurrently if exists ix_outbox_priority_unkeyed;
--rollback drop index concurrently if exists ix_outbox_priority_keyed;
