--liquibase formatted sql

--changeset opentmf-outbox:names-001-waiting-rows-index runInTransaction:false
--preconditions onFail:MARK_RAN onError:HALT onFailMessage:the index of the count by name is there already and valid - this changeset marked ran, it stays as it is.
--precondition-sql-check expectedResult:0 SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indrelid = to_regclass('outbox') AND i.indisvalid AND c.relname = 'ix_outbox_names'
-- 1.13.0, OPT-IN: the index of the count of the waiting rows by name (opentmf.outbox.names).
-- A service that gives names includes this file AFTER db/changelog/opentmf-outbox.sql (it adds
-- the priority column, as changeset 011); a service that does not, never includes it and pays
-- for nothing. With names given, the gauges by name read NaN while it is missing or invalid.
-- It holds the OPEN rows of BOTH lanes - parked ones included - with every column the two
-- statements by name read, so they are answered from the index alone. The rows of the ORDERED
-- lane enter it too and pay for it; the order they are sent in does not change.
-- "Open" is written coalesce(cancelled_on, relayed_on) is null here and in those two statements
-- only: the planner proves a partial index's predicate from the statement's text, so no other
-- statement of the library can pick this index.
-- Built CONCURRENTLY (hence runInTransaction:false) after a DROP ... IF EXISTS, as in the
-- library's other index changesets: appends and the relay go on while it builds, and a failed
-- concurrent build leaves an INVALID index and this changeset unmarked - the next run rebuilds
-- it. A service that may not build it at a start runs the create statement below itself, outside
-- a transaction, while it runs; this changeset is then marked ran.
drop index concurrently if exists ix_outbox_names;
create index concurrently ix_outbox_names on outbox (aggregate_type, parked_on, next_attempt_on, claimed_until, release_at, created_on, lane, priority) where coalesce(cancelled_on, relayed_on) is null;

comment on index ix_outbox_names is 'Count by name (1.13.0, opt-in): the open rows of both lanes by aggregate_type, with every column the gauges by name read.';
--rollback drop index concurrently if exists ix_outbox_names;
