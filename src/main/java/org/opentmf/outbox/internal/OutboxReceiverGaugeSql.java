package org.opentmf.outbox.internal;

/**
 * The gauge query BY RECEIVER (1.14.0), as a native SQL constant - run by {@link
 * OutboxEventRepository} only while {@code opentmf.outbox.receivers} holds a name, and pinned by
 * {@code OutboxClaimPlanIT} with the very same text.
 *
 * <p>It counts the parked rows by receiver and cause. {@code address} is the configured address the
 * row's destination matches - the whole destination first, then, for an http(s) address, its {@code
 * scheme://host[:port]} in lower case and without user info - or null: an answer never carries an
 * address that is not configured, and never has more rows than the configuration has addresses,
 * plus one, times the three causes.
 *
 * <p>{@code cause} is read from the failure's type name, which the relay stores before the first
 * {@code :} of {@code last_error} in the booking that parks the row: {@code refused} for a {@code
 * TerminalOutboxException} or a type whose name ends so, {@code gaveUp} for any other failure,
 * {@code unknown} for a text that does not start with a throwable's name - by the rule of the ops
 * views ({@code OutboxRowView}): a type name's shape, at most 200 characters, ending in {@code
 * Exception} or {@code Error} or one of Spring's HTTP-status exceptions.
 *
 * <p>No index holds {@code last_error}, so the parked rows themselves are read, found through a
 * partial index over the parked rows; the cost grows with them and never with the relayed history.
 * They are grouped by destination and type name FIRST: what decides receiver and cause then runs
 * once for a group and not once for a row.
 *
 * <p>Texts are compared, and lower-cased, by BYTES and not by the rules of the database's language:
 * {@code no_key} is always null and there for its COLLATION, the one of the column {@code
 * ordering_key} (as in {@code OutboxPriorityClaimSql}; JSqlParser 5.3 cannot read a {@code collate
 * "C"}). With many different addresses the grouping sorts them, which by a language's rules took
 * two to three times as long; and in a Turkish database {@code lower('I')} is no {@code i}, so a
 * host in upper case would match nothing. {@code chr(63)} is the question mark, which a query
 * parser would take for a parameter.
 */
final class OutboxReceiverGaugeSql {

  /** The parked rows of both lanes, by configured address and cause. */
  static final String PARKED =
      """
      select case when destination in (:addresses) then destination
          when origin in (:addresses) then origin end as address,
        case when length(kind) > 200
            or kind !~ '^[A-Za-z_$][A-Za-z0-9_$]*([.][A-Za-z_$][A-Za-z0-9_$]*)*$' then 'unknown'
          when kind like '%TerminalOutboxException' then 'refused'
          when kind like '%Exception' or kind like '%Error'
            or regexp_replace(kind, '^.*[.$]', '') in ('BadRequest', 'Unauthorized', 'Forbidden',
              'NotFound', 'MethodNotAllowed', 'NotAcceptable', 'Conflict', 'Gone',
              'PreconditionFailed', 'UnsupportedMediaType', 'UnprocessableEntity',
              'UnprocessableContent', 'TooManyRequests', 'NotImplemented', 'BadGateway',
              'ServiceUnavailable', 'GatewayTimeout') then 'gaveUp'
          else 'unknown' end as cause,
        cast(sum(alike) as bigint) as parked
      from (select destination, kind, alike,
          case when lower(split_part(destination, '/', 1)) in ('http:', 'https:')
            then lower(split_part(destination, '/', 1) || '//' || regexp_replace(split_part(
              split_part(split_part(destination, '/', 3), chr(63), 1), '#', 1), '^.*@', ''))
            end as origin
        from (select coalesce(b.no_key, o.destination) as destination,
            left(split_part(coalesce(b.no_key, o.last_error), ':', 1), 201) as kind,
            count(*) as alike
          from outbox o
          cross join (select (select k.ordering_key from outbox k where false) as no_key) as b
          where parked_on is not null and relayed_on is null and cancelled_on is null
          group by 1, 2) as stopped) as addressed
      group by 1, 2""";

  private OutboxReceiverGaugeSql() {}
}
