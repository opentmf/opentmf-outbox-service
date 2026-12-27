package org.opentmf.outbox.internal;

/**
 * The look at the table's indexes (1.13.0), as a native SQL constant: run for {@link
 * OutboxOptInIndexes} by {@link OutboxEventRepository}, only while a feature with indexes of its
 * own is switched on. It reads PostgreSQL's catalogue and no row of the table.
 */
final class OutboxIndexSql {

  /** Every index; its columns in order, {@code (expression)} for one that is no plain column. */
  static final String INDEXES =
      """
      select cast(c.relname as varchar) as name, i.indisvalid as valid,
        (select string_agg(coalesce(cast(a.attname as varchar), '(expression)'), ', '
             order by k.pos)
           from (select generate_series(0, i.indnatts - 1) as pos) k
           left join pg_attribute a on a.attrelid = i.indrelid
             and a.attnum = i.indkey[k.pos]) as columns,
        cast(i.indnkeyatts as integer) as keys, i.indisunique as unique_index,
        pg_get_expr(i.indpred, i.indrelid) as condition,
        pg_get_indexdef(i.indexrelid) as definition
      from pg_index i join pg_class c on c.oid = i.indexrelid
      where i.indrelid = cast('outbox' as regclass)""";

  private OutboxIndexSql() {}
}
