---
title: dryRun
---

The `dryRun` method creates a [`TableSpec`](/core/javadoc/io/deephaven/qst/table/TableSpec.html) for a SQL query without running it. Use it to check that a SQL query parses and plans against the tables in the current [query scope](../../../how-to-guides/query-scope.md) before running it with [`evaluate`](./evaluate.md). `dryRun` also writes a [Graphviz](https://graphviz.org/) representation of the resulting plan to the server log at the INFO level.

`dryRun` is a static method of the [`io.deephaven.engine.sql.Sql`](/core/javadoc/io/deephaven/engine/sql/Sql.html) class. Import the class with `import io.deephaven.engine.sql.Sql` to call it as `Sql.dryRun`.

> [!NOTE]
> SQL support for Deephaven tables is experimental. The [`Sql`](/core/javadoc/io/deephaven/engine/sql/Sql.html) class and the set of supported SQL features are subject to change.

## Syntax

```groovy syntax
Sql.dryRun(sql)
```

## Parameters

<ParamTable>
<Param name="sql" type="String">

The SQL query for which to create a [`TableSpec`](/core/javadoc/io/deephaven/qst/table/TableSpec.html). Table names in the query refer to [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html) variables in the current [query scope](../../../how-to-guides/query-scope.md).

</Param>
</ParamTable>

## Returns

A [`TableSpec`](/core/javadoc/io/deephaven/qst/table/TableSpec.html) that describes the query plan. Each table the query references appears in the spec as a placeholder [`TicketTable`](/core/javadoc/io/deephaven/qst/table/TicketTable.html) node labeled `ticketTable(sqlref/<name>)`, not as the table itself, so the spec cannot be turned directly into a Deephaven table. To run the query, use [`evaluate`](./evaluate.md).

If the query cannot be parsed or planned — for example, because it refers to a table that is not in the query scope — `dryRun` throws an exception instead of returning a `TableSpec`.

`dryRun` plans the query the same way [`evaluate`](./evaluate.md) does, so a query that uses an outer join (`LEFT`, `RIGHT`, or `FULL`) throws an `UnsupportedOperationException` from `dryRun` too. Other unsupported features can throw other exceptions. [Inner joins](../../../how-to-guides/joins-exact-relational.md) and cross joins are supported. For the SQL features Deephaven supports, see [Execute SQL queries in Deephaven](../../../how-to-guides/data-import-export/execute-sql-queries.md).

## Examples

The following example creates a [`TableSpec`](/core/javadoc/io/deephaven/qst/table/TableSpec.html) for a join of two tables and prints the same [Graphviz DOT](https://graphviz.org/doc/info/lang.html) representation that `dryRun` writes to the server log, using [`Graphviz.toDot`](/core/javadoc/io/deephaven/qst/table/Graphviz.html).

```groovy order=:log
import io.deephaven.engine.sql.Sql
import io.deephaven.qst.table.Graphviz

t1 = emptyTable(10).update("X = i", "Y = i * 2")
t2 = emptyTable(10).update("X = i + 1", "Y = i * 3")

tableSpec = Sql.dryRun("SELECT t1.X, t2.Y FROM t1 JOIN t2 ON t1.X = t2.X")

// Print the query plan in Graphviz DOT format
println Graphviz.toDot(tableSpec)
```

The query refers to `t1` and `t2` by their variable names. The example assigns them without `def` or a type, so they are in the [query scope](../../../how-to-guides/query-scope.md).

In the output, the `ticketTable` nodes are the placeholders described in [Returns](#returns), and the other nodes are the operations that the query applies to those tables.

## Related documentation

- [Execute SQL queries in Deephaven](../../../how-to-guides/data-import-export/execute-sql-queries.md)
- [Query scope](../../../how-to-guides/query-scope.md)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [`evaluate`](./evaluate.md)
- [`parseSql`](./parseSql.md)
- [`Sql.dryRun` Javadoc](/core/javadoc/io/deephaven/engine/sql/Sql.html#dryRun(java.lang.String))
- [`TableSpec` Javadoc](/core/javadoc/io/deephaven/qst/table/TableSpec.html)
- [`Graphviz` Javadoc](/core/javadoc/io/deephaven/qst/table/Graphviz.html)
- [`TicketTable` Javadoc](/core/javadoc/io/deephaven/qst/table/TicketTable.html)
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
