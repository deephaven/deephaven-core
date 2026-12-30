---
title: evaluate
---

The `evaluate` method executes a SQL query and returns the result as a Deephaven table. Table names in the query refer to [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html) variables in the current [query scope](../../../how-to-guides/query-scope.md).

`evaluate` is a static method of the [`io.deephaven.engine.sql.Sql`](/core/javadoc/io/deephaven/engine/sql/Sql.html) class. Import the class with `import io.deephaven.engine.sql.Sql` to call it as `Sql.evaluate`.

> [!NOTE]
> SQL support for Deephaven tables is experimental. The [`Sql`](/core/javadoc/io/deephaven/engine/sql/Sql.html) class and the set of supported SQL features are subject to change.

> [!WARNING]
> Deephaven does not support every SQL feature. A query that uses an outer join (`LEFT`, `RIGHT`, or `FULL`) throws an `UnsupportedOperationException`. Other unsupported features can throw other exceptions. [Inner joins](../../../how-to-guides/joins-exact-relational.md) and cross joins are supported. For the other unsupported features, see [Execute SQL queries in Deephaven](../../../how-to-guides/data-import-export/execute-sql-queries.md).

## Syntax

```groovy syntax
Sql.evaluate(sql)
```

## Parameters

<ParamTable>
<Param name="sql" type="String">

The SQL query to evaluate.

</Param>
</ParamTable>

## Returns

A new [`Table`](/core/javadoc/io/deephaven/engine/table/Table.html) produced by applying the query's operations to the referenced tables. If any referenced table is ticking, the result is a ticking table that updates as the source tables change.

If the query cannot be parsed or planned — for example, because it refers to a table that is not in the query scope — `evaluate` throws an exception instead of returning a table.

## Examples

The following example joins two tables with a SQL query and returns the result as a Deephaven table.

```groovy order=t1,t2,result
import io.deephaven.engine.sql.Sql

t1 = emptyTable(10).update("X = i")
t2 = emptyTable(10).update("X = i + 5", "Y = i * 2")

result = Sql.evaluate("SELECT t1.X, t2.Y FROM t1 JOIN t2 ON t1.X = t2.X")
```

The query refers to `t1` and `t2` by their variable names. Because the script assigns them without `def` or a type, they are in the [query scope](../../../how-to-guides/query-scope.md).

The inner join keeps only the rows where `X` matches, so `result` contains `X` values 5 through 9, paired with `Y` values 0, 2, 4, 6, and 8 from `t2`.

## Related documentation

- [Execute SQL queries in Deephaven](../../../how-to-guides/data-import-export/execute-sql-queries.md)
- [Query scope](../../../how-to-guides/query-scope.md)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [`dryRun`](./dryRun.md)
- [`parseSql`](./parseSql.md)
- [`Sql.evaluate` Javadoc](/core/javadoc/io/deephaven/engine/sql/Sql.html#evaluate(java.lang.String))
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
