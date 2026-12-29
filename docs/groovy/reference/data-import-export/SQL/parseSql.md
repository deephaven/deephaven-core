---
title: parseSql
---

The [`SqlAdapter.parseSql`](/core/javadoc/io/deephaven/sql/SqlAdapter.html#parseSql(java.lang.String,io.deephaven.sql.Scope)) method parses a SQL query string into a [`TableSpec`](/core/javadoc/io/deephaven/qst/table/TableSpec.html), which describes the query's table operations without running them. The method takes an explicit [`Scope`](/core/javadoc/io/deephaven/sql/Scope.html), which serves as the catalog of tables the query can reference. This low-level API gives full control over the catalog. The higher-level [`Sql.evaluate`](./evaluate.md) and [`Sql.dryRun`](./dryRun.md) methods instead use the tables in the script session's [query scope](../../../how-to-guides/query-scope.md).

> [!NOTE]
> The `io.deephaven.sql` package that contains [`SqlAdapter`](/core/javadoc/io/deephaven/sql/SqlAdapter.html) is experimental and may change between releases.

## Syntax

```
SqlAdapter.parseSql(sql, scope)
```

## Parameters

<ParamTable>
<Param name="sql" type="String">

The SQL query string to parse.

</Param>
<Param name="scope" type="Scope">

The catalog of tables the query can reference. It must be a [`ScopeStaticImpl`](/core/javadoc/io/deephaven/sql/ScopeStaticImpl.html). Any other [`Scope`](/core/javadoc/io/deephaven/sql/Scope.html) makes `parseSql` throw an `IllegalArgumentException`. Build it with [`ScopeStaticImpl.builder`](/core/javadoc/io/deephaven/sql/ScopeStaticImpl.html#builder()), adding one [`TableInformation`](/core/javadoc/io/deephaven/sql/TableInformation.html) per table.

Each [`TableInformation`](/core/javadoc/io/deephaven/sql/TableInformation.html) holds a table's name, its column names and types, and a [`TableSpec`](/core/javadoc/io/deephaven/qst/table/TableSpec.html) that stands in for the table in the result. Each name:

- has exactly one part, such as `["t1"]`. Otherwise `parseSql` throws an `UnsupportedOperationException`.
- is unique within the [`Scope`](/core/javadoc/io/deephaven/sql/Scope.html). Otherwise `ScopeStaticImpl.builder().build()` throws an `IllegalArgumentException`.

</Param>
</ParamTable>

## Returns

A [`TableSpec`](/core/javadoc/io/deephaven/qst/table/TableSpec.html) object representing the parsed SQL query. It refers to the catalog's tables through the [`TableSpec`](/core/javadoc/io/deephaven/qst/table/TableSpec.html) placeholders in the [`Scope`](/core/javadoc/io/deephaven/sql/Scope.html). For example, [`Graphviz.toDot`](/core/javadoc/io/deephaven/qst/table/Graphviz.html) renders it as a query plan, as shown in [Examples](#examples).

The result is a plan, not a table. To run a SQL query, use [`Sql.evaluate`](./evaluate.md).

The [`TableSpec`](/core/javadoc/io/deephaven/qst/table/TableSpec.html) cannot be run directly when its placeholders are [`TicketTable`](/core/javadoc/io/deephaven/qst/table/TicketTable.html) objects, as in the example below:

- [`TableCreatorImpl.create`](/core/javadoc/io/deephaven/engine/table/impl/TableCreatorImpl.html#create(io.deephaven.qst.table.TableSpec)) throws an `UnsupportedOperationException`, because it cannot resolve a ticket ID to a table.
- Deephaven has no public [`TableCreator`](/core/javadoc/io/deephaven/qst/TableCreator.html) that maps the placeholders back to their tables. [`Sql.evaluate`](./evaluate.md) does that mapping internally.

## Examples

The following example builds a [`Scope`](/core/javadoc/io/deephaven/sql/Scope.html) that contains two tables, `t1` and `t2`, and parses a join query against it. A helper closure converts each table's definition into the [`TableHeader`](/core/javadoc/io/deephaven/qst/table/TableHeader.html) of column names and types that [`TableInformation`](/core/javadoc/io/deephaven/sql/TableInformation.html) requires. Each table's [`TableInformation`](/core/javadoc/io/deephaven/sql/TableInformation.html) uses a [`TicketTable`](/core/javadoc/io/deephaven/qst/table/TicketTable.html) as its placeholder.

```groovy order=:log
import io.deephaven.engine.table.Table
import io.deephaven.qst.column.header.ColumnHeader
import io.deephaven.qst.table.TableHeader
import io.deephaven.qst.type.Type
import io.deephaven.qst.table.TicketTable
import io.deephaven.sql.ScopeStaticImpl
import io.deephaven.sql.TableInformation
import io.deephaven.sql.SqlAdapter
import io.deephaven.qst.table.Graphviz

// Create tables
def t1 = emptyTable(10).update("X = i", "Y = i * 2")
def t2 = emptyTable(10).update("X = i + 1", "Y = i * 3")

// Helper to convert TableDefinition to TableHeader
def headerFrom = { Table t ->
    def builder = TableHeader.builder()
    for (cd in t.getDefinition().getColumns()) {
        builder.addHeaders(ColumnHeader.of(cd.getName(), Type.find(cd.getDataType(), cd.getComponentType())))
    }
    builder.build()
}

// Create TicketTable specs for catalog entries
def tt1 = TicketTable.of("sqlref/t1".getBytes("UTF-8"))
def tt2 = TicketTable.of("sqlref/t2".getBytes("UTF-8"))

// Build explicit Scope with table metadata
def scope = ScopeStaticImpl.builder()
    .addTables(TableInformation.of(["t1"], headerFrom(t1), tt1))
    .addTables(TableInformation.of(["t2"], headerFrom(t2), tt2))
    .build()

// Parse SQL with explicit scope
def tableSpec = SqlAdapter.parseSql("SELECT t1.X, t2.Y FROM t1 JOIN t2 ON t1.X = t2.X", scope)

// Print the parsed query plan in Graphviz DOT format
println Graphviz.toDot(tableSpec)
```

The output is the parsed query plan in [Graphviz DOT](https://graphviz.org/doc/info/lang.html) format. Each `ticketTable` node is a placeholder from the [`Scope`](/core/javadoc/io/deephaven/sql/Scope.html), and the `view` and `join` nodes are the operations that the query applies to those tables.

## Related documentation

- [Execute SQL queries in Deephaven](../../../how-to-guides/data-import-export/execute-sql-queries.md)
- [Query scope](../../../how-to-guides/query-scope.md)
- [`dryRun`](./dryRun.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`evaluate`](./evaluate.md)
- [`update`](../../table-operations/select/update.md)
- [`SqlAdapter.parseSql` Javadoc](/core/javadoc/io/deephaven/sql/SqlAdapter.html#parseSql(java.lang.String,io.deephaven.sql.Scope))
- [`Graphviz` Javadoc](/core/javadoc/io/deephaven/qst/table/Graphviz.html)
- [`Scope` Javadoc](/core/javadoc/io/deephaven/sql/Scope.html)
- [`ScopeStaticImpl` Javadoc](/core/javadoc/io/deephaven/sql/ScopeStaticImpl.html)
- [`TableCreator` Javadoc](/core/javadoc/io/deephaven/qst/TableCreator.html)
- [`TableCreatorImpl` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/TableCreatorImpl.html)
- [`TableHeader` Javadoc](/core/javadoc/io/deephaven/qst/table/TableHeader.html)
- [`TableInformation` Javadoc](/core/javadoc/io/deephaven/sql/TableInformation.html)
- [`TableSpec` Javadoc](/core/javadoc/io/deephaven/qst/table/TableSpec.html)
- [`TicketTable` Javadoc](/core/javadoc/io/deephaven/qst/table/TicketTable.html)
