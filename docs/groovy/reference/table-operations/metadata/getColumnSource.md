---
title: getColumnSource
---

The `getColumnSource` method returns a [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html) that provides access to a column's data by **row key**. A row key is the internal identifier the engine assigns to a row. It can differ from the row's positional index.

The overloads that take `clazz` or a `columnDefinition` also check that the column's data type can be cast to a target type, and throw a `ClassCastException` when it cannot. The single-argument overload performs no type check.

For access by positional index, use [`ColumnVectors`](/core/javadoc/io/deephaven/engine/table/vectors/ColumnVectors.html) instead. To loop over every value in a column, use [`columnIterator`](../../../how-to-guides/extract-table-value.md#iterate-over-a-column).

## Syntax

```groovy syntax
table.getColumnSource(sourceName)
table.getColumnSource(sourceName, clazz)
table.getColumnSource(sourceName, clazz, componentType)
table.getColumnSource(columnDefinition)
```

## Parameters

<ParamTable>
<Param name="sourceName" type="String">

The name of the column. If the table has no column with this name, the method throws a [`NoSuchColumnException`](/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html).

</Param>
<Param name="clazz" type="Class<? extends T>">

The target data type to cast the [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html) to. If the column's data type cannot be assigned to `clazz`, the method throws a `ClassCastException`. For a primitive column, pass the primitive class (for example, `int.class`), not its boxed class (`Integer.class`).

</Param>
<Param name="componentType" type="Class<?>">

The target component type, used for array or vector columns. Pass `null` for columns that have no component type. If the column has a component type, pass a type it can be assigned to. Passing `null` for an array or vector column, or a non-null value for a column without a component type, throws a `ClassCastException`.

</Param>
<Param name="columnDefinition" type="ColumnDefinition<? extends T>">

A [`ColumnDefinition`](/core/javadoc/io/deephaven/engine/table/ColumnDefinition.html). The method casts the [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html) to the definition's data type and component type, and uses the definition's name as the column name.

</Param>
</ParamTable>

## Returns

A [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html) for the requested column. The overloads that take `clazz` or a `columnDefinition` return a [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html) typed to the target type. The single-argument overload returns an unchecked [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html).

> [!IMPORTANT]
> [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html) methods such as `get(rowKey)` take **row keys**, not positional indices. Row keys can differ from positions, for example in filtered tables and in tables whose rows are added, removed, or shifted, so a row key of `2` is not necessarily the third row.
>
> Do not construct row keys. Get them from a [`TableUpdate`](/core/javadoc/io/deephaven/engine/table/TableUpdate.html) or from the table's [`RowSet`](/core/javadoc/io/deephaven/engine/rowset/RowSet.html) via [`getRowSet`](/core/javadoc/io/deephaven/engine/table/Table.html#getRowSet()). For how row keys and positions change as a table updates, see the [row keys and positional indices FAQ](../../community-questions/shifts.md).

> [!NOTE]
> For a refreshing table, `get` returns the current value. Inside a listener, use `getPrev(rowKey)` to read a row's value from before the current update cycle — for example, to read the values of removed rows.

## Examples

The following example retrieves a [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html) with the single-argument overload and prints the column's data type and the value at the table's first row key:

```groovy order=:log
result = newTable(intCol("Integers", 1, 2, 3, 4, 5))

columnSource = result.getColumnSource("Integers")
println columnSource.getType()
println columnSource.getInt(result.getRowSet().firstRowKey())
```

A [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html) is most useful in code that works with row keys directly, such as a [table listener](../../../how-to-guides/table-listeners-groovy.md). A listener's `onUpdate` method receives a [`TableUpdate`](/core/javadoc/io/deephaven/engine/table/TableUpdate.html) that describes changed rows by row key, and a [`ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html) resolves those row keys to values.

The following example listens for rows added to a ticking table and reads each new row through two column sources: one retrieved with the `clazz` overload, and one with the `columnDefinition` overload. Both overloads check the column's type when the column source is retrieved, so a type mismatch fails immediately with a `ClassCastException`. The script retrieves both column sources once, before it creates the listener.

```groovy ticking-table order=null reset
import io.deephaven.engine.table.TableUpdate
import io.deephaven.engine.table.impl.InstrumentedTableUpdateListenerAdapter
import io.deephaven.engine.rowset.RowSet
import java.time.Instant

t1 = timeTable("PT1S").update("X = 100 + i").tail(5)

// Cast to a target type by class
def tsSource = t1.getColumnSource("Timestamp", Instant.class)

// Cast using a ColumnDefinition from the table's definition
def xDef = t1.getDefinition().getColumn("X")
def xSource = t1.getColumnSource(xDef)

h1 = new InstrumentedTableUpdateListenerAdapter(t1, false) {
    @Override
    public void onUpdate(TableUpdate upstream) {
        // The TableUpdate provides the row keys of the added rows
        RowSet.Iterator iter = upstream.added().iterator()
        while (iter.hasNext()) {
            long rowKey = iter.next()
            Instant ts = tsSource.get(rowKey)
            int x = xSource.getInt(rowKey)
            println "Added row: Timestamp=${ts}, X=${x}"
        }
    }
}

t1.addUpdateListener(h1)
```

## Related documentation

- [Extract table values](../../../how-to-guides/extract-table-value.md)
- [Table listeners](../../../how-to-guides/table-listeners-groovy.md)
- [Row keys and positional indices FAQ](../../community-questions/shifts.md)
- [`getDefinition`](./getDefinition.md)
- [`newTable`](../create/newTable.md)
- [`tail`](../filter/tail.md)
- [`timeTable`](../create/timeTable.md)
- [`update`](../select/update.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#getColumnSource(java.lang.String))
- [`getColumnSource(ColumnDefinition)` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html#getColumnSource(io.deephaven.engine.table.ColumnDefinition))
- [`ColumnDefinition` Javadoc](/core/javadoc/io/deephaven/engine/table/ColumnDefinition.html)
- [`ColumnSource` Javadoc](/core/javadoc/io/deephaven/engine/table/ColumnSource.html)
- [`ColumnVectors` Javadoc](/core/javadoc/io/deephaven/engine/table/vectors/ColumnVectors.html)
- [`NoSuchColumnException` Javadoc](/core/javadoc/io/deephaven/engine/table/impl/NoSuchColumnException.html)
- [`RowSet` Javadoc](/core/javadoc/io/deephaven/engine/rowset/RowSet.html)
- [`TableUpdate` Javadoc](/core/javadoc/io/deephaven/engine/table/TableUpdate.html)
