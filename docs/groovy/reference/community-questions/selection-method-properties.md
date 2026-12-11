---
title: How efficient are my table selection operations?
---

_How much memory do my [`select`](../table-operations/select/select.md) and [`update`](../table-operations/select/update.md) operations waste? Are they efficient?_

[`select`](../table-operations/select/select.md) and [`update`](../table-operations/select/update.md) create in-memory columns of data. [`view`](../table-operations/select/view.md) and [`updateView`](../table-operations/select/update-view.md) do not store results, and [`lazyUpdate`](../table-operations/select/lazy-update.md), by default, stores a cache of results keyed by input values.

Deephaven recommends using [`select`](../table-operations/select/select.md) and [`update`](../table-operations/select/update.md) when calculations are expensive, or the results are needed for multiple downstream operations. These methods can cause issues when data gets sufficiently large, as they can consume a lot of memory.

Run the following Groovy script in the console to estimate how tightly each table's row keys are packed into the blocks its in-memory columns use.

```groovy skip-test
import it.unimi.dsi.fastutil.longs.LongOpenHashSet
import io.deephaven.engine.table.impl.sources.SparseArrayColumnSource
import io.deephaven.engine.table.impl.sources.NanosBasedTimeSparseArraySource

checkEfficiency = { varName, table ->
    def hasSparse = table.getColumnSources().any { it instanceof SparseArrayColumnSource || it instanceof NanosBasedTimeSparseArraySource }
    if (!hasSparse) return null

    def rowSet = table.getRowSet()
    if (rowSet.isEmpty()) return null

    def blockSet = new LongOpenHashSet()
    rowSet.forAllRowKeys({ rowKey -> blockSet.add(rowKey >> 10) })

    long idealBlocks = (rowSet.size() + 1023).intdiv(1024)
    long actualBlocks = blockSet.size()
    double efficiency = ((double) idealBlocks / actualBlocks) * 100

    println varName + ": ideal blocks=" + idealBlocks + ", actual blocks=" + actualBlocks + ", efficiency=" + efficiency + "%"
    return [varName, efficiency]
}

def resultList = []
new HashMap(getBinding().getVariables()).each { name, value ->
    if (value instanceof Table) {
        def result = checkEfficiency(name, value)
        if (result != null) resultList.add(result)
    }
}
resultList.sort { e1, e2 -> Double.compare(e2[1], e1[1]) }
println resultList
```

## How to read the result

The script divides each table's row keys into blocks of 1,024. **Ideal blocks** is the fewest blocks the rows could fit in, **actual blocks** is the number they occupy, and **efficiency** is ideal divided by actual as a percentage. An efficiency of 100% means the row keys are packed as tightly as possible.

The score reflects row-key packing, not total memory use. The script reads only the table's own row keys. A table created with [`where`](../table-operations/filter/where.md) keeps its parent's row keys, so the rows the filter removed leave gaps and lower its score. The filtered table also shares its parent's column sources, and the memory those use for the removed rows is not part of the score.

> [!TIP]
> Perfect efficiency is not always possible, especially with complex or refreshing tables. Aim for higher efficiency, but don't worry if you can't reach 100% in every case.

## Which tables appear

The script checks only columns backed by a [`SparseArrayColumnSource`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/sources/SparseArrayColumnSource.html) or, for `Instant` and other time columns, a [`NanosBasedTimeSparseArraySource`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/sources/NanosBasedTimeSparseArraySource.html). Whether a table's columns use these sources depends on how [`select`](../table-operations/select/select.md) or [`update`](../table-operations/select/update.md) stored the result. On a static table, `select` writes flat arrays and gives the result flat row keys, and `update` writes flat arrays when the table is already flat, so the script skips those tables. Other results, such as most results on refreshing tables, typically use these sources. When the engine stores a result through a row redirection instead, its columns are wrappers around these sources, and the script skips them too. Tables with no sparse-backed columns or an empty row set are also skipped.

## Example

To try the script, create a refreshing table with sparse-backed columns:

```groovy ticking-table order=null
t1 = timeTable("PT1s").update("X = randomDouble(-1, 1)").where("X > -0.75")
```

Once `t1` has accumulated some rows, running the script prints output like:

```text
t1: ideal blocks=1, actual blocks=1, efficiency=100.0%
[[t1, 100.0]]
```

## Related documentation

- [Select, view, and update data](../../how-to-guides/use-select-view-update.md)
- [`select`](../table-operations/select/select.md)
- [`update`](../table-operations/select/update.md)
- [`view`](../table-operations/select/view.md)
- [`updateView`](../table-operations/select/update-view.md)
- [`lazyUpdate`](../table-operations/select/lazy-update.md)
- [`isFlat`](../table-operations/metadata/isFlat.md)
- [`SparseArrayColumnSource` Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/sources/SparseArrayColumnSource.html)
- [`NanosBasedTimeSparseArraySource` Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/sources/NanosBasedTimeSparseArraySource.html)
