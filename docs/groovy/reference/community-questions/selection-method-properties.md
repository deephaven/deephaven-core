---
title: How efficient are my table selection operations?
---

_How much memory do my [`select`](../table-operations/select/select.md) and [`update`](../table-operations/select/update.md) operations waste? Are they efficient?_

[`select`](../table-operations/select/select.md) and [`update`](../table-operations/select/update.md) create in-memory columns of data. [`view`](../table-operations/select/view.md) and [`updateView`](../table-operations/select/update-view.md) do not store results, and [`lazyUpdate`](../table-operations/select/lazy-update.md), by default, stores a cache of results keyed by input values.

Deephaven recommends using [`select`](../table-operations/select/select.md) and [`update`](../table-operations/select/update.md) when calculations are expensive, or the results are needed for multiple downstream operations. These methods can cause issues when data gets sufficiently large, as they can consume a lot of memory.

Run the following Groovy script in the console to estimate how tightly each table's row keys are packed into the blocks its in-memory columns use. The score shows how compact the row keys are, not how much memory the table uses: a filtered table such as one created with [`where`](../table-operations/filter/where.md) shares its parent's columns, so those columns can hold blocks for rows the filter removed.

## What the script measures

The script checks columns backed by a [`SparseArrayColumnSource`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/sources/SparseArrayColumnSource.html) or, for `Instant` and other time columns, a [`NanosBasedTimeSparseArraySource`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/sources/NanosBasedTimeSparseArraySource.html). Both store data in blocks of 1,024 consecutive row keys. Columns that [`select`](../table-operations/select/select.md) or [`update`](../table-operations/select/update.md) compute on a refreshing table, or on a static table that isn't flat, typically use these column sources. On a static flat table, `select` and `update` use flat arrays instead, so the script skips those tables. The script also skips tables that have no sparse-backed columns and tables with an empty row set.

The script computes three values for each table:

- **Ideal blocks**: the fewest blocks the table's rows could fit in.
- **Actual blocks**: the number of blocks the table's row keys actually occupy.
- **Efficiency**: ideal blocks divided by actual blocks, as a percentage. An efficiency of 100% means the table's row keys are packed into the fewest possible blocks.

## Example setup

First, create a table with [`SparseArrayColumnSource`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/sources/SparseArrayColumnSource.html) columns so the script has something to measure:

```groovy ticking-table order=null
t1 = timeTable("PT1s").update("X = randomDouble(-1, 1)").where("X > -0.75")
```

## Diagnostic script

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

    long idealBlocks = (rowSet.size() + 1023) / 1024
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

Once `t1` has accumulated some rows, running the script prints output like:

```text
t1: ideal blocks=1, actual blocks=1, efficiency=100.0%
[[t1, 100.0]]
```

> [!TIP]
> Perfect efficiency is not always possible, especially with complex or refreshing tables. Aim for higher efficiency, but don't worry if you can't reach 100% in every case.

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
