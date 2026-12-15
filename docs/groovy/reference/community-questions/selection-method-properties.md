---
title: How efficient are my table selection operations?
---

_How much memory do my [`select`](../table-operations/select/select.md) and [`update`](../table-operations/select/update.md) operations waste? Are they efficient?_

[`select`](../table-operations/select/select.md) and [`update`](../table-operations/select/update.md) create in-memory columns of data. [`view`](../table-operations/select/view.md) and [`updateView`](../table-operations/select/update-view.md) do not store results, and [`lazyUpdate`](../table-operations/select/lazy-update.md), by default, stores a cache of results keyed by input values.

Deephaven recommends using [`select`](../table-operations/select/select.md) and [`update`](../table-operations/select/update.md) when calculations are expensive, or the results are needed for multiple downstream operations. These methods can cause issues when data gets sufficiently large, as they can consume a lot of memory.

The script below estimates how efficiently those in-memory columns use their storage.

## What the script measures

The script reports how tightly each table's row keys are packed into the blocks its in-memory columns use. It divides the row-key space into blocks of 1,024 keys that start at multiples of 1,024, so keys 1023 and 1024 fall in different blocks. **Ideal blocks** is the fewest blocks the rows could fit in, **actual blocks** is the number they occupy, and **efficiency** is ideal divided by actual as a percentage. An efficiency of 100% means the rows occupy the fewest blocks possible, not that every key in those blocks is used.

The score reflects row-key packing, not total memory use. The script reads only the table's own row keys. A table created with [`where`](../table-operations/filter/where.md) keeps its parent's row keys, so depending on which rows the filter removes, its score can be lower than, the same as, or higher than its parent's. The filtered table also shares its parent's column sources, and the memory those use for the removed rows is not part of the score.

> [!TIP]
> Perfect efficiency is not always possible, especially with complex or refreshing tables. Aim for higher efficiency, but don't worry if you can't reach 100% in every case.

## Which tables appear

The script reports a table only if at least one of its columns is backed by a [`SparseArrayColumnSource`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/sources/SparseArrayColumnSource.html) or, for `Instant` and other time columns, a [`NanosBasedTimeSparseArraySource`](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/sources/NanosBasedTimeSparseArraySource.html). That includes columns [`update`](../table-operations/select/update.md) carries over unchanged from the parent table. Whether new columns use these sources depends on how [`select`](../table-operations/select/select.md) or [`update`](../table-operations/select/update.md) stored the result. A flat table is one whose row keys run from 0 to its size minus 1 with no gaps (see [`isFlat`](../table-operations/metadata/isFlat.md)).

- On a static flat table, [`select`](../table-operations/select/select.md) and [`update`](../table-operations/select/update.md) write their new columns as flat arrays.
- On a static table that isn't flat, [`select`](../table-operations/select/select.md) usually gives the result flat row keys and writes flat arrays. When the sparse layout's memory overhead is small, it keeps the parent's row keys instead if it carries over an in-memory column unchanged or uses a constant-offset array access such as `X_[ii - 1]`. Its other new columns then use these sources.
- On a static table that isn't flat and has columns, [`update`](../table-operations/select/update.md) keeps the parent's row keys. Its new columns use these sources, unless the sparse layout's memory overhead is too large, in which case it stores them through a [row redirection](../../conceptual/query-table-configuration.md#redirection).
- On a refreshing table, [`select`](../table-operations/select/select.md) and [`update`](../table-operations/select/update.md) typically use these sources.

When a result is stored through a row redirection, its columns are wrappers around these sources, and the script does not count them. Tables with no sparse-backed columns or an empty row set are skipped.

## Run the script

To try it, first create a refreshing table with sparse-backed columns:

```groovy ticking-table order=null
t1 = timeTable("PT1s").update("X = randomDouble(-1, 1)").where("X > -0.75")
```

Once `t1` has accumulated some rows, run the following Groovy script in the console:

```groovy skip-test
import io.deephaven.engine.table.impl.sources.SparseArrayColumnSource
import io.deephaven.engine.table.impl.sources.NanosBasedTimeSparseArraySource

def checkEfficiency = { varName, table ->
    def hasSparse = table.getColumnSources().any { it instanceof SparseArrayColumnSource || it instanceof NanosBasedTimeSparseArraySource }
    if (!hasSparse) return null

    def rowSet = table.getRowSet()
    if (rowSet.isEmpty()) return null

    long actualBlocks = 0
    long lastBlock = -1
    rowSet.forAllRowKeyRanges({ start, end ->
        long firstBlock = start >> 10
        actualBlocks += (end >> 10) - firstBlock + 1
        if (firstBlock == lastBlock) actualBlocks--
        lastBlock = end >> 10
    })

    long idealBlocks = (rowSet.size() + 1023).intdiv(1024)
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

For `t1`, the script prints output like:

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
- [`timeTable`](../table-operations/create/timeTable.md)
- [`where`](../table-operations/filter/where.md)
- [`randomDouble` Javadoc](https://deephaven.io/core/javadoc/io/deephaven/function/Random.html#randomDouble(double,double))
- [`SparseArrayColumnSource` Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/sources/SparseArrayColumnSource.html)
- [`NanosBasedTimeSparseArraySource` Javadoc](https://deephaven.io/core/javadoc/io/deephaven/engine/table/impl/sources/NanosBasedTimeSparseArraySource.html)
