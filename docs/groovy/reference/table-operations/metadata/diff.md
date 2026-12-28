---
title: diff
---

The static [`TableTools`](/core/javadoc/io/deephaven/engine/util/TableTools.html) method `diff`, which Groovy sessions import by default, returns the differences between two provided tables as a string. If the two tables are the same, the method returns an empty string.

This method first compares the sizes of the two tables, then their schemas: the number of columns, column names, column types, and column order. It then compares the data of every column that exists in both tables with the same type, column by column (not row by row), and records only the first difference in each column.

Every difference the method records counts toward `maxDiffLines`, whether the difference is in size, schema, or data. The method stops once it reaches `maxDiffLines` differences.

Floating-point arithmetic rounds, so exact comparison can report insignificant differences. To compare floating-point columns within a tolerance, add `DoublesExact` (and optionally `DoubleFraction`) to `itemsToSkip`, as described in [Parameters](#parameters).

## Syntax

```groovy syntax
diff(actualResult, expectedResult, maxDiffLines)
diff(actualResult, expectedResult, maxDiffLines, itemsToSkip)
```

## Parameters

<ParamTable>
<Param name="actualResult" type="Table">

The table to compare.

</Param>
<Param name="expectedResult" type="Table">

The table to compare `actualResult` against. The method reports differences relative to `expectedResult`, which it treats as the expected table.

</Param>
<Param name="maxDiffLines" type="long">

The number of differences after which the comparison stops. Pass a value greater than 0. `diff` does not check the value, and with 0 or less it can return an empty string even when the tables differ. A column that is both in the wrong position and of a different type adds two differences at once, so the result can have one line more than `maxDiffLines`.

</Param>
<Param name="itemsToSkip" type="EnumSet<TableDiff.DiffItems>" optional>

The set of checks to skip, as an `EnumSet` of [`TableDiff.DiffItems`](/core/javadoc/io/deephaven/engine/util/TableDiff.DiffItems.html) constants:

- `ColumnsOrder`: `diff` does not report columns that exist in both tables but at different indexes. Without it, one missing or extra column can make every later column count as out of position.
- `DoublesExact`: `diff` does not report `double` and `float` values whose absolute difference is at most 0.0001 (`double`) or 0.005 (`float`).
- `DoubleFraction`: Requires `DoublesExact`. With both set, `diff` replaces the absolute test with a relative one and does not report `double` and `float` values whose relative difference is at most 0.0001 (`double`) or 0.005 (`float`). The relative difference is the absolute difference divided by the smaller absolute value of the two numbers.

</Param>
</ParamTable>

## Returns

The differences between `actualResult` and `expectedResult` as a string, or an empty string if the method finds no differences. Each difference is on its own line and ends with a newline:

- A size or schema difference is described in words, for example `Expected column C is found but not on expected position (1)`.
- A data difference names the column and the zero-based row position of its first difference, followed by `encountered <actualResult value> expected <expectedResult value>`.
- For a `float` or `double` column, a data difference also ends with `(difference = <absolute difference>)`, unless either value is NaN or null.

## Examples

The following example uses `diff` to compare two tables whose `B` and `C` columns differ on alternating rows.

```groovy order=:log
t1 = emptyTable(10).update("A = i", "B = i", "C = i")
t2 = emptyTable(10).update("A = i", "B = i % 2 == 0 ? i : i + 1", "C = i % 2 == 0 ? i + 1 : i")

d = diff(t1, t2, 10).split("\n")

println d
```

The two tables have the same schema, so the only differences are in the data: column `B` first differs at row 1, and column `C` first differs at row 0. Column `A` is identical in both tables.

The following example compares two tables that are identical except that `t2` swaps columns `B` and `C`. By default, the result reports the two columns that are not in their expected positions. Passing `ColumnsOrder` in `itemsToSkip` tells `diff` to ignore column order, so the result is an empty string.

```groovy order=:log
import io.deephaven.engine.util.TableDiff

t1 = emptyTable(10).update("A = i", "B = i", "C = i")
t2 = emptyTable(10).update("A = i", "C = i", "B = i")

println "Column order matters:\n" + diff(t1, t2, 10)
println "Column order ignored:\n" + diff(t1, t2, 10, EnumSet.of(TableDiff.DiffItems.ColumnsOrder))
```

The following example compares a table of `double` values with two tables that differ from it slightly. Every value in `t2` differs from `t1` by 0.00001, which is within the absolute threshold of 0.0001. Every value in `t3` is 0.005% larger than the matching value in `t1`. That relative difference of 0.00005 is within the relative threshold of 0.0001, but the absolute differences (0.05 and more) are not within the absolute threshold.

```groovy order=:log
import io.deephaven.engine.util.TableDiff

t1 = emptyTable(5).update("X = (i + 1) * 1000.0")
t2 = emptyTable(5).update("X = (i + 1) * 1000.0 + 0.00001")
t3 = emptyTable(5).update("X = (i + 1) * 1000.05")

absoluteItems = EnumSet.of(TableDiff.DiffItems.DoublesExact)
relativeItems = EnumSet.of(TableDiff.DiffItems.DoublesExact, TableDiff.DiffItems.DoubleFraction)

println "t2, exact: " + diff(t1, t2, 1)
println "t2, absolute: " + diff(t1, t2, 1, absoluteItems)
println "t3, absolute: " + diff(t1, t3, 1, absoluteItems)
println "t3, relative: " + diff(t1, t3, 1, relativeItems)
```

## Related documentation

- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#emptytable)
- [Access table metadata](../../../how-to-guides/metadata.md#diff)
- [`emptyTable`](../create/emptyTable.md)
- [`diff(Table, Table, long)` Javadoc](/core/javadoc/io/deephaven/engine/util/TableTools.html#diff(io.deephaven.engine.table.Table,io.deephaven.engine.table.Table,long))
- [`diff(Table, Table, long, EnumSet)` Javadoc](/core/javadoc/io/deephaven/engine/util/TableTools.html#diff(io.deephaven.engine.table.Table,io.deephaven.engine.table.Table,long,java.util.EnumSet))
- [`diffPair` Javadoc](/core/javadoc/io/deephaven/engine/util/TableTools.html#diffPair(io.deephaven.engine.table.Table,io.deephaven.engine.table.Table,long,java.util.EnumSet))
- [`TableDiff.DiffItems` Javadoc](/core/javadoc/io/deephaven/engine/util/TableDiff.DiffItems.html)
