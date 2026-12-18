---
title: atFront
---

The `atFront` method of [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html) places the specified columns at the front of the table, in the order given, after any [frozen columns](./freeze.md). Users cannot move these columns in the Deephaven web UI. Unlike [frozen columns](./freeze.md), they scroll horizontally with the rest of the table.

To apply the hints to a table, call [`build`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#build()) and pass the result to [`setLayoutHints`](./layout-hints.md).

## Syntax

```groovy syntax
LayoutHintBuilder.get().atFront(cols...)
LayoutHintBuilder.get().atFront(cols)
```

## Parameters

<ParamTable>
<Param name="cols" type="String...">

The columns to place at the front of the table, in the order given.

</Param>
<Param name="cols" type="Collection<String>">

The columns to place at the front of the table, in the order given.

</Param>
</ParamTable>

## Multiple calls

Repeated calls to `atFront` behave as follows:

- Each call adds its columns to the builder's list of front columns, after the columns from earlier calls. Naming a column that is already in the list does not change its place in the list.
- A call to `atFront` with no columns clears any previously set front columns.
- A call that names a column already at the back moves that column to the front, because a column cannot be at both. A later call to [`atBack`](./atBack.md) for that column moves it to the back again.

## Returns

The same [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html), so callers can chain further layout-hint methods before calling [`build`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#build()).

## Examples

In the following example, the UI displays the column `Odd` at the front of the `result` table.

```groovy order=source,result default=result
import io.deephaven.engine.util.LayoutHintBuilder

source = newTable(
    stringCol("A", "A", "a"),
    stringCol("B", "B", "b"),
    stringCol("C", "C", "c"),
    stringCol("D", "D", "d"),
    stringCol("E", "E", "e"),
    stringCol("Y", "Y", "y"),
    intCol("Even", 2, 4),
    intCol("Odd", 1, 3)
)

result = source.setLayoutHints(
    LayoutHintBuilder.get()
        .atFront("Odd")
        .build()
)
```

In `source`, `Odd` is the last column. In `result`, it is the first column, and the other columns keep their order.

## Related documentation

- [Use table tools in the UI](../../../how-to-guides/user-interface/formatting-tables.md)
- [`atBack`](./atBack.md)
- [`freeze`](./freeze.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`setLayoutHints`](./layout-hints.md)
- [`stringCol`](../create/stringCol.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html)
