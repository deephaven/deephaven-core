---
title: atBack
---

The `atBack` method of [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html) places the specified columns at the back of the table. Users cannot move these columns in the Deephaven web UI. Unlike [frozen columns](./freeze.md), they scroll horizontally with the rest of the table.

To apply the hints to a table, call [`build`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#build()) and pass the result to [`setLayoutHints`](./layout-hints.md).

## Syntax

```groovy syntax
LayoutHintBuilder.get().atBack(cols...)
LayoutHintBuilder.get().atBack(cols)
```

## Parameters

<ParamTable>
<Param name="cols" type="String...">

The columns to place at the back of the table.

</Param>
<Param name="cols" type="Collection<String>">

The columns to place at the back of the table.

</Param>
</ParamTable>

## Multiple calls

Repeated calls to `atBack` behave as follows:

- Each call adds its columns to the builder's list of back columns, after the columns from earlier calls. The UI places the first column in that list last, the second column just before it, and so on, so `atBack("X", "Y")` displays the columns in the order `Y`, `X`. Naming a column that is already in the list does not change its place in the list.
- A call to `atBack` with no columns clears any previously set back columns.
- A call that names a column already at the front moves that column to the back, because a column cannot be at both. A later call to [`atFront`](./atFront.md) for that column moves it to the front again.

## Returns

The same [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html), so callers can chain further layout-hint methods before calling [`build`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#build()).

## Examples

In the following example, the UI displays the column `Even` as the last column of the `result` table, after `Odd`.

```groovy test-set=1 order=source,result default=result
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
        .atBack("Even")
        .build()
)
```

`result` holds the same data as `source`. Only its layout hints differ, so `Even` appears last only when the UI displays `result`.

In the following example, we reuse `source` from the previous example. [`atFront`](./atFront.md) places `Even` at the front, and then `atBack` moves it to the back. The UI displays `B` and then `Even` as the last two columns, because it reverses the order of the back columns.

```groovy test-set=1 order=resultMoved default=resultMoved
import io.deephaven.engine.util.LayoutHintBuilder

resultMoved = source.setLayoutHints(
    LayoutHintBuilder.get()
        .atFront("Even")
        .atBack("Even", "B")
        .build()
)
```

## Related documentation

- [Use table tools in the UI](../../../how-to-guides/user-interface/formatting-tables.md)
- [`atFront`](./atFront.md)
- [`freeze`](./freeze.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`setLayoutHints`](./layout-hints.md)
- [`stringCol`](../create/stringCol.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html)
