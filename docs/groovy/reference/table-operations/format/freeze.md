---
title: freeze
---

The `freeze` method of [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html) [freezes](../../../how-to-guides/user-interface/formatting-tables.md#freeze-column) the specified columns at the front of the table. Frozen columns stay visible when the table scrolls horizontally, and users cannot move them in the Deephaven web UI. Columns placed with [`atFront`](./atFront.md) appear after the frozen columns.

To apply the hints to a table, call [`build`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#build()) and pass the result to [`setLayoutHints`](./layout-hints.md).

## Syntax

```groovy syntax
LayoutHintBuilder.get().freeze(cols...)
LayoutHintBuilder.get().freeze(cols)
```

## Parameters

<ParamTable>
<Param name="cols" type="String...">

The columns to freeze at the front of the table.

</Param>
<Param name="cols" type="Collection<String>">

The columns to freeze at the front of the table.

</Param>
</ParamTable>

## Multiple calls

Repeated calls to `freeze` behave as follows:

- Each call adds its columns after those from earlier calls.
- A call to `freeze` with no columns clears any previously frozen columns.

## Returns

The same [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html), so callers can chain further layout-hint methods before calling [`build`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#build()).

## Examples

In the following example, the UI displays the column `Even` as a frozen column at the front of the `result` table.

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
        .freeze("Even")
        .build()
)
```

`result` holds the same data as `source`. Only its layout hints differ. When the UI displays `result`, `Even` is the first column, and it stays visible when the table scrolls horizontally.

## Related documentation

- [Use table tools in the UI](../../../how-to-guides/user-interface/formatting-tables.md)
- [`atFront`](./atFront.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`setLayoutHints`](./layout-hints.md)
- [`stringCol`](../create/stringCol.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html)
