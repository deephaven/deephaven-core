---
title: hide
---

The `hide` method of [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html) [hides](../../../how-to-guides/user-interface/formatting-tables.md#hide-column) the specified columns by default. Users can still show hidden columns in the Deephaven web UI.

To apply the hints to a table, call [`build`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#build()) and pass the result to [`setLayoutHints`](./layout-hints.md).

## Syntax

```groovy syntax
LayoutHintBuilder.get().hide(cols...)
LayoutHintBuilder.get().hide(cols)
```

## Parameters

<ParamTable>
<Param name="cols" type="String...">

The columns to hide by default.

</Param>
<Param name="cols" type="Collection<String>">

The columns to hide by default.

</Param>
</ParamTable>

## Multiple calls

Repeated calls to `hide` behave as follows:

- Each call adds its columns to those from earlier calls.
- A call to `hide` with no columns clears any previously hidden columns.

## Returns

The same [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html), so callers can chain further layout-hint methods before calling [`build`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#build()).

## Examples

In the following example, the UI hides the column `Even` when it displays the `result` table.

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
        .hide("Even")
        .build()
)
```

`result` holds the same data as `source`, including `Even`. Only its layout hints differ, so the UI hides `Even` when it displays `result`.

## Related documentation

- [Use table tools in the UI](../../../how-to-guides/user-interface/formatting-tables.md)
- [`intCol`](../create/intCol.md)
- [`newTable`](../create/newTable.md)
- [`setLayoutHints`](./layout-hints.md)
- [`stringCol`](../create/stringCol.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html)
