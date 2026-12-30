---
title: setLayoutHints
---

The `setLayoutHints` method creates a new table with information about how the UI should lay out the table.

## Syntax

```groovy syntax
table.setLayoutHints(hints)
```

## Parameters

<ParamTable>
<Param name="hints" type="String">

A string of layout hints. To create it, start a builder with [`LayoutHintBuilder.get`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#get()), chain builder methods, and finish with [`build`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#build()). The builder methods include:

- [`freeze`](./freeze.md)
- [`atFront`](./atFront.md)
- [`atBack`](./atBack.md)
- [`hide`](./hide.md)
- [`columnGroup`](./columnGroup.md)
- [`setSearchBarAccess`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#setSearchBarAccess(io.deephaven.engine.util.LayoutHintBuilder.SearchDisplayModes))

The UI displays the columns passed to [`atBack`](./atBack.md) in reverse order: the first column in the list is the last column of the table, the second is just before it, and so on.

Each group name passed to [`columnGroup`](./columnGroup.md) must not match a column in the table. Each child of a group must be a column in the table or the name of another group in the same layout hints, and can belong to only one group.

[`setSearchBarAccess`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#setSearchBarAccess(io.deephaven.engine.util.LayoutHintBuilder.SearchDisplayModes)) sets whether users can open the table's [search bar](../../../how-to-guides/user-interface/filters.md#search-bar). It takes a [`LayoutHintBuilder.SearchDisplayModes`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.SearchDisplayModes.html) value:

- [`LayoutHintBuilder.SearchDisplayModes.Show`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.SearchDisplayModes.html#Show): The **Search Bar** option is available in the **Table Options** menu, regardless of user or system settings.
- [`LayoutHintBuilder.SearchDisplayModes.Hide`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.SearchDisplayModes.html#Hide): The **Search Bar** option is not available, regardless of user or system settings.
- [`LayoutHintBuilder.SearchDisplayModes.Default`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.SearchDisplayModes.html#Default): User and system settings decide whether the option is available.

For the builder methods not listed here, see the [`LayoutHintBuilder` Javadoc](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html).

</Param>
</ParamTable>

Column names are not checked against the table when the hints are set. The web UI reports an error when it displays the table if a name passed to [`freeze`](./freeze.md), [`atFront`](./atFront.md), or [`atBack`](./atBack.md) does not match a column, or if a child passed to [`columnGroup`](./columnGroup.md) matches neither a column nor another group. The web UI ignores a name passed to [`hide`](./hide.md) that does not match a column.

## Returns

A new table with layout instructions for the UI. Each call replaces any layout hints the table already has. To combine hints, set them all on one [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html).

## Examples

The following example calls each of these [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html) methods:

- [`freeze`](./freeze.md) [freezes](../../../how-to-guides/user-interface/formatting-tables.md#freeze-column) column `Even` at the front of the table.
- [`atFront`](./atFront.md) moves `Odd` to the front.
- [`atBack`](./atBack.md) moves `B` to the back.
- [`hide`](./hide.md) [hides](../../../how-to-guides/user-interface/formatting-tables.md#hide-column) `C`.
- [`columnGroup`](./columnGroup.md) puts `A` and `E` in a [column group](../../../how-to-guides/user-interface/formatting-tables.md#group-columns) named `Vowels`, colored with the [named color](./named-colors.md) `RED`.
- [`setSearchBarAccess`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#setSearchBarAccess(io.deephaven.engine.util.LayoutHintBuilder.SearchDisplayModes)) makes the [search bar](../../../how-to-guides/user-interface/filters.md#search-bar) available in the **Table Options** menu.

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
        .atFront("Odd")
        .atBack("B")
        .hide("C")
        .columnGroup("Vowels", ["A", "E"], "RED")
        .setSearchBarAccess(LayoutHintBuilder.SearchDisplayModes.Show)
        .build()
)
```

`result` holds the same data as `source`. Only its layout hints differ, so the changes appear when the UI displays `result`.

## Related documentation

- [Use table tools in the UI](../../../how-to-guides/user-interface/formatting-tables.md)
- [Filter without writing queries](../../../how-to-guides/user-interface/filters.md)
- [`newTable`](../create/newTable.md)
- [`stringCol`](../create/stringCol.md)
- [`intCol`](../create/intCol.md)
- [`freeze`](./freeze.md)
- [`atFront`](./atFront.md)
- [`atBack`](./atBack.md)
- [`hide`](./hide.md)
- [`columnGroup`](./columnGroup.md)
- [Named colors](./named-colors.md)
- [`setLayoutHints` Javadoc](/core/javadoc/io/deephaven/engine/table/GridAttributes.html#setLayoutHints(java.lang.String))
- [`LayoutHintBuilder` Javadoc](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html)
- [`LayoutHintBuilder.SearchDisplayModes` Javadoc](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.SearchDisplayModes.html)
