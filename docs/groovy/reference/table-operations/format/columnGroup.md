---
title: columnGroup
---

The `columnGroup` method of [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html) adds a [column group](../../../how-to-guides/user-interface/formatting-tables.md#group-columns) to a set of [layout hints](./layout-hints.md). The Deephaven web UI places each group's child columns next to each other. To apply a group:

1. Start a builder with [`LayoutHintBuilder.get`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#get()).
2. Call `columnGroup` once for each group.
3. Pass the string that [`build`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#build()) returns to [`setLayoutHints`](./layout-hints.md).

## Syntax

```groovy syntax
LayoutHintBuilder.get().columnGroup(name, children)
LayoutHintBuilder.get().columnGroup(name, children, color)
```

## Parameters

<ParamTable>
<Param name="name" type="String">

The [column group](../../../how-to-guides/user-interface/formatting-tables.md#group-columns) name. Must be a valid Deephaven column name, and must not match a column in the table.

</Param>
<Param name="children" type="List<String>">

The names of the columns and other column groups that belong to this group. To nest a group, list its group name. Each entry must be a column in the table or the name of another group in the same layout hints, and can belong to only one group.

- A non-empty list replaces any group with this name that the builder already holds.
- An empty list removes the group with this name.

</Param>
<Param name="color" type="Color">

The background color for the group in the UI, as a [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html).
See [Named colors](./named-colors.md) for a complete list of [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html) constants.

</Param>
<Param name="color" type="String">

String representing the group's background color in the UI. This can be the name of a [named color](./named-colors.md) or a six-digit hex value that starts with `#`, such as `#001122`. An empty string leaves the group uncolored. Deephaven parses hex values as follows:

- The first two digits set the red component.
- The second two digits set the green component.
- The final two digits set the blue component.

Write all six digits. A three-digit shorthand such as `#FFF` is read as the number `0x000FFF`, not as white.

</Param>
</ParamTable>

## Returns

The same [`LayoutHintBuilder`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html), so callers can chain further layout-hint methods before calling [`build`](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html#build()).

## Examples

In the following example, columns `A` and `E` form a [column group](../../../how-to-guides/user-interface/formatting-tables.md#group-columns) called `Vowels`.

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
        .columnGroup("Vowels", ["A", "E"])
        .build()
)
```

`result` holds the same data as `source`. Only its layout hints differ. When the UI displays `result`, it places columns `A` and `E` next to each other in the `Vowels` group.

In the following example, we reuse `source` from the previous example and give each [column group](../../../how-to-guides/user-interface/formatting-tables.md#group-columns) a background color. The `Vowels` group uses a hex string, and a new `Numbers` group uses a [`Color`](/core/javadoc/io/deephaven/gui/color/Color.html) constant.

```groovy test-set=1 order=resultColored
import io.deephaven.engine.util.LayoutHintBuilder
import io.deephaven.gui.color.Color

resultColored = source.setLayoutHints(
    LayoutHintBuilder.get()
        .columnGroup("Vowels", ["A", "E"], "#00AAFF")
        .columnGroup("Numbers", ["Even", "Odd"], Color.GOLD)
        .build()
)
```

When the UI displays `resultColored`, it shows the `Vowels` group (`A` and `E`) with background `#00AAFF` and the `Numbers` group (`Even` and `Odd`) with a gold background ([`Color.GOLD`](./named-colors.md), `#FFD700`).

In the following example, we reuse `source` from the first example and nest the `Vowels` group inside a `Letters` group. The inner group is defined with its own `columnGroup` call, and the outer group lists it by name.

```groovy test-set=1 order=resultNested
import io.deephaven.engine.util.LayoutHintBuilder

resultNested = source.setLayoutHints(
    LayoutHintBuilder.get()
        .columnGroup("Vowels", ["A", "E"])
        .columnGroup("Letters", ["Vowels", "B", "C", "D", "Y"])
        .build()
)
```

When the UI displays `resultNested`, the `Letters` group contains the `Vowels` group (`A` and `E`) and columns `B`, `C`, `D`, and `Y`.

## Related documentation

- [Use table tools in the UI](../../../how-to-guides/user-interface/formatting-tables.md)
- [`atBack`](./atBack.md)
- [`atFront`](./atFront.md)
- [`freeze`](./freeze.md)
- [`hide`](./hide.md)
- [`intCol`](../create/intCol.md)
- [Named colors](./named-colors.md)
- [`newTable`](../create/newTable.md)
- [`setLayoutHints`](./layout-hints.md)
- [`stringCol`](../create/stringCol.md)
- [`Color` Javadoc](/core/javadoc/io/deephaven/gui/color/Color.html)
- [`LayoutHintBuilder` Javadoc](/core/javadoc/io/deephaven/engine/util/LayoutHintBuilder.html)
