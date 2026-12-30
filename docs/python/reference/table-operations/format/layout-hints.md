---
title: layout_hints
---

The `layout_hints` method creates a new table with information about how the UI should lay out the table.

## Syntax

```python syntax
table.layout_hints(
    front: str | Sequence[str] | None = None,
    back: str | Sequence[str] | None = None,
    freeze: str | Sequence[str] | None = None,
    hide: str | Sequence[str] | None = None,
    column_groups: Sequence[dict] | None = None,
    search_display_mode: SearchDisplayMode | None = None,
) -> Table
```

## Parameters

<ParamTable>
<Param name="front" type="str | Sequence[str] | None" optional>

The columns to show at the front of the table, after any [frozen columns](../../../how-to-guides/user-interface/formatting-tables.md#freeze-column). Users cannot move these columns in the UI. Unlike [frozen columns](../../../how-to-guides/user-interface/formatting-tables.md#freeze-column), they scroll horizontally with the rest of the table.

</Param>
<Param name="back" type="str | Sequence[str] | None" optional>

The columns to show at the back of the table. Users cannot move these columns in the UI. The UI displays them in reverse order: the first column in the list is the last column of the table, the second is just before it, and so on.

</Param>
<Param name="freeze" type="str | Sequence[str] | None" optional>

The columns to [freeze](../../../how-to-guides/user-interface/formatting-tables.md#freeze-column) at the front of the table. Frozen columns stay visible when the table scrolls horizontally.

</Param>
<Param name="hide" type="str | Sequence[str] | None" optional>

The columns to [hide](../../../how-to-guides/user-interface/formatting-tables.md#hide-column) by default. Users can still show them in the UI.

</Param>
<Param name="column_groups" type="Sequence[dict] | None" optional>

A sequence of dicts, each of which defines a [column group](../../../how-to-guides/user-interface/formatting-tables.md#group-columns) in the UI. Each dict has these keys:

- `name` (`str`, required): The group name. Must be a valid Deephaven column name, and must not match a column in the table.
- `children` (`Sequence[str]`, required): The names of the columns and other column groups in the group. Each entry must be a column in the table or the name of another group in the same layout hints, and can belong to only one group.
- `color` (`str`, optional): The background color of the group in the UI, as a six-digit hex string that starts with `#` (such as `#001122`) or a [Deephaven color name](./named-colors.md). Write all six digits. A three-digit shorthand such as `#FFF` is read as the number `0x000FFF`, not as white. If `color` is omitted or an empty string, the group has no background color.

</Param>
<Param name="search_display_mode" type="SearchDisplayMode | None" optional>

Whether users can open the table's [search bar](../../../how-to-guides/user-interface/filters.md#search-bar). The value is a [`SearchDisplayMode`](/core/pydoc/code/deephaven.table.html#deephaven.table.SearchDisplayMode):

- `SearchDisplayMode.SHOW`: The **Search Bar** option is available in the **Table Options** menu, regardless of user or system settings.
- `SearchDisplayMode.HIDE`: The **Search Bar** option is not available, regardless of user or system settings.
- `SearchDisplayMode.DEFAULT`: User and system settings decide whether the option is available.

</Param>
</ParamTable>

Column names are not checked against the table when the hints are set. The web UI reports an error when it displays the table if a name in `front`, `back`, or `freeze` does not match a column, or if a child of a column group matches neither a column nor another group. The web UI ignores a name in `hide` that does not match a column.

## Returns

A new table with layout instructions for the UI. Each call replaces any layout hints the table already has. To combine hints, pass them in one call.

## When to use `layout_hints`

`layout_hints` attaches the layout to the table itself. The UI applies it when it displays the table directly, but a [`deephaven.ui`](/core/ui/docs/) [table component](/core/ui/docs/components/table/) ignores it. To set column order, visibility, freezing, and groups for that component, use its [column order and visibility](/core/ui/docs/components/table/#column-order-and-visibility) and [column group](/core/ui/docs/components/table/#grouping-columns) options.

## Examples

The following example uses every `layout_hints` parameter:

- `freeze` [freezes](../../../how-to-guides/user-interface/formatting-tables.md#freeze-column) column `Even` at the front of the table.
- `front` moves `Odd` to the front.
- `back` moves `B` to the back.
- `hide` [hides](../../../how-to-guides/user-interface/formatting-tables.md#hide-column) `C`.
- `column_groups` puts `A` and `E` in a [column group](../../../how-to-guides/user-interface/formatting-tables.md#group-columns) named `Vowels`, colored with the [named color](./named-colors.md) `RED`.
- `search_display_mode` makes the [search bar](../../../how-to-guides/user-interface/filters.md#search-bar) available in the **Table Options** menu.

```python order=source,result default=result
from deephaven import new_table
from deephaven.table import SearchDisplayMode
from deephaven.column import string_col, int_col

source = new_table(
    [
        string_col("A", ["A", "a"]),
        string_col("B", ["B", "b"]),
        string_col("C", ["C", "c"]),
        string_col("D", ["D", "d"]),
        string_col("E", ["E", "e"]),
        string_col("Y", ["Y", "y"]),
        int_col("Even", [2, 4]),
        int_col("Odd", [1, 3]),
    ]
)

result = source.layout_hints(
    front=["Odd"],
    back=["B"],
    freeze=["Even"],
    hide=["C"],
    column_groups=[{"name": "Vowels", "children": ["A", "E"], "color": "RED"}],
    search_display_mode=SearchDisplayMode.SHOW,
)
```

`result` holds the same data as `source`. Only its layout hints differ, so the changes appear when the UI displays `result`.

## Related documentation

- [Use table tools in the UI](../../../how-to-guides/user-interface/formatting-tables.md)
- [Filter without writing queries](../../../how-to-guides/user-interface/filters.md)
- [`new_table`](../create/newTable.md)
- [`string_col`](../create/stringCol.md)
- [`int_col`](../create/intCol.md)
- [Named colors](./named-colors.md)
- [`deephaven.ui`](/core/ui/docs/)
- [`deephaven.ui` table](/core/ui/docs/components/table/)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.layout_hints)
- [`SearchDisplayMode` Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.SearchDisplayMode)
