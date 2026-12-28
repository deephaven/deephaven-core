---
title: range_join
---

The `range_join` method creates a new table containing _all_ the rows and columns of the left table, plus one column of aggregated data from the right table for each aggregation output.

`range_join` is a [join](../../../how-to-guides/joins-timeseries-range.md#range-joins) plus [aggregation](../../../conceptual/aggregations.md). For each left-table row, it finds the right-table rows that match the row, then aggregates them into the appended columns. A right-table row matches when:

- Its values equal the left row's values in every [exact match](#exact-match-expressions) column.
- Its [right range column](#range-match-expression) value satisfies the [range match expression](#range-match-expression) for that left row.

The matching right-table rows for a left row are that row's _responsive range_.

> [!NOTE]
> `range_join` has the following restrictions:
>
> - It supports only [static tables](../../../conceptual/table-types.md#static-tables). If either table's [`is_refreshing`](../metadata/is_refreshing.md) property is `True`, `range_join` raises an error.
> - It supports only the [`group`](../group-and-aggregate/AggGroup.md) aggregation.
> - It discards right-table rows with `null` or `NaN` in the [right range column](#range-match-expression) and never includes them in an [aggregation](../../../conceptual/aggregations.md).
> - Within each set of remaining right-table rows that share the same exact-match values, the right range column must be [sorted](../sort/sort.md) in ascending order. If such a set matches at least one left row and is out of order, `range_join` raises an error.

## Syntax

```python syntax
left.range_join(
    table: Table,
    on: str | Sequence[str],
    aggs: Aggregation | Sequence[Aggregation]
) -> Table
```

## Parameters

<ParamTable>
<Param name="table" type="Table">

The right table of the join.

</Param>
<Param name="on" type="str | Sequence[str]">

The match expressions that determine each left row's responsive range: zero or more [exact match expressions](#exact-match-expressions) followed by exactly one [range match expression](#range-match-expression), which must be the last element.

</Param>
<Param name="aggs" type="Aggregation | Sequence[Aggregation]">

The aggregation(s) to perform over the responsive ranges from the right table for each row of the left table. `range_join` supports only [`group`](../group-and-aggregate/AggGroup.md) aggregations. An output column with the same name as a left-table column replaces that column in the result.

</Param>
</ParamTable>

### Match expressions

The `on` argument determines each left row's responsive range with zero or more [exact match expressions](#exact-match-expressions) and a single [range match expression](#range-match-expression). The [range match expression](#range-match-expression) must be the last match in the list.

#### Exact match expressions

Exact match expressions use the same syntax as the match expressions of other [join operations](../../../how-to-guides/joins-exact-relational.md). An exact match expression is either a column name that both tables share, or a left-table column name and a right-table column name separated by `=` or `==`.

For example:

- Match on the same column name in both tables: `"CommonColumn"`
- Match on `LeftCol` and `RightCol` in the left and right tables, respectively: `"LeftCol = RightCol"`

#### Range match expression

The range match expression is a three-part comparison of three columns, written in this order:

- The _left start column_ is a left-table column that bounds the start of each left row's range.
- The _right range column_ is a right-table column that holds the values compared against that range.
- The _left end column_ is a left-table column that bounds the end of each left row's range.

In `"LStartValue < RValue < LEndValue"`, `LStartValue` is the left start column, `RValue` is the right range column, and `LEndValue` is the left end column.

The left start column and the left end column must be different columns. All three columns must have the same data type, which must be a primitive type or implement `Comparable`.

A `<` or `<=` comparison operator separates each pair of adjacent column names.

For range matches that _exclude_ the left start and end column values, use the following syntax:

`"LeftStartColumn < RightRangeColumn < LeftEndColumn"`

For range matches that _include_ the left start and end column values, use the following syntax:

`"LeftStartColumn <= RightRangeColumn <= LeftEndColumn"`

The expression can start with a left arrow (`<-`), end with a right arrow (`->`), or both. Each arrow lets the aggregation include one right row outside the explicit range:

- **Allow preceding** (`<-`): If no matching right range column value equals the left start column value, the aggregation includes the immediately preceding matching right row, if one exists.
- **Allow following** (`->`): If no matching right range column value equals the left end column value, the aggregation includes the immediately following matching right row, if one exists.

Each arrow requires `<=` on its side of the range: `<-` between the left start column and the right range column, and `->` between the right range column and the left end column.

For range matches that _include_ the left start and end column values and also allow a preceding and a following row, use the following syntax:

`"<- LeftStartColumn <= RightRangeColumn <= LeftEndColumn ->"`

## Returns

A new table.

## Special cases

The [range match expression](#range-match-expression) defines a range for each left row. The following sections describe ranges that are empty, contain a single value, are invalid, are undefined, or are unbounded.

### Empty ranges

An empty range occurs for any left row whose responsive range contains no right rows. That is, none of the right rows that share the left row's exact-match values falls within the range, and neither arrow (`<-` or `->`) adds one. Right rows with a `null` or `NaN` right range column value never count. For an empty range, the aggregation output is an empty [vector](../../../conceptual/arrays-vs-vectors.md).

### Single-value ranges

A single-value range is a range where the left row's values for the left start column and left end column are equal, and both comparison operators in the range match expression are inclusive (`<=`). Without the `<-` and `->` arrows, the aggregations for a single-value range include only right rows that share the left row's exact-match values and whose right range column value equals that single value. If no such right row exists, `<-` adds the immediately preceding matching right row and `->` adds the immediately following one.

### Invalid ranges

An invalid range occurs in two scenarios:

- When the range is inverted — that is, when the value of the left start column is greater than that of the left end column.
- When either comparison operator in the range match expression is exclusive (`<`) and the value in the left start column equals the value in the left end column.

The `<-` and `->` arrows do not change either case. For an invalid range, every aggregation output column in the result row is `null`.

### Undefined ranges

An undefined range occurs when either the left start column or the left end column is `NaN`. As with invalid ranges, every aggregation output column for a row with an undefined range is `null`.

### Unbounded ranges

A partially or fully unbounded range occurs when either the left start column or the left end column is `null`.

- If the left start column value is `null` and the left end column value is non-null, the range is unbounded at the beginning, and the match uses only the comparison between the right range column and the left end column.
- If the left start column value is non-null and the left end column value is `null`, the range is unbounded at the end, and the match uses only the comparison between the left start column and the right range column.
- If the left start column _and_ left end column values are `null`, the range is unbounded, and the aggregation includes all right rows that share the left row's exact-match values.

## Examples

The following example creates a left table (`lt`) and right table (`rt`), then calls `range_join`. The join matches rows on the `Y` column, and the [range match expression](#range-match-expression) requires each matching right row's `RValue` to be greater than the left row's `LStartValue` and less than its `LEndValue`. The last argument uses the [`group`](../group-and-aggregate/AggGroup.md) aggregation to collect the `X` values from each responsive range in `rt` into a [vector](../../../conceptual/arrays-vs-vectors.md) in a new `GroupedX` column. Naming the output `GroupedX` keeps it from replacing the left table's `X` column.

```python order=result,lt,rt
from deephaven import empty_table
from deephaven.agg import group

lt = empty_table(20).update_view(
    ["X = ii", "Y = X % 5", "LStartValue = ii / 0.7", "LEndValue = ii / 0.1"]
)
rt = empty_table(20).update_view(["X = ii", "Y = X % 5", "RValue = ii / 0.3"])

result = lt.range_join(
    table=rt, on=["Y", "LStartValue < RValue < LEndValue"], aggs=group("GroupedX = X")
)
```

The following breakdown explains why `X` values are grouped as they are.

- `X` = `0` in `lt`
  - `LStartValue` and `LEndValue` are both `0`. The range expression uses `<`, so this is an [invalid range](#invalid-ranges), which results in a `null` cell in the `GroupedX` column.
- `X` = `1` in `lt`
  - When `X` is `1`, `Y` is `1`. The range expression specifies that `RValue` must be greater than `1.4286` and less than `10`. The range join searches the `rt` rows where `Y` = `1` and checks whether each `RValue` satisfies the criteria. Only the `rt` row where `X` is `1` does.
- `X` = `3` in `lt`
  - When `X` is `3`, `Y` is `3`. `RValue` must be greater than `4.2857` and less than `30`. The `X` values where `Y` = `3` and `RValue` satisfies these criteria are `3` and `8`.
- `X` = `6` in `lt`
  - When `X` is `6`, `Y` is `1`. `RValue` must be greater than `8.5714` and less than `60`. The `X` values where `Y` = `1` and `RValue` satisfies these criteria are `6`, `11`, and `16`.

The following example uses an inclusive range with both arrows. The right table's `RValue` column holds the multiples of 3 from `0` to `33`.

```python order=result,lt,rt
from deephaven import empty_table
from deephaven.agg import group

lt = empty_table(3).update_view(
    ["LStartValue = ii * 10 + 2", "LEndValue = ii * 10 + 8"]
)
rt = empty_table(12).update_view(["X = ii", "RValue = ii * 3"])

result = lt.range_join(
    table=rt,
    on=["<- LStartValue <= RValue <= LEndValue ->"],
    aggs=group("GroupedX = X"),
)
```

- The first left row covers `2` to `8`. The `RValue` values `3` and `6` fall in it. No `RValue` equals `2` or `8`, so the arrows also add the rows where `RValue` is `0` and `9`, and `GroupedX` is `[0, 1, 2, 3]`.
- The second left row covers `12` to `18`. The `RValue` values `12`, `15`, and `18` fall in it. Both bounds have an equal `RValue`, so the arrows add nothing, and `GroupedX` is `[4, 5, 6]`.
- The third left row covers `22` to `28`. The `RValue` values `24` and `27` fall in it. No `RValue` equals `22` or `28`, so the arrows also add the rows where `RValue` is `21` and `30`, and `GroupedX` is `[7, 8, 9, 10]`.

## Related documentation

- [Aggregations](../../../conceptual/aggregations.md)
- [Arrays vs vectors](../../../conceptual/arrays-vs-vectors.md)
- [Table types](../../../conceptual/table-types.md)
- [Exact and relational joins](../../../how-to-guides/joins-exact-relational.md)
- [Inexact, time-series, and range joins](../../../how-to-guides/joins-timeseries-range.md)
- [Create an empty table](../../../how-to-guides/new-and-empty-table.md#empty_table)
- [`empty_table`](../create/emptyTable.md)
- [`group`](../group-and-aggregate/AggGroup.md)
- [`is_refreshing`](../metadata/is_refreshing.md)
- [`sort`](../sort/sort.md)
- [`update_view`](../select/update-view.md)
- [Pydoc](/core/pydoc/code/deephaven.table.html#deephaven.table.Table.range_join)
