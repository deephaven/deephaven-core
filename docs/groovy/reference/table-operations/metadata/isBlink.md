---
title: isBlink
---

The `isBlink` method returns `true` if the table is a [blink table](../../../conceptual/table-types.md#specialization-3-blink), and `false` otherwise.

A blink table contains only the rows added during the current [update cycle](../../../conceptual/table-update-model.md). `isBlink` reads the table's `BlinkTable` attribute. A table returned by [`removeBlink`](../create/remove-blink.md) still drops its rows each update cycle, but it no longer has that attribute, so `isBlink` returns `false` for it.

## Syntax

```groovy syntax
source.isBlink() -> boolean
```

## Parameters

This method takes no arguments.

## Returns

A `boolean` value: `true` if the table is a blink table, `false` otherwise.

## Example

The following example creates two [time tables](../create/timeTable.md): one with `blinkTable` set to `true` and one with `blinkTable` set to `false`. It then prints the result of `isBlink` for each table: `true` for the first table and `false` for the second.

```groovy ticking-table order=:log
tt1 = timeTableBuilder().period("PT1S").blinkTable(true).build()

tt2 = timeTableBuilder().period("PT1S").blinkTable(false).build()

println tt1.isBlink()
println tt2.isBlink()
```

## Related documentation

- [Table types: Blink tables](../../../conceptual/table-types.md#specialization-3-blink)
- [Table types: Specialized semantics for blink tables](../../../conceptual/table-types.md#specialized-semantics-for-blink-tables)
- [Table update model](../../../conceptual/table-update-model.md)
- [`timeTable`](../create/timeTable.md)
- [`AddOnlyToBlinkTableAdapter.toBlink`](../create/addOnlyToBlink.md)
- [`removeBlink`](../create/remove-blink.md)
- [`blinkToAppendOnly`](../create/blink-to-append-only.md)
- [Javadoc](/core/javadoc/io/deephaven/engine/table/impl/BaseTable.html#isBlink())
