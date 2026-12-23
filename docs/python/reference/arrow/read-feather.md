---
title: read_feather
---

`read_feather` reads an Arrow Feather file into a Deephaven table. It reads only Feather V2 files — the format that PyArrow's [`write_feather`](https://arrow.apache.org/docs/python/generated/pyarrow.feather.write_feather.html) writes by default — and raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) for a Feather V1 file.

## Syntax

```python syntax
read_feather(path: str) -> Table
```

## Parameters

<ParamTable>
<Param name="path" type="str">

The path to the Feather file on the Deephaven server's file system.

</Param>
</ParamTable>

## Returns

A Deephaven table.

`read_feather` reads fewer column types than [`to_table`](./to-table.md). It cannot read columns of many types, including null, `date32`, list, large list, fixed-size list, map, struct, union, duration, interval, large string, or large binary columns, or time-of-day columns other than `time32("ms")`. It also cannot read encoded columns correctly: it reads a dictionary-encoded column as its integer indices, and it raises an error for a run-end-encoded column. [`to_arrow`](./to-arrow.md#encoded-columns) can produce encoded columns. To read a file with any of these columns, read it with PyArrow's [`read_table`](https://arrow.apache.org/docs/python/generated/pyarrow.feather.read_table.html) and convert the result with [`to_table`](./to-table.md), which accepts many of them. See [Supported column types](./to-table.md#supported-column-types).

`read_feather` also maps `date64` columns differently from [`to_table`](./to-table.md): it reads them as `java.time.LocalDateTime` columns, while [`to_table`](./to-table.md) reads them as `java.time.LocalDate` columns. [`to_arrow`](./to-arrow.md) converts a `LocalDate` column to `date64`, so a `LocalDate` column written to a Feather file with [`to_arrow`](./to-arrow.md) and [`write_feather`](https://arrow.apache.org/docs/python/generated/pyarrow.feather.write_feather.html) comes back from `read_feather` as a `LocalDateTime` column. To keep it as `LocalDate`, read the file with PyArrow's [`read_table`](https://arrow.apache.org/docs/python/generated/pyarrow.feather.read_table.html) and convert the result with [`to_table`](./to-table.md).

## Example

The following example reads a Feather file into a Deephaven table:

```python order=source
from deephaven import arrow as dharrow

source = dharrow.read_feather("/data/examples/Iris/feather/Iris.feather")
```

## Related documentation

- [Deephaven and PyArrow](../../how-to-guides/pyarrow.md)
- [`to_arrow`](./to-arrow.md)
- [`to_table`](./to-table.md)
- [Pydoc](/core/pydoc/code/deephaven.arrow.html#deephaven.arrow.read_feather)
