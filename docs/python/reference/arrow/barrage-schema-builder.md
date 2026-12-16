---
title: BarrageSchemaBuilder
---

`BarrageSchemaBuilder` builds the Arrow schema that tells Deephaven how to send a table's columns over [Barrage](../../conceptual/what-is-barrage.md) and [Arrow Flight](../../how-to-guides/data-import-export/arrow-flight.md). Attach the built schema to a table under the `BARRAGE_SCHEMA_ATTRIBUTE` attribute. Each column has a wire type, the Arrow type Deephaven sends the column as, and an optional encoding: run-end encoding, dictionary encoding, or both.

## Syntax

```python syntax
BarrageSchemaBuilder(
    source: Table | TableDefinition | pyarrow.Schema | jpy.JType | None = None,
    *,
    auto_detect_encoding: bool = False,
) -> BarrageSchemaBuilder
```

## Parameters

<ParamTable>
<Param name="source" type="Table | TableDefinition | pyarrow.Schema | jpy.JType | None" optional>

The starting point:

- A `Table`: what the table exports now. A table with a `BARRAGE_SCHEMA_ATTRIBUTE` starts from that schema. A table without one starts with one column per table column, each with the wire type Deephaven sends by default and no encoding.
- A `TableDefinition`: one column per table column, with the default wire types and no encoding. Pass `table.definition` to ignore a schema the table already has.
- A pyarrow `Schema` or a Java Arrow `Schema`: the schema's columns, wire types, and encodings.
- `None`: no columns. This is the default.

</Param>
<Param name="auto_detect_encoding" type="bool" optional>

With a `Table` that has no `BARRAGE_SCHEMA_ATTRIBUTE`, whether each column starts with the encoding the server's auto-detection picks for the table when the builder is created. Default is `False`. With a `Table` that has a `BARRAGE_SCHEMA_ATTRIBUTE`, the builder starts from that schema and ignores `auto_detect_encoding`. Setting `auto_detect_encoding` to `True` with a source that is not a `Table` raises a `TypeError`.

</Param>
</ParamTable>

## Returns

A `BarrageSchemaBuilder`. Each change method returns the builder, so calls chain.

## Methods

- `put_column(name, data_type)` sets a column's wire type, as a pyarrow type or `pyarrow.Field`, and removes the column's encoding. A new name adds the column at the end. A `pa.run_end_encoded` or `pa.dictionary` type sets the encoding too.
- `put_encoding(name, encoding)` sets a column's encoding, a `ColumnEncoding`, and keeps the wire type. Call `put_encoding` after any `put_column` for the column.
- `clear_encoding(name)` removes a column's encoding.
- `remove_column(name)` leaves a column out of the schema, so Deephaven doesn't send the column.
- `column_names` is the list of the builder's columns, in order, and `name in builder` checks for a column.
- `build()` returns the schema, as a Java Arrow `Schema`, ready for `table.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})`. `build` gives each dictionary its own id and sends every dictionary unordered.
- `build_pyarrow()` returns the same schema as a pyarrow `Schema`, for inspection.

`ColumnEncoding(run_end=..., dictionary=...)` takes a `RunEndWidth` (`INT16`, `INT32`, or `INT64`), a `DictWidth` (`INT8`, `INT16`, `INT32`, or `INT64`), or both.

The `deephaven.barrage_schema` module also has these functions:

- `check_compatibility(schema, table)` checks a schema against a table, or a `TableDefinition`, and raises a `DHError` that lists every problem.
- `column_encoding(schema, name)` returns a column's `ColumnEncoding` in a schema, or `None`.
- `wire_field(schema, name)` returns a column's unencoded field in a schema, as a `pyarrow.Field`.
- `export_schema(table)` returns the schema an export of the table sends, including the encodings auto-detection picks for a table without a schema attribute.

## Examples

The following example sends a `Value` column as a dense union of `String` and `Double`, run-end encodes the `Status` column, and checks the schema against the table before attaching it:

```python order=source,result
from deephaven import empty_table
from deephaven.barrage_schema import (
    BARRAGE_SCHEMA_ATTRIBUTE,
    BarrageSchemaBuilder,
    ColumnEncoding,
    RunEndWidth,
    check_compatibility,
    column_encoding,
)
import pyarrow as pa

source = empty_table(20).update(
    [
        "Status = (ii % 10 < 7) ? `OPEN` : `CLOSED`",
        "Value = ii % 2 == 0 ? (Object) (`str-` + ii) : (Object) (ii * 0.5)",
    ]
)

schema = (
    BarrageSchemaBuilder(source)
    .put_column(
        "Value",
        pa.dense_union(
            [pa.field("str_val", pa.string()), pa.field("double_val", pa.float64())]
        ),
    )
    .put_encoding("Status", ColumnEncoding(run_end=RunEndWidth.INT32))
    .build()
)
check_compatibility(schema, source)
print(column_encoding(schema, "Status"))

result = source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})
```

## Related documentation

- [Barrage schema annotation](../../how-to-guides/data-import-export/barrage-schema.md)
- [Arrow Flight and Deephaven](../../how-to-guides/data-import-export/arrow-flight.md)
- [`to_arrow`](./to-arrow.md)
- [`with_attributes`](../table-operations/create/withAttributes.md)
- [Pydoc](/core/pydoc/code/deephaven.barrage_schema.html#deephaven.barrage_schema.BarrageSchemaBuilder)
