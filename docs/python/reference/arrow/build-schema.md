---
title: build_schema
---

`build_schema` builds the Arrow schema that tells Deephaven how to send a table's columns over [Barrage](../../conceptual/what-is-barrage.md) and [Arrow Flight](../../how-to-guides/data-import-export/arrow-flight.md). Attach the built schema to a table under the `BARRAGE_SCHEMA_ATTRIBUTE` attribute. Each column has a wire type, the Arrow type Deephaven sends the column as, and an optional encoding: run-end encoding, dictionary encoding, or both.

## Syntax

```python syntax
build_schema(
    source: Table | TableDefinition | BarrageSchema | pyarrow.Schema | None = None,
    *,
    column_types: Mapping[str, pyarrow.DataType | pyarrow.Field] | None = None,
    encodings: Mapping[str, ColumnEncoding | None] | None = None,
    exclude: str | Sequence[str] | None = None,
    force_encoding_detection: bool = False,
) -> BarrageSchema
```

## Parameters

<ParamTable>
<Param name="source" type="Table | TableDefinition | BarrageSchema | pyarrow.Schema | None" optional>

The starting columns:

- A `Table`: what the table exports now. A table with a `BARRAGE_SCHEMA_ATTRIBUTE` starts from that schema. A table without one starts with one column per table column, each with the wire type Deephaven sends by default and no encoding.
- A `TableDefinition`: one column per column definition, with the default wire types and no encoding. Pass `table.definition` to ignore a schema the table already has.
- A `BarrageSchema` or a pyarrow `Schema`: the schema's columns, wire types, and encodings.
- `None`: no columns, so `column_types` lists every column. This is the default.

</Param>
<Param name="column_types" type="Mapping[str, pyarrow.DataType | pyarrow.Field] | None" optional>

The wire type of each column to replace or add, as a PyArrow type or `pyarrow.Field`. New columns go at the end, in the mapping's order. A new wire type starts unencoded, so the source's encoding of the column is removed. A `pyarrow.Field` also sets the column's nullability and metadata. A `pa.run_end_encoded` or `pa.dictionary` type sets the encoding too.

</Param>
<Param name="encodings" type="Mapping[str, ColumnEncoding | None] | None" optional>

The encoding of each column, applied after `column_types`. `None` sends the column unencoded.

</Param>
<Param name="exclude" type="str | Sequence[str] | None" optional>

The columns to leave out of the schema, so Deephaven doesn't send them.

</Param>
<Param name="force_encoding_detection" type="bool" optional>

With a `Table` source, whether each column's encoding is the one the server's auto-detection picks for the table now. The default is `False`. With a `Table` that has a `BARRAGE_SCHEMA_ATTRIBUTE`, the columns and wire types still come from that schema, but the detection replaces every encoding, so an encoding the detection doesn't pick is dropped. A column whose wire type is a list, union, or map keeps only the run-end part of a detected encoding. Setting `force_encoding_detection` to `True` with a source that is not a `Table` raises a `TypeError`.

</Param>
</ParamTable>

## Returns

A `BarrageSchema`, ready for `table.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})`. `build_schema` gives each dictionary its own ID and sends every dictionary unordered.

`BarrageSchema` has these members:

- `column_names` is the list of the schema's columns, in the order Deephaven sends them.
- `check_compatibility(table)` checks the schema against a table, or a `TableDefinition`, and raises a `DHError` that lists every problem.
- `column_encoding(name)` returns a column's `ColumnEncoding`, or `None`.
- `wire_field(name)` returns a column's unencoded field, as a `pyarrow.Field`.
- `to_pyarrow` returns the schema as a PyArrow `Schema` for inspection.
- `BarrageSchema.from_pyarrow(schema)` reads a PyArrow `Schema`.

`table.attributes()[BARRAGE_SCHEMA_ATTRIBUTE]` returns a table's schema attribute as a `BarrageSchema`, and `export_schema(table)` returns the schema an export of the table sends, including the encodings auto-detection picks for a table without a schema attribute.

`ColumnEncoding(run_end=..., dictionary=...)` takes a `RunEndWidth` (`INT16`, `INT32`, or `INT64`), a `DictWidth` (`INT8`, `INT16`, `INT32`, or `INT64`), or both.

## Examples

The following example sends a `Value` column as a dense union of `String` and `Double`, run-end encodes the `Status` column, and checks the schema against the table before attaching it:

```python order=source,result
from deephaven import empty_table
from deephaven.barrage_schema import (
    BARRAGE_SCHEMA_ATTRIBUTE,
    ColumnEncoding,
    RunEndWidth,
    build_schema,
)
import pyarrow as pa

source = empty_table(20).update(
    [
        "Status = (ii % 10 < 7) ? `OPEN` : `CLOSED`",
        "Value = ii % 2 == 0 ? (Object) (`str-` + ii) : (Object) (ii * 0.5)",
    ]
)

schema = build_schema(
    source,
    column_types={
        "Value": pa.dense_union(
            [pa.field("str_val", pa.string()), pa.field("double_val", pa.float64())]
        )
    },
    encodings={"Status": ColumnEncoding(run_end=RunEndWidth.INT32)},
)
schema.check_compatibility(source)
print(schema.column_encoding("Status"))

result = source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})
```

## Related documentation

- [Barrage schema annotation](../../how-to-guides/data-import-export/barrage-schema.md)
- [Arrow Flight and Deephaven](../../how-to-guides/data-import-export/arrow-flight.md)
- [`to_arrow`](./to-arrow.md)
- [`with_attributes`](../table-operations/create/withAttributes.md)
- [Pydoc](/core/pydoc/code/deephaven.barrage_schema.html#deephaven.barrage_schema.build_schema)
