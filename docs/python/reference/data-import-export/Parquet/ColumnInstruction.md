---
title: ColumnInstruction
---

A `ColumnInstruction` specifies the instructions for reading or writing a Parquet column. Pass a list of `ColumnInstruction` objects to the `col_instructions` argument of [`read`](./readTable.md), [`write`](./writeTable.md), [`write_partitioned`](./writePartitioned.md), or [`batch_write`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.batch_write).

## Syntax

```python syntax
ColumnInstruction(
    column_name=None,
    parquet_column_name=None,
    codec_name=None,
    codec_args=None,
    use_dictionary=False,
    unsigned_long_target=None,
) -> ColumnInstruction
```

## Parameters

<ParamTable>
<Param name="column_name" type="str | None" optional>

The name of the Deephaven column to apply these instructions to. Default is `None`, but every `ColumnInstruction` passed to a read or write must set it.

</Param>
<Param name="parquet_column_name" type="str | None" optional>

The name of the corresponding column in the Parquet file: the column to read from, or the name to write the column as. Default is `None`, but every `ColumnInstruction` passed to a read or write must set it. To keep the column's name in the file, pass the same value as `column_name`.

</Param>
<Param name="codec_name" type="str | None" optional>

The fully qualified name of an [`ObjectCodec`](/core/javadoc/io/deephaven/util/codec/ObjectCodec.html) class that serializes this column's values to and from bytes. Use a codec for types that have no language-agnostic Parquet representation. Default is `None`, which lets Deephaven choose a representation for the column type. A custom codec class must be on the server classpath and have a public constructor that takes a single `String` argument, which receives `codec_args`.

`codec_name` does not set the compression codec. Compression applies to the whole file and is set with the `compression_codec_name` argument to [`write`](./writeTable.md), [`write_partitioned`](./writePartitioned.md), or [`batch_write`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.batch_write).

Deephaven provides these codecs in the `io.deephaven.util.codec` package:

- [`BigDecimalCodec`](/core/javadoc/io/deephaven/util/codec/BigDecimalCodec.html)
- [`BigIntegerCodec`](/core/javadoc/io/deephaven/util/codec/BigIntegerCodec.html)
- [`LocalDateCodec`](/core/javadoc/io/deephaven/util/codec/LocalDateCodec.html)
- [`LocalTimeCodec`](/core/javadoc/io/deephaven/util/codec/LocalTimeCodec.html)
- [`ZonedDateTimeCodec`](/core/javadoc/io/deephaven/util/codec/ZonedDateTimeCodec.html)
- [`SimpleByteArrayCodec`](/core/javadoc/io/deephaven/util/codec/SimpleByteArrayCodec.html)
- [`UTF8StringAsByteArrayCodec`](/core/javadoc/io/deephaven/util/codec/UTF8StringAsByteArrayCodec.html)
- [`StringBooleanMapCodec`](/core/javadoc/io/deephaven/util/codec/StringBooleanMapCodec.html), [`StringDoubleMapCodec`](/core/javadoc/io/deephaven/util/codec/StringDoubleMapCodec.html), [`StringFloatMapCodec`](/core/javadoc/io/deephaven/util/codec/StringFloatMapCodec.html), [`StringIntMapCodec`](/core/javadoc/io/deephaven/util/codec/StringIntMapCodec.html), [`StringLongMapCodec`](/core/javadoc/io/deephaven/util/codec/StringLongMapCodec.html), and [`StringStringMapCodec`](/core/javadoc/io/deephaven/util/codec/StringStringMapCodec.html): for `Map` values with `String` keys
- [`SerializableCodec`](/core/javadoc/io/deephaven/util/codec/SerializableCodec.html) and [`ExternalizableCodec`](/core/javadoc/io/deephaven/util/codec/ExternalizableCodec.html): general fallbacks that use Java serialization (`Serializable` and `Externalizable`). `ExternalizableCodec` requires `codec_args`.

</Param>
<Param name="codec_args" type="str | None" optional>

An implementation-specific argument string passed to the codec named by `codec_name`. The accepted values depend on the codec. Default is `None`, which uses the codec's own default. `ExternalizableCodec` has no default: set `codec_args` to the fully qualified name of the `Externalizable` class.

For example, `LocalDateCodec` takes a domain and an optional nullability, separated by a comma, such as `"Compact,notnull"`:

- **Domain:** `Full` covers every date a `LocalDate` can hold. `Compact` uses fewer bytes but covers only years 0000 to 9999.
- **Nullability:** `nullable` or `notnull`.

Without `codec_args`, the codec uses `Full` and `nullable`.

</Param>
<Param name="use_dictionary" type="bool" optional>

Whether the writer dictionary-encodes the column without applying the dictionary limits. Applies only when writing, and only to `String` columns, including arrays and vectors of `String`.

- `False` (default): the writer tries [dictionary encoding](https://en.wikipedia.org/wiki/Dictionary_coder) first. If a row group's portion of the column exceeds the `max_dictionary_keys` or `max_dictionary_size` limit passed to [`write`](./writeTable.md), [`write_partitioned`](./writePartitioned.md), or [`batch_write`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.batch_write), the writer discards the dictionary and writes that portion with plain encoding.
- `True`: the writer ignores both limits. A row group whose portion of the column is all null still gets plain encoding.

The writer keeps the column's dictionary and encoded pages for each row group in memory, so `True` on a high-cardinality column can exhaust the JVM heap.

</Param>
<Param name="unsigned_long_target" type="UnsignedLongTarget | None" optional>

The Deephaven type to read an unsigned 64-bit integer (`UINT_64`) column as, given as a member of the [`UnsignedLongTarget`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.UnsignedLongTarget) enum from `deephaven.parquet`. Default is `None`.

Only reads use this parameter, and only for columns that carry the `UINT_64` [logical type](../../../how-to-guides/data-import-export/parquet-formats.md#unexpected-logical-type-mappings). Writing never uses it, because Deephaven never writes `UINT_64`.

Options are:

- `UnsignedLongTarget.BIG_INTEGER`: Read the column as `java.math.BigInteger`, which represents every `UINT_64` value exactly.
- `UnsignedLongTarget.BIG_DECIMAL`: Read the column as `java.math.BigDecimal` with a scale of zero, which represents every `UINT_64` value exactly.
- `UnsignedLongTarget.LONG`: Read the column as `long`. Values greater than 2<sup>63</sup> - 1 have no `long` representation. The call to `read` succeeds, but accessing a Parquet data page (a block of stored values) that contains such a value raises an error.
- `UnsignedLongTarget.SIGNED_LONG`: Read the column as `long`, reinterpreting the bit pattern as signed. Values greater than 2<sup>63</sup> - 1 read as negative numbers. The value 2<sup>63</sup> reads as [`NULL_LONG`](../../query-language/types/nulls.md), Deephaven's null value for `long`, so it is indistinguishable from an actual null.

When Deephaven infers the table definition from the file, this setting picks the column type, and `None` is the same as `UnsignedLongTarget.BIG_INTEGER`.

When [`read`](./readTable.md) receives `table_definition`, that definition sets the column type:

- An `unsigned_long_target` whose target type differs from the declared column type raises an error.
- If the definition declares the column `long` and `unsigned_long_target` is `None`, Deephaven reads it as `UnsignedLongTarget.LONG` does, so any value greater than 2<sup>63</sup> - 1 raises an error. Set `UnsignedLongTarget.SIGNED_LONG` for the signed reinterpretation instead.

The same check applies to [`write`](./writeTable.md), [`write_partitioned`](./writePartitioned.md), and [`batch_write`](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.batch_write) when they receive `table_definition`. The write still ignores the target itself.

For guidance on choosing a target, see [Reading `UINT_64` as a `long`](../../../how-to-guides/data-import-export/parquet-formats.md#reading-uint_64-as-a-long).

</Param>
</ParamTable>

## Returns

A `ColumnInstruction` object that tells Deephaven how to read or write a particular column.

## Examples

> [!NOTE]
> The following examples write to and read from `/data` in Deephaven. For more information on how this location in Deephaven relates to the local file system, see [Access your file system with Docker bind mounts](../../../conceptual/docker-data-volumes.md).

The following example uses a `ColumnInstruction` that maps the Deephaven column `X` to the Parquet column `PX`. With this instruction, [`write`](./writeTable.md) writes `X` to the file as `PX`, and [`read`](./readTable.md) reads `PX` back as `X`. Reading the file without the instruction keeps the Parquet name `PX`.

```python order=result,result_raw
from deephaven import new_table
from deephaven.column import int_col
from deephaven.parquet import ColumnInstruction, read, write

source = new_table([int_col("X", [1, 2, 3])])

instruction = ColumnInstruction(column_name="X", parquet_column_name="PX")

write(source, "/data/renamed.parquet", col_instructions=[instruction])

result_raw = read("/data/renamed.parquet")
result = read("/data/renamed.parquet", col_instructions=[instruction])
```

The following example writes a `LocalDate` column with the [`LocalDateCodec`](/core/javadoc/io/deephaven/util/codec/LocalDateCodec.html), using its compact, non-nullable representation. The file records the codec, so reading it back needs no `ColumnInstruction`.

`LocalDate` already has a native Parquet `DATE` mapping, so it normally does not need a codec. The codec writes the column as opaque binary that other Parquet readers cannot interpret as dates. This example uses it only to demonstrate `codec_name` and `codec_args`.

```python order=result
from deephaven import empty_table
from deephaven.parquet import ColumnInstruction, read, write

source = empty_table(3).update("TradeDate = LocalDate.of(2024, 1, i + 1)")

instruction = ColumnInstruction(
    column_name="TradeDate",
    parquet_column_name="TradeDate",
    codec_name="io.deephaven.util.codec.LocalDateCodec",
    codec_args="Compact,notnull",
)

write(source, "/data/trade_dates.parquet", col_instructions=[instruction])

result = read("/data/trade_dates.parquet")
```

The following example uses `unsigned_long_target` to read an unsigned 64-bit integer column as a `long` instead of the default `java.math.BigInteger`. The example requires a Parquet file with a `UINT_64` column, which Deephaven does not write.

```python skip-test
from deephaven.parquet import ColumnInstruction, UnsignedLongTarget, read

instruction = ColumnInstruction(
    column_name="UInt64Column",
    parquet_column_name="UInt64Column",
    unsigned_long_target=UnsignedLongTarget.LONG,
)
result = read("/data/unsigned.parquet", col_instructions=[instruction])
```

## Related documentation

- [Access your file system with Docker bind mounts](../../../conceptual/docker-data-volumes.md)
- [Read Parquet files into Deephaven tables](../../../how-to-guides/data-import-export/parquet-import.md)
- [Export Deephaven tables to Parquet files](../../../how-to-guides/data-import-export/parquet-export.md)
- [Supported Parquet formats](../../../how-to-guides/data-import-export/parquet-formats.md)
- [`read`](./readTable.md)
- [`write`](./writeTable.md)
- [`write_partitioned`](./writePartitioned.md)
- [Nulls](../../query-language/types/nulls.md)
- [`batch_write` Pydoc](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.batch_write)
- [`ColumnInstruction` Pydoc](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.ColumnInstruction)
- [`UnsignedLongTarget` Pydoc](/core/pydoc/code/deephaven.parquet.html#deephaven.parquet.UnsignedLongTarget)
- [`ObjectCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/ObjectCodec.html)
- [`BigDecimalCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/BigDecimalCodec.html)
- [`BigIntegerCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/BigIntegerCodec.html)
- [`LocalDateCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/LocalDateCodec.html)
- [`LocalTimeCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/LocalTimeCodec.html)
- [`ZonedDateTimeCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/ZonedDateTimeCodec.html)
- [`SimpleByteArrayCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/SimpleByteArrayCodec.html)
- [`UTF8StringAsByteArrayCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/UTF8StringAsByteArrayCodec.html)
- [`StringBooleanMapCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/StringBooleanMapCodec.html)
- [`StringDoubleMapCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/StringDoubleMapCodec.html)
- [`StringFloatMapCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/StringFloatMapCodec.html)
- [`StringIntMapCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/StringIntMapCodec.html)
- [`StringLongMapCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/StringLongMapCodec.html)
- [`StringStringMapCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/StringStringMapCodec.html)
- [`SerializableCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/SerializableCodec.html)
- [`ExternalizableCodec` Javadoc](/core/javadoc/io/deephaven/util/codec/ExternalizableCodec.html)
- [`ParquetTools` Javadoc](/core/javadoc/io/deephaven/parquet/table/ParquetTools.html)
