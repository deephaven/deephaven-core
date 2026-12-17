#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
"""This module builds the Arrow schema that tells Deephaven how to send a table's columns over Barrage and Arrow
Flight. Attach the built schema to a table under the ``BARRAGE_SCHEMA_ATTRIBUTE`` attribute:

.. code-block:: python

    from deephaven.barrage_schema import (
        BARRAGE_SCHEMA_ATTRIBUTE, ColumnEncoding, DictWidth, RunEndWidth, build_schema)
    import pyarrow as pa

    schema = build_schema(
        table,
        column_types={
            "Value": pa.dense_union([pa.field("str_val", pa.string()), pa.field("double_val", pa.float64())])
        },
        encodings={
            "Sym": ColumnEncoding(dictionary=DictWidth.INT16),
            "Status": ColumnEncoding(run_end=RunEndWidth.INT32),
        },
    )
    schema.check_compatibility(table)
    exported = table.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})

Each column has a wire type (the Arrow type the column is sent as) and an optional encoding (run-end encoding,
dictionary encoding, or both). ``build_schema`` sets the wire types in ``column_types`` first and the encodings in
``encodings`` after, so an encoding always applies to the column's final wire type.

An attached schema is followed exactly: the server's encoding auto-detection is off for the whole table, so a column
the schema leaves unencoded is sent unencoded. The schema lists the columns the server sends, in the order sent: a
table column the schema leaves out is not sent, and ``build_schema``'s ``exclude`` leaves a column out. Each field must
name a different table column, with a wire type the server can write for the column's type; the export of a schema
that does not fit the table fails. ``BarrageSchema.check_compatibility`` checks a schema against the table the schema
is for and reports every problem at once.

``BarrageSchema.column_encoding`` and ``BarrageSchema.wire_field`` read a column back from any schema, and
``export_schema`` returns the schema an export of a table sends, which shows the encodings auto-detection picks for a
table without an attached schema.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from enum import Enum

import jpy
import pyarrow as pa

from deephaven import DHError
from deephaven._wrapper import JObjectWrapper
from deephaven.table import Table, TableDefinition

_JTable = jpy.get_type("io.deephaven.engine.table.Table")
_JBarrageUtil = jpy.get_type("io.deephaven.extensions.barrage.util.BarrageUtil")
_JBarrageSchemaBuilder = jpy.get_type(
    "io.deephaven.extensions.barrage.util.BarrageSchemaBuilder"
)
_JWireType = jpy.get_type("io.deephaven.extensions.barrage.util.WireType")
_JColumnEncoding = jpy.get_type("io.deephaven.extensions.barrage.ColumnEncoding")
_JRunEndWidth = jpy.get_type(
    "io.deephaven.extensions.barrage.ColumnEncoding$RunEndWidth"
)
_JDictWidth = jpy.get_type("io.deephaven.extensions.barrage.ColumnEncoding$DictWidth")
_JArrowIpcUtil = jpy.get_type("io.deephaven.extensions.barrage.util.ArrowIpcUtil")
_JSchema = jpy.get_type("org.apache.arrow.vector.types.pojo.Schema")
_JField = jpy.get_type("org.apache.arrow.vector.types.pojo.Field")
_JArrowTypeID = jpy.get_type("org.apache.arrow.vector.types.pojo.ArrowType$ArrowTypeID")
_JByteArrayOutputStream = jpy.get_type("java.io.ByteArrayOutputStream")
_JList = jpy.get_type("java.util.List")

# "from" is a Python keyword, so the static factories are looked up by name.
_j_from = getattr(_JBarrageSchemaBuilder, "from")

BARRAGE_SCHEMA_ATTRIBUTE: str = _JTable.BARRAGE_SCHEMA_ATTRIBUTE
"""The name of the table attribute that holds a table's Barrage schema."""


class RunEndWidth(Enum):
    """The width of a run-end encoded column's ``run_ends`` index. ``INT16`` limits each record batch to 32,767 rows."""

    INT16 = _JRunEndWidth.INT16
    """16-bit run ends."""
    INT32 = _JRunEndWidth.INT32
    """32-bit run ends."""
    INT64 = _JRunEndWidth.INT64
    """64-bit run ends."""

    def __repr__(self) -> str:
        return f"{type(self).__name__}.{self.name}"


class DictWidth(Enum):
    """The width of a dictionary-encoded column's index. The dictionary can hold at most as many distinct values as the
    index can address."""

    INT8 = _JDictWidth.INT8
    """8-bit indices."""
    INT16 = _JDictWidth.INT16
    """16-bit indices."""
    INT32 = _JDictWidth.INT32
    """32-bit indices."""
    INT64 = _JDictWidth.INT64
    """64-bit indices."""

    def __repr__(self) -> str:
        return f"{type(self).__name__}.{self.name}"


@dataclass(frozen=True)
class ColumnEncoding:
    """The encoding of a column: run-end encoding, dictionary encoding, or both. With both, the column is sent as
    ``RunEndEncoded<Dictionary<values>>``.

    To add a facet to an existing encoding, use ``dataclasses.replace(encoding, dictionary=DictWidth.INT32)``.

    Raises:
        TypeError: if a facet is not a RunEndWidth or DictWidth member, or if both facets are None
    """

    run_end: RunEndWidth | None = None
    """The run-end encoding's index width, or None for no run-end encoding."""
    dictionary: DictWidth | None = None
    """The dictionary encoding's index width, or None for no dictionary encoding."""

    def __post_init__(self):
        if self.run_end is not None and not isinstance(self.run_end, RunEndWidth):
            raise TypeError(
                f"run_end must be a RunEndWidth, such as RunEndWidth.INT32, not {self.run_end!r}"
            )
        if self.dictionary is not None and not isinstance(self.dictionary, DictWidth):
            raise TypeError(
                f"dictionary must be a DictWidth, such as DictWidth.INT32, not {self.dictionary!r}"
            )
        if self.run_end is None and self.dictionary is None:
            raise TypeError(
                "a ColumnEncoding needs run_end, dictionary, or both; map the column to None in build_schema's "
                "encodings to send the column unencoded"
            )

    @property
    def j_column_encoding(self) -> jpy.JType:
        """The Java ColumnEncoding."""
        return _JColumnEncoding.of(
            self.run_end.value if self.run_end is not None else None,
            self.dictionary.value if self.dictionary is not None else None,
        )


def _j_schema_from_pa(schema: pa.Schema) -> jpy.JType:
    # The schema crosses to Java as an Arrow IPC schema message, as deephaven.arrow.to_table passes a pyarrow schema,
    # so every pyarrow type arrives intact (children, nullability, metadata, encodings) with no per-type mapping.
    return _JArrowIpcUtil.deserialize(jpy.byte_buffer(schema.serialize()))


def _pa_schema_from_j(j_schema: jpy.JType) -> pa.Schema:
    j_out = _JByteArrayOutputStream()
    _JArrowIpcUtil.serialize(j_out, j_schema)
    return pa.ipc.read_schema(pa.py_buffer(memoryview(j_out.toByteArray()).cast("B")))


def _column_encoding_from_j(j_encoding: jpy.JType) -> ColumnEncoding:
    j_run_end = j_encoding.runEndWidth()
    j_dictionary = j_encoding.dictWidth()
    return ColumnEncoding(
        run_end=RunEndWidth[j_run_end.name()] if j_run_end is not None else None,
        dictionary=DictWidth[j_dictionary.name()] if j_dictionary is not None else None,
    )


class BarrageSchema(JObjectWrapper):
    """An Arrow schema for ``BARRAGE_SCHEMA_ATTRIBUTE``: one field per column the server sends, in the order sent.

    ``build_schema`` and ``export_schema`` return a BarrageSchema, ``table.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE:
    schema})`` attaches one to a table, and ``table.attributes()[BARRAGE_SCHEMA_ATTRIBUTE]`` reads one back.
    ``BarrageSchema.from_pyarrow`` reads a pyarrow Schema.
    """

    j_object_type = _JSchema

    def __init__(self, j_schema: jpy.JType):
        """Wraps a Java Arrow Schema.

        Args:
            j_schema (jpy.JType): the Java Arrow Schema

        Raises:
            TypeError: if j_schema is not a Java Arrow Schema
        """
        if not (
            isinstance(j_schema, jpy.JType) and _JSchema.jclass.isInstance(j_schema)
        ):
            raise TypeError(
                f"j_schema must be a Java Arrow Schema, not {type(j_schema).__name__}"
            )
        self.j_schema = jpy.cast(j_schema, _JSchema)

    @staticmethod
    def from_pyarrow(schema: pa.Schema) -> BarrageSchema:
        """Reads a pyarrow Schema as a BarrageSchema, with every field's type, children, nullability, metadata, and
        encoding.

        Args:
            schema (pa.Schema): the pyarrow Schema

        Returns:
            the BarrageSchema

        Raises:
            TypeError: if schema is not a pyarrow Schema
            DHError: if Deephaven cannot read a field's type
        """
        if not isinstance(schema, pa.Schema):
            raise TypeError(
                f"schema must be a pyarrow Schema, not {type(schema).__name__}"
            )
        try:
            return BarrageSchema(_j_schema_from_pa(schema))
        except Exception as e:
            raise DHError(e, "failed to read the pyarrow Schema.") from e

    @property
    def j_object(self) -> jpy.JType:
        return self.j_schema

    @property
    def column_names(self) -> list[str]:
        """The names of the schema's columns, in the order sent."""
        return [str(field.getName()) for field in self.j_schema.getFields().toArray()]

    def to_pyarrow(self) -> pa.Schema:
        """Returns the schema as a pyarrow Schema, for inspection. Attach the BarrageSchema, not this pyarrow Schema, to
        a table.

        Returns:
            the pyarrow Schema

        Raises:
            DHError
        """
        try:
            return _pa_schema_from_j(self.j_schema)
        except Exception as e:
            raise DHError(e, "failed to convert the Barrage schema to pyarrow.") from e

    def column_encoding(self, name: str) -> ColumnEncoding | None:
        """Returns a column's encoding: the run-end encoding, dictionary encoding, or both that the column's field
        applies over the wire type.

        Args:
            name (str): the column name

        Returns:
            the encoding, or None when the column is sent unencoded

        Raises:
            DHError: if the schema has no field name
        """
        try:
            j_optional = _JBarrageUtil.schemaColumnEncoding(self.j_schema, name)
        except Exception as e:
            raise DHError(e, f"failed to get the encoding of column {name}.") from e
        return (
            _column_encoding_from_j(j_optional.get())
            if j_optional.isPresent()
            else None
        )

    def wire_field(self, name: str) -> pa.Field:
        """Returns a column's unencoded field: the wire type, with children, nullability, and metadata, without the
        run-end or top-level dictionary encoding ``column_encoding`` returns.

        Args:
            name (str): the column name

        Returns:
            the unencoded field

        Raises:
            DHError: if the schema has no field name
        """
        try:
            j_field = _JBarrageUtil.schemaWireField(self.j_schema, name)
            return _pa_schema_from_j(_JSchema(_JList.of(j_field))).field(0)
        except Exception as e:
            raise DHError(e, f"failed to get the wire field of column {name}.") from e

    def check_compatibility(self, table: Table | TableDefinition) -> None:
        """Checks the schema as the ``BARRAGE_SCHEMA_ATTRIBUTE`` of a table, and reports every problem at once: the
        schema fields must each name a different table column, and a column the schema leaves out is not sent; the
        server must be able to write each column's type as the column's wire type; and each encoding must apply to the
        column, so no array, vector, or map column may be dictionary encoded.

        Args:
            table (Table | TableDefinition): the table the schema is for, or the table's definition

        Raises:
            TypeError: if table is not a Table or a TableDefinition
            DHError: listing every problem found
        """
        if isinstance(table, Table):
            j_definition = table.j_table.getDefinition()
        elif isinstance(table, TableDefinition):
            j_definition = table.j_table_definition
        else:
            raise TypeError(
                f"table must be a Table or a TableDefinition, not {type(table).__name__}"
            )
        try:
            _JBarrageUtil.schemaCheckCompatibility(self.j_schema, j_definition)
        except Exception as e:
            raise DHError(e, "the Barrage schema does not fit the table.") from e


def _j_builder(
    source: Table | TableDefinition | BarrageSchema | pa.Schema | None,
    force_encoding_detection: bool,
) -> jpy.JType:
    if source is None:
        return _JBarrageSchemaBuilder.empty()
    if isinstance(source, Table):
        return _j_from(source.j_table, force_encoding_detection)
    if isinstance(source, TableDefinition):
        return _j_from(source.j_table_definition)
    if isinstance(source, BarrageSchema):
        return _j_from(source.j_schema)
    if isinstance(source, pa.Schema):
        return _j_from(_j_schema_from_pa(source))
    raise TypeError(
        f"source must be a Table, a TableDefinition, a BarrageSchema, a pyarrow Schema, or None, "
        f"not {type(source).__name__}"
    )


def _put_column(j_builder: jpy.JType, name: str, data_type: pa.DataType | pa.Field):
    field = (
        data_type.with_name(name)
        if isinstance(data_type, pa.Field)
        else pa.field(name, data_type)
    )
    j_field = jpy.cast(
        _j_schema_from_pa(pa.schema([field])).getFields().get(0), _JField
    )
    is_encoded = (
        j_field.getType().getTypeID().equals(_JArrowTypeID.RunEndEncoded)
        or j_field.getDictionary() is not None
    )
    # a Field states nullability and metadata, which only putField keeps
    if is_encoded or isinstance(data_type, pa.Field):
        j_builder.putField(j_field)
    else:
        j_builder.putColumn(name, _JWireType.of(j_field))


def build_schema(
    source: Table | TableDefinition | BarrageSchema | pa.Schema | None = None,
    *,
    column_types: Mapping[str, pa.DataType | pa.Field] | None = None,
    encodings: Mapping[str, ColumnEncoding | None] | None = None,
    exclude: str | Sequence[str] | None = None,
    force_encoding_detection: bool = False,
) -> BarrageSchema:
    """Builds the schema for ``BARRAGE_SCHEMA_ATTRIBUTE``: the source's columns, with the wire types in
    ``column_types`` set first, the encodings in ``encodings`` applied to the final wire types, and the columns in
    ``exclude`` left out. Every dictionary is numbered from 0. The build checks only what needs no table; pass the
    result's ``check_compatibility`` the table the schema is for.

    The source decides the starting columns:

    * a Table: what the table exports. A table with a ``BARRAGE_SCHEMA_ATTRIBUTE`` starts from the attribute, so a
      change keeps the rest of the attribute; a table without the attribute starts as its TableDefinition does. With
      ``force_encoding_detection=True``, every column's encoding is replaced by the encoding the server's
      auto-detection picks for the table now, even over the attribute's encodings: the columns and wire types still
      come from the attribute, and a column the detection picks nothing for is unencoded. The detection reads the
      table's data once, and the result is fixed in the built schema.
    * a TableDefinition: one column per column definition, each with the wire type a default export uses for the
      column's type, and no encoding. Pass ``table.definition`` to start over from a table's column definitions and
      ignore the table's ``BARRAGE_SCHEMA_ATTRIBUTE``.
    * a BarrageSchema or a pyarrow Schema: the schema's columns, wire types, and encodings. A run-end or dictionary
      encoded field becomes a column with the values type and that encoding, so the built schema sends the column
      encoded the same way.
    * None: no columns, so ``column_types`` lists every column.

    The source only seeds the columns, so a schema seeded from one table can be attached to another.

    Args:
        source (Table | TableDefinition | BarrageSchema | pa.Schema | None): the starting point; default None
        column_types (Mapping[str, pa.DataType | pa.Field] | None): the wire type of each column to replace or add;
            new columns are added at the end, in the mapping's order. A new wire type starts unencoded, since an encoding is chosen for
            a wire type: the source's encoding of the column is removed. Union, map, and list types come with their
            children, for example ``pa.dense_union([...])`` or ``pa.map_(pa.string(), pa.string())``; a union branch,
            map key, or map value whose values are a Java class other than the Arrow type's default names the class
            in the child's ``deephaven:type`` metadata. A ``pa.Field`` also keeps the field's nullability and
            metadata, and the field's name is replaced by the column name. A ``pa.run_end_encoded(...)`` or
            ``pa.dictionary(...)`` type sets both the wire type (the values type) and the encoding; run ends must be
            ``pa.int16()``, ``pa.int32()``, or ``pa.int64()``, a dictionary index must be a signed integer type, and a
            run-end encoded column takes the nullability of the type's values, which pyarrow always makes nullable.
            For a non-nullable run-end encoded column, give a non-nullable ``pa.Field`` of the values type here and the
            run-end encoding in ``encodings``.
        encodings (Mapping[str, ColumnEncoding | None] | None): the encoding of each column, replacing the column's
            encoding; None sends the column unencoded. Applied after ``column_types``.
        exclude (str | Sequence[str] | None): the columns to leave out of the schema, so the server does not send them
        force_encoding_detection (bool): with a Table source, whether every column starts with the encoding the
            server's auto-detection picks, replacing the encodings of the table's ``BARRAGE_SCHEMA_ATTRIBUTE``; a
            column whose attribute wire type is a list, union, or map keeps only the run-end part of a detected
            encoding. Default False

    Returns:
        the BarrageSchema, ready for ``table.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})``

    Raises:
        TypeError: if an argument has the wrong type, or force_encoding_detection is True without a Table source
        ValueError: if exclude names a column that column_types or encodings also names
        DHError: if a column in encodings or exclude is not in the schema, or Deephaven cannot read a wire type
    """
    if force_encoding_detection and not isinstance(source, Table):
        raise TypeError("force_encoding_detection needs a Table source")
    column_types = {} if column_types is None else column_types
    encodings = {} if encodings is None else encodings
    if not isinstance(column_types, Mapping):
        raise TypeError(
            f"column_types must be a mapping of column names to pyarrow types, not {type(column_types).__name__}"
        )
    if not isinstance(encodings, Mapping):
        raise TypeError(
            f"encodings must be a mapping of column names to ColumnEncoding, not {type(encodings).__name__}"
        )
    for name, data_type in column_types.items():
        if not isinstance(data_type, (pa.DataType, pa.Field)):
            raise TypeError(
                f"column_types[{name!r}] must be a pyarrow DataType or Field, not {type(data_type).__name__}"
            )
    for name, encoding in encodings.items():
        if encoding is not None and not isinstance(encoding, ColumnEncoding):
            raise TypeError(
                f"encodings[{name!r}] must be a ColumnEncoding or None, not {type(encoding).__name__}"
            )
    exclude = (
        []
        if exclude is None
        else [exclude]
        if isinstance(exclude, str)
        else list(exclude)
    )
    both = [name for name in exclude if name in column_types or name in encodings]
    if both:
        raise ValueError(
            f"exclude names columns that column_types or encodings also names: {both}"
        )

    try:
        j_builder = _j_builder(source, force_encoding_detection)
        for name, data_type in column_types.items():
            _put_column(j_builder, name, data_type)
        for name, encoding in encodings.items():
            if encoding is None:
                j_builder.clearEncoding(name)
            else:
                j_builder.putEncoding(name, encoding.j_column_encoding)
        for name in exclude:
            j_builder.removeColumn(name)
        return BarrageSchema(j_builder.build())
    except TypeError:
        raise
    except Exception as e:
        raise DHError(e, "failed to build the Barrage schema.") from e


def export_schema(table: Table) -> BarrageSchema:
    """Returns the schema an export of a table sends: the attached ``BARRAGE_SCHEMA_ATTRIBUTE``, or, for a table
    without one, the default wire types with the encodings the server's auto-detection picks for the table's current
    data.

    Args:
        table (Table): the table

    Returns:
        the BarrageSchema

    Raises:
        DHError
    """
    try:
        return BarrageSchema(_JBarrageUtil.schemaFromTable(table.j_table))
    except Exception as e:
        raise DHError(e, "failed to get the export schema of the table.") from e
