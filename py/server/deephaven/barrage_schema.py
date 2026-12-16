#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
"""This module builds the Arrow schema that tells Deephaven how to send a table's columns over Barrage and Arrow
Flight. Attach the built schema to a table under the ``BARRAGE_SCHEMA_ATTRIBUTE`` attribute:

.. code-block:: python

    from deephaven.barrage_schema import (
        BARRAGE_SCHEMA_ATTRIBUTE, BarrageSchemaBuilder, ColumnEncoding, DictWidth, RunEndWidth, check_compatibility)
    import pyarrow as pa

    schema = (
        BarrageSchemaBuilder(table)
        .put_column("Value", pa.dense_union([pa.field("str_val", pa.string()), pa.field("double_val", pa.float64())]))
        .put_encoding("Sym", ColumnEncoding(dictionary=DictWidth.INT16))
        .put_encoding("Status", ColumnEncoding(run_end=RunEndWidth.INT32))
        .build()
    )
    check_compatibility(schema, table)
    exported = table.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})

Each column has a wire type (the Arrow type the column is sent as) and an optional encoding (run-end encoding,
dictionary encoding, or both). Set a column's wire type first and the column's encoding after: ``put_column`` replaces
the column, so the call sets the wire type and removes any encoding, while ``put_encoding`` changes only the encoding.
An encoding is chosen for a wire type, so a new wire type starts unencoded.

An attached schema is followed exactly: the server's encoding auto-detection is off for the whole table, so a column
the schema leaves unencoded is sent unencoded. The schema lists the columns the server sends, in the order sent: a
table column the schema leaves out is not sent, and ``remove_column`` leaves a column out. Each field must name a
different table column; the server rejects any other schema at export. Pass the built schema to
``check_compatibility`` to check the schema against the table the schema is for and get every problem at once.

``column_encoding`` and ``wire_field`` read a column back from any schema, and ``export_schema`` returns the schema an
export of a table sends, which shows the encodings auto-detection picks for a table without an attached schema.
"""

from __future__ import annotations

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
                "a ColumnEncoding needs run_end, dictionary, or both; use BarrageSchemaBuilder.clear_encoding to "
                "remove a column's encoding"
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


class BarrageSchemaBuilder(JObjectWrapper):
    """Builds the Arrow schema for ``BARRAGE_SCHEMA_ATTRIBUTE``.

    The starting point decides the builder's columns:

    * a Table: what the table exports. A table with a ``BARRAGE_SCHEMA_ATTRIBUTE`` starts from the attribute, imported
      as a schema source is, so a change keeps the rest of the attribute, and ``auto_detect_encoding`` is ignored. A
      table without the attribute starts as its TableDefinition does; with ``auto_detect_encoding=True``, each column
      also starts with the encoding the server's auto-detection picks for the table when the builder is created; the
      detection reads the table's data once, and the result is fixed in the built schema.
    * a TableDefinition: one column per table column, each with the wire type a default export uses for the column's
      type, and no encoding. Pass ``table.definition`` to start over from a table's columns and ignore the table's
      ``BARRAGE_SCHEMA_ATTRIBUTE``.
    * a pyarrow Schema, or a Java Arrow Schema such as ``table.j_table.getAttribute(BARRAGE_SCHEMA_ATTRIBUTE)``: the
      schema's columns, wire types, and encodings. A run-end or dictionary encoded field becomes a column with the
      values type and that encoding, so the built schema sends the column encoded the same way.
    * nothing: no columns.

    The starting point only seeds the columns: the builder keeps no table, so a schema seeded from one table can be
    attached to another. ``put_column`` with a new name adds the column at the end.
    """

    j_object_type = _JBarrageSchemaBuilder

    def __init__(
        self,
        source: Table | TableDefinition | pa.Schema | jpy.JType | None = None,
        *,
        auto_detect_encoding: bool = False,
    ):
        """Creates a builder.

        Args:
            source (Table | TableDefinition | pa.Schema | jpy.JType | None): the starting point; see the class
                documentation
            auto_detect_encoding (bool): with a Table that has no ``BARRAGE_SCHEMA_ATTRIBUTE``, whether each column
                starts with the encoding the server's auto-detection picks; default False

        Raises:
            TypeError: if auto_detect_encoding is True without a Table, or source is not a supported type
            DHError
        """
        if auto_detect_encoding and not isinstance(source, Table):
            raise TypeError("auto_detect_encoding needs a Table source")
        try:
            if source is None:
                self.j_builder = _JBarrageSchemaBuilder.empty()
            elif isinstance(source, Table):
                self.j_builder = _j_from(source.j_table, auto_detect_encoding)
            elif isinstance(source, TableDefinition):
                self.j_builder = _j_from(source.j_table_definition)
            elif isinstance(source, pa.Schema):
                self.j_builder = _j_from(_j_schema_from_pa(source))
            elif isinstance(source, jpy.JType) and _JSchema.jclass.isInstance(source):
                self.j_builder = _j_from(jpy.cast(source, _JSchema))
            else:
                raise TypeError(
                    f"source must be a Table, a TableDefinition, a pyarrow Schema, a Java Arrow Schema, or None, "
                    f"not {type(source).__name__}"
                )
        except TypeError:
            raise
        except Exception as e:
            raise DHError(e, "failed to create a BarrageSchemaBuilder.") from e

    @property
    def j_object(self) -> jpy.JType:
        return self.j_builder

    @property
    def column_names(self) -> list[str]:
        """The names of the builder's columns, in schema order."""
        return list(self.j_builder.getColumnNames().toArray())

    def __contains__(self, name: object) -> bool:
        """Whether the builder has a column named name: whether put_column would replace a column or add one."""
        return isinstance(name, str) and bool(self.j_builder.hasColumn(name))

    def __repr__(self) -> str:
        return str(self.j_builder.toString())

    def remove_column(self, name: str) -> BarrageSchemaBuilder:
        """Removes a column, for example a column the table the schema is for does not have.

        Args:
            name (str): the column name

        Returns:
            this builder

        Raises:
            DHError: if the builder has no column name
        """
        try:
            self.j_builder.removeColumn(name)
            return self
        except Exception as e:
            raise DHError(e, f"failed to remove column {name}.") from e

    def put_column(
        self, name: str, data_type: pa.DataType | pa.Field
    ) -> BarrageSchemaBuilder:
        """Replaces a column with a pyarrow type and no encoding: an encoding set before, read from a source schema, or
        picked by auto-detection is removed, since an encoding is chosen for a wire type. Call put_encoding after
        put_column to encode the column.

        Union, map, and list types come with their children, for example ``pa.dense_union([...])`` or
        ``pa.map_(pa.string(), pa.string())``. A union branch, map key, or map value whose values are a Java class other
        than the Arrow type's default names the class in the child's metadata, for example
        ``pa.field("zdt", pa.timestamp("ns", "America/New_York"), metadata={"deephaven:type":
        "java.time.ZonedDateTime"})``.

        A ``pa.Field`` also keeps the field's nullability and metadata, so a field can carry a top-level
        ``deephaven:type`` to have a receiving Deephaven reader create a column of another type.

        A ``pa.run_end_encoded(...)`` or ``pa.dictionary(...)`` type sets both the wire type (the values type) and the
        encoding, with the dictionary id chosen at ``build()``. Run ends must be ``pa.int16()``, ``pa.int32()``, or
        ``pa.int64()``, and a dictionary index must be a signed integer type.

        Args:
            name (str): the column name
            data_type (pa.DataType | pa.Field): the wire type; for a Field, the field's name is replaced by name, and
                the field's nullability and metadata are kept

        Returns:
            this builder

        Raises:
            DHError
        """
        try:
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
                self.j_builder.putField(j_field)
            else:
                self.j_builder.putColumn(name, _JWireType.of(j_field))
            return self
        except Exception as e:
            raise DHError(e, f"failed to put column {name}.") from e

    def put_encoding(self, name: str, encoding: ColumnEncoding) -> BarrageSchemaBuilder:
        """Sets a column's encoding, replacing any previous encoding; the column's wire type is kept. Call after any
        put_column for the column, since put_column removes the encoding.

        Args:
            name (str): the column name
            encoding (ColumnEncoding): the encoding; use clear_encoding to remove an encoding

        Returns:
            this builder

        Raises:
            TypeError: if encoding is not a ColumnEncoding
            DHError
        """
        if not isinstance(encoding, ColumnEncoding):
            raise TypeError(
                f"encoding must be a ColumnEncoding, not {type(encoding).__name__}; use clear_encoding to remove "
                f"an encoding"
            )
        try:
            self.j_builder.putEncoding(name, encoding.j_column_encoding)
            return self
        except Exception as e:
            raise DHError(e, f"failed to put the encoding of column {name}.") from e

    def clear_encoding(self, name: str) -> BarrageSchemaBuilder:
        """Removes a column's encoding, so the column is sent as the column's wire type.

        Args:
            name (str): the column name

        Returns:
            this builder

        Raises:
            DHError
        """
        try:
            self.j_builder.clearEncoding(name)
            return self
        except Exception as e:
            raise DHError(e, f"failed to clear the encoding of column {name}.") from e

    def build(self) -> jpy.JType:
        """Builds the schema: one field per column, in order, with each column's encoding applied and every dictionary
        numbered from 0. Checks only what needs no table; pass the result to check_compatibility to check the schema
        against the table the schema is for.

        Returns:
            the Java Arrow Schema, ready for ``table.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})``

        Raises:
            DHError
        """
        try:
            return self.j_builder.build()
        except Exception as e:
            raise DHError(e, "failed to build the Barrage schema.") from e

    def build_pyarrow(self) -> pa.Schema:
        """Builds the schema, as build does, and returns the schema as a pyarrow Schema, for inspection. Attach the
        result of build, not this pyarrow Schema, to a table.

        Returns:
            the pyarrow Schema

        Raises:
            DHError
        """
        try:
            return _pa_schema_from_j(self.j_builder.build())
        except Exception as e:
            raise DHError(e, "failed to build the Barrage schema.") from e


def _j_schema(schema: jpy.JType | pa.Schema) -> jpy.JType:
    if isinstance(schema, pa.Schema):
        return _j_schema_from_pa(schema)
    if isinstance(schema, jpy.JType) and _JSchema.jclass.isInstance(schema):
        return jpy.cast(schema, _JSchema)
    raise TypeError(
        f"schema must be a Java Arrow Schema or a pyarrow Schema, not {type(schema).__name__}"
    )


def export_schema(table: Table) -> jpy.JType:
    """Returns the schema an export of a table sends: the attached ``BARRAGE_SCHEMA_ATTRIBUTE``, or, for a table
    without one, the default wire types with the encodings the server's auto-detection picks for the table's current
    data.

    Args:
        table (Table): the table

    Returns:
        the Java Arrow Schema

    Raises:
        DHError
    """
    try:
        return _JBarrageUtil.schemaFromTable(table.j_table)
    except Exception as e:
        raise DHError(e, "failed to get the export schema of the table.") from e


def column_encoding(schema: jpy.JType | pa.Schema, name: str) -> ColumnEncoding | None:
    """Returns a column's encoding in a schema: the run-end encoding, dictionary encoding, or both that the column's
    field applies over the wire type.

    Args:
        schema (jpy.JType | pa.Schema): the schema, such as the result of ``BarrageSchemaBuilder.build``, a table's
            ``BARRAGE_SCHEMA_ATTRIBUTE``, or ``export_schema(table)``
        name (str): the column name

    Returns:
        the encoding, or None when the column is sent unencoded

    Raises:
        TypeError: if schema is not a Java Arrow Schema or a pyarrow Schema
        DHError: if the schema has no field name
    """
    j_schema = _j_schema(schema)
    try:
        j_optional = _JBarrageUtil.schemaColumnEncoding(j_schema, name)
    except Exception as e:
        raise DHError(e, f"failed to get the encoding of column {name}.") from e
    return _column_encoding_from_j(j_optional.get()) if j_optional.isPresent() else None


def wire_field(schema: jpy.JType | pa.Schema, name: str) -> pa.Field:
    """Returns a column's unencoded field in a schema: the wire type, with children, nullability, and metadata, without
    the run-end or top-level dictionary encoding ``column_encoding`` returns.

    Args:
        schema (jpy.JType | pa.Schema): the schema
        name (str): the column name

    Returns:
        the unencoded field

    Raises:
        TypeError: if schema is not a Java Arrow Schema or a pyarrow Schema
        DHError: if the schema has no field name
    """
    j_schema = _j_schema(schema)
    try:
        j_field = _JBarrageUtil.schemaWireField(j_schema, name)
        return _pa_schema_from_j(_JSchema(_JList.of(j_field))).field(0)
    except Exception as e:
        raise DHError(e, f"failed to get the wire field of column {name}.") from e


def check_compatibility(
    schema: jpy.JType | pa.Schema, table: Table | TableDefinition
) -> None:
    """Checks a schema as the ``BARRAGE_SCHEMA_ATTRIBUTE`` of a table, and reports every problem at once: the schema
    fields must each name a different table column, and a column the schema leaves out is not sent; the server must be
    able to write each column's type as the column's wire type; and each encoding must apply to the column, so no
    array, vector, or map column may be dictionary encoded.

    Args:
        schema (jpy.JType | pa.Schema): the schema, such as the result of ``BarrageSchemaBuilder.build``
        table (Table | TableDefinition): the table the schema is for, or the table's definition

    Raises:
        TypeError: if schema is not a Java Arrow Schema or a pyarrow Schema, or table is not a Table or a
            TableDefinition
        DHError: listing every problem found
    """
    j_schema = _j_schema(schema)
    if isinstance(table, Table):
        j_definition = table.j_table.getDefinition()
    elif isinstance(table, TableDefinition):
        j_definition = table.j_table_definition
    else:
        raise TypeError(
            f"table must be a Table or a TableDefinition, not {type(table).__name__}"
        )
    try:
        _JBarrageUtil.schemaCheckCompatibility(j_schema, j_definition)
    except Exception as e:
        raise DHError(e, "the Barrage schema does not fit the table.") from e
