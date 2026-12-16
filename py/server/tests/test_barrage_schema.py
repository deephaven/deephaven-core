#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
import dataclasses
import unittest

import jpy
import pyarrow as pa

from deephaven import DHError, empty_table
from deephaven import arrow as dharrow
from deephaven.barrage_schema import (
    BARRAGE_SCHEMA_ATTRIBUTE,
    BarrageSchemaBuilder,
    ColumnEncoding,
    DictWidth,
    RunEndWidth,
    check_compatibility,
    column_encoding,
    export_schema,
    wire_field,
)
from tests.testbase import BaseTestCase

_JArrowTypeID = jpy.get_type("org.apache.arrow.vector.types.pojo.ArrowType$ArrowTypeID")


class BarrageSchemaTestCase(BaseTestCase):
    def setUp(self) -> None:
        super().setUp()
        self.source = empty_table(100).update(
            [
                "Sym = i % 3 == 0 ? `AAPL` : `MSFT`",
                "Block = (int) (i / 10)",
                "Value = i % 2 == 0 ? (Object) (`s` + i) : (Object) Double.valueOf(i)",
            ]
        )

    def tearDown(self) -> None:
        self.source = None
        super().tearDown()

    def _export(self, schema) -> pa.Table:
        return dharrow.to_arrow(
            self.source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})
        )

    def test_column_encoding_validation(self):
        with self.assertRaises(TypeError):
            ColumnEncoding()
        with self.assertRaises(TypeError):
            ColumnEncoding(run_end=32)
        with self.assertRaises(TypeError):
            ColumnEncoding(dictionary=DictWidth.INT32, run_end=DictWidth.INT32)

        run_end = ColumnEncoding(run_end=RunEndWidth.INT32)
        both = dataclasses.replace(run_end, dictionary=DictWidth.INT16)
        self.assertEqual(RunEndWidth.INT32, both.run_end)
        self.assertEqual(DictWidth.INT16, both.dictionary)
        self.assertIsNone(run_end.dictionary)
        self.assertEqual(both, ColumnEncoding(RunEndWidth.INT32, DictWidth.INT16))

    def test_column_names(self):
        self.assertEqual(
            ["Sym", "Block", "Value"], BarrageSchemaBuilder(self.source).column_names
        )
        self.assertEqual(
            ["Sym", "Block", "Value"],
            BarrageSchemaBuilder(self.source.definition).column_names,
        )
        self.assertEqual([], BarrageSchemaBuilder().column_names)

    def test_put_encoding(self):
        schema = (
            BarrageSchemaBuilder(self.source)
            .put_encoding("Sym", ColumnEncoding(dictionary=DictWidth.INT16))
            .put_encoding(
                "Block",
                ColumnEncoding(run_end=RunEndWidth.INT32, dictionary=DictWidth.INT32),
            )
            .build()
        )
        exported = self._export(schema)

        sym_type = exported.schema.field("Sym").type
        self.assertTrue(pa.types.is_dictionary(sym_type))
        self.assertEqual(pa.int16(), sym_type.index_type)
        block_type = exported.schema.field("Block").type
        self.assertTrue(pa.types.is_run_end_encoded(block_type))
        self.assertTrue(pa.types.is_dictionary(block_type.value_type))

        plain = dharrow.to_arrow(self.source.drop_columns(["Value"]))
        for name in ["Sym", "Block"]:
            self.assertEqual(
                plain.column(name).to_pylist(), exported.column(name).to_pylist(), name
            )

    def test_clear_encoding(self):
        schema = (
            BarrageSchemaBuilder(self.source, auto_detect_encoding=True)
            .clear_encoding("Sym")
            .clear_encoding("Block")
            .build()
        )
        exported = self._export(schema)
        self.assertEqual(pa.string(), exported.schema.field("Sym").type)
        self.assertEqual(pa.int32(), exported.schema.field("Block").type)

    def test_remove_column(self):
        builder = BarrageSchemaBuilder(self.source).put_encoding(
            "Sym", ColumnEncoding(dictionary=DictWidth.INT32)
        )
        self.assertIs(builder, builder.remove_column("Sym"))
        self.assertEqual(["Block", "Value"], builder.column_names)
        self.assertNotIn("Sym", builder)
        self.assertEqual(["Block", "Value"], builder.build_pyarrow().names)
        # a column the schema leaves out is not sent
        check_compatibility(builder.build(), self.source)
        check_compatibility(builder.build(), self.source.drop_columns("Sym"))
        self.assertEqual(["Block", "Value"], self._export(builder.build()).schema.names)
        with self.assertRaises(DHError) as cm:
            builder.remove_column("Sym")
        self.assertIn("No column Sym", str(cm.exception))

    def test_table_with_attribute_starts_from_attribute(self):
        attribute = (
            BarrageSchemaBuilder(self.source)
            .remove_column("Block")
            .put_encoding("Sym", ColumnEncoding(dictionary=DictWidth.INT16))
            .build()
        )
        annotated = self.source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: attribute})
        builder = BarrageSchemaBuilder(annotated)
        self.assertEqual(["Sym", "Value"], builder.column_names)
        self.assertEqual(
            ColumnEncoding(dictionary=DictWidth.INT16),
            column_encoding(builder.build(), "Sym"),
        )
        # the attribute's encodings win over auto-detection
        self.assertEqual(
            ["Sym", "Value"],
            BarrageSchemaBuilder(annotated, auto_detect_encoding=True).column_names,
        )
        # the definition starts over from the table's columns
        fresh = BarrageSchemaBuilder(annotated.definition)
        self.assertEqual(["Sym", "Block", "Value"], fresh.column_names)
        self.assertIsNone(column_encoding(fresh.build(), "Sym"))

    def test_export_follows_schema_order(self):
        schema = (
            BarrageSchemaBuilder()
            .put_column("Block", pa.int64())
            .put_column("Sym", pa.string())
            .put_encoding("Sym", ColumnEncoding(dictionary=DictWidth.INT16))
            .build()
        )
        check_compatibility(schema, self.source)
        exported = self._export(schema)
        self.assertEqual(["Block", "Sym"], exported.schema.names)
        self.assertEqual(pa.int64(), exported.schema.field("Block").type)
        self.assertTrue(pa.types.is_dictionary(exported.schema.field("Sym").type))
        plain = dharrow.to_arrow(self.source.view(["Block", "Sym"]))
        for name in ["Block", "Sym"]:
            self.assertEqual(
                plain.column(name).to_pylist(), exported.column(name).to_pylist(), name
            )

    def test_contains(self):
        builder = BarrageSchemaBuilder(self.source)
        self.assertIn("Sym", builder)
        self.assertNotIn("sym", builder)
        self.assertNotIn("Nope", builder)
        self.assertNotIn(None, builder)
        self.assertNotIn(1, builder)

    def test_repr(self):
        builder = BarrageSchemaBuilder(self.source)
        self.assertIsInstance(repr(builder), str)
        self.assertEqual(str(builder.j_builder.toString()), repr(builder))

    def test_column_encoding(self):
        builder = (
            BarrageSchemaBuilder(self.source)
            .put_encoding("Sym", ColumnEncoding(dictionary=DictWidth.INT16))
            .put_encoding("Block", ColumnEncoding(run_end=RunEndWidth.INT32))
        )
        schema = builder.build()
        self.assertEqual(
            ColumnEncoding(dictionary=DictWidth.INT16), column_encoding(schema, "Sym")
        )
        self.assertEqual(
            ColumnEncoding(run_end=RunEndWidth.INT32), column_encoding(schema, "Block")
        )
        self.assertIsNone(column_encoding(schema, "Value"))
        builder.clear_encoding("Sym")
        self.assertIsNone(column_encoding(builder.build(), "Sym"))

        both = ColumnEncoding(run_end=RunEndWidth.INT64, dictionary=DictWidth.INT8)
        builder.put_encoding("Sym", both)
        self.assertEqual(both, column_encoding(builder.build(), "Sym"))
        # a pyarrow schema works too
        self.assertEqual(both, column_encoding(builder.build_pyarrow(), "Sym"))
        self.assertEqual(
            ColumnEncoding(dictionary=DictWidth.INT32),
            column_encoding(
                pa.schema([pa.field("S", pa.dictionary(pa.int32(), pa.string()))]), "S"
            ),
        )

        with self.assertRaises(DHError):
            column_encoding(schema, "Nope")
        with self.assertRaises(TypeError):
            column_encoding("not a schema", "Sym")

    def test_column_encoding_of_export_schema(self):
        # without an attached schema, the export schema holds every column, encoded as auto-detection chose
        self.assertEqual(
            ["Sym", "Block", "Value"], _j_field_names(export_schema(self.source))
        )
        # with an attached schema, the export schema follows the attachment exactly
        attached = (
            BarrageSchemaBuilder(self.source)
            .put_encoding("Sym", ColumnEncoding(dictionary=DictWidth.INT32))
            .build()
        )
        exported = export_schema(
            self.source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: attached})
        )
        self.assertEqual(
            ColumnEncoding(dictionary=DictWidth.INT32), column_encoding(exported, "Sym")
        )
        self.assertIsNone(column_encoding(exported, "Block"))

    def test_wire_field(self):
        schema = (
            BarrageSchemaBuilder(self.source)
            .put_column("Block", pa.timestamp("ms"))
            .put_encoding("Block", ColumnEncoding(run_end=RunEndWidth.INT32))
            .put_encoding("Sym", ColumnEncoding(dictionary=DictWidth.INT32))
            .build()
        )
        block = wire_field(schema, "Block")
        self.assertEqual("Block", block.name)
        self.assertEqual(pa.timestamp("ms"), block.type)
        self.assertEqual(pa.string(), wire_field(schema, "Sym").type)

        with self.assertRaises(DHError):
            wire_field(schema, "Nope")

    def test_put_column_field_keeps_nullability_and_metadata(self):
        builder = BarrageSchemaBuilder(self.source).put_column(
            "Block",
            pa.field(
                "ignored",
                pa.int32(),
                nullable=False,
                metadata={"deephaven:type": "java.lang.Integer", "note": "kept"},
            ),
        )
        block = wire_field(builder.build(), "Block")
        self.assertEqual("Block", block.name)
        self.assertFalse(block.nullable)
        self.assertEqual(
            {b"deephaven:type": b"java.lang.Integer", b"note": b"kept"}, block.metadata
        )
        self.assertEqual(
            block.metadata, builder.build_pyarrow().field("Block").metadata
        )

        # a bare type keeps nothing but the type
        builder.put_column("Block", pa.int32())
        self.assertTrue(wire_field(builder.build(), "Block").nullable)
        self.assertFalse(wire_field(builder.build(), "Block").metadata)

    def test_build_pyarrow_matches_build(self):
        builder = BarrageSchemaBuilder(self.source).put_encoding(
            "Sym", ColumnEncoding(dictionary=DictWidth.INT32)
        )
        built = builder.build_pyarrow()
        self.assertIsInstance(built, pa.Schema)
        self.assertEqual(["Sym", "Block", "Value"], built.names)
        self.assertEqual(
            pa.dictionary(pa.int32(), pa.string()), built.field("Sym").type
        )
        exported = self._export(builder.build())
        self.assertEqual(exported.schema.field("Sym").type, built.field("Sym").type)

    def test_nested_types_export_to_pyarrow(self):
        # complex nested wire types, built with the builder, exported, and read by pyarrow as an Arrow client
        source = empty_table(6).update(
            [
                "U = i % 2 == 0 ? (Object) (`s` + i) : (Object) new long[] {i, i + 1}",
                "ML = java.util.Map.of(`a`, new long[] {i})",
                "MM = java.util.Map.of(`a`, java.util.Map.of(`x`, `v` + i))",
                "A2 = new String[][] {new String[] {`a` + i, null}, new String[] {}}",
            ]
        )
        union = pa.dense_union(
            [pa.field("str", pa.string()), pa.field("longs", pa.list_(pa.int64()))]
        )
        builder = (
            BarrageSchemaBuilder(source)
            .put_column("U", union)
            .put_column("ML", pa.map_(pa.string(), pa.list_(pa.int64())))
            .put_column("MM", pa.map_(pa.string(), pa.map_(pa.string(), pa.string())))
        )
        check_compatibility(builder.build(), source)
        for encoding in [None, ColumnEncoding(run_end=RunEndWidth.INT32)]:
            with self.subTest(encoding=encoding):
                if encoding is not None:
                    builder.put_encoding("U", encoding)
                exported = dharrow.to_arrow(
                    source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: builder.build()})
                )
                u_type = exported.schema.field("U").type
                if encoding is None:
                    self.assertTrue(pa.types.is_union(u_type))
                else:
                    self.assertTrue(pa.types.is_run_end_encoded(u_type))
                    self.assertTrue(pa.types.is_union(u_type.value_type))
                self.assertEqual(
                    pa.map_(pa.string(), pa.list_(pa.int64())),
                    exported.schema.field("ML").type,
                )
                self.assertEqual(
                    [f"s{i}" if i % 2 == 0 else [i, i + 1] for i in range(6)],
                    exported.column("U").to_pylist(),
                )
                self.assertEqual(
                    [[("a", [i])] for i in range(6)], exported.column("ML").to_pylist()
                )
                self.assertEqual(
                    [[("a", [("x", f"v{i}")])] for i in range(6)],
                    exported.column("MM").to_pylist(),
                )
                self.assertEqual(
                    [[[f"a{i}", None], []] for i in range(6)],
                    exported.column("A2").to_pylist(),
                )

    def test_put_column_union(self):
        schema = (
            BarrageSchemaBuilder(self.source)
            .put_column(
                "Value",
                pa.dense_union(
                    [
                        pa.field("str_val", pa.string()),
                        pa.field("double_val", pa.float64()),
                    ]
                ),
            )
            .build()
        )
        exported = self._export(schema)
        value_type = exported.schema.field("Value").type
        self.assertTrue(pa.types.is_union(value_type))
        self.assertEqual("dense", value_type.mode)
        values = exported.column("Value").to_pylist()
        self.assertEqual("s0", values[0])
        self.assertEqual(1.0, values[1])

    def test_put_column_removes_encoding(self):
        # an encoding put before put_column is removed
        builder = BarrageSchemaBuilder(self.source).put_encoding(
            "Block", ColumnEncoding(run_end=RunEndWidth.INT16)
        )
        builder.put_column("Block", pa.int64())
        exported = self._export(builder.build())
        self.assertEqual(pa.int64(), exported.schema.field("Block").type)

        # an encoding put after put_column applies to the new wire type
        builder.put_encoding("Block", ColumnEncoding(run_end=RunEndWidth.INT16))
        block_type = self._export(builder.build()).schema.field("Block").type
        self.assertTrue(pa.types.is_run_end_encoded(block_type))
        self.assertEqual(pa.int16(), block_type.run_end_type)
        self.assertEqual(pa.int64(), block_type.value_type)

    def test_put_column_encoded_type_sets_encoding(self):
        schema = (
            BarrageSchemaBuilder(self.source)
            .put_column("Block", pa.run_end_encoded(pa.int32(), pa.int32()))
            .put_column("Sym", pa.dictionary(pa.int8(), pa.string()))
            .build()
        )
        exported = self._export(schema)
        self.assertTrue(
            pa.types.is_run_end_encoded(exported.schema.field("Block").type)
        )
        sym_type = exported.schema.field("Sym").type
        self.assertTrue(pa.types.is_dictionary(sym_type))
        self.assertEqual(pa.int8(), sym_type.index_type)

    def test_put_column_rejects_unsigned_dictionary_index(self):
        builder = BarrageSchemaBuilder(self.source)
        with self.assertRaises(DHError) as cm:
            builder.put_column("Sym", pa.dictionary(pa.uint8(), pa.string()))
        self.assertIn("unsigned", str(cm.exception))

    def test_new_column_added_and_fails_compatibility_check(self):
        builder = BarrageSchemaBuilder(self.source)
        with self.assertRaises(DHError):
            builder.put_encoding("Missing", ColumnEncoding(run_end=RunEndWidth.INT32))
        builder.put_column("Missing", pa.int32())
        self.assertEqual(["Sym", "Block", "Value", "Missing"], builder.column_names)
        builder.build()
        with self.assertRaises(DHError) as cm:
            check_compatibility(builder.build(), self.source)
        self.assertIn("fields that match no column [Missing]", str(cm.exception))

    def test_check_compatibility_reports_every_problem(self):
        builder = BarrageSchemaBuilder(self.source)
        builder.put_column("Block", pa.list_(pa.int32()))
        builder.put_column("Sym", pa.int32())
        with self.assertRaises(DHError) as cm:
            check_compatibility(builder.build(), self.source.definition)
        self.assertIn("2 problems", str(cm.exception))
        self.assertIn("Column Block", str(cm.exception))
        self.assertIn("Column Sym", str(cm.exception))
        # a pyarrow schema is checked the same way
        with self.assertRaises(DHError) as cm:
            check_compatibility(builder.build_pyarrow(), self.source)
        self.assertIn("2 problems", str(cm.exception))
        with self.assertRaises(TypeError):
            check_compatibility(builder.build(), "not a table")
        with self.assertRaises(TypeError):
            check_compatibility("not a schema", self.source)

    def test_check_compatibility_with_another_table(self):
        schema = (
            BarrageSchemaBuilder(self.source)
            .put_encoding("Sym", ColumnEncoding(dictionary=DictWidth.INT32))
            .build()
        )
        other = empty_table(10).update(
            ["Sym = `x` + i", "Block = (int) i", "Value = (Object) `v`"]
        )
        check_compatibility(schema, other)
        exported = dharrow.to_arrow(
            other.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})
        )
        self.assertTrue(pa.types.is_dictionary(exported.schema.field("Sym").type))

    def test_put_encoding_type_check(self):
        with self.assertRaises(TypeError):
            BarrageSchemaBuilder(self.source).put_encoding("Sym", None)

    def test_auto_detect_encoding_needs_table(self):
        with self.assertRaises(TypeError):
            BarrageSchemaBuilder(self.source.definition, auto_detect_encoding=True)
        with self.assertRaises(TypeError):
            BarrageSchemaBuilder(auto_detect_encoding=True)
        with self.assertRaises(TypeError):
            BarrageSchemaBuilder("not a source")

    def test_from_pyarrow_schema(self):
        builder = BarrageSchemaBuilder(
            pa.schema(
                [
                    pa.field("Sym", pa.dictionary(pa.int32(), pa.string())),
                    pa.field("Block", pa.int32()),
                ]
            )
        )
        builder.put_column("Value", pa.string())
        self.assertEqual(["Sym", "Block", "Value"], builder.column_names)

        j_schema = builder.build()
        j_sym = j_schema.findField("Sym")
        self.assertIsNotNone(j_sym.getDictionary())
        self.assertEqual(0, j_sym.getDictionary().getId())
        self.assertTrue(
            j_schema.findField("Value").getType().getTypeID().equals(_JArrowTypeID.Utf8)
        )

    def test_from_java_schema(self):
        j_schema = (
            BarrageSchemaBuilder(self.source)
            .put_encoding("Sym", ColumnEncoding(dictionary=DictWidth.INT32))
            .build()
        )
        rebuilt = BarrageSchemaBuilder(j_schema).build()
        self.assertTrue(j_schema.equals(rebuilt))

    def test_map_column(self):
        source = empty_table(3).update(["M = java.util.Map.of(`k` + i, (int) i)"])
        schema = (
            BarrageSchemaBuilder(source)
            .put_column("M", pa.map_(pa.string(), pa.int32()))
            .build()
        )
        exported = dharrow.to_arrow(
            source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})
        )
        self.assertTrue(pa.types.is_map(exported.schema.field("M").type))
        self.assertEqual([("k1", 1)], exported.column("M").to_pylist()[1])


def _j_field_names(j_schema) -> list[str]:
    return [str(field.getName()) for field in j_schema.getFields().toArray()]


if __name__ == "__main__":
    unittest.main()
