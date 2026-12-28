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
    BarrageSchema,
    ColumnEncoding,
    DictWidth,
    RunEndWidth,
    build_schema,
    export_schema,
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

    def _export(self, schema: BarrageSchema) -> pa.Table:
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

    def test_column_encoding_repr(self):
        self.assertEqual("RunEndWidth.INT32", repr(RunEndWidth.INT32))
        self.assertEqual("DictWidth.INT8", repr(DictWidth.INT8))
        self.assertEqual(
            "ColumnEncoding(run_end=RunEndWidth.INT32, dictionary=None)",
            repr(ColumnEncoding(run_end=RunEndWidth.INT32)),
        )
        self.assertEqual(
            "ColumnEncoding(run_end=RunEndWidth.INT64, dictionary=DictWidth.INT16)",
            repr(ColumnEncoding(RunEndWidth.INT64, DictWidth.INT16)),
        )

    def test_column_names(self):
        self.assertEqual(
            ["Sym", "Block", "Value"], build_schema(self.source).column_names
        )
        self.assertEqual(
            ["Sym", "Block", "Value"], build_schema(self.source.definition).column_names
        )
        self.assertEqual([], build_schema().column_names)

    def test_encodings(self):
        schema = build_schema(
            self.source,
            encodings={
                "Sym": ColumnEncoding(dictionary=DictWidth.INT16),
                "Block": ColumnEncoding(
                    run_end=RunEndWidth.INT32, dictionary=DictWidth.INT32
                ),
            },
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

    def test_encoding_none_clears(self):
        schema = build_schema(
            self.source,
            force_encoding_detection=True,
            encodings={"Sym": None, "Block": None},
        )
        exported = self._export(schema)
        self.assertEqual(pa.string(), exported.schema.field("Sym").type)
        self.assertEqual(pa.int32(), exported.schema.field("Block").type)

    def test_exclude(self):
        schema = build_schema(
            self.source,
            encodings={"Block": ColumnEncoding(dictionary=DictWidth.INT32)},
            exclude="Sym",
        )
        self.assertEqual(["Block", "Value"], schema.column_names)
        self.assertEqual(["Block", "Value"], schema.to_pyarrow().names)
        self.assertEqual(
            ["Block"], build_schema(self.source, exclude=["Sym", "Value"]).column_names
        )
        # a column the schema leaves out is not sent
        schema.check_compatibility(self.source)
        schema.check_compatibility(self.source.drop_columns("Sym"))
        self.assertEqual(["Block", "Value"], self._export(schema).schema.names)

        with self.assertRaises(DHError) as cm:
            build_schema(schema, exclude="Sym")
        self.assertIn("No column Sym", str(cm.exception))
        with self.assertRaises(ValueError):
            build_schema(self.source, column_types={"Sym": pa.string()}, exclude="Sym")
        with self.assertRaises(ValueError):
            build_schema(
                self.source,
                encodings={"Sym": ColumnEncoding(dictionary=DictWidth.INT32)},
                exclude=["Sym"],
            )

    def test_table_with_attribute_starts_from_attribute(self):
        attribute = build_schema(
            self.source,
            encodings={"Sym": ColumnEncoding(dictionary=DictWidth.INT16)},
            exclude="Block",
        )
        annotated = self.source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: attribute})
        schema = build_schema(annotated)
        self.assertEqual(["Sym", "Value"], schema.column_names)
        self.assertEqual(
            ColumnEncoding(dictionary=DictWidth.INT16), schema.column_encoding("Sym")
        )
        # forced detection keeps the attribute's columns and replaces the attribute's encodings with the detected ones
        redetected = build_schema(annotated, force_encoding_detection=True)
        self.assertEqual(["Sym", "Value"], redetected.column_names)
        detected = build_schema(self.source, force_encoding_detection=True)
        for name in ["Sym", "Value"]:
            self.assertEqual(
                detected.column_encoding(name), redetected.column_encoding(name), name
            )
        # the definition starts over from the table's columns
        fresh = build_schema(annotated.definition)
        self.assertEqual(["Sym", "Block", "Value"], fresh.column_names)
        self.assertIsNone(fresh.column_encoding("Sym"))

    def test_attribute_reads_back_as_barrage_schema(self):
        schema = build_schema(
            self.source, encodings={"Sym": ColumnEncoding(dictionary=DictWidth.INT32)}
        )
        annotated = self.source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})
        attribute = annotated.attributes()[BARRAGE_SCHEMA_ATTRIBUTE]
        self.assertIsInstance(attribute, BarrageSchema)
        self.assertEqual(schema, attribute)
        self.assertEqual(
            ColumnEncoding(dictionary=DictWidth.INT32), attribute.column_encoding("Sym")
        )

    def test_barrage_schema_needs_java_schema(self):
        with self.assertRaises(TypeError):
            BarrageSchema("not a schema")
        with self.assertRaises(TypeError):
            BarrageSchema(self.source.j_table)
        with self.assertRaises(TypeError):
            BarrageSchema.from_pyarrow("not a schema")

    def test_export_follows_schema_order(self):
        schema = build_schema(
            column_types={"Block": pa.int64(), "Sym": pa.string()},
            encodings={"Sym": ColumnEncoding(dictionary=DictWidth.INT16)},
        )
        schema.check_compatibility(self.source)
        exported = self._export(schema)
        self.assertEqual(["Block", "Sym"], exported.schema.names)
        self.assertEqual(pa.int64(), exported.schema.field("Block").type)
        self.assertTrue(pa.types.is_dictionary(exported.schema.field("Sym").type))
        plain = dharrow.to_arrow(self.source.view(["Block", "Sym"]))
        for name in ["Block", "Sym"]:
            self.assertEqual(
                plain.column(name).to_pylist(), exported.column(name).to_pylist(), name
            )

    def test_column_encoding(self):
        both = ColumnEncoding(run_end=RunEndWidth.INT64, dictionary=DictWidth.INT8)
        schema = build_schema(
            self.source,
            encodings={
                "Sym": ColumnEncoding(dictionary=DictWidth.INT16),
                "Block": ColumnEncoding(run_end=RunEndWidth.INT32),
            },
        )
        self.assertEqual(
            ColumnEncoding(dictionary=DictWidth.INT16), schema.column_encoding("Sym")
        )
        self.assertEqual(
            ColumnEncoding(run_end=RunEndWidth.INT32), schema.column_encoding("Block")
        )
        self.assertIsNone(schema.column_encoding("Value"))
        self.assertIsNone(
            build_schema(schema, encodings={"Sym": None}).column_encoding("Sym")
        )

        rebuilt = build_schema(schema, encodings={"Sym": both})
        self.assertEqual(both, rebuilt.column_encoding("Sym"))
        # a schema read from pyarrow works too
        self.assertEqual(
            both,
            BarrageSchema.from_pyarrow(rebuilt.to_pyarrow()).column_encoding("Sym"),
        )
        self.assertEqual(
            ColumnEncoding(dictionary=DictWidth.INT32),
            BarrageSchema.from_pyarrow(
                pa.schema([pa.field("S", pa.dictionary(pa.int32(), pa.string()))])
            ).column_encoding("S"),
        )

        with self.assertRaises(DHError):
            schema.column_encoding("Nope")

    def test_column_encoding_of_export_schema(self):
        # without an attached schema, the export schema holds every column, encoded as auto-detection chose
        exported = export_schema(self.source)
        self.assertIsInstance(exported, BarrageSchema)
        self.assertEqual(["Sym", "Block", "Value"], exported.column_names)
        # with an attached schema, the export schema follows the attachment exactly
        attached = build_schema(
            self.source, encodings={"Sym": ColumnEncoding(dictionary=DictWidth.INT32)}
        )
        exported = export_schema(
            self.source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: attached})
        )
        self.assertEqual(
            ColumnEncoding(dictionary=DictWidth.INT32), exported.column_encoding("Sym")
        )
        self.assertIsNone(exported.column_encoding("Block"))

    def test_wire_field(self):
        schema = build_schema(
            self.source,
            column_types={"Block": pa.timestamp("ms")},
            encodings={
                "Block": ColumnEncoding(run_end=RunEndWidth.INT32),
                "Sym": ColumnEncoding(dictionary=DictWidth.INT32),
            },
        )
        block = schema.wire_field("Block")
        self.assertEqual("Block", block.name)
        self.assertEqual(pa.timestamp("ms"), block.type)
        self.assertEqual(pa.string(), schema.wire_field("Sym").type)

        with self.assertRaises(DHError):
            schema.wire_field("Nope")

    def test_column_type_field_keeps_nullability_and_metadata(self):
        schema = build_schema(
            self.source,
            column_types={
                "Block": pa.field(
                    "ignored",
                    pa.int32(),
                    nullable=False,
                    metadata={"deephaven:type": "java.lang.Integer", "note": "kept"},
                )
            },
        )
        block = schema.wire_field("Block")
        self.assertEqual("Block", block.name)
        self.assertFalse(block.nullable)
        self.assertEqual(
            {b"deephaven:type": b"java.lang.Integer", b"note": b"kept"}, block.metadata
        )
        self.assertEqual(block.metadata, schema.to_pyarrow().field("Block").metadata)

        # a bare type keeps nothing but the type
        bare = build_schema(schema, column_types={"Block": pa.int32()})
        self.assertTrue(bare.wire_field("Block").nullable)
        self.assertFalse(bare.wire_field("Block").metadata)

    def test_run_end_encoded_column_nullability(self):
        # a run-end encoded type takes the nullability of the type's values, which pyarrow always makes nullable
        from_type = build_schema(
            self.source,
            column_types={
                "Block": pa.field(
                    "Block", pa.run_end_encoded(pa.int32(), pa.int32()), nullable=False
                )
            },
        )
        self.assertTrue(from_type.wire_field("Block").nullable)

        # a non-nullable field of the values type with a run-end encoding gives a non-nullable column
        from_field = build_schema(
            self.source,
            column_types={"Block": pa.field("Block", pa.int32(), nullable=False)},
            encodings={"Block": ColumnEncoding(run_end=RunEndWidth.INT32)},
        )
        self.assertFalse(from_field.wire_field("Block").nullable)
        self.assertEqual(
            ColumnEncoding(run_end=RunEndWidth.INT32),
            from_field.column_encoding("Block"),
        )

    def test_unreadable_pyarrow_type_raises_dherror(self):
        unreadable = pa.schema([pa.field("D", pa.decimal32(5, 2))])
        with self.assertRaises(DHError):
            BarrageSchema.from_pyarrow(unreadable)
        with self.assertRaises(DHError):
            build_schema(unreadable)
        with self.assertRaises(DHError):
            build_schema(self.source, column_types={"Block": pa.decimal32(5, 2)})

    def test_to_pyarrow_matches_export(self):
        schema = build_schema(
            self.source, encodings={"Sym": ColumnEncoding(dictionary=DictWidth.INT32)}
        )
        built = schema.to_pyarrow()
        self.assertIsInstance(built, pa.Schema)
        self.assertEqual(["Sym", "Block", "Value"], built.names)
        self.assertEqual(
            pa.dictionary(pa.int32(), pa.string()), built.field("Sym").type
        )
        exported = self._export(schema)
        self.assertEqual(exported.schema.field("Sym").type, built.field("Sym").type)

    def test_nested_types_export_to_pyarrow(self):
        # complex nested wire types, built with build_schema, exported, and read by pyarrow as an Arrow client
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
        column_types = {
            "U": union,
            "ML": pa.map_(pa.string(), pa.list_(pa.int64())),
            "MM": pa.map_(pa.string(), pa.map_(pa.string(), pa.string())),
        }
        build_schema(source, column_types=column_types).check_compatibility(source)
        for encoding in [None, ColumnEncoding(run_end=RunEndWidth.INT32)]:
            with self.subTest(encoding=encoding):
                schema = build_schema(
                    source, column_types=column_types, encodings={"U": encoding}
                )
                exported = dharrow.to_arrow(
                    source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})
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

    def test_column_type_union(self):
        schema = build_schema(
            self.source,
            column_types={
                "Value": pa.dense_union(
                    [
                        pa.field("str_val", pa.string()),
                        pa.field("double_val", pa.float64()),
                    ]
                )
            },
        )
        exported = self._export(schema)
        value_type = exported.schema.field("Value").type
        self.assertTrue(pa.types.is_union(value_type))
        self.assertEqual("dense", value_type.mode)
        values = exported.column("Value").to_pylist()
        self.assertEqual("s0", values[0])
        self.assertEqual(1.0, values[1])

    def test_column_type_removes_source_encoding(self):
        encoded = build_schema(
            self.source, encodings={"Block": ColumnEncoding(run_end=RunEndWidth.INT16)}
        )
        # a new wire type starts unencoded
        retyped = build_schema(encoded, column_types={"Block": pa.int64()})
        self.assertEqual(pa.int64(), self._export(retyped).schema.field("Block").type)

        # encodings apply to the final wire type
        both = build_schema(
            encoded,
            encodings={"Block": ColumnEncoding(run_end=RunEndWidth.INT16)},
            column_types={"Block": pa.int64()},
        )
        block_type = self._export(both).schema.field("Block").type
        self.assertTrue(pa.types.is_run_end_encoded(block_type))
        self.assertEqual(pa.int16(), block_type.run_end_type)
        self.assertEqual(pa.int64(), block_type.value_type)

    def test_column_type_encoded_type_sets_encoding(self):
        schema = build_schema(
            self.source,
            column_types={
                "Block": pa.run_end_encoded(pa.int32(), pa.int32()),
                "Sym": pa.dictionary(pa.int8(), pa.string()),
            },
        )
        exported = self._export(schema)
        self.assertTrue(
            pa.types.is_run_end_encoded(exported.schema.field("Block").type)
        )
        sym_type = exported.schema.field("Sym").type
        self.assertTrue(pa.types.is_dictionary(sym_type))
        self.assertEqual(pa.int8(), sym_type.index_type)

    def test_column_type_rejects_unsigned_dictionary_index(self):
        with self.assertRaises(DHError) as cm:
            build_schema(
                self.source,
                column_types={"Sym": pa.dictionary(pa.uint8(), pa.string())},
            )
        self.assertIn("unsigned", str(cm.exception))

    def test_new_column_added_and_fails_compatibility_check(self):
        with self.assertRaises(DHError) as cm:
            build_schema(
                self.source,
                encodings={"Missing": ColumnEncoding(run_end=RunEndWidth.INT32)},
            )
        self.assertIn("No column Missing", str(cm.exception))
        schema = build_schema(self.source, column_types={"Missing": pa.int32()})
        self.assertEqual(["Sym", "Block", "Value", "Missing"], schema.column_names)
        with self.assertRaises(DHError) as cm:
            schema.check_compatibility(self.source)
        self.assertIn("fields that match no column [Missing]", str(cm.exception))

    def test_check_compatibility_reports_every_problem(self):
        schema = build_schema(
            self.source,
            column_types={"Block": pa.list_(pa.int32()), "Sym": pa.int32()},
        )
        with self.assertRaises(DHError) as cm:
            schema.check_compatibility(self.source.definition)
        self.assertIn("2 problems", str(cm.exception))
        self.assertIn("Column Block", str(cm.exception))
        self.assertIn("Column Sym", str(cm.exception))
        # a schema read from pyarrow is checked the same way
        with self.assertRaises(DHError) as cm:
            BarrageSchema.from_pyarrow(schema.to_pyarrow()).check_compatibility(
                self.source
            )
        self.assertIn("2 problems", str(cm.exception))
        with self.assertRaises(TypeError):
            schema.check_compatibility("not a table")

    def test_check_compatibility_with_another_table(self):
        schema = build_schema(
            self.source, encodings={"Sym": ColumnEncoding(dictionary=DictWidth.INT32)}
        )
        other = empty_table(10).update(
            ["Sym = `x` + i", "Block = (int) i", "Value = (Object) `v`"]
        )
        schema.check_compatibility(other)
        exported = dharrow.to_arrow(
            other.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})
        )
        self.assertTrue(pa.types.is_dictionary(exported.schema.field("Sym").type))

    def test_argument_type_checks(self):
        with self.assertRaises(TypeError):
            build_schema(self.source, encodings={"Sym": DictWidth.INT32})
        with self.assertRaises(TypeError):
            build_schema(self.source, encodings=[("Sym", None)])
        with self.assertRaises(TypeError):
            build_schema(self.source, column_types={"Sym": "string"})
        with self.assertRaises(TypeError):
            build_schema(self.source, column_types=[("Sym", pa.string())])

    def test_force_encoding_detection_needs_table(self):
        with self.assertRaises(TypeError):
            build_schema(self.source.definition, force_encoding_detection=True)
        with self.assertRaises(TypeError):
            build_schema(force_encoding_detection=True)
        with self.assertRaises(TypeError):
            build_schema("not a source")

    def test_from_pyarrow_schema(self):
        schema = build_schema(
            pa.schema(
                [
                    pa.field("Sym", pa.dictionary(pa.int32(), pa.string())),
                    pa.field("Block", pa.int32()),
                ]
            ),
            column_types={"Value": pa.string()},
        )
        self.assertEqual(["Sym", "Block", "Value"], schema.column_names)

        j_sym = schema.j_schema.findField("Sym")
        self.assertIsNotNone(j_sym.getDictionary())
        self.assertEqual(0, j_sym.getDictionary().getId())
        self.assertTrue(
            schema.j_schema.findField("Value")
            .getType()
            .getTypeID()
            .equals(_JArrowTypeID.Utf8)
        )

    def test_from_barrage_schema(self):
        schema = build_schema(
            self.source, encodings={"Sym": ColumnEncoding(dictionary=DictWidth.INT32)}
        )
        self.assertEqual(schema, build_schema(schema))
        self.assertEqual(schema, build_schema(BarrageSchema(schema.j_object)))

    def test_map_column(self):
        source = empty_table(3).update(["M = java.util.Map.of(`k` + i, (int) i)"])
        schema = build_schema(
            source, column_types={"M": pa.map_(pa.string(), pa.int32())}
        )
        exported = dharrow.to_arrow(
            source.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: schema})
        )
        self.assertTrue(pa.types.is_map(exported.schema.field("M").type))
        self.assertEqual([("k1", 1)], exported.column("M").to_pylist()[1])


if __name__ == "__main__":
    unittest.main()
