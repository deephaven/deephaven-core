//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.web.client.api;

import com.google.gwt.junit.DoNotRunWith;
import com.google.gwt.junit.Platform;
import elemental2.core.JsArray;
import elemental2.promise.Promise;
import io.deephaven.web.client.api.subscription.DataOptions;
import io.deephaven.web.client.api.subscription.TableSubscription;
import io.deephaven.web.client.api.tree.JsTreeTable;
import io.deephaven.web.client.api.tree.TreeViewportData;
import jsinterop.base.Js;

@DoNotRunWith(Platform.HtmlUnitBug)
public class RunEndEncodedTestGwt extends AbstractAsyncGwtTestCase {

    // Scripts that build run-end encoded tables, requesting the encoding through BarrageSchema.
    // ree_table_annotated has two columns:
    // 1) RepInt: runs of 0, 1, and 2
    // 2) RepStr: runs of "hello" and "world"
    private final TableSourceBuilder tables = new TableSourceBuilder()
            .script("from deephaven import empty_table\n"
                    + "from deephaven.barrage_schema import BARRAGE_SCHEMA_ATTRIBUTE, BarrageSchemaBuilder, "
                    + "ColumnEncoding, DictWidth, RunEndWidth")
            .script("_ree32 = ColumnEncoding(run_end=RunEndWidth.INT32)")
            // flat source tables
            .script("_flat_ree",
                    "empty_table(6).update(["
                            + "\"RepInt=(int)(i<2?0:i<4?1:2)\","
                            + "\"RepStr=(String)(i<3?`hello`:`world`)\"])")
            .script("_flat_null",
                    "empty_table(6).update([\"RepNullInt=i<3?null:42\"])")
            // annotated tables: the BarrageSchema attribute asks the server for run-end encoding
            .script("ree_table_annotated",
                    "_flat_ree.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: BarrageSchemaBuilder(_flat_ree)"
                            + ".put_encoding('RepInt', _ree32).put_encoding('RepStr', _ree32).build()})")
            .script("ree_null_table_annotated",
                    "_flat_null.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: BarrageSchemaBuilder(_flat_null)"
                            + ".put_encoding('RepNullInt', _ree32).build()})")
            // doubly-encoded RunEndEncoded<Dictionary<...>>: exercises the reader's nested dictionary registration
            // for a REE<Dict> column
            .script("_flat_reedict",
                    "empty_table(6).update([\"RepStr=(String)(i<3?`hello`:`world`)\"])")
            .script("reedict_table_annotated",
                    "_flat_reedict.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: BarrageSchemaBuilder(_flat_reedict)"
                            + ".put_encoding('RepStr', ColumnEncoding(run_end=RunEndWidth.INT32, "
                            + "dictionary=DictWidth.INT32)).build()})")
            // tree table source: 11 rows, all children share Parent=0, Category has two runs
            .script("_flat_tree_ree",
                    "empty_table(11).update(["
                            + "\"ID=i\","
                            + "\"Parent=i==0 ? null : (int)0\","
                            + "\"Category=(String)(i<6?`A`:`B`)\"])")
            // annotate the source before building the tree so the attribute is inherited
            .script("ree_tree_table",
                    "_flat_tree_ree.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: BarrageSchemaBuilder(_flat_tree_ree)"
                            + ".put_encoding('Category', _ree32).build()}).tree('ID', 'Parent')");

    public void testReeColumnTypes() {
        connect(tables)
                .then(table("ree_table_annotated"))
                .then(table -> {
                    delayTestFinish(5000);
                    assertEquals("int", table.findColumn("RepInt").getType());
                    assertEquals("java.lang.String", table.findColumn("RepStr").getType());
                    assertEquals(6., table.getSize(), 0);
                    return Promise.resolve(table);
                })
                .then(this::finish).catch_(this::report);
    }

    public void testReeSubscription() {
        connect(tables)
                .then(table("ree_table_annotated"))
                .then(table -> {
                    delayTestFinish(7000);
                    DataOptions.SubscriptionOptions options = new DataOptions.SubscriptionOptions();
                    options.columns = Js.cast(table.getColumns());
                    TableSubscription sub = table.createSubscription(options);
                    return assertUpdateReceived(sub, data -> validateReeValues(table, data), 5000)
                            .then(ignore -> Promise.resolve(table));
                })
                .then(this::finish).catch_(this::report);
    }

    public void testReeSnapshot() {
        connect(tables)
                .then(table("ree_table_annotated"))
                .then(table -> {
                    delayTestFinish(7000);
                    DataOptions.SnapshotOptions opts = new DataOptions.SnapshotOptions();
                    opts.columns = Js.cast(table.getColumns());
                    opts.rows = Js.uncheckedCast(JsRangeSet.ofRange(0, 5));
                    return table.createSnapshot(opts).then(data -> {
                        validateReeValues(table, data);
                        return Promise.resolve(table);
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testReeViewport() {
        connect(tables)
                .then(table("ree_table_annotated"))
                .then(table -> {
                    delayTestFinish(7000);
                    table.setViewport(0, 5, null);
                    return assertUpdateReceived(table, data -> validateReeValues(table, data), 5000);
                })
                .then(this::finish).catch_(this::report);
    }

    public void testReeNullsInRuns() {
        connect(tables)
                .then(table("ree_null_table_annotated"))
                .then(table -> {
                    delayTestFinish(7000);
                    table.setViewport(0, 5, null);
                    return assertUpdateReceived(table, data -> {
                        JsArray<? extends TableData.Row> rows = data.getRows();
                        Column repNullInt = table.findColumn("RepNullInt");
                        for (int i = 0; i < 3; i++) {
                            assertNull("Expected null at row " + i, rows.getAt(i).get(repNullInt));
                        }
                        for (int i = 3; i < 6; i++) {
                            assertEquals("Expected 42 at row " + i, 42,
                                    rows.getAt(i).get(repNullInt).asInt());
                        }
                    }, 5000);
                })
                .then(this::finish).catch_(this::report);
    }

    // Reads a doubly-encoded RunEndEncoded<Dictionary<...>> column: the client must run-expand the outer REE and
    // resolve the inner dictionary indices back to the logical String values.
    public void testReeDictSubscription() {
        connect(tables)
                .then(table("reedict_table_annotated"))
                .then(table -> {
                    delayTestFinish(7000);
                    assertEquals("java.lang.String", table.findColumn("RepStr").getType());
                    DataOptions.SubscriptionOptions options = new DataOptions.SubscriptionOptions();
                    options.columns = Js.cast(table.getColumns());
                    TableSubscription sub = table.createSubscription(options);
                    return assertUpdateReceived(sub, data -> {
                        JsArray<? extends TableData.Row> rows = data.getRows();
                        assertEquals(6, rows.length);
                        Column repStr = table.findColumn("RepStr");
                        String[] expected = {"hello", "hello", "hello", "world", "world", "world"};
                        for (int i = 0; i < 6; i++) {
                            assertEquals("RepStr[" + i + "]", expected[i], rows.getAt(i).get(repStr).asString());
                        }
                    }, 5000).then(ignore -> Promise.resolve(table));
                })
                .then(this::finish).catch_(this::report);
    }

    // Proves that REE encoding on the server is safe for tree tables: the client receives
    // REE-encoded snapshots correctly, and the expand interaction (client -> server) remains
    // a lightweight key-table control message — not an REE-encoded record batch.
    public void testReeTreeTable() {
        connect(tables)
                .then(session -> session.getTreeTable("ree_tree_table"))
                .then(treeTable -> {
                    delayTestFinish(10000);
                    treeTable.setViewport(0, 20, treeTable.getColumns(), null);
                    return treeTable.getViewportData()
                            .then(data -> Promise.resolve((TreeViewportData) data))
                            .then(data -> {
                                // Before any expand, only the root is visible
                                assertEquals(1d, data.getTreeSize());
                                Column category = treeTable.findColumn("Category");
                                assertEquals("A", data.getRows().getAt(0).get(category).asString());

                                // expand() sends a lightweight key-table update to the server,
                                // not an REE-encoded record batch
                                treeTable.expand(JsTreeTable.RowReferenceUnion.of(0), null);
                                return treeTable.<TreeViewportData>nextEvent(
                                        JsTreeTable.EVENT_UPDATED, 5000d);
                            })
                            .then(event -> {
                                TreeViewportData data = event.getDetail();
                                // root + 10 children all visible
                                assertEquals(11d, data.getTreeSize());

                                Column category = treeTable.findColumn("Category");
                                // rows 0-5 are the "A" run, rows 6-10 are the "B" run
                                for (int i = 0; i < 6; i++) {
                                    assertEquals("Category[" + i + "]", "A",
                                            data.getRows().getAt(i).get(category).asString());
                                }
                                for (int i = 6; i < 11; i++) {
                                    assertEquals("Category[" + i + "]", "B",
                                            data.getRows().getAt(i).get(category).asString());
                                }
                                return Promise.resolve(treeTable);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    private static void validateReeValues(JsTable table, TableData data) {
        JsArray<? extends TableData.Row> rows = data.getRows();
        assertEquals(6, rows.length);

        Column repInt = table.findColumn("RepInt");
        Column repStr = table.findColumn("RepStr");

        int[] expectedInts = {0, 0, 1, 1, 2, 2};
        String[] expectedStrs = {"hello", "hello", "hello", "world", "world", "world"};

        for (int i = 0; i < 6; i++) {
            TableData.Row row = rows.getAt(i);
            assertEquals("RepInt[" + i + "]", expectedInts[i], row.get(repInt).asInt());
            assertEquals("RepStr[" + i + "]", expectedStrs[i], row.get(repStr).asString());
        }
    }

    @Override
    public String getModuleName() {
        return "io.deephaven.web.DeephavenIntegrationTest";
    }
}
