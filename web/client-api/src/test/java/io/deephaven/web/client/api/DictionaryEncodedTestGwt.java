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
import jsinterop.base.Js;

public class DictionaryEncodedTestGwt extends AbstractAsyncGwtTestCase {

    // Scripts that build two dictionary-encoded tables, requesting the encoding through BarrageSchema.
    // dict_table_annotated has two columns:
    // DictStr: alternating "hello" / "world"
    // DictInt: alternating 10 / 20
    // dict_null_table_annotated has one column:
    // DictNullStr: null for rows 0-2, "foo" for rows 3-5
    private final TableSourceBuilder tables = new TableSourceBuilder()
            .script("from deephaven import empty_table\n"
                    + "from deephaven.barrage_schema import BARRAGE_SCHEMA_ATTRIBUTE, BarrageSchemaBuilder, "
                    + "ColumnEncoding, DictWidth")
            .script("_flat_dict",
                    "empty_table(6).update(["
                            + "\"DictStr=(String)(i%2==0?`hello`:`world`)\","
                            + "\"DictInt=(int)(i%2==0?10:20)\"])")
            .script("_flat_null",
                    "empty_table(6).update([\"DictNullStr=i<3?null:(String)`foo`\"])")
            .script("_dict32 = ColumnEncoding(dictionary=DictWidth.INT32)")
            // annotated tables: the BarrageSchema attribute asks the server for dictionary encoding
            .script("dict_table_annotated",
                    "_flat_dict.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: BarrageSchemaBuilder(_flat_dict)"
                            + ".put_encoding('DictStr', _dict32).put_encoding('DictInt', _dict32).build()})")
            .script("dict_null_table_annotated",
                    "_flat_null.with_attributes({BARRAGE_SCHEMA_ATTRIBUTE: BarrageSchemaBuilder(_flat_null)"
                            + ".put_encoding('DictNullStr', _dict32).build()})");

    public void testDictColumnTypes() {
        connect(tables)
                .then(table("dict_table_annotated"))
                .then(table -> {
                    delayTestFinish(5000);
                    assertEquals("java.lang.String", table.findColumn("DictStr").getType());
                    assertEquals("int", table.findColumn("DictInt").getType());
                    assertEquals(6., table.getSize(), 0);
                    return Promise.resolve(table);
                })
                .then(this::finish).catch_(this::report);
    }

    public void testDictSubscription() {
        connect(tables)
                .then(table("dict_table_annotated"))
                .then(table -> {
                    delayTestFinish(7000);
                    DataOptions.SubscriptionOptions options = new DataOptions.SubscriptionOptions();
                    options.columns = Js.cast(table.getColumns());
                    TableSubscription sub = table.createSubscription(options);
                    return assertUpdateReceived(sub, data -> validateDictValues(table, data), 5000)
                            .then(ignore -> Promise.resolve(table));
                })
                .then(this::finish).catch_(this::report);
    }

    public void testDictSnapshot() {
        connect(tables)
                .then(table("dict_table_annotated"))
                .then(table -> {
                    delayTestFinish(7000);
                    DataOptions.SnapshotOptions opts = new DataOptions.SnapshotOptions();
                    opts.columns = Js.cast(table.getColumns());
                    opts.rows = Js.uncheckedCast(JsRangeSet.ofRange(0, 5));
                    return table.createSnapshot(opts).then(data -> {
                        validateDictValues(table, data);
                        return Promise.resolve(table);
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testDictViewport() {
        connect(tables)
                .then(table("dict_table_annotated"))
                .then(table -> {
                    delayTestFinish(7000);
                    table.setViewport(0, 5, null);
                    return assertUpdateReceived(table, data -> validateDictValues(table, data), 5000);
                })
                .then(this::finish).catch_(this::report);
    }

    public void testDictNulls() {
        connect(tables)
                .then(table("dict_null_table_annotated"))
                .then(table -> {
                    delayTestFinish(7000);
                    table.setViewport(0, 5, null);
                    return assertUpdateReceived(table, data -> {
                        JsArray<? extends TableData.Row> rows = data.getRows();
                        Column dictNullStr = table.findColumn("DictNullStr");
                        for (int i = 0; i < 3; i++) {
                            assertNull("Expected null at row " + i, rows.getAt(i).get(dictNullStr));
                        }
                        for (int i = 3; i < 6; i++) {
                            assertEquals("Expected 'foo' at row " + i, "foo",
                                    rows.getAt(i).get(dictNullStr).asString());
                        }
                    }, 5000);
                })
                .then(this::finish).catch_(this::report);
    }

    private static void validateDictValues(JsTable table, TableData data) {
        JsArray<? extends TableData.Row> rows = data.getRows();
        assertEquals(6, rows.length);

        Column dictStr = table.findColumn("DictStr");
        Column dictInt = table.findColumn("DictInt");

        String[] expectedStrs = {"hello", "world", "hello", "world", "hello", "world"};
        int[] expectedInts = {10, 20, 10, 20, 10, 20};

        for (int i = 0; i < 6; i++) {
            TableData.Row row = rows.getAt(i);
            assertEquals("DictStr[" + i + "]", expectedStrs[i], row.get(dictStr).asString());
            assertEquals("DictInt[" + i + "]", expectedInts[i], row.get(dictInt).asInt());
        }
    }

    @Override
    public String getModuleName() {
        return "io.deephaven.web.DeephavenIntegrationTest";
    }
}
