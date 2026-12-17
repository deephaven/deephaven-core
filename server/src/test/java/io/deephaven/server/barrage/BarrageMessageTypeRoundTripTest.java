//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.barrage;

import com.google.protobuf.CodedInputStream;
import dagger.BindsInstance;
import dagger.Component;
import io.deephaven.api.ColumnName;
import io.deephaven.api.RawString;
import io.deephaven.api.Selectable;
import io.deephaven.base.Pair;
import io.deephaven.base.verify.Assert;
import io.deephaven.client.impl.BarrageSubscriptionImpl.BarrageDataMarshaller;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.rowset.*;
import io.deephaven.engine.table.ModifiedColumnSet;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.TableUpdate;
import io.deephaven.engine.table.impl.InstrumentedTableUpdateListener;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.TableUpdateImpl;
import io.deephaven.engine.table.impl.TableUpdateValidator;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.engine.table.vectors.IntVectorColumnWrapper;
import io.deephaven.engine.testutil.*;
import io.deephaven.engine.testutil.generator.*;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.updategraph.UpdateSourceCombiner;
import io.deephaven.engine.util.TableDiff;
import io.deephaven.engine.util.TableTools;
import io.deephaven.extensions.barrage.BarrageMessageWriter;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.ColumnEncoding;
import io.deephaven.extensions.barrage.table.BarrageTable;
import io.deephaven.extensions.barrage.util.BarrageMessageReaderImpl;
import io.deephaven.extensions.barrage.util.BarrageProtoUtil;
import io.deephaven.extensions.barrage.util.BarrageSchemaBuilder;
import io.deephaven.extensions.barrage.util.BarrageUtil;
import io.deephaven.extensions.barrage.util.ExposedByteArrayOutputStream;
import io.deephaven.extensions.barrage.util.WireType;
import io.deephaven.extensions.barrage.util.GrpcMarshallingException;
import io.deephaven.server.arrow.ArrowModule;
import io.deephaven.server.session.SessionService;
import io.deephaven.server.util.Scheduler;
import io.deephaven.server.util.TestControlledScheduler;
import io.deephaven.test.types.OutOfBandTest;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.util.annotations.ReferentialIntegrity;
import io.deephaven.util.annotations.ScriptApi;
import io.deephaven.util.mutable.MutableInt;
import io.deephaven.vector.IntVector;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.StreamObserver;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.junit.Test;
import org.junit.experimental.categories.Category;

import javax.inject.Singleton;
import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.nio.ByteBuffer;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.util.*;
import java.util.function.Consumer;
import java.util.function.ObjIntConsumer;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import org.apache.arrow.flatbuf.Message;
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static io.deephaven.engine.table.impl.remote.ConstructSnapshot.SNAPSHOT_CHUNK_SIZE;
import static io.deephaven.engine.testutil.TstUtils.*;
import static io.deephaven.engine.util.TableTools.col;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.stringCol;
import static org.junit.Assert.*;

/**
 * Barrage round-trip coverage for column-type serialization: chunk types, non-Java-serializable types, nested arrays
 * and vectors, and dictionary-encoded columns.
 */
@Category(OutOfBandTest.class)
public class BarrageMessageTypeRoundTripTest extends BarrageMessageRoundTripTestBase {

    @Test
    public void testAllUniqueChunkTypeColumnSourcesWithValidityBuffers() {
        testAllUniqueChunkTypeColumnSources(false);
    }

    @Test
    public void testAllUniqueChunkTypeColumnSourcesWithDeephavenNulls() {
        testAllUniqueChunkTypeColumnSources(true);
    }

    private void testAllUniqueChunkTypeColumnSources(final boolean useDeephavenNulls) {
        this.useDeephavenNulls = useDeephavenNulls;

        final int MAX_STEPS = 100;
        for (int size : new int[] {10, 1000, 10000}) {
            SharedProducerForAllClients helper =
                    new SharedProducerForAllClients(1, 1, size, 0, new MutableInt(MAX_STEPS)) {
                        @Override
                        public void createTable() {
                            // note we use column name `Sym` instead of `objCol` for the groupBy op in #createNuggets
                            columnInfo = initColumnInfos(
                                    new String[] {"longCol", "intCol", "Sym", "byteCol", "doubleCol", "floatCol",
                                            "shortCol", "charCol", "boolCol", "strArrCol", "datetimeCol",
                                            "bytePrimArray", "intPrimArray"},
                                    new SortedLongGenerator(0, Long.MAX_VALUE - 1),
                                    new IntGenerator(10, 100, 0.1),
                                    new SetGenerator<>("a", "b", "c", "d"), // covers object
                                    new ByteGenerator((byte) 0, (byte) 127, 0.1),
                                    new DoubleGenerator(100.1, 200.1, 0.1),
                                    new FloatGenerator(100.1f, 200.1f, 0.1),
                                    new ShortGenerator((short) 0, (short) 20000, 0.1),
                                    new CharGenerator('a', 'z', 0.1),
                                    new BooleanGenerator(0.2),
                                    new SetGenerator<>(new String[] {"a", "b"}, new String[] {"0", "1"},
                                            new String[] {}, null),
                                    new UnsortedInstantGenerator(
                                            DateTimeUtils.parseInstant("2020-02-14T00:00:00 NY"),
                                            DateTimeUtils.parseInstant("2020-02-25T00:00:00 NY")),
                                    // uses var binary encoding
                                    new ByteArrayGenerator(Byte.MIN_VALUE, Byte.MAX_VALUE, 0, 32),
                                    // uses var list encoding
                                    new IntArrayGenerator(0, Integer.MAX_VALUE, 0, 32));
                            sourceTable = getTable(size / 4, random, columnInfo);
                        }
                    };

            final int maxSteps = MAX_STEPS * helper.numConsumerCoalesce * helper.numProducerCoalesce;
            helper.runTest(() -> {
                final long lastKey = (Math.abs(helper.random.nextLong()) % 16)
                        + (helper.sourceTable.isEmpty() ? -1 : helper.sourceTable.getRowSet().lastRowKey());
                final TableUpdateImpl update = new TableUpdateImpl();
                final int stepSize = Math.max(1, helper.size / maxSteps);
                update.added = RowSetFactory.fromRange(lastKey + 1, lastKey + stepSize);
                update.removed = i();
                if (helper.sourceTable.isEmpty()) {
                    update.modified = i();
                } else {
                    update.modified =
                            RowSetFactory.fromRange(Math.max(0, lastKey - stepSize), lastKey);
                    update.modified().writableCast().retain(helper.sourceTable.getRowSet());
                }
                update.shifted = RowSetShiftData.EMPTY;
                update.modifiedColumnSet = ModifiedColumnSet.EMPTY;

                final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
                updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateTableUpdates(update,
                        helper.random, helper.sourceTable, helper.columnInfo));
            });
        }
    }

    @Test
    public void testAllUniqueNonJavaSerRoundTripTypesWithValidityBuffers() {
        testAllUniqueNonJavaSerRoundTripTypes(false);
    }

    @Test
    public void testAllUniqueNonJavaSerRoundTripTypesWithDeephavenNulls() {
        testAllUniqueNonJavaSerRoundTripTypes(true);
    }

    private void testAllUniqueNonJavaSerRoundTripTypes(final boolean useDeephavenNulls) {
        this.useDeephavenNulls = useDeephavenNulls;

        final int MAX_STEPS = 100;
        for (int size : new int[] {10, 1000, 10000}) {
            SharedProducerForAllClients helper =
                    new SharedProducerForAllClients(1, 1, size, 0, new MutableInt(MAX_STEPS)) {
                        @Override
                        public void createTable() {
                            // note we use column name `Sym` instead of `objCol` for the groupBy op in #createNuggets
                            columnInfo = initColumnInfos(
                                    new String[] {"longCol", "intCol", "Sym", "byteCol", "doubleCol", "floatCol",
                                            "shortCol", "charCol", "boolCol", "strCol", "strArrCol", "datetimeCol",
                                            "zdtCol", "localTimeCol", "localDateCol"},
                                    new SortedLongGenerator(0, Long.MAX_VALUE - 1),
                                    new IntGenerator(10, 100, 0.1),
                                    new SetGenerator<>("a", "b", "c", "d"), // covers strings
                                    new ByteGenerator((byte) 0, (byte) 127, 0.1),
                                    new DoubleGenerator(100.1, 200.1, 0.1),
                                    new FloatGenerator(100.1f, 200.1f, 0.1),
                                    new ShortGenerator((short) 0, (short) 20000, 0.1),
                                    new CharGenerator('a', 'z', 0.1),
                                    new BooleanGenerator(0.2),
                                    new StringGenerator(),
                                    new SetGenerator<>(new String[] {"a", "b"}, new String[] {"0", "1"},
                                            new String[] {}, null),
                                    new UnsortedInstantGenerator(
                                            DateTimeUtils.parseInstant("2020-02-14T00:00:00 NY"),
                                            DateTimeUtils.parseInstant("2020-02-25T00:00:00 NY")),
                                    new SetGenerator<>(
                                            DateTimeUtils.parseInstant("2025-11-13T00:00:00 NY")
                                                    .atZone(ZoneId.of("UTC")),
                                            DateTimeUtils.parseInstant("2025-11-14T00:00:00 NY")
                                                    .atZone(ZoneId.of("UTC")),
                                            null),
                                    new SetGenerator<>(
                                            LocalTime.of(10, 30, 45),
                                            LocalTime.of(14, 15, 30),
                                            LocalTime.of(22, 45, 0),
                                            null),
                                    new SetGenerator<>(
                                            LocalDate.of(2025, 11, 13),
                                            LocalDate.of(2025, 11, 14),
                                            LocalDate.of(2025, 11, 15),
                                            null));
                            sourceTable = getTable(size / 4, random, columnInfo);
                        }
                    };

            final int maxSteps = MAX_STEPS * helper.numConsumerCoalesce * helper.numProducerCoalesce;
            helper.runTest(() -> {
                final long lastKey = (Math.abs(helper.random.nextLong()) % 16)
                        + (helper.sourceTable.isEmpty() ? -1 : helper.sourceTable.getRowSet().lastRowKey());
                final TableUpdateImpl update = new TableUpdateImpl();
                final int stepSize = Math.max(1, helper.size / maxSteps);
                update.added = RowSetFactory.fromRange(lastKey + 1, lastKey + stepSize);
                update.removed = i();
                if (helper.sourceTable.isEmpty()) {
                    update.modified = i();
                } else {
                    update.modified =
                            RowSetFactory.fromRange(Math.max(0, lastKey - stepSize), lastKey);
                    update.modified().writableCast().retain(helper.sourceTable.getRowSet());
                }
                update.shifted = RowSetShiftData.EMPTY;
                update.modifiedColumnSet = ModifiedColumnSet.EMPTY;

                final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
                updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateTableUpdates(update,
                        helper.random, helper.sourceTable, helper.columnInfo));
            });
        }
    }

    @Test
    public void testNestedArrays() {
        // Two cases that aren't expected to work in the java client, since it doesn't have enough type info:
        // * triply nested groupBy(), where we have ObjectVector of ObjectVector of some vector
        // * double nested groupBy() where the inner type is not a primitive
        final Table queryTable = TableTools.emptyTable(1)
                // .update("triplevector_int=i", "triplevector_string=``").groupBy()
                .update("doublevector_int=i"/* , "doublevector_string=``" */).groupBy()
                .update("vector_int=i", "vector_string=``").groupBy()
                .update("array_int=new int[]{i}", "doublearray_int=new int[][] {{i}}",
                        "array_string=new String[]{``}",
                        "doublearray_string=new String[][]{{``}}");
        queryTable.setRefreshing(true);
        final BitSet allColumns = new BitSet(queryTable.getColumnSourceMap().size());
        for (int i = 0; i < queryTable.getColumnSourceMap().size(); i++) {
            allColumns.set(i);
        }
        final RemoteNugget remoteNugget = new RemoteNugget(() -> queryTable);

        final RemoteClient remoteClient =
                remoteNugget.newClient(RowSetFactory.fromRange(0, 0), allColumns, "snapshot");
        remoteClient.setTransform(t -> {
            // Based on the column type, if we see an array turn it into a string. While this seems to mask the types
            // that we're getting over the wire, it doesn't function correctly without those types having arrived, so we
            // should still be correctly validating the table.
            return (QueryTable) t.updateView(t.getDefinition().getColumnNameMap().entrySet().stream()
                    .map(entry -> {
                        String colName = entry.getKey();
                        Class<?> type = entry.getValue().getDataType();
                        if (type.isArray()) {
                            return Selectable.of(
                                    ColumnName.of(colName),
                                    RawString
                                            .of("io.deephaven.server.barrage.BarrageMessageTypeRoundTripTest.arrayToString("
                                                    + colName + ")"));
                        }
                        return null;
                    })
                    .filter(Objects::nonNull)
                    .collect(Collectors.toList()));
        });
        // Obtain snapshot of original viewport.
        flushProducerTable();
        remoteNugget.flushClientEvents();
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        remoteNugget.validate("snapshot");
    }

    @Test
    public void testFailingNestedVectors() {
        // Same as testNestedArrays, except we verify that we get expected exceptions for cases where BarrageTable can't
        // handle the type
        final Table failingTable = TableTools.emptyTable(1)
                .update("triplevector_int=i", "triplevector_string=``").groupBy()
                .update("doublevector_string=``").groupBy()
                .groupBy();

        failingTable.setRefreshing(true);
        for (int i = 0; i < failingTable.getColumnSourceMap().size(); i++) {
            BitSet oneColumn = new BitSet(failingTable.getColumnSourceMap().size());
            oneColumn.set(i);
            final RemoteNugget remoteNugget = new RemoteNugget(() -> failingTable);

            final RemoteClient remoteClient =
                    remoteNugget.newClient(RowSetFactory.fromRange(0, 0), oneColumn, "snapshot");
            flushProducerTable();
            remoteNugget.flushClientEvents();
            final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);

            assertNotNull(remoteClient.dummyObserver.failure);
            assertTrue(remoteClient.dummyObserver.failure.getCause() instanceof GrpcMarshallingException);
            assertTrue(remoteClient.dummyObserver.failure.getCause().getCause() instanceof StatusRuntimeException);
            StatusRuntimeException sre =
                    (StatusRuntimeException) remoteClient.dummyObserver.failure.getCause().getCause();
            assertTrue(sre.getMessage().contains("Column with type java.lang.Object cannot be serialized directly"));
        }
    }

    @ScriptApi
    public static String arrayToString(int[] arr) {
        return Arrays.toString(arr);
    }

    @ScriptApi
    public static String arrayToString(Object[] arr) {
        return Arrays.deepToString(arr);
    }

    /**
     * Builds a pojo {@link Schema} based on the natural schema of {@code def} except that the named column is annotated
     * with an Arrow {@link DictionaryEncoding} (Int32 index, dict id 0).
     * <p>
     * Accepts a {@link TableDefinition} rather than a live {@link Table} to avoid calling
     * {@link Table#getAttributes()}, which would publish the attribute map and prevent subsequent modification of the
     * attributes.
     */
    private static Schema buildDictEncodedSchema(final TableDefinition def, final String dictColumnName) {
        return buildDictEncodedSchema(def, dictColumnName, 32);
    }

    /**
     * Like {@link #buildDictEncodedSchema(TableDefinition, String)}, but with an index of {@code indexBitWidth} bits.
     */
    private static Schema buildDictEncodedSchema(
            final TableDefinition def,
            final String dictColumnName,
            final int indexBitWidth) {
        // Build the natural schema using an empty attributes map so getAttributes() is never called on the live table.
        final Schema natural = BarrageUtil.makeSchema(
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, def, Map.of(), false);
        final List<Field> fields = natural.getFields().stream().map(f -> {
            if (!dictColumnName.equals(f.getName())) {
                return f;
            }
            return new Field(f.getName(),
                    new FieldType(f.isNullable(), f.getType(),
                            new DictionaryEncoding(0L, false, new ArrowType.Int(indexBitWidth, true)),
                            f.getMetadata()),
                    f.getChildren());
        }).collect(Collectors.toList());
        return new Schema(fields, natural.getCustomMetadata());
    }

    /**
     * Like {@link #buildDictEncodedSchema(TableDefinition, String, int)}, but for a list column whose elements, rather
     * than the column itself, are dictionary encoded.
     */
    private static Schema buildListElementDictEncodedSchema(
            final TableDefinition def,
            final String listColumnName,
            final int indexBitWidth) {
        final Schema natural = BarrageUtil.makeSchema(
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, def, Map.of(), false);
        final List<Field> fields = natural.getFields().stream().map(f -> {
            if (!listColumnName.equals(f.getName())) {
                return f;
            }
            final Field element = f.getChildren().get(0);
            final Field dictElement = new Field(element.getName(),
                    new FieldType(element.isNullable(), element.getType(),
                            new DictionaryEncoding(0L, false, new ArrowType.Int(indexBitWidth, true)),
                            element.getMetadata()),
                    element.getChildren());
            return new Field(f.getName(), f.getFieldType(), List.of(dictElement));
        }).collect(Collectors.toList());
        return new Schema(fields, natural.getCustomMetadata());
    }

    /**
     * Builds a pojo {@link Schema} based on the natural schema of {@code def} except that the named column is doubly
     * encoded as {@code RunEndEncoded<Dictionary<...>>}: the parent is run-end encoded (Int32 run_ends) and its
     * {@code values} child carries an Arrow {@link DictionaryEncoding} (Int32 index, dict id 0).
     */
    private static Schema buildReeDictEncodedSchema(final TableDefinition def, final String colName) {
        final Schema natural = BarrageUtil.makeSchema(
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, def, Map.of(), false);
        final List<Field> fields = natural.getFields().stream().map(f -> {
            if (!colName.equals(f.getName())) {
                return f;
            }
            // values child: the original value field annotated with a dictionary encoding
            final Field values = new Field("values",
                    new FieldType(f.isNullable(), f.getType(),
                            new DictionaryEncoding(0L, false, new ArrowType.Int(32, true)), f.getMetadata()),
                    f.getChildren());
            final Field runEnds = new Field("run_ends",
                    new FieldType(false, new ArrowType.Int(32, true), null), Collections.emptyList());
            return new Field(f.getName(),
                    new FieldType(false, new ArrowType.RunEndEncoded(), null, f.getMetadata()),
                    List.of(runEnds, values));
        }).collect(Collectors.toList());
        return new Schema(fields, natural.getCustomMetadata());
    }

    /**
     * Creates a two-column refreshing QueryTable ({@code Sym} String + {@code intCol} int) and annotates {@code Sym} as
     * a doubly-encoded {@code RunEndEncoded<Dictionary<...>>} column via {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}. The
     * low-cardinality {@code Sym} generator produces both runs (favoring REE) and few distinct values (favoring the
     * dictionary), exercising the combined encoding.
     */
    private QueryTable makeReeDictTable(final int initialSize, final Random random,
            final ColumnInfo<?, ?>[] columnInfoOut) {
        final ColumnInfo<?, ?>[] columnInfo = initColumnInfos(
                new String[] {"Sym", "intCol"},
                new SetGenerator<>("a", "b", "c"),
                new IntGenerator(0, 100));
        System.arraycopy(columnInfo, 0, columnInfoOut, 0, columnInfo.length);
        final QueryTable table = getTable(initialSize, random, columnInfo);
        table.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE, buildReeDictEncodedSchema(table.getDefinition(), "Sym"));
        return table;
    }

    /**
     * A full ticking subscription to a table whose {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} comes from
     * {@link BarrageSchemaBuilder}: a dictionary-encoded column, a run-end encoded column, a column sent as a wider
     * integer, and a column the builder never touched. The replica must match the source at every step, and the
     * subscriber's schema must carry exactly the encodings the builder put.
     */
    @Test
    public void testBarrageSchemaBuilderFullSubscriptionTicking() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(3);
        final ColumnInfo<?, ?>[] columnInfo = initColumnInfos(
                new String[] {"Sym", "Status", "intCol", "Untouched"},
                new SetGenerator<>("a", "b", "c"),
                new SetGenerator<>("open", "closed"),
                new IntGenerator(0, 100),
                new SetGenerator<>("x", "y", "z"));
        final QueryTable sourceTable = getTable(size / 4, random, columnInfo);
        sourceTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE, BarrageSchemaBuilder.from(sourceTable.getDefinition())
                .putColumn("intCol", new ArrowType.Int(64, true))
                .putEncoding("Sym", ColumnEncoding.DICTIONARY_ENCODED_INT16)
                .putEncoding("Status", ColumnEncoding.RUN_END_ENCODED_INT32)
                .build());

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        final RemoteClient client = nugget.newClient(null, allCols, "builder-schema");

        final Schema received = (Schema) client.barrageTable.getAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE);
        assertNotNull(received.findField("Sym").getDictionary());
        assertEquals(ArrowType.ArrowTypeID.RunEndEncoded, received.findField("Status").getType().getTypeID());
        assertEquals(new ArrowType.Int(64, true), received.findField("intCol").getType());
        assertNull(received.findField("Untouched").getDictionary());
        assertEquals(ArrowType.Utf8.INSTANCE, received.findField("Untouched").getType());
        // the subscriber still builds the source's column types
        assertEquals(int.class, client.barrageTable.getDefinition().getColumn("intCol").getDataType());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }
    }

    /**
     * A full ticking subscription to a sorted {@code lastBy} result, which keeps the source's
     * {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} but moves the key column to the front. The export sends the fields in the
     * attribute's order, each paired with the column of the same name, so the replica holds the source's columns in
     * schema order and the encodings follow their columns.
     */
    @Test
    public void testReorderedSchemaAttributeFullSubscriptionTicking() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(5);
        final ColumnInfo<?, ?>[] columnInfo = initColumnInfos(
                new String[] {"Sym", "Status", "intCol"},
                new SetGenerator<>("a", "b", "c"),
                new SetGenerator<>("open", "closed"),
                new IntGenerator(0, 100));
        final QueryTable sourceTable = getTable(size / 4, random, columnInfo);
        sourceTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE, BarrageSchemaBuilder.from(sourceTable.getDefinition())
                .putColumn("intCol", new ArrowType.Int(64, true))
                .putEncoding("Sym", ColumnEncoding.DICTIONARY_ENCODED_INT16)
                .build());

        // sorted so the fresh lastBy that validate compares against has the same row order as the incremental one
        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable.lastBy("Status").sort("Status"));
        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());
        final RemoteClient client = nugget.newClient(null, allCols, "reordered-schema");
        // the replica's columns are in schema order; compare the lastBy result in the same order
        client.setTransform(table -> (QueryTable) table.view("Sym", "Status", "intCol"));

        final Schema received = (Schema) client.barrageTable.getAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE);
        assertEquals(List.of("Sym", "Status", "intCol"),
                received.getFields().stream().map(Field::getName).collect(Collectors.toList()));
        assertNotNull(received.findField("Sym").getDictionary());
        assertNull(received.findField("Status").getDictionary());
        assertEquals(new ArrowType.Int(64, true), received.findField("intCol").getType());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }
    }

    /**
     * A full ticking subscription to a table whose {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} leaves out a column: the
     * replica holds only the attribute's columns, and an update that modifies only the left-out column changes nothing
     * the subscriber sees.
     */
    @Test
    public void testSubsetSchemaAttributeFullSubscriptionTicking() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(4);
        final ColumnInfo<?, ?>[] columnInfo = initColumnInfos(
                new String[] {"intCol", "Sym", "Status"},
                new IntGenerator(0, 100),
                new SetGenerator<>("a", "b", "c"),
                new SetGenerator<>("open", "closed"));
        final QueryTable sourceTable = getTable(size / 4, random, columnInfo);
        // Status is left out
        sourceTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE, BarrageSchemaBuilder.from(sourceTable.getDefinition())
                .removeColumn("Status")
                .putEncoding("Sym", ColumnEncoding.DICTIONARY_ENCODED_INT16)
                .build());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        final BitSet allCols = new BitSet();
        allCols.set(0, 2);
        final RemoteClient client = nugget.newClient(null, allCols, "subset-schema");

        assertEquals(List.of("intCol", "Sym"), client.barrageTable.getDefinition().getColumnNames());
        final Schema received = (Schema) client.barrageTable.getAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE);
        assertNotNull(received.findField("Sym").getDictionary());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }
    }

    /**
     * An update that modifies only a column the {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} leaves out changes nothing a
     * subscriber can see, so the producer sends no message for the update; an update that also modifies a sent column
     * is still sent.
     */
    @Test
    public void testUpdateOfOnlyAnOmittedColumnSendsNoMessage() {
        final QueryTable sourceTable = testRefreshingTable(i(0, 1, 2, 3).toTracking(),
                intCol("intCol", 0, 1, 2, 3),
                stringCol("Status", "open", "open", "closed", "open"));
        sourceTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE,
                BarrageSchemaBuilder.from(sourceTable.getDefinition()).removeColumn("Status").build());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        final BitSet allCols = new BitSet();
        allCols.set(0);
        final RemoteClient client = nugget.newClient(null, allCols, "omitted-column");
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        flushProducerTable();
        nugget.flushClientEvents();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        assertEquals(0, client.pendingMessageCount());

        for (int step = 0; step < 3; ++step) {
            final String status = step % 2 == 0 ? "closed" : "open";
            updateGraph.runWithinUnitTestCycle(() -> {
                // intCol keeps its values; only Status changes
                addToTable(sourceTable, i(1, 3), intCol("intCol", 1, 3), stringCol("Status", status, status));
                sourceTable.notifyListeners(new TableUpdateImpl(i(), i(), i(1, 3), RowSetShiftData.EMPTY,
                        sourceTable.newModifiedColumnSet("Status")));
            });
            flushProducerTable();
            assertEquals("step " + step, 0, client.pendingMessageCount());
        }

        updateGraph.runWithinUnitTestCycle(() -> {
            addToTable(sourceTable, i(2), intCol("intCol", 20), stringCol("Status", "open"));
            sourceTable.notifyListeners(new TableUpdateImpl(i(), i(), i(2), RowSetShiftData.EMPTY,
                    sourceTable.newModifiedColumnSet("intCol", "Status")));
        });
        flushProducerTable();
        assertEquals(1, client.pendingMessageCount());
        nugget.flushClientEvents();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        nugget.validate("after a sent column changed");
    }

    /**
     * A {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} with a field that names no table column must fail the subscription. The
     * server's error transformer hides the details from the client, which sees only an error id, while the exception
     * the server logs names the field.
     */
    @Test
    public void testSchemaAttributeWithExtraFieldFailsSubscription() {
        final ColumnInfo<?, ?>[] columnInfo = initColumnInfos(
                new String[] {"Sym", "intCol"},
                new SetGenerator<>("a", "b", "c"),
                new IntGenerator(0, 100));
        final QueryTable sourceTable = getTable(10, new Random(4), columnInfo);
        sourceTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE, BarrageSchemaBuilder.from(sourceTable.getDefinition())
                .putColumn("Secret", new ArrowType.Int(32, true))
                .build());

        final Throwable error = assertThrows(Throwable.class, () -> new RemoteNugget(() -> sourceTable));
        Throwable cause = error;
        while (!(cause instanceof IllegalArgumentException) && cause.getCause() != null) {
            cause = cause.getCause();
        }
        assertTrue("expected an IllegalArgumentException, got " + error, cause instanceof IllegalArgumentException);
        // the server log gets the details
        assertTrue(cause.getMessage(), cause.getMessage().contains("fields that match no column [Secret]"));
        // the client gets only an error id
        final StatusRuntimeException clientVisible =
                new SessionService.ObfuscatingErrorTransformer().transform(cause);
        final String description = clientVisible.getStatus().getDescription();
        assertNotNull(description);
        assertTrue(description, description.contains("Details Logged w/ID"));
        assertFalse(description, description.contains("Secret"));
    }

    /**
     * An {@code Object} column holding {@code java.util.Map} values, sent as a map through a
     * {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}: the export's compatibility check accepts the column, and the subscriber
     * receives the same maps.
     */
    @Test
    public void testObjectColumnOfMapsSentAsMap() {
        final QueryTable queryTable = (QueryTable) TableTools.emptyTable(3)
                .update("M = (Object) java.util.Map.of(`k` + i, `v` + i)");
        queryTable.setRefreshing(true);
        queryTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE, BarrageSchemaBuilder.from(queryTable.getDefinition())
                .putColumn("M", WireType.map(String.class, String.class))
                .build());
        final BitSet allColumns = new BitSet();
        allColumns.set(0);

        final RemoteNugget remoteNugget = new RemoteNugget(() -> queryTable);
        final RemoteClient remoteClient = remoteNugget.newClient(null, allColumns, "object-maps");

        final Schema received = (Schema) remoteClient.barrageTable.getAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE);
        assertEquals(ArrowType.ArrowTypeID.Map, received.findField("M").getType().getTypeID());
        assertEquals(Object.class, remoteClient.barrageTable.getDefinition().getColumn("M").getDataType());

        flushProducerTable();
        remoteNugget.flushClientEvents();
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        remoteNugget.validate("snapshot");
    }

    /**
     * A {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} whose wire type the server cannot write for the column's Java type, a
     * {@code String} column sent as {@code Int32}, must fail the subscription rather than send buffers the subscriber
     * cannot read. The client sees only an error id, while the exception the server logs names the column.
     */
    @Test
    public void testSchemaAttributeWithUnwritableTypeFailsSubscription() {
        final ColumnInfo<?, ?>[] columnInfo = initColumnInfos(
                new String[] {"Sym", "intCol"},
                new SetGenerator<>("a", "b", "c"),
                new IntGenerator(0, 100));
        final QueryTable sourceTable = getTable(10, new Random(4), columnInfo);
        // a schema made without the builder, so nothing checked the schema before the export
        sourceTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE, new Schema(List.of(
                Field.nullable("Sym", new ArrowType.Int(32, true)),
                Field.nullable("intCol", new ArrowType.Int(32, true)))));

        final Throwable error = assertThrows(Throwable.class, () -> new RemoteNugget(() -> sourceTable));
        Throwable cause = error;
        while (!(cause instanceof IllegalArgumentException) && cause.getCause() != null) {
            cause = cause.getCause();
        }
        assertTrue("expected an IllegalArgumentException, got " + error, cause instanceof IllegalArgumentException);
        assertTrue(cause.getMessage(), cause.getMessage().contains(
                "Column Sym: the server cannot write java.lang.String values as Int(32, true)"));
        final StatusRuntimeException clientVisible =
                new SessionService.ObfuscatingErrorTransformer().transform(cause);
        final String description = clientVisible.getStatus().getDescription();
        assertNotNull(description);
        assertTrue(description, description.contains("Details Logged w/ID"));
        assertFalse(description, description.contains("Sym"));
    }

    /**
     * Full ticking subscription over a doubly-encoded {@code RunEndEncoded<Dictionary<...>>} column. Across many steps
     * this exercises the nested dictionary's delta batches (new distinct values shipped as append-only DictionaryBatch
     * messages preceding each RecordBatch) and the reader's run-expansion of dictionary indices.
     */
    @Test
    public void testReeDictionaryEncodedFullSubscriptionTicking() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(0);
        final ColumnInfo<?, ?>[] columnInfo = new ColumnInfo<?, ?>[2];
        final QueryTable sourceTable = makeReeDictTable(size / 4, random, columnInfo);

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        nugget.newClient(null, allCols, "full-ree-dict");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }
    }

    /**
     * Two full subscribers on the same producer share a single {@code DictionaryWriterRegistry}; the nested dictionary
     * of a {@code RunEndEncoded<Dictionary<...>>} column must still round-trip for both.
     */
    @Test
    public void testReeDictionaryEncodedSharedProducer() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(1);
        final ColumnInfo<?, ?>[] columnInfo = new ColumnInfo<?, ?>[2];
        final QueryTable sourceTable = makeReeDictTable(size / 4, random, columnInfo);

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        nugget.newClient(null, allCols, "full-ree-dict-1");
        nugget.newClient(null, allCols, "full-ree-dict-2");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }
    }

    /**
     * Regression test: a subscription whose initial snapshot carries <em>zero rows</em> (e.g. a freshly created,
     * still-empty ticking table) must still emit an initial {@code isDelta=false} {@code DictionaryBatch} defining the
     * nested dictionary's id <em>before</em> the first {@code RecordBatch} that references it. Strict Arrow consumers
     * (such as the C++ client) fail or hang when the first RecordBatch references an undefined dictionary id, even with
     * zero rows.
     *
     * <p>
     * The Java reader is deliberately lenient here — {@code DictionaryChunkReader} skips dictionary resolution entirely
     * for a zero-row batch — so a plain round-trip cannot detect the defect. Instead this test asserts the wire-level
     * invariant directly, using the per-message {@link MessageHeader} types recorded by {@link DummyObserver}. Without
     * the empty-batch dictionary-registration threading in
     * {@code ChunkWriter.getEmptyInputStream(options, dictionaryRegistry)} (and its callers), the initial flush
     * contains no DictionaryBatch at all and this test fails.
     */
    @Test
    public void testReeDictionaryEncodedEmptyInitialSnapshot() {
        final int steps = 10;
        final int size = 100;
        final Random random = new Random(2);
        final ColumnInfo<?, ?>[] columnInfo = new ColumnInfo<?, ?>[2];
        final QueryTable sourceTable = makeReeDictTable(0, random, columnInfo);

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        final RemoteClient client = nugget.newClient(null, allCols, "ree-dict-empty-initial");

        // Deliver the initial snapshot; the table has no rows yet.
        flushProducerTable();

        final List<Byte> headerTypes = client.dummyObserver.observedHeaderTypes;
        final int firstDictionaryBatch = headerTypes.indexOf(MessageHeader.DictionaryBatch);
        final int firstRecordBatch = headerTypes.indexOf(MessageHeader.RecordBatch);
        assertTrue("initial snapshot must contain a RecordBatch", firstRecordBatch >= 0);
        assertTrue("initial snapshot of a dictionary-encoded subscription must emit a DictionaryBatch defining the "
                + "dictionary id before the first RecordBatch that references it, even when the snapshot has zero "
                + "rows; strict Arrow consumers (e.g. the C++ client) fail or hang otherwise. Observed header types: "
                + headerTypes,
                firstDictionaryBatch >= 0 && firstDictionaryBatch < firstRecordBatch);

        // The (lenient) Java replica should also be a valid empty table at this point.
        nugget.flushClientEvents();
        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        nugget.validate("initial empty snapshot");

        // Now grow the table from empty and confirm the stream stays healthy end-to-end.
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }
    }

    /**
     * Builds a schema where {@code col1Name} and {@code col2Name} both carry {@link DictionaryEncoding} with the same
     * dictionary id (0). Two columns sharing a single id means a single {@code DictionaryBatch} per update covers both.
     */
    private static Schema buildSharedDictEncodedSchema(
            final TableDefinition def, final String col1Name, final String col2Name) {
        final Schema natural = BarrageUtil.makeSchema(
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, def, Map.of(), false);
        final DictionaryEncoding sharedEncoding =
                new DictionaryEncoding(0L, false, new ArrowType.Int(32, true));
        final List<Field> fields = natural.getFields().stream().map(f -> {
            if (!col1Name.equals(f.getName()) && !col2Name.equals(f.getName())) {
                return f;
            }
            return new Field(f.getName(),
                    new FieldType(f.isNullable(), f.getType(), sharedEncoding, f.getMetadata()),
                    f.getChildren());
        }).collect(Collectors.toList());
        return new Schema(fields, natural.getCustomMetadata());
    }

    /**
     * Creates a two-column refreshing QueryTable ({@code Sym} String + {@code intCol} int) and annotates {@code Sym}
     * with a dictionary encoding via {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}. Returns the column-info array so callers
     * can drive incremental updates via {@link GenerateTableUpdates}.
     */
    private QueryTable makeDictTable(final int initialSize, final Random random,
            final ColumnInfo<?, ?>[] columnInfoOut) {
        final ColumnInfo<?, ?>[] columnInfo = initColumnInfos(
                new String[] {"Sym", "intCol"},
                new SetGenerator<>("a", "b", "c"),
                new IntGenerator(0, 100));
        System.arraycopy(columnInfo, 0, columnInfoOut, 0, columnInfo.length);
        final QueryTable table = getTable(initialSize, random, columnInfo);
        table.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE, buildDictEncodedSchema(table.getDefinition(), "Sym"));
        return table;
    }

    /**
     * Creates a three-column refreshing QueryTable ({@code Sym1} String + {@code Sym2} String + {@code intCol} int)
     * where both string columns share dictionary id=0 via {@link #buildSharedDictEncodedSchema}.
     */
    private QueryTable makeSharedDictTable(final int initialSize, final Random random,
            final ColumnInfo<?, ?>[] columnInfoOut) {
        final ColumnInfo<?, ?>[] columnInfo = initColumnInfos(
                new String[] {"Sym1", "Sym2", "intCol"},
                new SetGenerator<>("a", "b", "c"),
                new SetGenerator<>("x", "y", "z"),
                new IntGenerator(0, 100));
        System.arraycopy(columnInfo, 0, columnInfoOut, 0, columnInfo.length);
        final QueryTable table = getTable(initialSize, random, columnInfo);
        table.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE,
                buildSharedDictEncodedSchema(table.getDefinition(), "Sym1", "Sym2"));
        return table;
    }

    @Test
    public void testDictionaryEncodedFullSubscriptionTicking() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(0);
        final ColumnInfo<?, ?>[] columnInfo = new ColumnInfo<?, ?>[2];
        final QueryTable sourceTable = makeDictTable(size / 4, random, columnInfo);

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        nugget.newClient(null, allCols, "full-dict");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }
    }

    @Test
    public void testDictionaryEncodedSharedDictionaryAcrossFullSubscribers() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(1);
        final ColumnInfo<?, ?>[] columnInfo = new ColumnInfo<?, ?>[2];
        final QueryTable sourceTable = makeDictTable(size / 4, random, columnInfo);

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        // Two full subscribers on the same producer share a single DictionaryWriterRegistry
        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        nugget.newClient(null, allCols, "full-dict-1");
        nugget.newClient(null, allCols, "full-dict-2");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }
    }

    /**
     * A full subscription that leaves out a dictionary encoded column shares the column's dictionary with a full
     * subscription that does not. It is sent the dictionary only to define it, without values, however many values the
     * other subscription's updates add; {@link RemoteClient} checks that its replicated column holds none.
     */
    @Test
    public void testDictionaryEncodedColumnLeftOutOfFullSubscription() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(6);
        // enough distinct values that most updates add some to the dictionary
        final ColumnInfo<?, ?>[] columnInfo = initColumnInfos(
                new String[] {"Sym", "intCol"},
                new SetGenerator<>(IntStream.range(0, 1000).mapToObj(ii -> "v" + ii).toArray(String[]::new)),
                new IntGenerator(0, 100));
        final QueryTable sourceTable = getTable(size / 4, random, columnInfo);
        sourceTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE,
                buildDictEncodedSchema(sourceTable.getDefinition(), "Sym"));

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());
        final BitSet intCol = new BitSet();
        intCol.set(1);

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        final RemoteClient withSym = nugget.newClient(null, allCols, "full-with-dict");
        final RemoteClient withoutSym = nugget.newClient(null, intCol, "full-without-dict");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }

        assertTrue("the subscription that includes Sym is sent its dictionary's values",
                withSym.dummyObserver.observedDictionaryBatchLengths.stream().anyMatch(length -> length > 0));
        final List<Long> lengths = withoutSym.dummyObserver.observedDictionaryBatchLengths;
        assertFalse("the subscription that leaves out Sym is sent its dictionary's definition", lengths.isEmpty());
        assertTrue("the subscription that leaves out Sym is sent none of its dictionary's values: " + lengths,
                lengths.stream().allMatch(length -> length == 0));
    }

    /**
     * Verifies that two columns sharing the same Arrow dictionary id (id=0) are correctly encoded and decoded through a
     * full ticking subscription. The shared {@link io.deephaven.extensions.barrage.chunk.DictionaryWriterRegistry} must
     * emit exactly one {@code DictionaryBatch} per id per update even though two columns reference it, and both columns
     * must decode to their correct values.
     */
    @Test
    public void testDictionaryEncodedSharedIdAcrossColumns() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(5);
        final ColumnInfo<?, ?>[] columnInfo = new ColumnInfo<?, ?>[3];
        final QueryTable sourceTable = makeSharedDictTable(size / 4, random, columnInfo);

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        nugget.newClient(null, allCols, "shared-id-full");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }
    }

    @Test
    public void testDictionaryEncodedViewportSubscriptionTicking() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(2);
        final ColumnInfo<?, ?>[] columnInfo = new ColumnInfo<?, ?>[2];
        final QueryTable sourceTable = makeDictTable(size / 4, random, columnInfo);

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        // Viewport subscriber gets its own private DictionaryWriterRegistry
        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        nugget.newClient(RowSetFactory.fromRange(0, size / 10), allCols, "viewport-dict");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }
    }

    @Test
    public void testDictionaryEncodedGrowingSubscription() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(3);
        final ColumnInfo<?, ?>[] columnInfo = new ColumnInfo<?, ?>[2];
        final QueryTable sourceTable = makeDictTable(size / 4, random, columnInfo);

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        // Start as viewport subscription.
        nugget.newClient(RowSetFactory.fromRange(0, size / 10), allCols, "growing-dict");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        // Run a few steps as viewport
        for (int step = 0; step < 5; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("viewport step " + step);
        }

        // Add a full subscription after a few viewport steps.
        nugget.newClient(null, allCols, "growing-dict-full");

        // Run remaining steps with both clients active.
        for (int step = 5; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("mixed step " + step);
        }
    }

    /**
     * Verifies that when the cumulative dictionary size exceeds the live row count, the server resets the dictionary
     * (emitting {@code isDelta=false}) so the client stays consistent. Tests both full and viewport subscriptions.
     */
    @Test
    public void testDictionaryEncodedOverflowCompaction() {
        // Use 50 distinct values so the dictionary fills up quickly.
        final String[] symValues = new String[50];
        for (int i = 0; i < symValues.length; i++) {
            symValues[i] = "val" + i;
        }

        final ColumnInfo<?, ?>[] columnInfo = new ColumnInfo<?, ?>[2];
        // Start large enough that all 50 values are likely represented in the initial snapshot.
        final QueryTable sourceTable = makeDictTableWithManyValues(200, symValues, columnInfo);

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        // Subscribe both a full client and a viewport client.
        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        nugget.newClient(null, allCols, "overflow-full");
        nugget.newClient(RowSetFactory.fromRange(0, 9), allCols, "overflow-viewport");

        // Flush the initial snapshot.
        flushProducerTable();
        nugget.flushClientEvents();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        nugget.validate("initial snapshot");

        // Remove most rows: keep only the first 5 live rows. The dictionary still has ~50 entries,
        // but the live row count drops to 5 — triggering overflow on the next propagation.
        final RowSet rowsToKeep = RowSetFactory.fromRange(0, 4);
        final RowSet rowsToRemove = sourceTable.getRowSet().minus(rowsToKeep);
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.removeRows(sourceTable, rowsToRemove);
            sourceTable.notifyListeners(new TableUpdateImpl(
                    RowSetFactory.empty(),
                    rowsToRemove.copy(),
                    RowSetFactory.empty(),
                    RowSetShiftData.EMPTY,
                    ModifiedColumnSet.EMPTY));
        });
        rowsToRemove.close();

        // propagateToSubscribers detects overflow (dict.size()~50 > liveRowCount=5) and resets the shared state.
        flushProducerTable();
        nugget.flushClientEvents();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        nugget.validate("after mass removal - overflow triggered");

        // Run a few more normal updates to confirm the dictionary rebuilds and correctness is maintained.
        final Random random = new Random(99);
        for (int step = 0; step < 10; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, 20, random, sourceTable, columnInfo));
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("post-overflow step " + step);
        }
    }

    /**
     * Verifies that a viewport subscription with a dictionary-encoded column correctly updates its local
     * {@link io.deephaven.extensions.barrage.chunk.LocalDictionaryWriterState} when the viewport is shifted to rows
     * that contain previously-unseen dictionary values.
     *
     * <p>
     * This exercises the code path in {@code BarrageMessageProducer#propagateSnapshotForSubscription} that is reached
     * after {@link RemoteClient#setViewport} triggers a new snapshot: the snapshot uses the subscription's private
     * {@link io.deephaven.extensions.barrage.chunk.DictionaryWriterRegistry}, which must emit a fresh
     * {@code isDelta=false} DictionaryBatch for the new window of values.
     */
    @Test
    public void testDictionaryEncodedViewportChange() {
        final int steps = 20;
        final int size = 100;
        final Random random = new Random(4);
        final ColumnInfo<?, ?>[] columnInfo = new ColumnInfo<?, ?>[2];
        final QueryTable sourceTable = makeDictTable(size / 4, random, columnInfo);

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        // Start with a narrow viewport at the head of the table.
        final int vpSize = size / 10;
        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        final RemoteClient client = nugget.newClient(RowSetFactory.fromRange(0, vpSize - 1), allCols, "vp-dict");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();

        // Run a few steps with the initial viewport, then shift the viewport every few steps.
        // Shifting into new rows forces the producer to snapshot those rows; the dictionary must
        // include any values in the new window that the client has not previously seen.
        long vpStart = 0;
        for (int step = 0; step < steps; step++) {
            updateGraph.runWithinUnitTestCycle(() -> GenerateTableUpdates.generateShiftAwareTableUpdates(
                    GenerateTableUpdates.DEFAULT_PROFILE, size, random, sourceTable, columnInfo));

            // Every 4 steps, shift the viewport forward by the viewport size so it lands on a
            // completely disjoint set of rows — maximizing the chance of encountering new Sym values.
            if (step > 0 && step % 4 == 0) {
                vpStart = (vpStart + vpSize) % Math.max(1, sourceTable.size() - vpSize);
                final long finalVpStart = vpStart;
                client.setViewport(RowSetFactory.fromRange(finalVpStart, finalVpStart + vpSize - 1));
            }

            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("step " + step);
        }
    }

    /**
     * Verifies that an Int8 dictionary does not overflow from value churn alone. The table has more rows than the index
     * can address but never more distinct live values, while every cycle replaces one value with one never seen before;
     * the cumulative dictionary therefore passes the index width, and the server must compact it before it overflows
     * rather than disconnect the subscribers. The viewport is also wider than the index, so its private dictionary is
     * not compacted by the live-row-count rule either.
     */
    @Test
    public void testDictionaryEncodedInt8ValueChurn() {
        final int indexBitWidth = 8;
        final int numRows = 1_000;
        final int viewportSize = 200;
        final int indexCapacity = 1 << (indexBitWidth - 1);
        final int churnedRows = 10;

        final String[] initialValues = new String[numRows];
        Arrays.fill(initialValues, "initial");
        final QueryTable sourceTable = TstUtils.testRefreshingTable(RowSetFactory.flat(numRows).toTracking(),
                TableTools.stringCol("Sym", initialValues), TableTools.intCol("intCol", new int[numRows]));
        sourceTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE,
                buildDictEncodedSchema(sourceTable.getDefinition(), "Sym", indexBitWidth));

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        nugget.newClient(null, allCols, "churn-full-" + indexBitWidth);
        nugget.newClient(RowSetFactory.flat(viewportSize), allCols, "churn-viewport-" + indexBitWidth);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        flushProducerTable();
        nugget.flushClientEvents();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        nugget.validate("initial snapshot");

        // Each step writes a never-seen value to one of the first few rows, so at most churnedRows + 1 distinct values
        // are ever live, while the number of values ever sent grows by one per step until it exceeds the index width.
        for (int step = 0; step < indexCapacity + churnedRows; step++) {
            final long rowKey = step % churnedRows;
            final String value = "churn" + step;
            updateGraph.runWithinUnitTestCycle(() -> {
                TstUtils.addToTable(sourceTable, i(rowKey), TableTools.stringCol("Sym", value),
                        TableTools.intCol("intCol", 0));
                final ModifiedColumnSet modified = sourceTable.getModifiedColumnSetForUpdates();
                modified.clear();
                modified.setAll("Sym");
                sourceTable.notifyListeners(new TableUpdateImpl(
                        RowSetFactory.empty(), RowSetFactory.empty(), i(rowKey), RowSetShiftData.EMPTY, modified));
            });
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("Int" + indexBitWidth + " churn step " + step);
        }
    }

    /**
     * Like {@link #testDictionaryEncodedInt8ValueChurn()}, but the Int8 dictionary encodes the elements of a list
     * column, where a single row may add several values to it. The server must still compact the dictionary before it
     * overflows rather than disconnect the subscribers.
     */
    @Test
    public void testDictionaryEncodedInt8ListValueChurn() {
        final int indexBitWidth = 8;
        final int numRows = 1_000;
        final int viewportSize = 200;
        final int indexCapacity = 1 << (indexBitWidth - 1);
        final int churnedRows = 10;

        final String[][] initialValues = new String[numRows][];
        Arrays.fill(initialValues, new String[] {"initial", "other"});
        final QueryTable sourceTable = TstUtils.testRefreshingTable(RowSetFactory.flat(numRows).toTracking(),
                col("Syms", initialValues), TableTools.intCol("intCol", new int[numRows]));
        sourceTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE,
                buildListElementDictEncodedSchema(sourceTable.getDefinition(), "Syms", indexBitWidth));

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        nugget.newClient(null, allCols, "list-churn-full-" + indexBitWidth);
        nugget.newClient(RowSetFactory.flat(viewportSize), allCols, "list-churn-viewport-" + indexBitWidth);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        flushProducerTable();
        nugget.flushClientEvents();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        nugget.validate("initial snapshot");

        // Each step writes two never-seen values to one of the first few rows, so at most 2 * churnedRows + 2 distinct
        // values are ever live, while the number of values ever sent grows by two per step past the index width.
        for (int step = 0; step < indexCapacity / 2 + churnedRows; step++) {
            final long rowKey = step % churnedRows;
            final String[] value = {"churnA" + step, "churnB" + step};
            updateGraph.runWithinUnitTestCycle(() -> {
                TstUtils.addToTable(sourceTable, i(rowKey), col("Syms", new String[][] {value}),
                        TableTools.intCol("intCol", 0));
                final ModifiedColumnSet modified = sourceTable.getModifiedColumnSetForUpdates();
                modified.clear();
                modified.setAll("Syms");
                sourceTable.notifyListeners(new TableUpdateImpl(
                        RowSetFactory.empty(), RowSetFactory.empty(), i(rowKey), RowSetShiftData.EMPTY, modified));
            });
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("Int" + indexBitWidth + " list churn step " + step);
        }
    }

    /**
     * Like {@link #testDictionaryEncodedInt8ValueChurn()}, but for an Int16 dictionary, where each cycle rewrites
     * thousands of rows. The dictionary must be compacted once the values a cycle may add would take it past the index
     * width, well before the cumulative count reaches the live row count; the viewport is likewise wider than the
     * index.
     */
    @Test
    public void testDictionaryEncodedInt16ValueChurn() {
        final int indexBitWidth = 16;
        final int numRows = 100_000;
        final int viewportSize = 40_000;
        final int indexCapacity = 1 << (indexBitWidth - 1);
        final int churnedRows = 4_000;

        final String[] initialValues = new String[numRows];
        Arrays.fill(initialValues, "initial");
        final QueryTable sourceTable = TstUtils.testRefreshingTable(RowSetFactory.flat(numRows).toTracking(),
                TableTools.stringCol("Sym", initialValues), TableTools.intCol("intCol", new int[numRows]));
        sourceTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE,
                buildDictEncodedSchema(sourceTable.getDefinition(), "Sym", indexBitWidth));

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        nugget.newClient(null, allCols, "churn-full-" + indexBitWidth);
        nugget.newClient(RowSetFactory.flat(viewportSize), allCols, "churn-viewport-" + indexBitWidth);

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        flushProducerTable();
        nugget.flushClientEvents();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        nugget.validate("initial snapshot");

        // Each step writes never-seen values to the first churnedRows rows, so at most churnedRows + 1 distinct values
        // are ever live, while the number of values ever sent grows by churnedRows per step until it exceeds the index
        // width.
        final int numSteps = indexCapacity / churnedRows + 2;
        for (int step = 0; step < numSteps; step++) {
            final String[] values = new String[churnedRows];
            for (int ii = 0; ii < churnedRows; ++ii) {
                values[ii] = "churn" + step + "_" + ii;
            }
            updateGraph.runWithinUnitTestCycle(() -> {
                final RowSet churned = RowSetFactory.flat(churnedRows);
                TstUtils.addToTable(sourceTable, churned, TableTools.stringCol("Sym", values),
                        TableTools.intCol("intCol", new int[churnedRows]));
                final ModifiedColumnSet modified = sourceTable.getModifiedColumnSetForUpdates();
                modified.clear();
                modified.setAll("Sym");
                sourceTable.notifyListeners(new TableUpdateImpl(
                        RowSetFactory.empty(), RowSetFactory.empty(), churned, RowSetShiftData.EMPTY, modified));
            });
            flushProducerTable();
            nugget.flushClientEvents();
            updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
            nugget.validate("Int" + indexBitWidth + " churn step " + step);
        }
    }

    /**
     * Compacting a dictionary cannot help when a single message holds more distinct values than its index can address.
     * A message with exactly as many values as the index allows still replicates. One with a single value more must
     * fail the subscribers that would receive it, each once, and send them nothing more.
     */
    @Test
    public void testDictionaryEncodedInt8MessageWiderThanIndexFailsSubscribers() {
        final int indexBitWidth = 8;
        final int numRows = 1_000;
        final int indexCapacity = 1 << (indexBitWidth - 1);

        final String[] initialValues = new String[numRows];
        Arrays.fill(initialValues, "initial");
        final QueryTable sourceTable = TstUtils.testRefreshingTable(RowSetFactory.flat(numRows).toTracking(),
                TableTools.stringCol("Sym", initialValues), TableTools.intCol("intCol", new int[numRows]));
        sourceTable.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE,
                buildDictEncodedSchema(sourceTable.getDefinition(), "Sym", indexBitWidth));

        final BitSet allCols = new BitSet();
        allCols.set(0, sourceTable.numColumns());

        final RemoteNugget nugget = new RemoteNugget(() -> sourceTable);
        nugget.newClient(null, allCols, "wide-full");
        nugget.newClient(RowSetFactory.flat(2 * indexCapacity + 2), allCols, "wide-viewport");

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        flushProducerTable();
        nugget.flushClientEvents();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        nugget.validate("initial snapshot");

        // Writes a distinct, never-seen value to each of the first numValues rows, in one cycle.
        final ObjIntConsumer<String> writeDistinctValues = (prefix, numValues) -> {
            final String[] values = new String[numValues];
            for (int ii = 0; ii < numValues; ++ii) {
                values[ii] = prefix + ii;
            }
            updateGraph.runWithinUnitTestCycle(() -> {
                final RowSet changed = RowSetFactory.flat(numValues);
                TstUtils.addToTable(sourceTable, changed, TableTools.stringCol("Sym", values),
                        TableTools.intCol("intCol", new int[numValues]));
                final ModifiedColumnSet modified = sourceTable.getModifiedColumnSetForUpdates();
                modified.clear();
                modified.setAll("Sym");
                sourceTable.notifyListeners(new TableUpdateImpl(
                        RowSetFactory.empty(), RowSetFactory.empty(), changed, RowSetShiftData.EMPTY, modified));
            });
            flushProducerTable();
        };

        writeDistinctValues.accept("fits", indexCapacity);
        nugget.flushClientEvents();
        updateGraph.runWithinUnitTestCycle(updateSourceCombiner::run);
        nugget.validate("a message with as many values as the index allows");
        for (final RemoteClient client : nugget.clients) {
            assertTrue(client.name + ": " + client.dummyObserver.errors, client.dummyObserver.errors.isEmpty());
        }

        writeDistinctValues.accept("wide", indexCapacity + 1);
        final int[] messagesBeforeFailing = new int[nugget.clients.size()];
        for (int ci = 0; ci < nugget.clients.size(); ++ci) {
            final RemoteClient client = nugget.clients.get(ci);
            final List<Throwable> errors = client.dummyObserver.errors;
            assertEquals(client.name + ": expected exactly one error, got " + errors, 1, errors.size());
            assertTrue(client.name + ": expected a gRPC status, got " + errors.get(0),
                    errors.get(0) instanceof StatusRuntimeException);
            messagesBeforeFailing[ci] = client.pendingMessageCount();
        }

        writeDistinctValues.accept("after", indexCapacity + 1);
        for (int ci = 0; ci < nugget.clients.size(); ++ci) {
            final RemoteClient client = nugget.clients.get(ci);
            assertEquals(client.name + ": sent nothing after failing", messagesBeforeFailing[ci],
                    client.pendingMessageCount());
            assertEquals(client.name + ": failed only once", 1, client.dummyObserver.errors.size());
        }
    }

    // ---- Dictionary-encoding ticking tests ----

    /**
     * Creates a two-column refreshing QueryTable with many distinct Sym values (one per row by construction) so the
     * dictionary accumulates quickly, enabling reliable overflow testing.
     */
    QueryTable makeDictTableWithManyValues(final int initialSize, final String[] symValues,
            final ColumnInfo<?, ?>[] columnInfoOut) {
        final ColumnInfo<?, ?>[] columnInfo = initColumnInfos(
                new String[] {"Sym", "intCol"},
                new SetGenerator<>(symValues),
                new IntGenerator(0, 1000));
        System.arraycopy(columnInfo, 0, columnInfoOut, 0, columnInfo.length);
        final QueryTable table = getTable(initialSize, new Random(42), columnInfo);
        table.setAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE, buildDictEncodedSchema(table.getDefinition(), "Sym"));
        return table;
    }
}
