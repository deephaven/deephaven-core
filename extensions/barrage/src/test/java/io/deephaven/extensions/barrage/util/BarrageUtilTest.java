//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import com.google.flatbuffers.FlatBufferBuilder;
import com.google.protobuf.ByteString;
import io.deephaven.UncheckedDeephavenException;
import io.deephaven.base.FileUtils;
import io.deephaven.base.verify.AssertionFailure;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.exceptions.CancellationException;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.hierarchical.TreeTable;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.table.impl.DeferredViewTable;
import io.deephaven.engine.table.impl.NoSuchColumnException;
import io.deephaven.engine.table.impl.QueryTable;
import io.deephaven.engine.table.impl.UncoalescedTable;
import io.deephaven.engine.table.impl.UncoalescedTableImpl;
import io.deephaven.engine.table.impl.sources.ObjectArraySource;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.engine.table.impl.util.ColumnHolder;
import io.deephaven.engine.table.impl.sources.NullValueColumnSource;
import io.deephaven.engine.table.impl.sources.regioned.SymbolTableSource;
import io.deephaven.engine.testutil.ControlledUpdateGraph;
import io.deephaven.engine.testutil.TstUtils;
import io.deephaven.engine.testutil.testcase.RefreshingTableTestCase;
import io.deephaven.engine.util.file.TrackedFileHandleFactory;
import io.deephaven.extensions.barrage.BarrageMessageWriter;
import io.deephaven.extensions.barrage.BarrageMessageWriterImpl;
import io.deephaven.extensions.barrage.BarragePerformanceLog;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.chunk.DefaultChunkReaderFactory;
import io.deephaven.extensions.barrage.chunk.DefaultChunkWriterFactory;
import io.deephaven.extensions.barrage.chunk.VarBinaryChunkReader;
import io.deephaven.extensions.barrage.chunk.VarBinaryChunkWriter;
import io.deephaven.extensions.barrage.ColumnEncoding;
import io.deephaven.parquet.table.ParquetInstructions;
import io.deephaven.parquet.table.ParquetTools;
import io.deephaven.proto.backplane.grpc.ExportedTableCreationResponse;
import io.deephaven.proto.backplane.grpc.Ticket;
import io.deephaven.proto.flight.util.MessageHelper;
import io.deephaven.proto.flight.util.SchemaHelper;
import io.deephaven.vector.IntVector;
import io.deephaven.vector.IntVectorDirect;
import io.grpc.stub.StreamObserver;
import io.deephaven.util.QueryConstants;
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.flatbuf.RecordBatch;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.jetbrains.annotations.NotNull;
import org.junit.Test;

import java.io.File;
import java.io.IOException;
import java.io.RandomAccessFile;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.stream.Collectors;

import static io.deephaven.engine.util.TableTools.*;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.catchThrowable;

@SuppressWarnings("NewClassNamingConvention")

public class BarrageUtilTest extends RefreshingTableTestCase {

    /**
     * Builds the encoding sample row set over {@code table} (current values) and runs
     * {@link BarrageUtil#sampleColumnsForEncoding} against it, mirroring how {@code inferEncodings} drives sampling. A
     * table too small to sample yields a {@code null} sample and no detection, exactly as in production.
     */
    private static void sampleColumnsForEncoding(final Table table, final Map<String, ColumnEncoding> detected,
            final boolean detectRee, final boolean detectDict) {
        try (final WritableRowSet sample = BarrageUtil.buildEncodingSampleRowSet(table.getRowSet())) {
            if (sample != null) {
                BarrageUtil.sampleColumnsForEncoding(table, detected, false, sample, detectRee, detectDict);
            }
        }
    }

    @Test
    public void testMergedTableKeyColumnsGetNoStructuralREE() {
        // The keyColumns attribute names the columns that identify a row, not columns that are constant per merged
        // constituent, so structural detection leaves the key columns of a merged table to sampling.
        final Table table = newTable(
                stringCol("Symbol", "AAPL", "AAPL", "MSFT"),
                intCol("Exchange", 1, 1, 2),
                doubleCol("Price", 100.0, 101.0, 200.0),
                longCol("Size", 100L, 200L, 150L))
                .withAttributes(Map.of(
                        Table.MERGED_TABLE_ATTRIBUTE, Boolean.TRUE,
                        Table.KEY_COLUMNS_ATTRIBUTE, "Symbol,Exchange"));

        final Map<String, ColumnEncoding> encodings = new java.util.HashMap<>();
        BarrageUtil.detectStructuralRunEndEncoding(table, encodings);

        assertThat(encodings).isEmpty();
    }

    @Test
    public void testNonMergedTableNoAutoREE() {
        final Table table = newTable(
                stringCol("Symbol", "AAPL", "MSFT"),
                intCol("Exchange", 1, 2))
                .withAttributes(Map.of(Table.KEY_COLUMNS_ATTRIBUTE, "Symbol,Exchange"));

        final Schema schema = BarrageUtil.schemaFromTable(table);

        assertFieldIsNotREE(schema, "Symbol");
        assertFieldIsNotREE(schema, "Exchange");
    }

    @Test
    public void testMergedTableWithoutKeyColumnsAttributeNoAutoREE() {
        final Table table = newTable(
                stringCol("Symbol", "AAPL", "MSFT"),
                intCol("Exchange", 1, 2))
                .withAttributes(Map.of(Table.MERGED_TABLE_ATTRIBUTE, Boolean.TRUE));

        final Schema schema = BarrageUtil.schemaFromTable(table);

        assertFieldIsNotREE(schema, "Symbol");
        assertFieldIsNotREE(schema, "Exchange");
    }

    @Test
    public void testSymbolTableColumnGetsStructuralDictionary() throws Exception {
        // detectStructuralDictionaryEncoding keys off whether a source is symbol-table backed, NOT off whether it is a
        // String. To make the negative meaningful both columns are Strings; they differ only in cardinality:
        // Sym -- 5 distinct values, stays under the dictionary-key cap -> Parquet dictionary-encodes it -> read back
        // symbol-table backed -> must be marked DICTIONARY_ENCODED_INT32.
        // Id -- 100k distinct values (Long.toString(k)), busts the cap below -> Parquet falls back to plain
        // encoding -> read back NOT symbol-table backed -> must be left alone.
        // A low maximumDictionaryKeys forces that fallback for Id while leaving low-cardinality Sym dictionary-encoded.
        final File dataDir = Files.createTempDirectory(BarrageUtilTest.class.getName()).toFile();
        try {
            final Table source = emptyTable(100_000).update("Sym = `S` + (k % 5)", "Id = Long.toString(k)");
            final File parquetFile = new File(dataDir, "table.parquet");
            final ParquetInstructions instructions = ParquetInstructions.builder()
                    .setMaximumDictionaryKeys(100)
                    .build();
            ParquetTools.writeTable(source, parquetFile.getPath(), instructions);
            final Table readBack = ParquetTools.readTable(parquetFile.getPath());

            // Sanity: the low-cardinality String column really is symbol-table backed (the branch
            // detectStructuralDictionaryEncoding keys off), while the high-cardinality String column is not.
            assertThat(SymbolTableSource.hasSymbolTable(readBack.getColumnSource("Sym"), readBack.getRowSet()))
                    .isTrue();
            assertThat(SymbolTableSource.hasSymbolTable(readBack.getColumnSource("Id"), readBack.getRowSet()))
                    .isFalse();

            final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
            BarrageUtil.detectStructuralDictionaryEncoding(readBack, readBack.getRowSet(), detected);

            assertThat(detected.get("Sym")).isEqualTo(ColumnEncoding.DICTIONARY_ENCODED_INT32);
            assertThat(detected).doesNotContainKey("Id");
        } finally {
            TrackedFileHandleFactory.getInstance().closeAll();
            FileUtils.deleteRecursively(dataDir);
        }
    }

    @Test
    public void testClusteredSymbolColumnGetsBothDictionaryAndRee() throws Exception {
        // A clustered low-cardinality String column read back from Parquet is the canonical doubly-encoded candidate:
        // it is symbol-table backed (structural dictionary fires) AND laid out in long adjacent runs (REE sampling
        // fires). Sym2 = `U` + (((int)(k / 100)) % 3) over 10k rows is exactly that: 3 distinct values, each in runs
        // of 100 consecutive rows. inferEncodings must mark it as combined RunEndEncoded<Dictionary<...>>.
        final File dataDir = Files.createTempDirectory(BarrageUtilTest.class.getName()).toFile();
        try {
            final Table source = emptyTable(10_000).update("Sym2 = `U` + (((int) (k / 100)) % 3)");
            final File parquetFile = new File(dataDir, "table.parquet");
            ParquetTools.writeTable(source, parquetFile.getPath());
            final Table readBack = ParquetTools.readTable(parquetFile.getPath());

            // Precondition: the column really is symbol-table backed (the branch structural detection keys off).
            assertThat(SymbolTableSource.hasSymbolTable(readBack.getColumnSource("Sym2"), readBack.getRowSet()))
                    .isTrue();

            final ColumnEncoding reeAndDict =
                    ColumnEncoding.of(ColumnEncoding.RunEndWidth.INT32, ColumnEncoding.DictWidth.INT32);

            // Full inferEncodings order: structural dictionary detection marks the dictionary facet, then the sampling
            // pass augments it with the REE facet on the same map.
            final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
            try (final WritableRowSet sample = BarrageUtil.buildEncodingSampleRowSet(readBack.getRowSet())) {
                assertThat(sample).as("table should be large enough to sample").isNotNull();
                BarrageUtil.detectStructuralDictionaryEncoding(readBack, sample, detected);
                assertThat(detected.get("Sym2"))
                        .as("structural detection marks the dictionary facet first")
                        .isEqualTo(ColumnEncoding.DICTIONARY_ENCODED_INT32);
                BarrageUtil.sampleColumnsForEncoding(readBack, detected, false, sample, true, true);
            }

            assertThat(detected.get("Sym2"))
                    .as("a clustered symbol column should be doubly encoded as REE+Dict")
                    .isEqualTo(reeAndDict);
        } finally {
            TrackedFileHandleFactory.getInstance().closeAll();
            FileUtils.deleteRecursively(dataDir);
        }
    }

    @Test
    public void testStructuralDictionaryComposesWithSampledReeForClusteredSymbolColumn() throws Exception {
        // Regression anchor for the structural-dictionary / REE-sampling interaction.
        //
        // A grouped (clustered) low-cardinality String column is the ideal candidate for the doubly-encoded
        // RunEndEncoded<Dictionary<...>> form: few distinct values (dictionary wins) AND long adjacent runs (REE
        // wins). When such a column is symbol-table backed (read back from Parquet), inferEncodings runs
        // detectStructuralDictionaryEncoding first, marking the dictionary facet; the subsequent sampling pass must
        // then AUGMENT that marking with the REE facet rather than short-circuiting on encodings.containsKey(name).
        final File dataDir = Files.createTempDirectory(BarrageUtilTest.class.getName()).toFile();
        try {
            // 4 distinct symbols in 4 contiguous runs of 25 -> low cardinality and long runs. Cast the quotient to
            // int so the query does integer (not floating-point) division and the symbols actually cluster.
            final Table source = emptyTable(100).update("Sym = `S` + (int) (ii / 25)", "Id = ii");
            final File parquetFile = new File(dataDir, "table.parquet");
            ParquetTools.writeTable(source, parquetFile.getPath());
            final Table readBack = ParquetTools.readTable(parquetFile.getPath());

            // Precondition: the column really is symbol-table backed (the branch structural detection keys off).
            assertThat(SymbolTableSource.hasSymbolTable(readBack.getColumnSource("Sym"), readBack.getRowSet()))
                    .isTrue();

            final ColumnEncoding reeAndDict =
                    ColumnEncoding.of(ColumnEncoding.RunEndWidth.INT32, ColumnEncoding.DictWidth.INT32);

            // Control: sampling alone (no prior structural detection) sees both facets and composes REE+Dict.
            final Map<String, ColumnEncoding> samplingOnly = new java.util.HashMap<>();
            sampleColumnsForEncoding(readBack, samplingOnly, true, true);
            assertThat(samplingOnly.get("Sym"))
                    .as("sampling on the clustered symbol column should compose REE+Dict")
                    .isEqualTo(reeAndDict);

            // Full inferEncodings order: structural dictionary detection first, then sampling on the same map. The
            // structural dictionary marking is augmented -- not overwritten -- with the sampled REE facet.
            final Map<String, ColumnEncoding> pipeline = new java.util.HashMap<>();
            try (final WritableRowSet sample = BarrageUtil.buildEncodingSampleRowSet(readBack.getRowSet())) {
                assertThat(sample).as("table should be large enough to sample").isNotNull();
                BarrageUtil.detectStructuralDictionaryEncoding(readBack, sample, pipeline);
                assertThat(pipeline.get("Sym"))
                        .as("structural detection marks the dictionary facet first")
                        .isEqualTo(ColumnEncoding.DICTIONARY_ENCODED_INT32);
                BarrageUtil.sampleColumnsForEncoding(readBack, pipeline, false, sample, true, true);
            }

            // Sampling augments the structural dictionary marking with the REE facet: doubly-encoded REE+Dict.
            assertThat(pipeline.get("Sym"))
                    .as("sampling should augment the structural dictionary marking with the REE facet")
                    .isEqualTo(reeAndDict);
        } finally {
            TrackedFileHandleFactory.getInstance().closeAll();
            FileUtils.deleteRecursively(dataDir);
        }
    }

    @Test
    public void testSamplingAddsDictionaryToColumnAlreadyMarkedRee() {
        // Mirror-image regression anchor to testStructuralDictionaryComposesWithSampledReeForClusteredSymbolColumn.
        //
        // A column that an earlier pass marked REE can also repeat a small set of String values, which makes the
        // column an ideal dictionary candidate -- the doubly-encoded RunEndEncoded<Dictionary<...>> form. The sampling
        // pass must AUGMENT the REE marking with the dictionary facet rather than short-circuiting on
        // encodings.containsKey(name).
        //
        // 4 distinct symbols in 4 contiguous runs of 25: low cardinality (dictionary wins) and long runs (REE wins).
        final int N = 100;
        final String[] symbols = new String[N];
        final String[] pool = {"AAPL", "MSFT", "GOOG", "AMZN"};
        for (int i = 0; i < N; i++) {
            symbols[i] = pool[i / 25];
        }
        final Table base = newTable(stringCol("Symbol", symbols));

        final ColumnEncoding reeAndDict =
                ColumnEncoding.of(ColumnEncoding.RunEndWidth.INT32, ColumnEncoding.DictWidth.INT32);

        // Control: sampling alone (no prior structural detection) sees both facets and composes REE+Dict.
        final Map<String, ColumnEncoding> samplingOnly = new java.util.HashMap<>();
        sampleColumnsForEncoding(base, samplingOnly, true, true);
        assertThat(samplingOnly.get("Symbol"))
                .as("sampling on the clustered symbol column should compose REE+Dict")
                .isEqualTo(reeAndDict);

        // An earlier pass has marked the run-end facet; then structural dictionary and sampling run on the same map,
        // in inferEncodings order.
        final Map<String, ColumnEncoding> pipeline = new java.util.HashMap<>();
        pipeline.put("Symbol", ColumnEncoding.RUN_END_ENCODED_INT32);
        try (final WritableRowSet sample = BarrageUtil.buildEncodingSampleRowSet(base.getRowSet())) {
            assertThat(sample).as("table should be large enough to sample").isNotNull();
            // The in-memory column is not symbol-table backed, so the dictionary facet comes from sampling.
            BarrageUtil.detectStructuralDictionaryEncoding(base, sample, pipeline);
            BarrageUtil.sampleColumnsForEncoding(base, pipeline, false, sample, true, true);
        }

        // Sampling augments the structural REE marking with the dictionary facet: doubly-encoded REE+Dict.
        assertThat(pipeline.get("Symbol"))
                .as("sampling should augment the structural REE marking with the dictionary facet")
                .isEqualTo(reeAndDict);
    }

    @Test
    public void testSamplingDoesNotAddDictionaryToSingleValueColumn() {
        // A SingleValueColumnSource is a single run of one distinct value: REE is the whole story and a dictionary
        // would be pure overhead. Structural REE marks it, and the augmenting sampling pass must NOT add a dictionary
        // facet even though the sampled cardinality (1 distinct value) is trivially below the threshold.
        final Table base = emptyTable(100).update("Y = `hello`");

        final Map<String, ColumnEncoding> pipeline = new java.util.HashMap<>();
        BarrageUtil.detectStructuralRunEndEncoding(base, pipeline);
        assertThat(pipeline.get("Y")).isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);
        try (final WritableRowSet sample = BarrageUtil.buildEncodingSampleRowSet(base.getRowSet())) {
            assertThat(sample).as("table should be large enough to sample").isNotNull();
            BarrageUtil.sampleColumnsForEncoding(base, pipeline, false, sample, true, true);
        }

        // Stays REE-only: the single-value guard suppresses the otherwise-eligible dictionary facet.
        assertThat(pipeline.get("Y"))
                .as("a single-value column must not gain a dictionary facet from sampling")
                .isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);
    }

    @Test
    public void testSamplingSkipsDictionaryForArrayVectorAndMapColumns() {
        // Every column alternates between the same two values, so the sampled cardinality is far below the threshold.
        // A string column takes a dictionary; array, vector and map columns must not, as they travel as Arrow lists or
        // maps (and an array's equality is its identity, so its cardinality means nothing).
        final int numRows = 1_000;
        final String[] syms = new String[numRows];
        final int[][] arrays = new int[numRows][];
        final IntVector[] vectors = new IntVector[numRows];
        @SuppressWarnings("unchecked")
        final Map<String, Integer>[] maps = new Map[numRows];
        final int[][] arrayValues = {{1, 2}, {3, 4}};
        final IntVector[] vectorValues = {new IntVectorDirect(1, 2), new IntVectorDirect(3, 4)};
        final List<Map<String, Integer>> mapValues = List.of(Map.of("a", 1), Map.of("b", 2));
        for (int ii = 0; ii < numRows; ++ii) {
            syms[ii] = ii % 2 == 0 ? "AAPL" : "MSFT";
            arrays[ii] = arrayValues[ii % 2];
            vectors[ii] = vectorValues[ii % 2];
            maps[ii] = mapValues.get(ii % 2);
        }
        final Table table = newTable(stringCol("Sym", syms), col("Arr", arrays), col("Vec", vectors),
                col("Map", maps));

        final Map<String, ColumnEncoding> detected = new HashMap<>();
        sampleColumnsForEncoding(table, detected, false, true);

        assertThat(detected.get("Sym")).isEqualTo(ColumnEncoding.DICTIONARY_ENCODED_INT32);
        assertThat(detected).as("array, vector and map columns must not be dictionary candidates")
                .doesNotContainKeys("Arr", "Vec", "Map");
    }

    /**
     * A snapshot is written with the schema its caller passes, never one it infers again: the caller sends that schema
     * to the client first, and a second inference could choose different encodings for a ticking table. Writing a
     * dictionary-encoded schema for a table that asks for no encoding shows which schema the writers used.
     */
    @Test
    public void testSnapshotWritesTheSchemaItIsGiven() {
        final String[] syms = new String[100];
        for (int ii = 0; ii < syms.length; ++ii) {
            syms[ii] = ii % 2 == 0 ? "AAPL" : "MSFT";
        }
        final QueryTable staticTable = (QueryTable) newTable(stringCol("Sym", syms));
        final QueryTable refreshingTable = TstUtils.testRefreshingTable(
                RowSetFactory.flat(syms.length).toTracking(), stringCol("Sym", syms));

        for (final QueryTable table : List.of(staticTable, refreshingTable)) {
            final String which = table.isRefreshing() ? "refreshing" : "static";
            // makeSchema, unlike schemaFromTable, never infers encodings, so this schema asks for none
            final Schema plain = BarrageUtil.makeSchema(
                    BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, table.getDefinition(), Map.of(), table.isFlat());
            assertThat(countSnapshotDictionaryBatches(table, plain)).as(which + ", plain schema").isZero();
            // one snapshot message, so the dictionary goes out once, ahead of it
            assertThat(countSnapshotDictionaryBatches(table, withDictionary(plain, "Sym")))
                    .as(which + ", dictionary-encoded schema").isEqualTo(1);
        }
    }

    /** Writes a snapshot of {@code table} with {@code schema} and counts the DictionaryBatch messages it sent. */
    private static int countSnapshotDictionaryBatches(final QueryTable table, final Schema schema) {
        int numDictionaryBatches = 0;
        for (final byte[] message : snapshotMessages(table, schema)) {
            if (messageHeader(message).headerType() == org.apache.arrow.flatbuf.MessageHeader.DictionaryBatch) {
                ++numDictionaryBatches;
            }
        }
        return numDictionaryBatches;
    }

    /** Returns the IPC messages a snapshot of {@code table} written with {@code schema} sends. */
    private static List<byte[]> snapshotMessages(final QueryTable table, final Schema schema) {
        final List<byte[]> messages = new ArrayList<>();
        BarrageUtil.createAndSendSnapshot(new BarrageMessageWriterImpl.ArrowFactory(), table, null, null, false,
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, schema, new StreamObserver<>() {
                    @Override
                    public void onNext(final BarrageMessageWriter.MessageView view) {
                        try {
                            view.forEachStream(stream -> {
                                try (final ExposedByteArrayOutputStream baos = new ExposedByteArrayOutputStream()) {
                                    stream.drainTo(baos);
                                    messages.add(baos.toByteArray());
                                    stream.close();
                                } catch (final IOException e) {
                                    throw new UncheckedIOException(e);
                                }
                            });
                        } catch (final IOException e) {
                            throw new UncheckedIOException(e);
                        }
                    }

                    @Override
                    public void onError(final Throwable t) {
                        throw new IllegalStateException(t);
                    }

                    @Override
                    public void onCompleted() {}
                }, new BarragePerformanceLog.SnapshotMetricsHelper());

        return messages;
    }

    /** Returns the flatbuffer header of an encapsulated IPC message. */
    private static org.apache.arrow.flatbuf.Message messageHeader(final byte[] message) {
        // an encapsulated IPC message: a continuation marker, the metadata length, then the flatbuffer Message
        final ByteBuffer bb = ByteBuffer.wrap(message).order(ByteOrder.LITTLE_ENDIAN);
        final int metadataOffset = bb.getInt(0) == -1 ? 8 : 4;
        return org.apache.arrow.flatbuf.Message.getRootAsMessage(
                bb.position(metadataOffset).slice().order(ByteOrder.LITTLE_ENDIAN));
    }

    /** Returns {@code schema} with the field {@code column} dictionary encoded (Int32 index, dictionary id 0). */
    private static Schema withDictionary(final Schema schema, final String column) {
        return new Schema(schema.getFields().stream()
                .map(f -> !column.equals(f.getName()) ? f
                        : new Field(f.getName(),
                                new FieldType(f.isNullable(), f.getType(),
                                        new DictionaryEncoding(0L, false, new ArrowType.Int(32, true)),
                                        f.getMetadata()),
                                f.getChildren()))
                .collect(Collectors.toList()), schema.getCustomMetadata());
    }

    /**
     * An encapsulated IPC message's size counts the padding after its metadata, as the Arrow IPC format specifies: a
     * stream reader looks for the next message right after the size it reads. Column names of every length mod 8 give
     * metadata that needs each amount of padding.
     */
    @Test
    public void testIpcBytesCountPaddingInSize() {
        boolean sawPadding = false;
        for (int nameLength = 1; nameLength <= 8; ++nameLength) {
            final Schema schema =
                    new Schema(List.of(Field.nullable("C".repeat(nameLength), Types.MinorType.INT.getType())));
            final FlatBufferBuilder builder = new FlatBufferBuilder();
            builder.finish(MessageHelper.wrapInMessage(builder, schema.getSchema(builder), MessageHeader.Schema));
            final int metadataSize = builder.dataBuffer().remaining();
            sawPadding |= metadataSize % 8 != 0;

            final byte[] bytes = MessageHelper.toIpcBytes(builder);
            final ByteBuffer bb = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
            assertThat(bb.getInt(0)).as("continuation token").isEqualTo(-1);
            assertThat(bb.getInt(4)).as("size, for a name of length " + nameLength)
                    .isEqualTo(bytes.length - 8)
                    .isGreaterThanOrEqualTo(metadataSize);
            assertThat(bytes.length % 8).as("message length").isZero();
        }
        assertThat(sawPadding).as("some metadata needed padding").isTrue();
    }

    @Test
    public void testExplicitBarrageSchemaAttributeSuppressesAutoREE() {
        // A single-value column gets structural REE unless an explicit schema says otherwise.
        final Table base = emptyTable(100).update("X = 42");
        assertFieldIsREE(BarrageUtil.schemaFromTable(base), "X");
        final Schema plainSchema = BarrageUtil.makeSchema(
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, base.getDefinition(), base.getAttributes(), base.isFlat());

        final Table table = base.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, plainSchema));

        assertFieldIsNotREE(BarrageUtil.schemaFromTable(table), "X");
    }

    @Test
    public void testSingleValueColumnSourceGetREE() {
        // update() with a constant expression produces SingleValueColumnSource for each column
        final Table table = emptyTable(100).update("X = 42", "Y = `hello`", "Z = 1.5");

        final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
        BarrageUtil.detectStructuralRunEndEncoding(table, detected);

        assertThat(detected.get("X")).isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);
        assertThat(detected.get("Y")).isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);
        assertThat(detected.get("Z")).isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);
    }

    @Test
    public void testNullValueColumnSourceGetREE() {
        // NullValueColumnSource represents a column that is always null (e.g. outer-join missing side)
        // and is a trivial single-run case for REE.
        final ColumnSource<?> nullSource = NullValueColumnSource.getInstance(int.class, null);
        final Table table = newTable(5, Map.of("X", nullSource));

        final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
        BarrageUtil.detectStructuralRunEndEncoding(table, detected);

        assertThat(detected.get("X")).isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);
    }

    @Test
    public void testREEFieldStructureInt32RunEndsForLargeBatch() {
        // Verify the flatbuf IPC path: Int32 run_ends regardless of batch size.
        // Uses explicit encodings to bypass the global REE_AUTO_DETECT_ENABLED flag.
        final Table table = newTable(
                stringCol("Symbol", "AAPL", "AAPL"));

        final BarrageSubscriptionOptions options = BarrageSubscriptionOptions.builder()
                .batchSize(Short.MAX_VALUE + 1)
                .build();

        final Map<String, ColumnEncoding> encodings = Map.of("Symbol", ColumnEncoding.RUN_END_ENCODED_INT32);
        final Schema schema = BarrageUtil.makeSchema(
                options, table.getDefinition(), table.getAttributes(), table.isFlat(), encodings);
        final com.google.protobuf.ByteString schemaBytes =
                BarrageUtil.schemaBytes(schema::getSchema);
        final org.apache.arrow.flatbuf.Schema flatSchema =
                SchemaHelper.flatbufSchema(schemaBytes.asReadOnlyByteBuffer());
        final Field symbolField = Field.convertField(flatSchema.fields(0));

        assertThat(symbolField.getType().getTypeID()).isEqualTo(ArrowType.ArrowTypeID.RunEndEncoded);
        final Field runEnds = symbolField.getChildren().get(0);
        assertThat(runEnds.getName()).isEqualTo("run_ends");
        assertThat(((ArrowType.Int) runEnds.getType()).getBitWidth()).isEqualTo(32);
        assertThat(((ArrowType.Int) runEnds.getType()).getIsSigned()).isTrue();
    }

    @Test
    public void testREEFieldStructure() {
        // Uses explicit encodings to bypass the global REE_AUTO_DETECT_ENABLED flag.
        final Table table = newTable(
                stringCol("Symbol", "AAPL", "AAPL"),
                intCol("Exchange", 1, 1));

        final Map<String, ColumnEncoding> encodings = Map.of("Symbol", ColumnEncoding.RUN_END_ENCODED_INT32);
        final Schema schema = BarrageUtil.makeSchema(
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, table.getDefinition(), table.getAttributes(),
                table.isFlat(), encodings);
        final Field symbolField = schema.findField("Symbol");

        assertThat(symbolField.getType().getTypeID()).isEqualTo(ArrowType.ArrowTypeID.RunEndEncoded);
        assertThat(symbolField.getChildren()).hasSize(2);

        final Field runEnds = symbolField.getChildren().get(0);
        assertThat(runEnds.getName()).isEqualTo("run_ends");
        assertThat(runEnds.getType().getTypeID()).isEqualTo(ArrowType.ArrowTypeID.Int);
        assertThat(((ArrowType.Int) runEnds.getType()).getBitWidth()).isEqualTo(32);
        assertThat(((ArrowType.Int) runEnds.getType()).getIsSigned()).isTrue();

        final Field values = symbolField.getChildren().get(1);
        assertThat(values.getName()).isEqualTo("values");
        assertThat(values.getType().getTypeID()).isEqualTo(ArrowType.ArrowTypeID.Utf8);
    }

    @Test
    public void testConvertArrowSchemaRoundtrip() {
        // Uses explicit encodings to bypass the global REE_AUTO_DETECT_ENABLED flag.
        final Table table = newTable(
                stringCol("Symbol", "AAPL", "AAPL", "MSFT"),
                intCol("Exchange", 1, 1, 2),
                doubleCol("Price", 100.0, 101.0, 200.0),
                longCol("Size", 100L, 200L, 150L));

        final Map<String, ColumnEncoding> encodings = Map.of(
                "Symbol", ColumnEncoding.RUN_END_ENCODED_INT32,
                "Exchange", ColumnEncoding.RUN_END_ENCODED_INT32);
        final Schema schema = BarrageUtil.makeSchema(
                BarrageUtil.DEFAULT_SNAPSHOT_OPTIONS, table.getDefinition(), table.getAttributes(),
                table.isFlat(), encodings);

        // Confirm the schema has REE on the key columns before converting back.
        assertFieldIsREE(schema, "Symbol");
        assertFieldIsREE(schema, "Exchange");

        final BarrageUtil.ConvertedArrowSchema converted = BarrageUtil.convertArrowSchema(schema);

        // Column names are preserved.
        assertThat(converted.tableDef.getColumnNames())
                .containsExactly("Symbol", "Exchange", "Price", "Size");

        // REE wrapper is transparent: column types survive the roundtrip unchanged.
        assertThat(converted.tableDef.getColumn("Symbol").getDataType()).isEqualTo(String.class);
        assertThat(converted.tableDef.getColumn("Exchange").getDataType()).isEqualTo(int.class);
        assertThat(converted.tableDef.getColumn("Price").getDataType()).isEqualTo(double.class);
        assertThat(converted.tableDef.getColumn("Size").getDataType()).isEqualTo(long.class);
    }

    @Test
    public void testSamplingDetectsRepetitiveColumn() {
        // Calls sampleColumnsForEncoding directly (REE detection on, dictionary off) to validate sampling logic.
        final int N = 100;
        final String[] symbols = new String[N];
        Arrays.fill(symbols, "AAPL");
        final int[] prices = new int[N];
        Arrays.fill(prices, 42);
        final Table table = newTable(stringCol("Symbol", symbols), intCol("Price", prices));

        final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
        sampleColumnsForEncoding(table, detected, true, false);

        assertThat(detected.get("Symbol")).isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);
        assertThat(detected.get("Price")).isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);
    }

    @Test
    public void testSamplingSkipsDistinctColumn() {
        // All-distinct values produce a run ratio of 1.0, above the threshold — no REE.
        final int N = 100;
        final int[] x = new int[N];
        for (int i = 0; i < N; i++) {
            x[i] = i;
        }
        final Table table = newTable(intCol("X", x));

        final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
        sampleColumnsForEncoding(table, detected, true, false);

        assertThat(detected).doesNotContainKey("X");
    }

    @Test
    public void testSamplingMixedTable() {
        // Repetitive column (runs of 4) gets REE; all-distinct column does not.
        final int N = 100;
        final int[] y = new int[N];
        final int[] x = new int[N];
        for (int i = 0; i < N; i++) {
            y[i] = i / 4; // runs of 4
            x[i] = i;
        }
        final Table table = newTable(intCol("Y", y), intCol("X", x));

        final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
        sampleColumnsForEncoding(table, detected, true, false);

        assertThat(detected.get("Y")).isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);
        assertThat(detected).doesNotContainKey("X");
    }

    @Test
    public void testDefaultConfigAutoREEThroughSchemaFromTable() {
        // With the default configuration, an unannotated table with a repetitive column (runs of 4) gets REE on the
        // wire through the public schema path; the all-distinct column stays plain.
        final int N = 100;
        final int[] y = new int[N];
        final int[] x = new int[N];
        for (int i = 0; i < N; i++) {
            y[i] = i / 4; // runs of 4
            x[i] = i;
        }
        final Table table = newTable(intCol("Y", y), intCol("X", x));

        final Schema schema = BarrageUtil.schemaFromTable(table);

        assertFieldIsREE(schema, "Y");
        assertFieldIsNotREE(schema, "X");
    }

    @Test
    public void testDefaultConfigAutoDictionaryThroughSchemaFromTable() {
        // With the default configuration, an unannotated table with a low-cardinality String column that never
        // repeats adjacently gets dictionary encoding (and not REE) through the public schema path.
        final int N = 100;
        final String[] symbols = new String[N];
        final String[] pool = {"AAPL", "MSFT", "GOOG", "AMZN"};
        for (int i = 0; i < N; i++) {
            symbols[i] = pool[i % pool.length];
        }
        final Table table = newTable(stringCol("Symbol", symbols));

        final Schema schema = BarrageUtil.schemaFromTable(table);

        assertFieldIsDictionary(schema, "Symbol", 32);
        assertFieldIsNotREE(schema, "Symbol");
    }

    @Test
    public void testSamplingSkippedForSmallTable() {
        // Tables with fewer than REE_MIN_SAMPLE_SIZE rows return early without sampling.
        final int N = BarrageUtil.REE_MIN_SAMPLE_SIZE - 1;
        final int[] y = new int[N];
        for (int i = 0; i < N; i++) {
            y[i] = i / 4; // runs of 4
        }
        final Table table = newTable(intCol("Y", y));

        final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
        sampleColumnsForEncoding(table, detected, true, false);

        assertThat(detected).doesNotContainKey("Y");
    }

    @Test
    public void testSamplingDetectsLowCardinalityStringColumn() {
        // A String column with few distinct values, but not clustered (values alternate every row so run-end
        // encoding would not help). Dictionary detection on, REE off.
        final int N = 100;
        final String[] symbols = new String[N];
        final String[] pool = {"AAPL", "MSFT", "GOOG", "AMZN"};
        for (int i = 0; i < N; i++) {
            symbols[i] = pool[i % pool.length];
        }
        final Table table = newTable(stringCol("Symbol", symbols));

        final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
        sampleColumnsForEncoding(table, detected, false, true);

        assertThat(detected.get("Symbol")).isEqualTo(ColumnEncoding.DICTIONARY_ENCODED_INT32);
    }

    /**
     * An inconsistent snapshot attempt in {@code inferEncodings} is retried. Simulate an attempt that read previous
     * values, where the column had few distinct values, and its retry, which reads current values that are all
     * distinct: the retry must not keep the dictionary encoding the rejected attempt chose.
     */
    @Test
    public void testRejectedSnapshotAttemptLeavesNoEncodingChoices() {
        final int N = 100;
        final String[] pool = {"AAPL", "MSFT", "GOOG", "AMZN"};
        final String[] lowCardinality = new String[N];
        final String[] distinct = new String[N];
        for (int i = 0; i < N; i++) {
            lowCardinality[i] = pool[i % pool.length];
            distinct[i] = "SYM" + i;
        }
        final QueryTable table = TstUtils.testRefreshingTable(RowSetFactory.flat(N).toTracking(),
                stringCol("Symbol", lowCardinality));
        final Map<String, ColumnEncoding> startingEncodings =
                new HashMap<>(Map.of("Other", ColumnEncoding.RUN_END_ENCODED_INT32));

        final ControlledUpdateGraph updateGraph = ExecutionContext.getContext().getUpdateGraph().cast();
        updateGraph.runWithinUnitTestCycle(() -> {
            TstUtils.addToTable(table, RowSetFactory.flat(N), stringCol("Symbol", distinct));

            final Map<String, ColumnEncoding> rejected =
                    BarrageUtil.detectEncodingsFromData(table, startingEncodings, true, false, false, true);
            assertThat(rejected.get("Symbol")).isEqualTo(ColumnEncoding.DICTIONARY_ENCODED_INT32);

            final Map<String, ColumnEncoding> accepted =
                    BarrageUtil.detectEncodingsFromData(table, startingEncodings, false, false, false, true);
            assertThat(accepted).doesNotContainKey("Symbol");
            assertThat(accepted.get("Other")).isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);
        });
        assertThat(startingEncodings).containsOnlyKeys("Other");
    }

    @Test
    public void testSamplingSkipsHighCardinalityStringColumn() {
        // All-distinct String values produce a cardinality ratio of 1.0, above the threshold — no dictionary.
        final int N = 100;
        final String[] symbols = new String[N];
        for (int i = 0; i < N; i++) {
            symbols[i] = "SYM" + i;
        }
        final Table table = newTable(stringCol("Symbol", symbols));

        final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
        sampleColumnsForEncoding(table, detected, false, true);

        assertThat(detected).doesNotContainKey("Symbol");
    }

    @Test
    public void testSamplingDictOnlyForObjectColumns() {
        // Primitive columns are never dictionary-encoded even when highly repetitive; REE is the better fit.
        final int N = 100;
        final int[] x = new int[N];
        for (int i = 0; i < N; i++) {
            x[i] = i % 4;
        }
        final Table table = newTable(intCol("X", x));

        final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
        sampleColumnsForEncoding(table, detected, false, true);

        assertThat(detected).doesNotContainKey("X");
    }

    @Test
    public void testSamplingComposesReeAndDictForClusteredStrings() {
        // A clustered low-cardinality String column shows an advantage for both facets, so sampling composes them
        // into a doubly-encoded RunEndEncoded<Dictionary<...>>.
        final int N = 100;
        final String[] symbols = new String[N];
        final String[] pool = {"AAPL", "MSFT", "GOOG", "AMZN"};
        for (int i = 0; i < N; i++) {
            symbols[i] = pool[i / 25]; // 4 long runs
        }
        final Table table = newTable(stringCol("Symbol", symbols));

        final Map<String, ColumnEncoding> detected = new java.util.HashMap<>();
        sampleColumnsForEncoding(table, detected, true, true);

        assertThat(detected.get("Symbol")).isEqualTo(
                ColumnEncoding.of(ColumnEncoding.RunEndWidth.INT32, ColumnEncoding.DictWidth.INT32));
    }

    @Test
    public void testExplicitReeEncodingHonored() {
        // The REE encoding requested by a user-supplied BARRAGE_SCHEMA_ATTRIBUTE must be honored, whatever the
        // auto-detect switches say. The table is too small to sample and has no structural REE hint, so Symbol can
        // only come back REE because the attribute asked for it.
        //
        // Build the REE schema the exhaustive way per barrage-schema.md: extract the base schema,
        // reuse the original field's FieldType so deephaven:type metadata is preserved, then
        // construct the run_ends / values children and the REE parent field manually.
        final Table base = newTable(
                stringCol("Symbol", "AAPL", "MSFT"),
                intCol("Exchange", 1, 2));

        final Schema baseSchema = BarrageUtil.schemaFromTable(base);
        final java.util.List<Field> fields = new java.util.ArrayList<>(baseSchema.getFields());

        final Field originalSymbol = baseSchema.findField("Symbol");
        final Field runEndsField = new Field(
                "run_ends",
                new FieldType(false, new ArrowType.Int(32, true), null, null),
                Collections.emptyList());
        final Field valuesField = new Field(
                "values",
                originalSymbol.getFieldType(),
                originalSymbol.getChildren());
        final Field reeSymbolField = new Field(
                "Symbol",
                new FieldType(true, new ArrowType.RunEndEncoded(), null, null),
                List.of(runEndsField, valuesField));

        fields.set(fields.indexOf(originalSymbol), reeSymbolField);
        final Schema reedSchema = new Schema(fields);

        final Table table = base.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, reedSchema));

        final Schema schema = BarrageUtil.schemaFromTable(table);

        assertFieldIsREE(schema, "Symbol");
        assertFieldIsNotREE(schema, "Exchange");
    }

    @Test
    public void testSchemaAttributeSelectsAndOrdersColumns() {
        final Table base = newTable(intCol("A", 1), stringCol("B", "x"), doubleCol("C", 1.0));
        final List<Field> fields = BarrageUtil.schemaFromTable(base).getFields();
        final Field a = fields.get(0);
        final Field b = fields.get(1);
        final Field c = fields.get(2);

        // the export sends the attribute's fields, in the attribute's order
        assertExportsColumns(base, new Schema(List.of(a, b, c)), "A", "B", "C");
        assertExportsColumns(base, new Schema(List.of(c, a, b)), "C", "A", "B");
        // a column the attribute leaves out is not sent
        assertExportsColumns(base, new Schema(List.of(c, a)), "C", "A");

        assertAttributeRejected(base,
                new Schema(List.of(a, b, c, new Field("D", FieldType.nullable(new ArrowType.Int(32, true)), null))),
                "fields that match no column [D]");
        assertAttributeRejected(base,
                new Schema(List.of(a, new Field("Bee", b.getFieldType(), b.getChildren()), c)),
                "fields that match no column [Bee]");
        assertAttributeRejected(base, new Schema(List.of(a, b, b, c)), "fields named more than once [B]");
    }

    @Test
    public void testSchemaAttributeWithUnwritableTypeFailsTheExport() {
        // the export runs the whole compatibility check, so a String column given an Int32 wire type fails the export
        // instead of sending buffers a reader cannot parse
        final Table base = newTable(intCol("A", 1), stringCol("B", "x"), doubleCol("C", 1.0));
        final List<Field> fields = BarrageUtil.schemaFromTable(base).getFields();
        final Field intB = new Field("B", FieldType.nullable(new ArrowType.Int(32, true)), null);
        assertAttributeRejected(base, new Schema(List.of(fields.get(0), intB, fields.get(2))),
                "Column B: the server cannot write java.lang.String values as Int(32, true)");
        // every problem is listed, a name mismatch among them
        final Field extra = new Field("D", FieldType.nullable(new ArrowType.Int(32, true)), null);
        assertAttributeRejected(base, new Schema(List.of(fields.get(0), intB, extra)),
                "2 problems", "fields that match no column [D]", "Column B: the server cannot write");
    }

    @Test
    public void testSchemaColumnMapRejectsAFieldWithNoColumn() {
        final Table base = newTable(intCol("A", 1), stringCol("B", "x"));
        final Schema schema = new Schema(List.of(BarrageUtil.schemaFromTable(base).findField("A"),
                new Field("D", FieldType.nullable(new ArrowType.Int(32, true)), null)));
        final NoSuchColumnException error = org.junit.Assert.assertThrows(NoSuchColumnException.class,
                () -> SchemaColumnMap.of(base.getDefinition(), schema));
        assertThat(error.getMessage()).contains("[D]").contains("A, B");
    }

    /**
     * A snapshot whose column data does not hold one entry per table column cannot be put in schema order, so
     * {@link SchemaColumnMap#toSchemaOrder} fails instead of sending the data under the wrong fields.
     */
    @Test
    public void testSchemaOrderRejectsColumnDataOfTheWrongLength() {
        final Table base = newTable(intCol("A", 1), stringCol("B", "x"), doubleCol("C", 1.0));
        final List<Field> fields = BarrageUtil.schemaFromTable(base).getFields();
        final SchemaColumnMap columnMap = SchemaColumnMap.of(base.getDefinition(),
                new Schema(List.of(fields.get(2), fields.get(0))));

        final BarrageMessage adds = new BarrageMessage();
        adds.addColumnData = new BarrageMessage.AddColumnData[2];
        org.junit.Assert.assertThrows(AssertionFailure.class, () -> columnMap.toSchemaOrder(adds));

        final BarrageMessage mods = new BarrageMessage();
        mods.addColumnData = new BarrageMessage.AddColumnData[3];
        mods.modColumnData = new BarrageMessage.ModColumnData[2];
        org.junit.Assert.assertThrows(AssertionFailure.class, () -> columnMap.toSchemaOrder(mods));

        final BarrageMessage snapshot = new BarrageMessage();
        snapshot.addColumnData = new BarrageMessage.AddColumnData[3];
        snapshot.modColumnData = new BarrageMessage.ModColumnData[3];
        columnMap.toSchemaOrder(snapshot);
        assertThat(snapshot.addColumnData).hasSize(2);
        assertThat(snapshot.modColumnData).hasSize(2);
    }

    /**
     * An array of a type the server sends through {@code toString()}, such as {@code Object[]}, travels as a list of
     * strings, nested as deeply as the column's arrays. The export tags a type and component type a reader can build
     * from that list, with or without a {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}: {@code Object[]} keeps the column's
     * type with {@code String} components, while {@code UUID[]}, which cannot hold strings, is tagged {@code String[]},
     * and {@code Object[][]} keeps the column's type with {@code String[]} components. A Java client then builds a
     * column definition and readers for the column instead of failing on an invalid component type.
     */
    @Test
    public void testArrayOfToStringTypeTagsReadableTypes() {
        final Table base = emptyTable(2).update(
                "O = new Object[] {1, `a`}",
                "U = new java.util.UUID[] {java.util.UUID.randomUUID()}",
                "OO = new Object[][] {new Object[] {1, `a`}}");
        final Map<String, List<String>> expectedTags = Map.of(
                "O", List.of("java.lang.Object[]", "java.lang.String"),
                "U", List.of("java.lang.String[]", "java.lang.String"),
                "OO", List.of("java.lang.Object[][]", "java.lang.String[]"));
        final Table annotated = base.withAttributes(
                Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, BarrageSchemaBuilder.from(base).build()));
        for (final Table table : List.of(base, annotated)) {
            final Schema schema = BarrageUtil.schemaFromTable(table);
            for (final Field field : schema.getFields()) {
                final List<String> tags = expectedTags.get(field.getName());
                assertThat(field.getMetadata())
                        .as(field.getName())
                        .containsEntry("deephaven:type", tags.get(0))
                        .containsEntry("deephaven:componentType", tags.get(1));
            }
            final org.apache.arrow.flatbuf.Schema flatbufSchema =
                    SchemaHelper.flatbufSchema(ByteBuffer.wrap(schema.serializeAsMessage()));
            final BarrageUtil.ConvertedArrowSchema converted = BarrageUtil.convertArrowSchema(flatbufSchema);
            assertThat(converted.tableDef.getColumn("O").getComponentType()).isEqualTo(String.class);
            assertThat(converted.tableDef.getColumn("U").getDataType()).isEqualTo(String[].class);
            assertThat(converted.tableDef.getColumn("OO").getComponentType()).isEqualTo(String[].class);
            converted.computeChunkReaders(DefaultChunkReaderFactory.INSTANCE, flatbufSchema,
                    BarrageSubscriptionOptions.builder().build());

            // the received definition exports again, with the same tags, and seeds a builder
            final Schema again = BarrageUtil.makeSchema(
                    BarrageSubscriptionOptions.builder().build(), converted.tableDef, Map.of(), true);
            for (final Field field : again.getFields()) {
                final List<String> tags = expectedTags.get(field.getName());
                assertThat(field.getMetadata())
                        .as(field.getName())
                        .containsEntry("deephaven:type", tags.get(0))
                        .containsEntry("deephaven:componentType", tags.get(1));
            }
            BarrageSchemaBuilder.from(converted.tableDef).build();
        }
    }

    /** A type only this test registers a writer and a reader for, so the registration affects no other test. */
    public static final class RegisteredType {
        private final String text;

        RegisteredType(final String text) {
            this.text = text;
        }

        @Override
        public String toString() {
            return text;
        }
    }

    /**
     * A type with a registered writer is sent by that writer, not through {@code toString()}, so an array of the type
     * keeps the type in the export's type tags, and a client reads the elements with the matching registered reader.
     */
    @Test
    public void testArrayOfRegisteredTypeKeepsTheTypeTags() {
        DefaultChunkWriterFactory.INSTANCE.register(ArrowType.ArrowTypeID.Utf8, RegisteredType.class,
                typeInfo -> new VarBinaryChunkWriter<RegisteredType>(typeInfo.arrowField().isNullable(),
                        (out, item) -> out.write(item.text.getBytes(StandardCharsets.UTF_8))));
        DefaultChunkReaderFactory.INSTANCE.register(ArrowType.ArrowTypeID.Utf8, RegisteredType.class,
                (arrowType, typeInfo, options) -> new VarBinaryChunkReader<>(
                        (buf, off, len) -> new RegisteredType(new String(buf, off, len, StandardCharsets.UTF_8))));
        final Table base = newTable(new ColumnHolder<>("R", RegisteredType[].class, RegisteredType.class,
                false, new RegisteredType[][] {{new RegisteredType("a")}}));
        final Table annotated = base.withAttributes(
                Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, BarrageSchemaBuilder.from(base).build()));
        for (final Table table : List.of(base, annotated)) {
            final Schema schema = BarrageUtil.schemaFromTable(table);
            assertThat(schema.getFields().get(0).getMetadata())
                    .containsEntry("deephaven:type", RegisteredType[].class.getCanonicalName())
                    .containsEntry("deephaven:componentType", RegisteredType.class.getCanonicalName());
            final org.apache.arrow.flatbuf.Schema flatbufSchema =
                    SchemaHelper.flatbufSchema(ByteBuffer.wrap(schema.serializeAsMessage()));
            final BarrageUtil.ConvertedArrowSchema converted = BarrageUtil.convertArrowSchema(flatbufSchema);
            assertThat(converted.tableDef.getColumn("R").getComponentType()).isEqualTo(RegisteredType.class);
            converted.computeChunkReaders(DefaultChunkReaderFactory.INSTANCE, flatbufSchema,
                    BarrageSubscriptionOptions.builder().build());
        }
    }

    /**
     * The list, map, and union writers are chosen by wire type, not registered per Java type, so an array of maps sent
     * as a list of maps, or an array of objects sent as a list of unions, keeps the column's types in the export's type
     * tags: a client builds map and union readers for the elements rather than String readers.
     */
    @Test
    public void testArrayOfMapsOrUnionsKeepsTheTypeTags() {
        final Table base = newTable(
                new ColumnHolder<>("M", Map[].class, Map.class, false, new Map[][] {{Map.of("a", "b")}}),
                new ColumnHolder<>("U", Object[].class, Object.class, false, new Object[][] {{"a", 1.0}}));
        final Field listOfMaps = new Field("M", FieldType.nullable(ArrowType.List.INSTANCE),
                List.of(WireType.map(String.class, String.class).toColumnField("item")));
        final Field listOfUnions = new Field("U", FieldType.nullable(ArrowType.List.INSTANCE),
                List.of(WireType.denseUnion(String.class, Double.class).toColumnField("item")));
        final Table annotated = base.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE,
                BarrageSchemaBuilder.from(base).putField(listOfMaps).putField(listOfUnions).build()));
        final Schema schema = BarrageUtil.schemaFromTable(annotated);
        assertThat(schema.getFields().get(0).getMetadata())
                .containsEntry("deephaven:type", "java.util.Map[]")
                .containsEntry("deephaven:componentType", "java.util.Map");
        assertThat(schema.getFields().get(1).getMetadata())
                .containsEntry("deephaven:type", "java.lang.Object[]")
                .containsEntry("deephaven:componentType", "java.lang.Object");
        final org.apache.arrow.flatbuf.Schema flatbufSchema =
                SchemaHelper.flatbufSchema(ByteBuffer.wrap(schema.serializeAsMessage()));
        final BarrageUtil.ConvertedArrowSchema converted = BarrageUtil.convertArrowSchema(flatbufSchema);
        assertThat(converted.tableDef.getColumn("M").getComponentType()).isEqualTo(Map.class);
        assertThat(converted.tableDef.getColumn("U").getComponentType()).isEqualTo(Object.class);
        converted.computeChunkReaders(DefaultChunkReaderFactory.INSTANCE, flatbufSchema,
                BarrageSubscriptionOptions.builder().build());
    }

    /**
     * A hierarchical table's subscription sends every structural and node column, in definition order, so a schema
     * attribute on the table sets the wire type of the columns the attribute names, and neither reorders nor leaves out
     * a column of the hierarchical table's schema.
     */
    @Test
    public void testSchemaAttributeOnTreeKeepsEveryColumnInOrder() {
        final Table source = newTable(intCol("ID", 1, 2), intCol("Parent", QueryConstants.NULL_INT, 1),
                stringCol("S", "a", "b"));
        final TreeTable tree = source.tree("ID", "Parent");
        // the attribute names S first, as dictionary encoded, and leaves out Parent
        final Schema attribute = BarrageSchemaBuilder.from(TableDefinition.of(
                ColumnDefinition.ofString("S"), ColumnDefinition.ofInt("ID")))
                .putEncoding("S", ColumnEncoding.DICTIONARY_ENCODED_INT32)
                .build();
        final TreeTable annotated = tree.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, attribute));

        final FlatBufferBuilder builder = new FlatBufferBuilder();
        builder.finish(HierarchicalTableSchemaUtil.makeSchemaPayload(builder, annotated));
        final Schema schema = Schema.convertSchema(
                org.apache.arrow.flatbuf.Schema.getRootAsSchema(builder.dataBuffer()));
        final List<String> expectedNames = new ArrayList<>();
        tree.getStructuralColumnDefinitions().forEach(column -> expectedNames.add(column.getName()));
        expectedNames.addAll(tree.getNodeDefinition().getColumnNames());
        assertThat(schema.getFields().stream().map(Field::getName)).containsExactlyElementsOf(expectedNames);
        assertThat(schema.findField("S").getDictionary()).isNotNull();
    }

    @Test
    public void testSchemaAttributeWithUnsignedRunEndsFailsTheExport() {
        // the writer sizes the run ends from the run_ends type, so the export rejects the attribute instead of
        // sending other run_ends than the attribute names
        final Table base = newTable(intCol("A", 1, 1, 2));
        final Field badRunEnds = new Field("A", FieldType.nullable(ArrowType.RunEndEncoded.INSTANCE), List.of(
                new Field("run_ends", FieldType.notNullable(new ArrowType.Int(32, false)), null),
                new Field("values", FieldType.nullable(new ArrowType.Int(32, true)), null)));
        final Table annotated =
                base.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, new Schema(List.of(badRunEnds))));
        final IllegalArgumentException error = org.junit.Assert.assertThrows(IllegalArgumentException.class,
                () -> BarrageUtil.schemaFromTable(annotated));
        assertThat(error.getMessage())
                .contains("run_ends must be a signed 16, 32, or 64 bit integer, not Int(32, false)");
    }

    /**
     * A snapshot sends the columns of a {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} in the attribute's order, and leaves out
     * a column the attribute does not name, for a static table and for a refreshing one, which take different snapshot
     * paths.
     */
    @Test
    public void testSnapshotSendsSchemaAttributeColumnsInSchemaOrder() {
        final Table staticTable =
                newTable(intCol("A", 1, 2, 3), stringCol("B", "x", "y", "z"), doubleCol("C", 1.5, 2.5, 3.5));
        final QueryTable refreshingTable = TstUtils.testRefreshingTable(RowSetFactory.flat(3).toTracking(),
                intCol("A", 1, 2, 3), stringCol("B", "x", "y", "z"), doubleCol("C", 1.5, 2.5, 3.5));
        final List<Field> fields = BarrageUtil.schemaFromTable(staticTable).getFields();
        final Schema attribute = new Schema(List.of(fields.get(2), fields.get(0)));

        for (final Table table : List.of(staticTable, refreshingTable)) {
            final String which = table.isRefreshing() ? "refreshing" : "static";
            final QueryTable annotated =
                    (QueryTable) table.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, attribute));
            final List<RecordBatch> batches = new ArrayList<>();
            for (final byte[] message : snapshotMessages(annotated, BarrageUtil.schemaFromTable(annotated))) {
                final org.apache.arrow.flatbuf.Message header = messageHeader(message);
                if (header.headerType() == MessageHeader.RecordBatch) {
                    batches.add((RecordBatch) header.header(new RecordBatch()));
                }
            }
            assertThat(batches).as(which).hasSize(1);
            final RecordBatch batch = batches.get(0);
            // C, then A: B is not sent, and each column has a validity buffer and a data buffer
            assertThat(batch.nodesLength()).as(which).isEqualTo(2);
            assertThat(batch.buffersLength()).as(which).isEqualTo(4);
            assertThat(batch.buffers(1).length()).as(which + ", C holds three doubles").isEqualTo(3 * Double.BYTES);
            assertThat(batch.buffers(3).length()).as(which + ", A holds three ints")
                    .isLessThan(3 * Double.BYTES);
        }
    }

    /**
     * The table, not the attribute, supplies the {@code deephaven:} metadata the export generates; the attribute's
     * {@code deephaven:componentType} and keys outside the {@code deephaven:} prefix still reach the client.
     */
    @Test
    public void testSchemaAttributeGeneratedMetadataComesFromTheTable() {
        final Table base = newTable(intCol("A", 1), stringCol("B", "x"));
        final Field b = BarrageUtil.schemaFromTable(base).findField("B");
        final Map<String, String> metadata = new HashMap<>(b.getMetadata());
        metadata.put(BarrageUtil.ATTR_DH_PREFIX + "description", "stale description");
        metadata.put(BarrageUtil.ATTR_DH_PREFIX + "isSortable", "false");
        metadata.put(BarrageUtil.ATTR_DH_PREFIX + "componentType", "java.lang.Object");
        metadata.put("custom", "kept");
        final Field annotatedB = new Field("B", new FieldType(b.isNullable(), b.getType(), null, metadata), null);
        final Table annotated = base.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE,
                new Schema(List.of(BarrageUtil.schemaFromTable(base).findField("A"), annotatedB))));

        final Map<String, String> exported = BarrageUtil.schemaFromTable(annotated).findField("B").getMetadata();
        assertThat(exported).doesNotContainKey(BarrageUtil.ATTR_DH_PREFIX + "description");
        assertThat(exported).containsEntry(BarrageUtil.ATTR_DH_PREFIX + "isSortable", "true");
        assertThat(exported).containsEntry(BarrageUtil.ATTR_DH_PREFIX + "componentType", "java.lang.Object");
        assertThat(exported).containsEntry("custom", "kept");
    }

    private static void assertExportsColumns(final Table base, final Schema schema, final String... columns) {
        final Table annotated = base.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema));
        assertThat(BarrageUtil.schemaFromTable(annotated).getFields())
                .extracting(Field::getName).containsExactly(columns);
        final SchemaColumnMap columnMap =
                SchemaColumnMap.of(base.getDefinition(), BarrageUtil.schemaFromTable(annotated));
        for (int ii = 0; ii < columns.length; ++ii) {
            assertThat(base.getDefinition().getColumnNames().get(columnMap.tablePosition(ii))).isEqualTo(columns[ii]);
        }
        assertThat(columnMap.isIdentity()).isEqualTo(List.of(columns).equals(base.getDefinition().getColumnNames()));
    }

    private static void assertAttributeRejected(final Table base, final Schema schema, final String... messages) {
        final Table annotated = base.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, schema));
        // a plain exception, which the server's error transformer obfuscates for a remote client
        final IllegalArgumentException error = org.junit.Assert.assertThrows(IllegalArgumentException.class,
                () -> BarrageUtil.schemaFromTable(annotated));
        assertThat(error.getMessage())
                .contains(messages)
                .contains("table columns are [A, B, C]");
    }

    private static void assertFieldIsREE(final Schema schema, final String columnName) {
        final Field field = schema.findField(columnName);
        assertThat(field).as("field %s", columnName).isNotNull();
        assertThat(field.getType().getTypeID())
                .as("field %s should be RunEndEncoded", columnName)
                .isEqualTo(ArrowType.ArrowTypeID.RunEndEncoded);
    }

    @Test
    public void testUserSuppliedInt16ReeSchemaPreservesWidth() {
        final Table base = newTable(intCol("X", 1, 2), stringCol("Y", "a", "b"));
        final Schema userSchema = buildReeSchema("X", Types.MinorType.SMALLINT, "Y", Types.MinorType.INT);
        final Table table = base.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, userSchema));

        final Schema schema = BarrageUtil.schemaFromTable(table);

        assertRunEndsWidth(schema, "X", 16);
        assertRunEndsWidth(schema, "Y", 32);
    }

    @Test
    public void testUserSuppliedInt64ReeSchemaPreservesWidth() {
        final Table base = newTable(intCol("X", 1, 2), stringCol("Y", "a", "b"));
        final Schema userSchema = buildReeSchema("X", Types.MinorType.BIGINT, "Y", Types.MinorType.INT);
        final Table table = base.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, userSchema));

        final Schema schema = BarrageUtil.schemaFromTable(table);

        assertRunEndsWidth(schema, "X", 64);
        assertRunEndsWidth(schema, "Y", 32);
    }

    private static Schema buildReeSchema(
            final String col1, final Types.MinorType col1RunEndsType,
            final String col2, final Types.MinorType col2RunEndsType) {
        return new Schema(List.of(
                buildReeField(col1, col1RunEndsType, Types.MinorType.INT),
                buildReeField(col2, col2RunEndsType, Types.MinorType.VARCHAR)));
    }

    private static Field buildReeField(
            final String name, final Types.MinorType runEndsType, final Types.MinorType valuesType) {
        final Field runEndsField = new Field(
                "run_ends", new FieldType(false, runEndsType.getType(), null), Collections.emptyList());
        final Field valuesField = new Field(
                "values", new FieldType(true, valuesType.getType(), null), Collections.emptyList());
        return new Field(
                name, new FieldType(false, new ArrowType.RunEndEncoded(), null), List.of(runEndsField, valuesField));
    }

    private static void assertRunEndsWidth(final Schema schema, final String columnName, final int expectedBitWidth) {
        final Field field = schema.findField(columnName);
        assertThat(field).as("field %s", columnName).isNotNull();
        assertThat(field.getType().getTypeID())
                .as("field %s should be RunEndEncoded", columnName)
                .isEqualTo(ArrowType.ArrowTypeID.RunEndEncoded);
        final Field runEnds = field.getChildren().get(0);
        assertThat(((ArrowType.Int) runEnds.getType()).getBitWidth())
                .as("field %s run_ends bitWidth", columnName)
                .isEqualTo(expectedBitWidth);
    }

    @Test
    public void testRestrictSortToNoColumnsSchema() {
        final Table table = newTable(
                intCol("A", 1, 2),
                doubleCol("B", 1.0, 2.0))
                .restrictSortTo();

        final Schema schema = BarrageUtil.schemaFromTable(table);

        assertFieldIsNotSortable(schema, "A");
        assertFieldIsNotSortable(schema, "B");
    }

    @Test
    public void testSortableColumnsAttributeWithUnknownColumnSchema() {
        final Table table = newTable(
                intCol("A", 1, 2),
                doubleCol("B", 1.0, 2.0))
                .withAttributes(Map.of(Table.SORTABLE_COLUMNS_ATTRIBUTE, "A,Missing"));

        final Schema schema = BarrageUtil.schemaFromTable(table);

        assertThat(schema.findField("A").getMetadata())
                .containsEntry(BarrageUtil.ATTR_DH_PREFIX + "isSortable", "true");
        assertFieldIsNotSortable(schema, "B");
    }

    private static void assertFieldIsNotSortable(final Schema schema, final String columnName) {
        final Field field = schema.findField(columnName);
        assertThat(field).as("field %s", columnName).isNotNull();
        assertThat(field.getMetadata())
                .as("field %s should not be sortable", columnName)
                .doesNotContainKey(BarrageUtil.ATTR_DH_PREFIX + "isSortable");
    }

    private static void assertFieldIsNotREE(final Schema schema, final String columnName) {
        final Field field = schema.findField(columnName);
        assertThat(field).as("field %s", columnName).isNotNull();
        assertThat(field.getType().getTypeID())
                .as("field %s should not be RunEndEncoded", columnName)
                .isNotEqualTo(ArrowType.ArrowTypeID.RunEndEncoded);
    }

    // -------------------------------------------------------------------------
    // Dictionary encoding schema tests
    // -------------------------------------------------------------------------

    @Test
    public void testMakeSchemaWithDictionaryInt32() {
        final TableDefinition tableDef = TableDefinition.of(ColumnDefinition.ofString("Symbol"));
        final Schema schema = BarrageUtil.makeSchema(
                BarrageSubscriptionOptions.builder().build(),
                tableDef,
                Collections.emptyMap(),
                false,
                Map.of("Symbol", io.deephaven.extensions.barrage.ColumnEncoding.DICTIONARY_ENCODED_INT32));

        assertFieldIsDictionary(schema, "Symbol", 32);
        final DictionaryEncoding enc = schema.findField("Symbol").getDictionary();
        assertThat(enc.getId()).isEqualTo(0L);
    }

    @Test
    public void testMakeSchemaWithDictionaryInt8() {
        final TableDefinition tableDef = TableDefinition.of(ColumnDefinition.ofString("Symbol"));
        final Schema schema = BarrageUtil.makeSchema(
                BarrageSubscriptionOptions.builder().build(),
                tableDef,
                Collections.emptyMap(),
                false,
                Map.of("Symbol", io.deephaven.extensions.barrage.ColumnEncoding.DICTIONARY_ENCODED_INT8));

        assertFieldIsDictionary(schema, "Symbol", 8);
        final DictionaryEncoding enc = schema.findField("Symbol").getDictionary();
        assertThat(enc.getId()).isEqualTo(0L);
    }

    @Test
    public void testMakeSchemaWithDictionaryInt16() {
        final TableDefinition tableDef = TableDefinition.of(ColumnDefinition.ofString("Symbol"));
        final Schema schema = BarrageUtil.makeSchema(
                BarrageSubscriptionOptions.builder().build(),
                tableDef,
                Collections.emptyMap(),
                false,
                Map.of("Symbol", io.deephaven.extensions.barrage.ColumnEncoding.DICTIONARY_ENCODED_INT16));

        assertFieldIsDictionary(schema, "Symbol", 16);
        final DictionaryEncoding enc = schema.findField("Symbol").getDictionary();
        assertThat(enc.getId()).isEqualTo(0L);
    }

    @Test
    public void testTwoDictionaryColumnsGetSequentialIds() {
        final TableDefinition tableDef = TableDefinition.of(
                ColumnDefinition.ofString("Symbol"),
                ColumnDefinition.ofString("Exchange"));
        final Schema schema = BarrageUtil.makeSchema(
                BarrageSubscriptionOptions.builder().build(),
                tableDef,
                Collections.emptyMap(),
                false,
                Map.of(
                        "Symbol", io.deephaven.extensions.barrage.ColumnEncoding.DICTIONARY_ENCODED_INT32,
                        "Exchange", io.deephaven.extensions.barrage.ColumnEncoding.DICTIONARY_ENCODED_INT32));

        assertFieldIsDictionary(schema, "Symbol", 32);
        assertFieldIsDictionary(schema, "Exchange", 32);
        final long symbolId = schema.findField("Symbol").getDictionary().getId();
        final long exchangeId = schema.findField("Exchange").getDictionary().getId();
        assertThat(new long[] {symbolId, exchangeId}).containsExactlyInAnyOrder(0L, 1L);
    }

    @Test
    public void testSchemaAttributeRoundTripsDictionary() {
        final TableDefinition tableDef = TableDefinition.of(ColumnDefinition.ofString("Symbol"));
        final Schema dictSchema = BarrageUtil.makeSchema(
                BarrageSubscriptionOptions.builder().build(),
                tableDef,
                Collections.emptyMap(),
                false,
                Map.of("Symbol", io.deephaven.extensions.barrage.ColumnEncoding.DICTIONARY_ENCODED_INT16));

        final Table base = newTable(stringCol("Symbol", "AAPL"));
        final Table annotated = base.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, dictSchema));
        final Schema result = BarrageUtil.schemaFromTable(annotated);

        assertFieldIsDictionary(result, "Symbol", 16);
    }

    private static void assertFieldIsDictionary(final Schema schema, final String columnName,
            final int expectedIndexBitWidth) {
        final Field field = schema.findField(columnName);
        assertThat(field).as("field %s", columnName).isNotNull();
        final DictionaryEncoding enc = field.getDictionary();
        assertThat(enc).as("field %s should have DictionaryEncoding", columnName).isNotNull();
        assertThat(enc.getIndexType()).as("field %s index type", columnName).isInstanceOf(ArrowType.Int.class);
        assertThat(((ArrowType.Int) enc.getIndexType()).getBitWidth())
                .as("field %s index bit width", columnName)
                .isEqualTo(expectedIndexBitWidth);
    }

    // -------------------------------------------------------------------------
    // Combined REE + dictionary (doubly-encoded) schema tests
    // -------------------------------------------------------------------------

    @Test
    public void testMakeSchemaComposesReeOverDictionary() {
        final TableDefinition tableDef = TableDefinition.of(ColumnDefinition.ofString("Symbol"));
        final Schema schema = BarrageUtil.makeSchema(
                BarrageSubscriptionOptions.builder().build(),
                tableDef,
                Collections.emptyMap(),
                false,
                Map.of("Symbol", ColumnEncoding.RUN_END_ENCODED_INT32.withDictionary(ColumnEncoding.DictWidth.INT32)));

        // The parent is RunEndEncoded; its values child carries the DictionaryEncoding.
        assertFieldIsReeOverDictionary(schema, "Symbol", 32, 32);
    }

    @Test
    public void testMakeSchemaComposesReeOverDictionaryNonDefaultWidths() {
        final TableDefinition tableDef = TableDefinition.of(ColumnDefinition.ofString("Symbol"));
        final Schema schema = BarrageUtil.makeSchema(
                BarrageSubscriptionOptions.builder().build(),
                tableDef,
                Collections.emptyMap(),
                false,
                Map.of("Symbol", ColumnEncoding.RUN_END_ENCODED_INT16.withDictionary(ColumnEncoding.DictWidth.INT8)));

        assertFieldIsReeOverDictionary(schema, "Symbol", 16, 8);
    }

    @Test
    public void testSchemaAttributeRoundTripsReeDictionary() {
        final TableDefinition tableDef = TableDefinition.of(ColumnDefinition.ofString("Symbol"));
        final Schema composed = BarrageUtil.makeSchema(
                BarrageSubscriptionOptions.builder().build(),
                tableDef,
                Collections.emptyMap(),
                false,
                Map.of("Symbol", ColumnEncoding.RUN_END_ENCODED_INT32.withDictionary(ColumnEncoding.DictWidth.INT16)));

        final Table base = newTable(stringCol("Symbol", "AAPL"));
        final Table annotated = base.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, composed));
        final Schema result = BarrageUtil.schemaFromTable(annotated);

        // The explicit schema's combined encoding must survive the schema -> encodings -> schema round trip.
        assertFieldIsReeOverDictionary(result, "Symbol", 32, 16);
    }

    @Test
    public void testMakeSchemaComposesReeOverDictionaryColumnsAsList() {
        final TableDefinition tableDef = TableDefinition.of(ColumnDefinition.ofString("Symbol"));
        final Schema schema = BarrageUtil.makeSchema(
                BarrageSubscriptionOptions.builder().columnsAsList(true).build(),
                tableDef,
                Collections.emptyMap(),
                false,
                Map.of("Symbol", ColumnEncoding.RUN_END_ENCODED_INT32.withDictionary(ColumnEncoding.DictWidth.INT32)));

        // columnsAsList wraps each column in an outer List; the encoding must apply to the inner field, giving
        // List<RunEndEncoded<Dictionary<...>>>.
        final Field listField = schema.findField("Symbol");
        assertThat(listField.getType().getTypeID()).isEqualTo(ArrowType.ArrowTypeID.List);
        assertThat(listField.getChildren()).hasSize(1);
        final Field inner = listField.getChildren().get(0);
        assertThat(inner.getType().getTypeID()).isEqualTo(ArrowType.ArrowTypeID.RunEndEncoded);
        assertThat(inner.getDictionary()).as("REE parent under List must not carry a dictionary").isNull();
        final Field values = inner.getChildren().get(1);
        assertThat(values.getDictionary()).as("values child under List<REE<...>> must be dictionary encoded")
                .isNotNull();
    }

    private static void assertFieldIsReeOverDictionary(final Schema schema, final String columnName,
            final int expectedRunEndsBitWidth, final int expectedIndexBitWidth) {
        final Field parent = schema.findField(columnName);
        assertThat(parent).as("field %s", columnName).isNotNull();
        assertThat(parent.getType().getTypeID())
                .as("field %s should be RunEndEncoded", columnName)
                .isEqualTo(ArrowType.ArrowTypeID.RunEndEncoded);
        assertThat(parent.getDictionary())
                .as("field %s REE parent must NOT carry a dictionary (dictionary belongs on the values child)",
                        columnName)
                .isNull();
        assertThat(parent.getChildren()).as("field %s children", columnName).hasSize(2);

        final Field runEnds = parent.getChildren().get(0);
        assertThat(runEnds.getType()).as("field %s run_ends type", columnName).isInstanceOf(ArrowType.Int.class);
        assertThat(((ArrowType.Int) runEnds.getType()).getBitWidth())
                .as("field %s run_ends bit width", columnName)
                .isEqualTo(expectedRunEndsBitWidth);

        final Field values = parent.getChildren().get(1);
        final DictionaryEncoding enc = values.getDictionary();
        assertThat(enc).as("field %s values child should be dictionary encoded", columnName).isNotNull();
        assertThat(((ArrowType.Int) enc.getIndexType()).getBitWidth())
                .as("field %s dictionary index bit width", columnName)
                .isEqualTo(expectedIndexBitWidth);
    }

    // region encoding inference must not coalesce, and must survive unreadable data

    @Test
    public void testUncoalescedTableIsNotCoalescedForSchema() {
        // Building a schema for an uncoalesced table (an export response, a schema request) must not coalesce the
        // table: coalescing a partitioned source table sizes every location and the sampling reads data from locations
        // a later filter would prune. No encodings are chosen.
        final NeverCoalescedTable table = new NeverCoalescedTable(Map.of());

        assertThat(BarrageUtil.inferEncodings(table)).isEmpty();

        final Schema schema = BarrageUtil.schemaFromTable(table);
        assertFieldIsNotREE(schema, "Key");
        assertFieldIsNotREE(schema, "Value");

        final ExportedTableCreationResponse response = buildTableCreationResponse(table);
        assertThat(response.getSize()).isEqualTo(Long.MIN_VALUE);
        assertThat(response.getSchemaHeader().isEmpty()).isFalse();
    }

    @Test
    public void testUncoalescedTableIgnoresMemoizedCoalescedResult() {
        // The schema of an uncoalesced table must not depend on whether something else coalesced the table first, so
        // an existing coalesced result is not sampled either. Value repeats in runs of 100 rows, so sampling the
        // coalesced result directly chooses run-end encoding.
        final Table coalesced = emptyTable(1024).update("Key = `K`", "Value = (int) (k / 100)");
        assertThat(BarrageUtil.inferEncodings(coalesced).get("Value")).isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);

        final MemoizedUncoalescedTable table = new MemoizedUncoalescedTable();
        table.memoize(coalesced);

        assertThat(BarrageUtil.inferEncodings(table)).isEmpty();
    }

    @Test
    public void testSamplingFailureFallsBackToNoEncoding() {
        // Choosing an encoding is an optimization: a column whose data cannot be read is sent without an inferred
        // encoding, and the other columns keep theirs.
        final Table table = tableWithBrokenColumn(new FailingReadSource(
                new UncheckedDeephavenException("unreadable location"), false, true));

        final Map<String, ColumnEncoding> encodings = BarrageUtil.inferEncodings(table);

        assertThat(encodings).doesNotContainKey("Broken");
        assertThat(encodings.get("Run")).isEqualTo(ColumnEncoding.RUN_END_ENCODED_INT32);
        assertFieldIsNotREE(BarrageUtil.schemaFromTable(table), "Broken");
    }

    @Test
    public void testSymbolTableProbeFailureFallsBackToSampling() {
        // A failed symbol table probe drops only the structural dictionary hint; sampling still reads the column and
        // finds two clustered values, which earn both run-end and dictionary encoding.
        final FailingReadSource broken = new FailingReadSource(
                new UncheckedDeephavenException("unreadable symbol table"), true, false);
        broken.ensureCapacity(1024);
        for (int ii = 0; ii < 1024; ++ii) {
            broken.set(ii, (ii / 100) % 2 == 0 ? "A" : "B");
        }
        final Table table = tableWithBrokenColumn(broken);

        assertThat(BarrageUtil.inferEncodings(table).get("Broken"))
                .isEqualTo(ColumnEncoding.of(ColumnEncoding.RunEndWidth.INT32, ColumnEncoding.DictWidth.INT32));
    }

    @Test
    public void testSamplingCancellationIsNotSwallowed() {
        // A cancelled request must stop, not carry on as though the column were unreadable.
        final Table table = tableWithBrokenColumn(new FailingReadSource(
                new CancellationException("cancelled"), false, true));

        final Throwable thrown = catchThrowable(() -> BarrageUtil.inferEncodings(table));

        assertThat(CancellationException.isCancellation(thrown)).as("cancellation propagates: %s", thrown).isTrue();
    }

    @Test
    public void testForcedSchemaOnPartitionedSourceTableReachesCoalescedTable() {
        // The export header comes from the uncoalesced table, while DoGet, snapshots and subscriptions build the
        // schema from the coalesced table. A forced schema must reach both, or the client is told one encoding and
        // sent another. Inference would choose 32-bit dictionary indices for the Parquet symbol table column, so the
        // forced 16-bit indices show which schema was used.
        withPartitionedSourceTable(source -> {
            final Schema forcedSchema = forcedSymSchema(source);
            final Table forced = source.withAttributes(Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, forcedSchema));
            assertThat(forced).isInstanceOf(UncoalescedTable.class);
            assertFieldIsDictionary(BarrageUtil.schemaFromTable(forced), "Sym", 16);

            final Table coalesced = forced.coalesce();
            assertThat(coalesced.getAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE)).isSameAs(forcedSchema);
            assertFieldIsDictionary(BarrageUtil.schemaFromTable(coalesced), "Sym", 16);

            // A partition filter keeps the attribute on the filtered source table, then coalesces that table.
            final Table today = forced.where("Date = `2026-12-15`");
            assertThat(today).isNotInstanceOf(UncoalescedTable.class);
            assertThat(today.getAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE)).isSameAs(forcedSchema);
            assertFieldIsDictionary(BarrageUtil.schemaFromTable(today), "Sym", 16);

            assertThat(source.coalesce().hasAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE)).isFalse();
        });
    }

    @Test
    public void testForcedSchemaOnDeferredViewCopyStaysOffOriginal() {
        // A copy of a deferred view coalesces to the original's memoized coalesced table. The copy's forced schema
        // must reach the copy's coalesced table without reaching the original's, and a further copy that removes the
        // forced schema must not get the schema back from the forced copy's coalesced table.
        withPartitionedSourceTable(source -> {
            final Table deferred = source.where("Val > 10");
            assertThat(deferred).isInstanceOf(DeferredViewTable.class);
            final Table forced = deferred.withAttributes(
                    Map.of(Table.BARRAGE_SCHEMA_ATTRIBUTE, forcedSymSchema(source)));

            assertFieldIsDictionary(BarrageUtil.schemaFromTable(forced), "Sym", 16);
            assertFieldIsDictionary(BarrageUtil.schemaFromTable(forced.coalesce()), "Sym", 16);

            final Table deferredCoalesced = deferred.coalesce();
            assertThat(deferredCoalesced.hasAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE)).isFalse();
            assertFieldIsDictionary(BarrageUtil.schemaFromTable(deferredCoalesced), "Sym", 32);

            final Table unforced = forced.withoutAttributes(List.of(Table.BARRAGE_SCHEMA_ATTRIBUTE));
            assertThat(unforced).isInstanceOf(DeferredViewTable.class);
            final Table unforcedCoalesced = unforced.coalesce();
            assertThat(unforcedCoalesced.hasAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE)).isFalse();
            assertFieldIsDictionary(BarrageUtil.schemaFromTable(unforcedCoalesced), "Sym", 32);
        });
    }

    @Test
    public void testUnreadablePartitionDoesNotFailSchema() {
        testUnreadablePartitionDoesNotFailSchema(false);
        testUnreadablePartitionDoesNotFailSchema(true);
    }

    private void testUnreadablePartitionDoesNotFailSchema(final boolean refreshing) {
        // DH-24823: an old partition whose data files cannot be read failed every fetch of the source table, because
        // building the schema sampled data from every partition. The partition is sized while intact, as an old
        // partition was when first discovered, and then truncated so that reading the partition's data fails.
        withPartitionedSourceTable(refreshing, (source, dataDir) -> {
            assertThat(source).isInstanceOf(UncoalescedTable.class);
            assertThat(source.isRefreshing()).isEqualTo(refreshing);
            final Table coalesced = source.coalesce();
            assertThat(coalesced.size()).isEqualTo(1000);

            final File[] oldPartitionFiles = new File(dataDir, "Date=2026-11-13").listFiles();
            assertThat(oldPartitionFiles).hasSize(1);
            try (final RandomAccessFile oldPartitionFile = new RandomAccessFile(oldPartitionFiles[0], "rw")) {
                // Keep only the leading magic bytes.
                oldPartitionFile.setLength(4);
            } catch (final IOException e) {
                throw new UncheckedIOException(e);
            }
            for (final String columnName : List.of("Sym", "Val")) {
                final ColumnSource<?> columnSource = coalesced.getColumnSource(columnName);
                final Throwable readFailure = catchThrowable(() -> {
                    try (final ColumnSource.GetContext context = columnSource.makeGetContext(1000)) {
                        columnSource.getChunk(context, coalesced.getRowSet());
                    }
                });
                assertThat(readFailure).as("reading %s from the truncated partition fails", columnName).isNotNull();
            }

            // The export response for the source table neither coalesces the source table nor reads data.
            assertThat(buildTableCreationResponse(source).getSchemaHeader().isEmpty()).isFalse();

            // The coalesced table's sample spans the truncated partition, so the unreadable columns get no sampled
            // encoding, and the schema is still built.
            assertThat(buildTableCreationResponse(coalesced).getSchemaHeader().isEmpty()).isFalse();
            final Map<String, ColumnEncoding> coalescedEncodings = BarrageUtil.inferEncodings(coalesced);
            assertThat(coalescedEncodings).doesNotContainKey("Val");
            // The symbol table probe reads only Parquet metadata, which the location read while intact.
            assertThat(coalescedEncodings.get("Sym")).isEqualTo(ColumnEncoding.DICTIONARY_ENCODED_INT32);

            // A partition filter prunes the truncated partition before anything reads data.
            final Table today = source.where("Date = `2026-12-15`");
            assertThat(today.size()).isEqualTo(500);
            assertThat(buildTableCreationResponse(today).getSchemaHeader().isEmpty()).isFalse();
            assertThat(BarrageUtil.inferEncodings(today).get("Sym")).isEqualTo(ColumnEncoding.DICTIONARY_ENCODED_INT32);
        });
    }

    private static ExportedTableCreationResponse buildTableCreationResponse(final Table table) {
        return ExportUtil.buildTableCreationResponse(
                Ticket.newBuilder().setTicket(ByteString.copyFromUtf8("e/1")).build(), table);
    }

    /**
     * Runs {@code test} against a static key-value partitioned Parquet table, an uncoalesced source table with two
     * {@code Date} partitions, a symbol table backed {@code Sym} column and a {@code Val} column.
     */
    private static void withPartitionedSourceTable(final Consumer<Table> test) {
        withPartitionedSourceTable(false, (source, dataDir) -> test.accept(source));
    }

    /**
     * Runs {@code test} against a key-value partitioned Parquet table, an uncoalesced source table with two
     * {@code Date} partitions ({@code 2026-11-13} and {@code 2026-12-15}, 500 rows each), a symbol table backed
     * {@code Sym} column and a {@code Val} column. The test also receives the directory that holds the table's files.
     */
    private static void withPartitionedSourceTable(final boolean refreshing, final BiConsumer<Table, File> test) {
        final TableDefinition definition = TableDefinition.of(
                ColumnDefinition.ofString("Date").withPartitioning(),
                ColumnDefinition.ofString("Sym"),
                ColumnDefinition.ofLong("Val"));
        final File dataDir;
        try {
            dataDir = Files.createTempDirectory(BarrageUtilTest.class.getName()).toFile();
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
        try {
            ParquetTools.writeKeyValuePartitionedTable(
                    emptyTable(1000).update(
                            "Date = (k % 2 == 0) ? `2026-11-13` : `2026-12-15`",
                            "Sym = `S` + (k % 5)",
                            "Val = k"),
                    dataDir.getPath(),
                    ParquetInstructions.builder().setTableDefinition(definition).build());
            test.accept(ParquetTools.readTable(dataDir.getPath(), ParquetInstructions.builder()
                    .setFileLayout(ParquetInstructions.ParquetFileLayout.KV_PARTITIONED)
                    .setTableDefinition(definition)
                    .setIsRefreshing(refreshing)
                    .build()), dataDir);
        } finally {
            TrackedFileHandleFactory.getInstance().closeAll();
            FileUtils.deleteRecursively(dataDir);
        }
    }

    /** Returns a schema for {@code table} that forces {@code Sym} to a dictionary with 16-bit indices. */
    private static Schema forcedSymSchema(final Table table) {
        return BarrageUtil.makeSchema(BarrageSubscriptionOptions.builder().build(), table.getDefinition(),
                Collections.emptyMap(), false, Map.of("Sym", ColumnEncoding.DICTIONARY_ENCODED_INT16));
    }

    /**
     * Returns a static 1024-row table with a {@code Run} column (runs of 100 rows, so sampling chooses run-end
     * encoding) and a {@code Broken} column backed by {@code broken}.
     */
    private static Table tableWithBrokenColumn(final FailingReadSource broken) {
        final Table base = emptyTable(1024).update("Run = (int) (k / 100)");
        final Map<String, ColumnSource<?>> columns = new LinkedHashMap<>();
        columns.put("Run", base.getColumnSource("Run"));
        columns.put("Broken", broken);
        return new QueryTable(RowSetFactory.flat(1024).toTracking(), columns);
    }

    /**
     * A String column source that reports a symbol table probe or a chunk read failing, as a column of a location whose
     * files cannot be read does.
     */
    private static final class FailingReadSource extends ObjectArraySource<String>
            implements SymbolTableSource<String> {

        private final RuntimeException failure;
        private final boolean failSymbolTableProbe;
        private final boolean failChunkReads;

        private FailingReadSource(
                final RuntimeException failure,
                final boolean failSymbolTableProbe,
                final boolean failChunkReads) {
            super(String.class);
            this.failure = failure;
            this.failSymbolTableProbe = failSymbolTableProbe;
            this.failChunkReads = failChunkReads;
        }

        @Override
        public boolean hasSymbolTable(@NotNull final RowSet sourceRowSet) {
            if (failSymbolTableProbe) {
                throw failure;
            }
            return false;
        }

        @Override
        public Table getStaticSymbolTable(@NotNull final RowSet sourceRowSet, final boolean useLookupCaching) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Table getSymbolTable(@NotNull final QueryTable sourceTable, final boolean useLookupCaching) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Chunk<Values> getChunk(@NotNull final GetContext context, @NotNull final RowSequence rowSequence) {
            if (failChunkReads) {
                throw failure;
            }
            return super.getChunk(context, rowSequence);
        }

        @Override
        public Chunk<? extends Values> getPrevChunk(@NotNull final GetContext context,
                @NotNull final RowSequence rowSequence) {
            if (failChunkReads) {
                throw failure;
            }
            return super.getPrevChunk(context, rowSequence);
        }
    }

    private static final TableDefinition UNCOALESCED_DEFINITION = TableDefinition.of(
            ColumnDefinition.ofString("Key"),
            ColumnDefinition.ofInt("Value"));

    /** An uncoalesced table that fails the test if anything coalesces it. */
    private static final class NeverCoalescedTable extends UncoalescedTable<NeverCoalescedTable> {

        private NeverCoalescedTable(final Map<String, Object> attributes) {
            super(UNCOALESCED_DEFINITION, "NeverCoalescedTable", new HashMap<>(attributes));
        }

        @Override
        public Table coalesce() {
            throw new AssertionError("NeverCoalescedTable must not be coalesced");
        }

        @Override
        protected NeverCoalescedTable copy(final Map<String, Object> attributes) {
            return new NeverCoalescedTable(attributes);
        }
    }

    /** An uncoalesced table whose coalesced result is memoized up front, and that fails the test if coalesced again. */
    private static final class MemoizedUncoalescedTable extends UncoalescedTableImpl<MemoizedUncoalescedTable> {

        private MemoizedUncoalescedTable() {
            super(UNCOALESCED_DEFINITION, "MemoizedUncoalescedTable");
        }

        private void memoize(final Table coalesced) {
            setCoalesced(coalesced);
        }

        @Override
        protected Table doCoalesce() {
            throw new AssertionError("MemoizedUncoalescedTable must not be coalesced again");
        }

        @Override
        protected MemoizedUncoalescedTable copy(final Map<String, Object> attributes) {
            return new MemoizedUncoalescedTable();
        }
    }

    // endregion encoding inference must not coalesce, and must survive unreadable data
}
