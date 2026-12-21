//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.benchmark.barrage;

import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableDoubleChunk;
import io.deephaven.chunk.WritableIntChunk;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.context.TestExecutionContext;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.extensions.barrage.BarrageMessageWriter;
import io.deephaven.extensions.barrage.BarrageMessageWriterImpl;
import io.deephaven.extensions.barrage.BarrageSnapshotOptions;
import io.deephaven.extensions.barrage.BarrageTypeInfo;
import io.deephaven.extensions.barrage.chunk.ChunkWriter;
import io.deephaven.extensions.barrage.chunk.DefaultChunkWriterFactory;
import io.deephaven.extensions.barrage.chunk.DictionaryWriterRegistryImpl;
import io.deephaven.extensions.barrage.util.ArrowToTableConverter;
import io.deephaven.extensions.barrage.util.BarrageMessageReaderImpl;
import io.deephaven.extensions.barrage.util.BarrageProtoUtil;
import io.deephaven.extensions.barrage.util.BarrageUtil;
import io.deephaven.extensions.barrage.util.ExposedByteArrayOutputStream;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.SafeCloseable;
import io.grpc.KnownLength;
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.flight.impl.Flight;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.openjdk.jmh.annotations.Benchmark;
import org.openjdk.jmh.annotations.BenchmarkMode;
import org.openjdk.jmh.annotations.Fork;
import org.openjdk.jmh.annotations.Level;
import org.openjdk.jmh.annotations.Measurement;
import org.openjdk.jmh.annotations.Mode;
import org.openjdk.jmh.annotations.OutputTimeUnit;
import org.openjdk.jmh.annotations.Param;
import org.openjdk.jmh.annotations.Scope;
import org.openjdk.jmh.annotations.Setup;
import org.openjdk.jmh.annotations.State;
import org.openjdk.jmh.annotations.TearDown;
import org.openjdk.jmh.annotations.Warmup;
import org.openjdk.jmh.infra.Blackhole;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.BitSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.concurrent.TimeUnit;
import java.util.stream.Collectors;

/**
 * Benchmarks decoding a Barrage snapshot of several record batches through the two read paths that check wire data:
 * <ul>
 * <li>{@code client}: {@link BarrageMessageReaderImpl}, as a Java client reads a snapshot or subscription, appending
 * each record batch's rows to the message's column chunks;</li>
 * <li>{@code doPut}: {@link ArrowToTableConverter}, as the server decodes the record batches of a DoPut, one message
 * per record batch.</li>
 * </ul>
 * Setup serializes the snapshot once with {@link BarrageMessageWriterImpl}, with any dictionary batches the columns
 * need; each invocation decodes every message. For {@code doPut}, each Flight message is reframed as the Arrow IPC
 * message a DoPut delivers to the converter. The column types cover each reader the wire checks touch: fixed-width
 * primitives, variable-width strings, lists, dictionary-encoded strings and run-end-encoded ints.
 */
@State(Scope.Thread)
@BenchmarkMode(Mode.AverageTime)
@OutputTimeUnit(TimeUnit.MILLISECONDS)
@Warmup(iterations = 5, time = 2)
@Measurement(iterations = 10, time = 2)
@Fork(1)
public class BarrageDecodeBenchmark {

    private static final BarrageMessageWriter.Factory WRITER_FACTORY = new BarrageMessageWriterImpl.Factory();

    private static final int STRING_POOL_SIZE = 1024;
    private static final int STRING_LENGTH = 16;
    private static final int LIST_LENGTH = 4;
    private static final int RUN_LENGTH = 64;

    /**
     * The type of every column: {@code long}, {@code double}, {@code String}, {@code longList}, {@code dictString} or
     * {@code reeInt}.
     */
    @Param({"long", "double", "String", "longList", "dictString", "reeInt"})
    private String columnType;

    /** The read path: {@code client} or {@code doPut}. */
    @Param({"client", "doPut"})
    private String path;

    @Param({"8"})
    private int numColumns;

    @Param({"1000000"})
    private int numRows;

    /** Rows per record batch. */
    @Param({"65536"})
    private int batchSize;

    /** Fraction of cells that are null. */
    @Param({"0.1"})
    private double nullFraction;

    private SafeCloseable executionContext;
    private BarrageSnapshotOptions options;

    private ChunkType[] wireChunkTypes;
    private Class<?>[] wireTypes;
    private Class<?>[] wireComponentTypes;

    /** The serialized Flight messages: dictionary batches and record batches, in send order. */
    private List<byte[]> flightMessages;
    /** The same messages framed as Arrow IPC messages, as a DoPut hands them to the converter. */
    private List<ByteBuffer> ipcMessages;

    private BarrageMessageReaderImpl reader;
    private DecodingConverter converter;

    /** Exposes the converter's per-message decode steps, which a DoPut drives one message at a time. */
    private static final class DecodingConverter extends ArrowToTableConverter {
        void dictionary(final BarrageProtoUtil.MessageInfo mi) {
            addDictionaryBatch(mi);
        }

        BarrageMessage recordBatch(final BarrageProtoUtil.MessageInfo mi, final int numColumns) {
            return createBarrageMessage(mi, numColumns);
        }
    }

    @Setup(Level.Trial)
    @SuppressWarnings("unchecked")
    public void setup() {
        executionContext = TestExecutionContext.createForUnitTests().open();
        options = BarrageSnapshotOptions.builder().batchSize(batchSize).build();

        final Class<?> dataType;
        final Class<?> componentType;
        switch (columnType) {
            case "long":
                dataType = long.class;
                componentType = null;
                break;
            case "double":
                dataType = double.class;
                componentType = null;
                break;
            case "String":
            case "dictString":
                dataType = String.class;
                componentType = null;
                break;
            case "longList":
                dataType = long[].class;
                componentType = long.class;
                break;
            case "reeInt":
                dataType = int.class;
                componentType = null;
                break;
            default:
                throw new IllegalArgumentException("Unknown column type: " + columnType);
        }
        final ChunkType chunkType = ChunkType.fromElementType(dataType);

        final List<ColumnDefinition<?>> columns = new ArrayList<>(numColumns);
        for (int ci = 0; ci < numColumns; ++ci) {
            columns.add(ColumnDefinition.fromGenericType("C" + ci, dataType, componentType));
        }
        final Schema schema = encode(BarrageUtil.makeSchema(options, TableDefinition.of(columns), Map.of(), true));

        wireChunkTypes = new ChunkType[numColumns];
        wireTypes = new Class<?>[numColumns];
        wireComponentTypes = new Class<?>[numColumns];
        Arrays.fill(wireChunkTypes, chunkType);
        Arrays.fill(wireTypes, dataType);
        Arrays.fill(wireComponentTypes, componentType);

        final ChunkWriter<Chunk<Values>>[] chunkWriters = (ChunkWriter<Chunk<Values>>[]) new ChunkWriter[numColumns];
        for (int ci = 0; ci < numColumns; ++ci) {
            chunkWriters[ci] = DefaultChunkWriterFactory.INSTANCE.newWriterPojo(
                    BarrageTypeInfo.make(dataType, componentType, schema.getFields().get(ci)));
        }

        final Random random = new Random(0xB33FCAFEL);
        final String[] stringPool = makeStringPool(random);
        final BarrageMessage.AddColumnData[] addColumnData = new BarrageMessage.AddColumnData[numColumns];
        for (int ci = 0; ci < numColumns; ++ci) {
            final BarrageMessage.AddColumnData acd = new BarrageMessage.AddColumnData();
            acd.type = dataType;
            acd.componentType = componentType;
            acd.chunkType = chunkType;
            acd.data = new ArrayList<>(List.of(makeColumn(random, stringPool)));
            addColumnData[ci] = acd;
        }
        final BarrageMessage message = new BarrageMessage();
        message.isSnapshot = true;
        message.firstSeq = 0;
        message.lastSeq = 0;
        message.tableSize = numRows;
        message.rowsAdded = RowSetFactory.flat(numRows);
        message.rowsIncluded = RowSetFactory.flat(numRows);
        message.rowsRemoved = RowSetFactory.empty();
        message.shifted = RowSetShiftData.EMPTY;
        message.addColumnData = addColumnData;
        message.modColumnData = BarrageMessage.ZERO_MOD_COLUMNS;

        final byte[] schemaMessage = drainEach(WRITER_FACTORY.getSchemaView(schema::getSchema)).get(0);
        final BitSet allColumns = new BitSet(numColumns);
        allColumns.set(0, numColumns);
        try (final BarrageMessageWriter writer = WRITER_FACTORY.newMessageWriter(message, chunkWriters,
                BarrageMessageWriter.WriteMetricsConsumer.NO_OP)) {
            flightMessages = drainEach(writer.getSnapshotView(options, null, false, null, allColumns,
                    new DictionaryWriterRegistryImpl()));
        }
        ipcMessages = flightMessages.stream().map(BarrageDecodeBenchmark::toIpc).collect(Collectors.toList());

        reader = new BarrageMessageReaderImpl();
        if (reader.safelyParseFrom(options, wireChunkTypes, wireTypes, wireComponentTypes,
                new MessageStream(schemaMessage)) != null) {
            throw new IllegalStateException("the schema message produced a record batch");
        }
        converter = new DecodingConverter();
        converter.setSchema(toIpc(schemaMessage));

        // a decode that loses rows would report a bogus time
        final long rowsDecoded = path.equals("client") ? decodeClient(null) : decodeDoPut(null);
        if (rowsDecoded != numRows) {
            throw new IllegalStateException("decoded " + rowsDecoded + " rows of " + numRows + " from "
                    + flightMessages.size() + " messages");
        }
    }

    @TearDown(Level.Trial)
    public void tearDown() {
        converter.releaseDictionaries();
        executionContext.close();
    }

    /** Tags the columns with the encoding the {@code dictString} and {@code reeInt} arms ask for. */
    private Schema encode(final Schema natural) {
        final ArrowType int32 = new ArrowType.Int(32, true);
        final List<Field> fields = new ArrayList<>(natural.getFields().size());
        for (int ci = 0; ci < natural.getFields().size(); ++ci) {
            final Field field = natural.getFields().get(ci);
            switch (columnType) {
                case "dictString":
                    fields.add(new Field(field.getName(),
                            new FieldType(field.isNullable(), field.getType(),
                                    new DictionaryEncoding(ci, false, (ArrowType.Int) int32), field.getMetadata()),
                            field.getChildren()));
                    break;
                case "reeInt":
                    fields.add(new Field(field.getName(),
                            new FieldType(false, new ArrowType.RunEndEncoded(), null, field.getMetadata()),
                            List.of(new Field("run_ends", new FieldType(false, int32, null), List.of()),
                                    new Field("values", new FieldType(field.isNullable(), field.getType(), null,
                                            field.getMetadata()), field.getChildren()))));
                    break;
                default:
                    fields.add(field);
            }
        }
        return new Schema(fields, natural.getCustomMetadata());
    }

    private String[] makeStringPool(final Random random) {
        final char[] chars = new char[STRING_LENGTH];
        final String[] pool = new String[STRING_POOL_SIZE];
        for (int pi = 0; pi < pool.length; ++pi) {
            for (int ci = 0; ci < STRING_LENGTH; ++ci) {
                chars[ci] = (char) ('a' + random.nextInt(26));
            }
            pool[pi] = new String(chars);
        }
        return pool;
    }

    private boolean nextIsNull(final Random random) {
        return random.nextDouble() < nullFraction;
    }

    private WritableChunk<Values> makeColumn(final Random random, final String[] stringPool) {
        switch (columnType) {
            case "long": {
                final long[] values = new long[numRows];
                for (int ri = 0; ri < numRows; ++ri) {
                    values[ri] = nextIsNull(random) ? QueryConstants.NULL_LONG : random.nextLong();
                }
                return WritableLongChunk.writableChunkWrap(values);
            }
            case "double": {
                final double[] values = new double[numRows];
                for (int ri = 0; ri < numRows; ++ri) {
                    values[ri] = nextIsNull(random) ? QueryConstants.NULL_DOUBLE : random.nextDouble();
                }
                return WritableDoubleChunk.writableChunkWrap(values);
            }
            case "String":
            case "dictString": {
                final String[] values = new String[numRows];
                for (int ri = 0; ri < numRows; ++ri) {
                    values[ri] = nextIsNull(random) ? null : stringPool[random.nextInt(stringPool.length)];
                }
                return WritableObjectChunk.writableChunkWrap(values);
            }
            case "longList": {
                final long[][] values = new long[numRows][];
                for (int ri = 0; ri < numRows; ++ri) {
                    if (!nextIsNull(random)) {
                        values[ri] = new long[LIST_LENGTH];
                        for (int li = 0; li < LIST_LENGTH; ++li) {
                            values[ri][li] = random.nextLong();
                        }
                    }
                }
                return WritableObjectChunk.writableChunkWrap(values);
            }
            case "reeInt": {
                final int[] values = new int[numRows];
                int value = 0;
                for (int ri = 0; ri < numRows; ++ri) {
                    if (ri % RUN_LENGTH == 0) {
                        value = nextIsNull(random) ? QueryConstants.NULL_INT : random.nextInt();
                    }
                    values[ri] = value;
                }
                return WritableIntChunk.writableChunkWrap(values);
            }
            default:
                throw new IllegalArgumentException("Unknown column type: " + columnType);
        }
    }

    /** Drains each stream of a view to its own buffer: each is one Flight message. */
    private static List<byte[]> drainEach(final BarrageMessageWriter.MessageView view) {
        final List<byte[]> messages = new ArrayList<>();
        try {
            view.forEachStream(stream -> {
                try (final ExposedByteArrayOutputStream out = new ExposedByteArrayOutputStream()) {
                    stream.drainTo(out);
                    stream.close();
                    messages.add(out.toByteArray());
                } catch (final IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
        return messages;
    }

    /** Reframes a Flight message as an Arrow IPC message: continuation, metadata length, padded metadata, body. */
    private static ByteBuffer toIpc(final byte[] flightMessage) {
        final Flight.FlightData flightData;
        try {
            flightData = Flight.FlightData.parseFrom(flightMessage);
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
        final byte[] header = flightData.getDataHeader().toByteArray();
        final byte[] body = flightData.getDataBody().toByteArray();
        final int paddedHeader = (header.length + 7) & ~7;
        final ByteBuffer ipc = ByteBuffer.allocate(8 + paddedHeader + body.length).order(ByteOrder.LITTLE_ENDIAN);
        ipc.putInt(-1).putInt(paddedHeader).put(header);
        ipc.position(8 + paddedHeader);
        ipc.put(body);
        ipc.flip();
        return ipc.asReadOnlyBuffer();
    }

    /** Feeds every message to the client reader; returns the rows of the message the last one completes. */
    private long decodeClient(final Blackhole bh) {
        BarrageMessage result = null;
        for (final byte[] flightMessage : flightMessages) {
            final BarrageMessage parsed = reader.safelyParseFrom(options, wireChunkTypes, wireTypes,
                    wireComponentTypes, new MessageStream(flightMessage));
            if (parsed != null) {
                if (result != null) {
                    result.close();
                    throw new IllegalStateException("the snapshot completed before its last message");
                }
                result = parsed;
            }
        }
        if (result == null) {
            throw new IllegalStateException("the snapshot did not complete");
        }
        try (final BarrageMessage msg = result) {
            if (bh != null) {
                bh.consume(msg);
            }
            return msg.rowsAdded.size();
        }
    }

    /** Feeds every message to the DoPut converter, one decoded message per record batch; returns the rows decoded. */
    private long decodeDoPut(final Blackhole bh) {
        long rows = 0;
        for (final ByteBuffer ipcMessage : ipcMessages) {
            final BarrageProtoUtil.MessageInfo mi =
                    ArrowToTableConverter.parseArrowIpcMessage(ipcMessage.duplicate());
            if (mi.header.headerType() == MessageHeader.DictionaryBatch) {
                converter.dictionary(mi);
                continue;
            }
            try (final BarrageMessage msg = converter.recordBatch(mi, numColumns)) {
                if (bh != null) {
                    bh.consume(msg);
                }
                rows += msg.length;
            }
        }
        return rows;
    }

    @Benchmark
    public long decode(final Blackhole bh) {
        return path.equals("client") ? decodeClient(bh) : decodeDoPut(bh);
    }

    /**
     * A message as gRPC hands an uncompressed message to the reader: a stream that knows its length, which the reader
     * parses in place instead of copying.
     */
    private static final class MessageStream extends ByteArrayInputStream implements KnownLength {
        private MessageStream(final byte[] message) {
            super(message);
        }
    }
}
