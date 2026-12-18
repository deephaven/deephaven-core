//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import com.google.common.io.LittleEndianDataInputStream;
import com.google.protobuf.CodedInputStream;
import com.google.rpc.Code;
import io.deephaven.UncheckedDeephavenException;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.RowSetShiftData;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.BarrageTypeInfo;
import io.deephaven.extensions.barrage.chunk.ChunkWriter;
import io.deephaven.extensions.barrage.chunk.ChunkReader;
import io.deephaven.extensions.barrage.chunk.DefaultChunkReaderFactory;
import io.deephaven.extensions.barrage.chunk.DictionaryReaderRegistry;
import io.deephaven.extensions.barrage.chunk.InvalidWireDataException;
import io.deephaven.extensions.barrage.chunk.SingleElementListHeaderReader;
import io.deephaven.extensions.barrage.table.BarrageTable;
import io.deephaven.io.streams.ByteBufferInputStream;
import io.deephaven.proto.util.Exceptions;
import io.deephaven.util.annotations.ScriptApi;
import org.apache.arrow.flatbuf.DictionaryBatch;
import org.apache.arrow.flatbuf.Message;
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.flatbuf.RecordBatch;
import org.apache.arrow.flatbuf.Schema;
import org.jetbrains.annotations.NotNull;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;

import static io.deephaven.extensions.barrage.util.BarrageUtil.DEFAULT_SUBSCRIPTION_OPTIONS;

/**
 * This class allows the incremental making of a BarrageTable from Arrow IPC messages, starting with an Arrow Schema
 * message followed by zero or more RecordBatches
 */
public class ArrowToTableConverter {
    protected long totalRowsRead = 0;
    protected BarrageTable resultTable;
    private Class<?>[] columnTypes;
    private Class<?>[] componentTypes;
    protected BarrageSubscriptionOptions options = DEFAULT_SUBSCRIPTION_OPTIONS;
    private final List<ChunkReader<WritableChunk<Values>>> readers = new ArrayList<>();
    /**
     * Whether each column is a top-level column of the Arrow Null type. Such a column's values are all null, and the
     * result table stores none of them, so a record batch's field node for the column is checked but not decoded.
     */
    private boolean[] nullColumns;
    private final DictionaryReaderRegistry dictionaryRegistry = new DictionaryReaderRegistry();
    private final Map<Long, ChunkReader<? extends WritableChunk<Values>>> dictValuesReaders = new HashMap<>();

    private volatile boolean completed = false;

    public static BarrageProtoUtil.MessageInfo parseArrowIpcMessage(final ByteBuffer bb) {
        final BarrageProtoUtil.MessageInfo mi = new BarrageProtoUtil.MessageInfo();

        bb.order(ByteOrder.LITTLE_ENDIAN);
        // noinspection unused
        final int continuation = bb.getInt();
        final int metadata_size = bb.getInt();
        mi.header = Message.getRootAsMessage(bb);

        final byte headerType = mi.header.headerType();
        if (headerType == MessageHeader.RecordBatch || headerType == MessageHeader.DictionaryBatch) {
            bb.position(metadata_size + 8);
            final ByteBuffer bodyBB = bb.slice();
            mi.bodyLength = bodyBB.remaining();
            final ByteBufferInputStream bbis = new ByteBufferInputStream(bodyBB);
            final CodedInputStream decoder = CodedInputStream.newInstance(bbis);
            mi.inputStream = new LittleEndianDataInputStream(
                    new BarrageProtoUtil.ObjectInputStreamAdapter(decoder, bodyBB.remaining()));
        }
        return mi;
    }

    public static Schema parseArrowSchema(final BarrageProtoUtil.MessageInfo mi) {
        if (mi.header.headerType() != MessageHeader.Schema) {
            throw new IllegalArgumentException("The input is not a valid Arrow Schema IPC message");
        }

        // The Schema instance (especially originated from Python) can't be assumed to be valid after the return
        // of this method. Until https://github.com/jpy-consortium/jpy/issues/126 is resolved, we need to make a copy of
        // the header to use after the return of this method.
        ByteBuffer original = mi.header.getByteBuffer();
        ByteBuffer copy = ByteBuffer.allocate(original.remaining()).put(original).rewind();
        Schema schema = new Schema();
        Message.getRootAsMessage(copy).header(schema);

        return schema;
    }

    @ScriptApi
    public synchronized void setSchema(final ByteBuffer ipcMessage) {
        // The input ByteBuffer instance (especially originated from Python) can't be assumed to be valid after the
        // return of this method. Until https://github.com/jpy-consortium/jpy/issues/126 is resolved, we need to copy
        // the data out of the input ByteBuffer to use after the return of this method.
        if (completed) {
            throw new IllegalStateException("Conversion is complete; cannot process additional messages");
        }
        final BarrageProtoUtil.MessageInfo mi = parseArrowIpcMessage(ipcMessage);
        configureWithSchema(parseArrowSchema(mi));
    }

    @ScriptApi
    public synchronized void addRecordBatches(final ByteBuffer... ipcMessages) {
        // The input ByteBuffer instance (especially originated from Python) can't be assumed to be valid after the
        // return of this method. Until https://github.com/jpy-consortium/jpy/issues/126 is resolved, we need to copy
        // the data out of the input ByteBuffer to use after the return of this method.
        for (final ByteBuffer ipcMessage : ipcMessages) {
            addRecordBatch(ipcMessage);
        }
    }

    /**
     * Updates the per-stream {@link DictionaryReaderRegistry} from a parsed {@code DictionaryBatch} message. Callable
     * by subclasses that receive {@code DictionaryBatch} messages through a different transport path (e.g. gRPC doPut
     * streaming).
     *
     * @throws IllegalStateException if the dictionary id is not present in the schema
     * @throws io.grpc.StatusRuntimeException with {@code INVALID_ARGUMENT} if the message's declared sizes are invalid
     */
    protected void addDictionaryBatch(@NotNull final BarrageProtoUtil.MessageInfo mi) {
        final DictionaryBatch dictBatch = (DictionaryBatch) mi.header.header(new DictionaryBatch());
        if (dictBatch == null || dictBatch.data() == null) {
            throw invalidArgument("DictionaryBatch",
                    new InvalidWireDataException("the message has no dictionary batch header with values"));
        }
        final long dictId = dictBatch.id();
        final boolean dictIsDelta = dictBatch.isDelta();
        final RecordBatch valuesBatch = dictBatch.data();

        final ChunkReader<? extends WritableChunk<Values>> valuesReader = dictValuesReaders.get(dictId);
        if (valuesReader == null) {
            throw new IllegalStateException(
                    "Unknown dictionary id " + dictId + " (no dict-encoded column in schema)");
        }
        final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter =
                new FlatBufferIteratorAdapter<>(valuesBatch.nodesLength(),
                        i -> new ChunkWriter.FieldNodeInfo(valuesBatch.nodes(i)));
        try (final WritableChunk<Values> valuesChunk = valuesReader.readChunk(
                fieldNodeIter, BarrageProtoUtil.extractBufferInfo(valuesBatch, mi.bodyLength), mi.inputStream,
                null, 0, 0)) {
            dictionaryRegistry.update(dictId, valuesChunk, dictIsDelta);
        } catch (final IOException e) {
            throw new UncheckedDeephavenException("Failed to decode DictionaryBatch id=" + dictId, e);
        } catch (final InvalidWireDataException e) {
            throw invalidArgument("DictionaryBatch id=" + dictId, e);
        }
    }

    @ScriptApi
    public synchronized void addRecordBatch(final ByteBuffer ipcMessage) {
        // The input ByteBuffer instance (especially originated from Python) can't be assumed to be valid after the
        // return of this method. Until https://github.com/jpy-consortium/jpy/issues/126 is resolved, we need to copy
        // the data out of the input ByteBuffer to use after the return of this method.
        if (completed) {
            throw new IllegalStateException("Conversion is complete; cannot process additional messages");
        }
        if (resultTable == null) {
            throw new IllegalStateException("Arrow schema must be provided before record batches can be added");
        }

        final BarrageProtoUtil.MessageInfo mi = parseArrowIpcMessage(ipcMessage);
        if (mi.header.headerType() == MessageHeader.DictionaryBatch) {
            addDictionaryBatch(mi);
            return;
        }
        if (mi.header.headerType() != MessageHeader.RecordBatch) {
            throw new IllegalArgumentException("The input is not a valid Arrow RecordBatch IPC message");
        }

        final int numColumns = resultTable.getColumnSources().size();
        BarrageMessage msg = createBarrageMessage(mi, numColumns);
        msg.rowsAdded = msg.length == 0
                ? RowSetFactory.empty()
                : RowSetFactory.fromRange(totalRowsRead, totalRowsRead + msg.length - 1);
        msg.rowsIncluded = msg.rowsAdded.copy();
        msg.modColumnData = BarrageMessage.ZERO_MOD_COLUMNS;
        totalRowsRead += msg.length;
        resultTable.handleBarrageMessage(msg);
    }

    @ScriptApi
    public synchronized BarrageTable getResultTable() {
        if (!completed) {
            throw new IllegalStateException("Conversion must be completed prior to requesting the result");
        }
        return resultTable;
    }

    @ScriptApi
    public synchronized void onCompleted() throws InterruptedException {
        if (completed) {
            throw new IllegalStateException("Conversion cannot be completed twice");
        }
        // All record batches have been decoded; the retained dictionary value chunks are no longer needed.
        releaseDictionaries();
        completed = true;
    }

    /**
     * Releases the dictionary values decoded so far. {@link #onCompleted()} calls this; call it directly when a
     * conversion is abandoned before it completes. Calling it more than once is harmless.
     */
    @ScriptApi
    public synchronized void releaseDictionaries() {
        dictionaryRegistry.close();
    }

    protected void configureWithSchema(final Schema schema) {
        if (resultTable != null) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Schema evolution not supported");
        }

        final BarrageUtil.ConvertedArrowSchema result = BarrageUtil.convertArrowSchema(schema, options);
        // The rows of the record batches are numbered in the order the record batches arrive, so the result table needs
        // no row redirection: a row then costs nothing beyond the row's column values, and a record batch without
        // column data, whose declared row count no bytes back, costs nothing for any row count.
        final BarrageTable res = BarrageTable.makeAppendOnly(ArrowToTableConverter.class.getName(), result);

        columnTypes = result.computeWireTypes();
        componentTypes = result.computeWireComponentTypes();
        nullColumns = new boolean[schema.fieldsLength()];
        for (int i = 0; i < schema.fieldsLength(); i++) {
            final BarrageTypeInfo<org.apache.arrow.flatbuf.Field> typeInfo =
                    BarrageTypeInfo.make(columnTypes[i], componentTypes[i], schema.fields(i));
            final ChunkReader<WritableChunk<Values>> reader = DefaultChunkReaderFactory.INSTANCE.newReader(
                    typeInfo, options, dictionaryRegistry, dictValuesReaders);
            readers.add(reader);
            // with columns as lists, a Null column's row count is read from its list header
            nullColumns[i] = result.isNullColumn(i)
                    && (!options.columnsAsList() || reader instanceof SingleElementListHeaderReader);
        }

        // retain reference until the resultTable can be sealed
        res.retainReference();
        resultTable = res;
    }

    /**
     * Decodes a record batch into a message that adds its rows.
     *
     * @throws io.grpc.StatusRuntimeException with {@code INVALID_ARGUMENT} if the message's declared sizes are invalid
     *         or its columns disagree on the row count
     */
    protected BarrageMessage createBarrageMessage(BarrageProtoUtil.MessageInfo mi, int numColumns) {
        // The BarrageProtoUtil.MessageInfo instance (especially originated from Python) can't be assumed to be valid
        // after the return of this method. Until https://github.com/jpy-consortium/jpy/issues/126 is resolved, we need
        // to make a copy of it to use after the return of this method.
        final BarrageMessage msg = new BarrageMessage();
        final RecordBatch batch = (RecordBatch) mi.header.header(new RecordBatch());
        if (batch == null) {
            throw invalidArgument("RecordBatch",
                    new InvalidWireDataException("the message has no record batch header"));
        }

        msg.rowsRemoved = RowSetFactory.empty();
        msg.shifted = RowSetShiftData.EMPTY;
        msg.addColumnData = new BarrageMessage.AddColumnData[numColumns];
        try {
            final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter =
                    new FlatBufferIteratorAdapter<>(batch.nodesLength(),
                            i -> new ChunkWriter.FieldNodeInfo(batch.nodes(i)));

            final PrimitiveIterator.OfLong bufferInfoIter =
                    BarrageProtoUtil.extractBufferInfo(batch, mi.bodyLength);

            // The record batch length sizes nothing: each column is read at the length its own field node declares,
            // which its buffers bound, and must then match the record batch length.
            final long batchLength = batch.length();
            if (!options.columnsAsList() && (batchLength < 0 || batchLength > Integer.MAX_VALUE)) {
                throw new InvalidWireDataException("record batch declares an invalid length of " + batchLength);
            }
            int numRowsAdded = options.columnsAsList() ? 0 : (int) batchLength;

            // include all columns as add-columns
            for (int ci = 0; ci < numColumns; ++ci) {
                final BarrageMessage.AddColumnData acd = new BarrageMessage.AddColumnData();
                msg.addColumnData[ci] = acd;
                msg.addColumnData[ci].data = new ArrayList<>();
                acd.type = columnTypes[ci];
                acd.componentType = componentTypes[ci];
                if (nullColumns[ci]) {
                    // a Null node has no buffers; the column's values are all null, so the node's length only has to
                    // match the batch's, and no chunk of nulls is allocated for rows that no bytes back
                    final int numElements;
                    if (options.columnsAsList()) {
                        try {
                            numElements = ((SingleElementListHeaderReader<?>) readers.get(ci))
                                    .readRowCountOfNullColumn(fieldNodeIter, bufferInfoIter, mi.inputStream);
                        } catch (final IOException unexpected) {
                            throw new UncheckedDeephavenException(unexpected);
                        }
                        if (ci == 0) {
                            numRowsAdded = numElements;
                        }
                    } else {
                        numElements = fieldNodeIter.next().numElements;
                    }
                    if (numElements != numRowsAdded) {
                        throw new InvalidWireDataException(
                                "Inconsistent num records per column: " + numRowsAdded + " != " + numElements);
                    }
                    continue;
                }
                try {
                    acd.data.add(readers.get(ci).readChunk(
                            fieldNodeIter, bufferInfoIter, mi.inputStream, null, 0, 0));
                } catch (final IOException unexpected) {
                    throw new UncheckedDeephavenException(unexpected);
                }

                if (options.columnsAsList() && ci == 0) {
                    // we need to ensure that the number of rows added is consistent across all columns
                    numRowsAdded = acd.data.get(0).size();
                }
                if (acd.data.get(0).size() != numRowsAdded) {
                    throw new InvalidWireDataException(
                            "Inconsistent num records per column: " + numRowsAdded + " != " + acd.data.get(0).size());
                }
            }

            msg.length = numRowsAdded;
            return msg;
        } catch (final InvalidWireDataException e) {
            msg.close();
            throw invalidArgument("RecordBatch", e);
        } catch (final RuntimeException e) {
            msg.close();
            throw e;
        }
    }

    private static RuntimeException invalidArgument(final String what, final InvalidWireDataException e) {
        return Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Invalid " + what + ": " + e.getMessage());
    }
}
