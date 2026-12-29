//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import com.google.flatbuffers.FlatBufferBuilder;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import io.deephaven.barrage.flatbuf.BarrageMessageType;
import io.deephaven.barrage.flatbuf.BarrageMessageWrapper;
import io.deephaven.barrage.flatbuf.BarrageUpdateMetadata;
import io.deephaven.engine.rowset.RowSet;
import io.grpc.KnownLength;
import org.apache.arrow.flatbuf.Buffer;
import org.apache.arrow.flatbuf.DictionaryBatch;
import org.apache.arrow.flatbuf.FieldNode;
import org.apache.arrow.flatbuf.Message;
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.flatbuf.MetadataVersion;
import org.apache.arrow.flatbuf.RecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Schema;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

/**
 * Builds Arrow IPC and Arrow Flight messages whose declared counts, lengths and offsets a test controls exactly, so a
 * test can send a reader a message that a well-behaved writer would never produce.
 */
final class WireMessages {

    private WireMessages() {}

    /** A field node: the element count and null count that one column (or child) declares. */
    static long[] node(final long length, final long nullCount) {
        return new long[] {length, nullCount};
    }

    /** A buffer: its offset within the body and its declared length. */
    static long[] buffer(final long offset, final long length) {
        return new long[] {offset, length};
    }

    private static int recordBatch(
            final FlatBufferBuilder builder,
            final long length,
            final long[][] nodes,
            final long[][] buffers) {
        RecordBatch.startNodesVector(builder, nodes.length);
        for (int ii = nodes.length - 1; ii >= 0; --ii) {
            FieldNode.createFieldNode(builder, nodes[ii][0], nodes[ii][1]);
        }
        final int nodesOffset = builder.endVector();
        RecordBatch.startBuffersVector(builder, buffers.length);
        for (int ii = buffers.length - 1; ii >= 0; --ii) {
            Buffer.createBuffer(builder, buffers[ii][0], buffers[ii][1]);
        }
        final int buffersOffset = builder.endVector();
        RecordBatch.startRecordBatch(builder);
        RecordBatch.addLength(builder, length);
        RecordBatch.addNodes(builder, nodesOffset);
        RecordBatch.addBuffers(builder, buffersOffset);
        return RecordBatch.endRecordBatch(builder);
    }

    private static byte[] message(
            final FlatBufferBuilder builder,
            final byte headerType,
            final int headerOffset,
            final long bodyLength) {
        Message.startMessage(builder);
        Message.addVersion(builder, MetadataVersion.V5);
        Message.addHeaderType(builder, headerType);
        Message.addHeader(builder, headerOffset);
        Message.addBodyLength(builder, bodyLength);
        builder.finish(Message.endMessage(builder));
        return builder.sizedByteArray();
    }

    /** The flatbuffer {@code Message} metadata of a record batch. */
    static byte[] recordBatchMetadata(
            final long length,
            final long[][] nodes,
            final long[][] buffers,
            final long bodyLength) {
        final FlatBufferBuilder builder = new FlatBufferBuilder();
        final int batch = recordBatch(builder, length, nodes, buffers);
        return message(builder, MessageHeader.RecordBatch, batch, bodyLength);
    }

    /** The flatbuffer {@code Message} metadata of a dictionary batch. */
    static byte[] dictionaryBatchMetadata(
            final long dictionaryId,
            final boolean isDelta,
            final long length,
            final long[][] nodes,
            final long[][] buffers,
            final long bodyLength) {
        final FlatBufferBuilder builder = new FlatBufferBuilder();
        final int batch = recordBatch(builder, length, nodes, buffers);
        DictionaryBatch.startDictionaryBatch(builder);
        DictionaryBatch.addId(builder, dictionaryId);
        DictionaryBatch.addData(builder, batch);
        DictionaryBatch.addIsDelta(builder, isDelta);
        final int dictionary = DictionaryBatch.endDictionaryBatch(builder);
        return message(builder, MessageHeader.DictionaryBatch, dictionary, bodyLength);
    }

    /** The parsed {@code RecordBatch} of {@link #recordBatchMetadata}. */
    static RecordBatch parseRecordBatch(final byte[] metadata) {
        return (RecordBatch) Message.getRootAsMessage(ByteBuffer.wrap(metadata)).header(new RecordBatch());
    }

    /** The flatbuffer {@code Message} metadata of a schema. */
    static byte[] schemaMetadata(final Schema schema) {
        final ByteBuffer metadata = MessageSerializer.serializeMetadata(schema, IpcOption.DEFAULT);
        final byte[] bytes = new byte[metadata.remaining()];
        metadata.get(bytes);
        return bytes;
    }

    /**
     * An Arrow IPC encapsulated message, as {@link ArrowToTableConverter} accepts it: the continuation marker, the
     * metadata size, the metadata padded to eight bytes, then the body.
     */
    static ByteBuffer ipc(final byte[] metadata, final byte[] body) {
        final int paddedMetadataSize = (metadata.length + 7) & ~7;
        final ByteBuffer bb = ByteBuffer.allocate(8 + paddedMetadataSize + body.length).order(ByteOrder.LITTLE_ENDIAN);
        bb.putInt(-1);
        bb.putInt(paddedMetadataSize);
        bb.put(metadata);
        bb.position(8 + paddedMetadataSize);
        bb.put(body);
        bb.flip();
        return bb;
    }

    /** Barrage update metadata that adds {@code rowsAdded}, wrapped as Flight {@code app_metadata}. */
    static byte[] updateMetadata(final RowSet rowsAdded) {
        final FlatBufferBuilder metadata = new FlatBufferBuilder();
        final int addedRows = metadata.createByteVector(BarrageProtoUtil.toByteArray(rowsAdded));
        BarrageUpdateMetadata.startBarrageUpdateMetadata(metadata);
        BarrageUpdateMetadata.addIsSnapshot(metadata, true);
        BarrageUpdateMetadata.addAddedRows(metadata, addedRows);
        metadata.finish(BarrageUpdateMetadata.endBarrageUpdateMetadata(metadata));

        final FlatBufferBuilder wrapper = new FlatBufferBuilder();
        final int innerOffset = wrapper.createByteVector(metadata.dataBuffer());
        wrapper.finish(BarrageMessageWrapper.createBarrageMessageWrapper(
                wrapper, BarrageUtil.FLATBUFFER_MAGIC, BarrageMessageType.BarrageUpdateMetadata, innerOffset));
        return wrapper.sizedByteArray();
    }

    /**
     * A Flight {@code FlightData} message, encoded by hand so that the body size it declares can differ from the body
     * bytes that follow.
     *
     * @param appMetadata the {@code app_metadata} field, or {@code null} to leave it out
     * @param dataHeader the {@code data_header} field, or {@code null} to leave it out
     * @param declaredBodySize the body size to declare, or -1 to leave the body out
     * @param body the body bytes that follow the declared size
     */
    static byte[] flightData(
            final byte[] appMetadata,
            final byte[] dataHeader,
            final int declaredBodySize,
            final byte[] body) {
        try {
            final ByteArrayOutputStream out = new ByteArrayOutputStream();
            final CodedOutputStream cos = CodedOutputStream.newInstance(out);
            if (dataHeader != null) {
                cos.writeUInt32NoTag(BarrageProtoUtil.DATA_HEADER_TAG);
                cos.writeBytesNoTag(ByteString.copyFrom(dataHeader));
            }
            if (appMetadata != null) {
                cos.writeUInt32NoTag(BarrageProtoUtil.APP_METADATA_TAG);
                cos.writeBytesNoTag(ByteString.copyFrom(appMetadata));
            }
            if (declaredBodySize >= 0) {
                cos.writeUInt32NoTag(BarrageProtoUtil.BODY_TAG);
                cos.writeUInt32NoTag(declaredBodySize);
                cos.writeRawBytes(body);
            }
            cos.flush();
            return out.toByteArray();
        } catch (final IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** A stream that knows its length, as the message streams gRPC hands to a marshaller do. */
    static final class KnownLengthStream extends ByteArrayInputStream implements KnownLength {
        KnownLengthStream(final byte[] bytes) {
            super(bytes);
        }
    }
}
