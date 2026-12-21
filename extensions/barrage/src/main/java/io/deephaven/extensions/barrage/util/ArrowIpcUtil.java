//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import org.apache.arrow.flatbuf.Message;
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Schema;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;

public class ArrowIpcUtil {
    /** The marker that precedes an IPC message's metadata length. */
    private static final int IPC_CONTINUATION_TOKEN = 0xFFFFFFFF;

    public static long serialize(OutputStream outputStream, Schema schema) throws IOException {
        // not buffered. no flushing needed. not closing write channel
        return MessageSerializer.serialize(new WriteChannel(Channels.newChannel(outputStream)), schema);
    }

    /**
     * Reads a serialized schema. The schema may come from a peer, as a value of a schema-typed column, so its metadata
     * length is checked against the bytes that the stream holds before the metadata is read, and the schema is checked
     * and converted as {@link BarrageUtil#convertFlatbufSchema} converts a peer's own schema.
     */
    public static Schema deserialize(InputStream in) throws IOException {
        final DataInputStream input = new DataInputStream(in);
        // IPC framing: an optional 0xFFFFFFFF continuation marker, then the little-endian metadata length
        int metadataLength = Integer.reverseBytes(input.readInt());
        if (metadataLength == IPC_CONTINUATION_TOKEN) {
            metadataLength = Integer.reverseBytes(input.readInt());
        }
        // a valid schema message always has metadata
        if (metadataLength <= 0) {
            throw new IOException("Expected a schema message, but the message declares " + metadataLength
                    + " bytes of metadata");
        }
        // readNBytes grows its buffer as bytes arrive, so a false length allocates no more than the stream holds
        final byte[] metadata = input.readNBytes(metadataLength);
        // the stream must hold every byte of metadata that the length declares
        if (metadata.length != metadataLength) {
            throw new EOFException("The schema message declares " + metadataLength + " bytes of metadata, but "
                    + metadata.length + " follow");
        }
        final org.apache.arrow.flatbuf.Schema schema;
        try {
            final Message message = Message.getRootAsMessage(ByteBuffer.wrap(metadata));
            // the message must be a schema, not a record batch or dictionary batch
            if (message.headerType() != MessageHeader.Schema) {
                throw new IOException("Expected a schema message, but the message header type is "
                        + message.headerType());
            }
            schema = (org.apache.arrow.flatbuf.Schema) message.header(new org.apache.arrow.flatbuf.Schema());
        } catch (final IndexOutOfBoundsException | IllegalArgumentException e) {
            // flatbuffer accessors follow offsets read from the bytes, unchecked, so garbage bytes throw here
            throw new IOException("The schema message's metadata is not a flatbuffer message: " + e.getMessage(), e);
        }
        // a flatbuffer can omit the header even when the header type says Schema
        if (schema == null) {
            throw new IOException("The schema message has no schema header");
        }
        // the same shape checks and conversion as a peer's own table schema
        return BarrageUtil.convertFlatbufSchema(schema);
    }

    public static Schema deserialize(byte[] buf, int offset, int length) throws IOException {
        return deserialize(new ByteArrayInputStream(buf, offset, length));
    }

    /**
     * Reads a schema from an Arrow IPC schema message, such as the bytes pyarrow's {@code Schema.serialize()} returns.
     * The buffer's position is not changed.
     *
     * @param buffer the message, from the buffer's position to the buffer's limit
     * @return the schema
     * @throws IOException if the bytes are not a schema message
     */
    public static Schema deserialize(ByteBuffer buffer) throws IOException {
        final byte[] bytes = new byte[buffer.remaining()];
        buffer.duplicate().get(bytes);
        return deserialize(bytes, 0, bytes.length);
    }
}
