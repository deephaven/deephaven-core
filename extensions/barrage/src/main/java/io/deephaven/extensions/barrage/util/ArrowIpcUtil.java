//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import org.apache.arrow.vector.ipc.ReadChannel;
import org.apache.arrow.vector.ipc.WriteChannel;
import org.apache.arrow.vector.ipc.message.MessageSerializer;
import org.apache.arrow.vector.types.pojo.Schema;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;

public class ArrowIpcUtil {
    public static long serialize(OutputStream outputStream, Schema schema) throws IOException {
        // not buffered. no flushing needed. not closing write channel
        return MessageSerializer.serialize(new WriteChannel(Channels.newChannel(outputStream)), schema);
    }

    public static Schema deserialize(InputStream in) throws IOException {
        // not buffered. not closing read channel
        return MessageSerializer.deserializeSchema(new ReadChannel(Channels.newChannel(in)));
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
