//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import com.google.common.io.LittleEndianDataInputStream;
import com.google.common.io.LittleEndianDataOutputStream;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.WireFormat;
import io.deephaven.UncheckedDeephavenException;
import io.deephaven.barrage.flatbuf.BarrageMessageWrapper;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.impl.ExternalizableRowSetUtils;
import io.deephaven.extensions.barrage.chunk.InvalidWireDataException;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.io.streams.ByteBufferInputStream;
import io.deephaven.util.type.ArrayTypeUtils;
import io.grpc.KnownLength;
import org.apache.arrow.flatbuf.Message;
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.flatbuf.RecordBatch;
import org.apache.arrow.flight.impl.Flight;
import org.jetbrains.annotations.NotNull;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.PrimitiveIterator;

public class BarrageProtoUtil {
    private static final int TAG_TYPE_BITS = 3;

    public static final int BODY_TAG =
            (Flight.FlightData.DATA_BODY_FIELD_NUMBER << TAG_TYPE_BITS) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
    public static final int DATA_HEADER_TAG =
            (Flight.FlightData.DATA_HEADER_FIELD_NUMBER << TAG_TYPE_BITS) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
    public static final int APP_METADATA_TAG =
            (Flight.FlightData.APP_METADATA_FIELD_NUMBER << TAG_TYPE_BITS) | WireFormat.WIRETYPE_LENGTH_DELIMITED;
    public static final int FLIGHT_DESCRIPTOR_TAG =
            (Flight.FlightData.FLIGHT_DESCRIPTOR_FIELD_NUMBER << TAG_TYPE_BITS) | WireFormat.WIRETYPE_LENGTH_DELIMITED;

    private static final Logger log = LoggerFactory.getLogger(BarrageProtoUtil.class);

    /** The size of an Arrow {@code Buffer} struct in a message's metadata: an 8-byte offset and an 8-byte length. */
    private static final int BUFFER_STRUCT_BYTES = 16;

    /**
     * Returns {@code stream} when the stream knows its own length, as the uncompressed message streams that gRPC hands
     * to a marshaller do, and otherwise a stream over the bytes read from {@code stream}. A decompressing stream does
     * not know its length, and the body size a message declares can be checked only against a known length, so a
     * compressed message is read in full before its declarations size any allocation.
     *
     * @param stream the stream about to be parsed
     * @return a stream over the same bytes whose {@link InputStream#available()} is the unread byte count
     */
    public static InputStream withKnownLength(@NotNull final InputStream stream) throws IOException {
        if (stream instanceof KnownLength) {
            return stream;
        }
        return new KnownLengthByteArrayInputStream(stream.readAllBytes());
    }

    private static final class KnownLengthByteArrayInputStream extends ByteArrayInputStream implements KnownLength {
        private KnownLengthByteArrayInputStream(final byte[] bytes) {
            super(bytes);
        }
    }

    /**
     * Checks the body size a message declares against the bytes left in its stream. Buffer lengths are checked against
     * the declared body size, so a body size larger than the message would let a small message declare large buffers.
     *
     * @param bodySize the body size the message declares
     * @param streamLength the stream's unread length before parsing began, from {@link #withKnownLength}, or -1 if
     *        unknown
     * @param bytesConsumed the bytes parsed from the stream before the body
     */
    public static void checkBodySize(final int bodySize, final long streamLength, final long bytesConsumed) {
        if (bodySize < 0) {
            throw new InvalidWireDataException("message declares a negative body size of " + bodySize);
        }
        if (streamLength >= 0 && bodySize > streamLength - bytesConsumed) {
            throw new InvalidWireDataException("message declares a body of " + bodySize + " bytes, but only "
                    + (streamLength - bytesConsumed) + " remain");
        }
    }

    /**
     * Returns the length of each buffer that {@code batch} declares, in order, after checking that every buffer lies
     * within the message body. A buffer's length includes any padding before the next buffer's offset, which the
     * readers skip.
     * <p>
     * The readers consume the body sequentially from its first byte and see only these lengths, so the buffers must be
     * laid out in order: the first buffer at offset zero, and each later buffer at or after the end of the one before
     * it.
     *
     * @param batch the record batch whose buffers to read
     * @param bodyLength the length of the message body that holds the buffers
     * @return the buffer lengths
     * @throws InvalidWireDataException if a buffer's offset or length is negative, lies outside the body, or breaks the
     *         sequential layout
     */
    public static PrimitiveIterator.OfLong extractBufferInfo(@NotNull final RecordBatch batch, final long bodyLength) {
        final int numBuffers = batch.buffersLength();
        // the Buffer structs are stored inline in the metadata, so the metadata must be able to hold the declared count
        // before the count sizes the array below
        if (numBuffers < 0 || (long) numBuffers * BUFFER_STRUCT_BYTES > batch.getByteBuffer().capacity()) {
            throw new InvalidWireDataException("record batch declares " + numBuffers
                    + " buffers, more than its metadata can hold");
        }
        final long[] bufferInfo = new long[numBuffers];
        long nextOffset = numBuffers == 0 ? 0 : batch.buffers(0).offset();
        if (nextOffset != 0) {
            throw new InvalidWireDataException("record batch buffer 0 starts at offset " + nextOffset
                    + ", but the body must start with the first buffer");
        }
        for (int bi = 0; bi < numBuffers; ++bi) {
            final long offset = nextOffset;
            final long length = batch.buffers(bi).length();
            if (offset < 0 || length < 0 || offset > bodyLength || length > bodyLength - offset) {
                throw new InvalidWireDataException("record batch buffer " + bi + " (offset " + offset + ", length "
                        + length + ") lies outside the " + bodyLength + "-byte message body");
            }
            long paddedLength = length;
            if (bi < numBuffers - 1) {
                nextOffset = batch.buffers(bi + 1).offset();
                if (nextOffset < offset + length) {
                    throw new InvalidWireDataException("record batch buffer " + (bi + 1) + " starts at offset "
                            + nextOffset + ", before buffer " + bi + " ends at offset " + (offset + length));
                }
                // our parsers handle overhanging buffers; the next buffer's own check bounds nextOffset by the body
                paddedLength = nextOffset - offset;
            }
            bufferInfo[bi] = paddedLength;
        }
        return Arrays.stream(bufferInfo).iterator();
    }

    public static ByteBuffer toByteBuffer(final RowSet rowSet) {
        try (final ExposedByteArrayOutputStream baos = new ExposedByteArrayOutputStream();
                final LittleEndianDataOutputStream oos = new LittleEndianDataOutputStream(baos)) {
            ExternalizableRowSetUtils.writeExternalCompressedDeltas(oos, rowSet);
            oos.flush();
            return ByteBuffer.wrap(baos.peekBuffer(), 0, baos.size());
        } catch (final IOException e) {
            throw new UncheckedDeephavenException("Unexpected exception during serialization: ", e);
        }
    }

    public static byte[] toByteArray(final RowSet rowSet) {
        final ByteBuffer bb = toByteBuffer(rowSet);
        final byte[] array = new byte[bb.remaining()];
        bb.get(array);
        return array;
    }

    public static RowSet toRowSet(final ByteBuffer string) {
        try (final InputStream bais = new ByteBufferInputStream(string);
                final LittleEndianDataInputStream ois = new LittleEndianDataInputStream(bais)) {
            return ExternalizableRowSetUtils.readExternalCompressedDelta(ois);
        } catch (final IOException e) {
            throw new UncheckedDeephavenException("Unexpected exception during deserialization: ", e);
        }
    }

    public static class ObjectInputStreamAdapter extends InputStream {

        private int sizeRemaining;
        private final CodedInputStream stream;

        public ObjectInputStreamAdapter(final CodedInputStream stream, final int size) {
            if (size < 0) {
                throw new IllegalArgumentException("size cannot be negative");
            }
            this.sizeRemaining = size;
            this.stream = stream;
        }

        @Override
        public int read() throws IOException {
            if (sizeRemaining <= 0) {
                return -1;
            }
            --sizeRemaining;
            final byte r = stream.readRawByte();
            return (r < 0) ? 256 + r : r;
        }

        @Override
        public int read(@NotNull final byte[] b, final int off, int len) throws IOException {
            if (len == 0) {
                return 0;
            }
            if (len < 0) {
                throw new IllegalArgumentException("len should not be less than zero");
            }
            len = Math.min(sizeRemaining, len);
            if (len <= 0) {
                return -1;
            }
            final byte[] arr = stream.readRawBytes(len);
            System.arraycopy(arr, 0, b, off, len);
            sizeRemaining -= len;
            return len;
        }

        @Override
        public long skip(long n) throws IOException {
            n = Math.min(sizeRemaining, n);
            if (n <= 0) {
                return 0;
            }
            final int skipped = (int) Math.min(Integer.MAX_VALUE, n);
            stream.skipRawBytes(skipped);
            sizeRemaining -= skipped;
            return skipped;
        }

        @Override
        public int available() {
            return Math.max(0, sizeRemaining);
        }

        @Override
        public void close() throws IOException {
            stream.skipRawBytes(sizeRemaining);
            sizeRemaining = 0;
        }
    }

    public static final class MessageInfo {
        /** outer-most Arrow Flight Message that indicates the msg type (i.e. schema, record batch, etc) */
        public Message header = null;
        /** the embedded flatbuffer metadata indicating information about this batch */
        public BarrageMessageWrapper app_metadata = null;
        /** the parsed protobuf from the flight descriptor embedded in app_metadata */
        public Flight.FlightDescriptor descriptor = null;
        /** the payload beyond the header metadata */
        public LittleEndianDataInputStream inputStream = null;
        /** the length of {@link #inputStream}, which bounds the buffers a record batch or dictionary batch declares */
        public long bodyLength = 0;
    }

    public static MessageInfo parseProtoMessage(final InputStream stream) throws IOException {
        final MessageInfo mi = new MessageInfo();

        final InputStream knownLengthStream = withKnownLength(stream);
        final long streamLength = knownLengthStream.available();
        final CodedInputStream decoder = CodedInputStream.newInstance(knownLengthStream);

        // if we find a body tag we stop iterating through the loop as there should be no more tags after the body
        // and we lazily drain the payload from the decoder (so the next bytes are payload and not a tag)
        decodeLoop: for (int tag = decoder.readTag(); tag != 0; tag = decoder.readTag()) {
            final int size;
            switch (tag) {
                case DATA_HEADER_TAG:
                    size = decoder.readRawVarint32();
                    mi.header = Message.getRootAsMessage(ByteBuffer.wrap(decoder.readRawBytes(size)));
                    break;
                case APP_METADATA_TAG:
                    size = decoder.readRawVarint32();
                    mi.app_metadata = BarrageMessageWrapper
                            .getRootAsBarrageMessageWrapper(ByteBuffer.wrap(decoder.readRawBytes(size)));
                    if (mi.app_metadata.magic() != BarrageUtil.FLATBUFFER_MAGIC) {
                        log.error().append("received invalid magic").endl();
                        mi.app_metadata = null;
                    }
                    break;
                case FLIGHT_DESCRIPTOR_TAG:
                    size = decoder.readRawVarint32();
                    final byte[] bytes = decoder.readRawBytes(size);
                    mi.descriptor = Flight.FlightDescriptor.parseFrom(bytes);
                    break;
                case BODY_TAG:
                    // at this point, we're in the body, we will read it and then break, the rest of the payload should
                    // be the body
                    size = decoder.readRawVarint32();
                    checkBodySize(size, streamLength, decoder.getTotalBytesRead());
                    mi.bodyLength = size;
                    mi.inputStream = new LittleEndianDataInputStream(
                            new BarrageProtoUtil.ObjectInputStreamAdapter(decoder, size));
                    // we do not actually remove the content from our stream; prevent reading the next tag via a labeled
                    // break
                    break decodeLoop;

                default:
                    log.info().append("Skipping tag: ").append(tag).endl();
                    decoder.skipField(tag);
            }
        }

        if (mi.header != null && mi.header.headerType() == MessageHeader.RecordBatch && mi.inputStream == null) {
            mi.inputStream =
                    new LittleEndianDataInputStream(new ByteArrayInputStream(ArrayTypeUtils.EMPTY_BYTE_ARRAY));
        }

        return mi;
    }
}
