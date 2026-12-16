//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.WireFormat;
import io.deephaven.chunk.ChunkType;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.chunk.InvalidWireDataException;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.apache.arrow.flight.impl.Flight;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.Rule;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.zip.DeflaterOutputStream;
import java.util.zip.InflaterInputStream;

import static io.deephaven.extensions.barrage.util.WireMessages.buffer;
import static io.deephaven.extensions.barrage.util.WireMessages.node;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Sends {@link ArrowToTableConverter} and {@link BarrageMessageReaderImpl} messages whose declared counts, lengths and
 * offsets the messages cannot satisfy, and checks that each message is rejected before anything sized by those
 * declarations is allocated.
 */
public class MalformedMessageTest {

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    private static final Schema INT_SCHEMA =
            new Schema(List.of(Field.nullable("x", new ArrowType.Int(32, true))));
    private static final Schema LONG_SCHEMA =
            new Schema(List.of(Field.nullable("x", new ArrowType.Int(64, true))));

    // region framing

    @Test
    public void bufferInfoIncludesPaddingBeforeTheNextBuffer() {
        final PrimitiveIterator.OfLong lengths = BarrageProtoUtil.extractBufferInfo(WireMessages.parseRecordBatch(
                WireMessages.recordBatchMetadata(1, new long[][] {node(1, 0)},
                        new long[][] {buffer(0, 4), buffer(8, 8)}, 16)),
                16);
        assertThat(lengths.nextLong()).isEqualTo(8);
        assertThat(lengths.nextLong()).isEqualTo(8);
        assertThat(lengths.hasNext()).isFalse();
    }

    @Test
    public void bufferInfoRejectsBufferPastTheBody() {
        assertThatThrownBy(() -> BarrageProtoUtil.extractBufferInfo(WireMessages.parseRecordBatch(
                WireMessages.recordBatchMetadata(1, new long[][] {node(1, 0)},
                        new long[][] {buffer(0, 8), buffer(8, 1 << 30)}, 16)),
                16))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("lies outside the 16-byte message body");
    }

    @Test
    public void bufferInfoRejectsNegativeOffsetsAndLengths() {
        assertThatThrownBy(() -> BarrageProtoUtil.extractBufferInfo(WireMessages.parseRecordBatch(
                WireMessages.recordBatchMetadata(1, new long[][] {node(1, 0)},
                        new long[][] {buffer(-8, 8)}, 16)),
                16))
                .isInstanceOf(InvalidWireDataException.class);
        assertThatThrownBy(() -> BarrageProtoUtil.extractBufferInfo(WireMessages.parseRecordBatch(
                WireMessages.recordBatchMetadata(1, new long[][] {node(1, 0)},
                        new long[][] {buffer(0, -8)}, 16)),
                16))
                .isInstanceOf(InvalidWireDataException.class);
    }

    @Test
    public void bufferInfoRejectsBuffersOutOfSequence() {
        // the readers consume the body from its first byte and see only lengths, so a buffer that starts anywhere but
        // where the previous one leaves off would be decoded from the wrong bytes
        assertThatThrownBy(() -> BarrageProtoUtil.extractBufferInfo(WireMessages.parseRecordBatch(
                WireMessages.recordBatchMetadata(1, new long[][] {node(1, 0)},
                        new long[][] {buffer(8, 0), buffer(8, 8)}, 16)),
                16))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("buffer 0 starts at offset 8");
        assertThatThrownBy(() -> BarrageProtoUtil.extractBufferInfo(WireMessages.parseRecordBatch(
                WireMessages.recordBatchMetadata(1, new long[][] {node(1, 0)},
                        new long[][] {buffer(0, 8), buffer(4, 8)}, 16)),
                16))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("buffer 1 starts at offset 4, before buffer 0 ends at offset 8");
    }

    @Test
    public void bodySizeMustFitTheStream() {
        BarrageProtoUtil.checkBodySize(16, 20, 4);
        // a stream that does not know its length cannot bound the body
        BarrageProtoUtil.checkBodySize(1 << 30, -1, 4);
        assertThatThrownBy(() -> BarrageProtoUtil.checkBodySize(17, 20, 4))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("only 16 remain");
        assertThatThrownBy(() -> BarrageProtoUtil.checkBodySize(-1, -1, 4))
                .isInstanceOf(InvalidWireDataException.class);
    }

    @Test
    public void compressedMessageBodySizeMustFitTheMessage() throws IOException {
        // a decompressing stream does not know its length, so the message must be read before its body size is checked
        final ByteArrayOutputStream message = new ByteArrayOutputStream();
        final CodedOutputStream out = CodedOutputStream.newInstance(message);
        out.writeTag(Flight.FlightData.DATA_BODY_FIELD_NUMBER, WireFormat.WIRETYPE_LENGTH_DELIMITED);
        out.writeUInt32NoTag(1 << 30);
        out.writeRawBytes(new byte[4]);
        out.flush();

        final ByteArrayOutputStream compressed = new ByteArrayOutputStream();
        try (final DeflaterOutputStream deflater = new DeflaterOutputStream(compressed)) {
            deflater.write(message.toByteArray());
        }
        final InputStream stream = new InflaterInputStream(new ByteArrayInputStream(compressed.toByteArray()));

        assertThatThrownBy(() -> BarrageProtoUtil.parseProtoMessage(stream))
                .isInstanceOf(InvalidWireDataException.class)
                .hasMessageContaining("body of 1073741824 bytes, but only 4 remain");
    }

    // endregion framing

    // region ArrowToTableConverter

    private static ArrowToTableConverter converterFor(final Schema schema) {
        final ArrowToTableConverter converter = new ArrowToTableConverter();
        converter.setSchema(WireMessages.ipc(WireMessages.schemaMetadata(schema), new byte[0]));
        return converter;
    }

    private static void assertInvalidArgument(final Runnable action, final String messagePart) {
        assertThatThrownBy(action::run)
                .isInstanceOf(StatusRuntimeException.class)
                .hasMessageContaining(messagePart)
                .satisfies(e -> assertThat(((StatusRuntimeException) e).getStatus().getCode())
                        .isEqualTo(Status.Code.INVALID_ARGUMENT));
    }

    @Test
    public void converterReadsColumnsAtTheirOwnLength() {
        // the record batch length declares a billion rows, but the column carries two; the record batch length must
        // not size the column's chunk
        final ArrowToTableConverter converter = converterFor(INT_SCHEMA);
        assertInvalidArgument(() -> converter.addRecordBatch(WireMessages.ipc(
                WireMessages.recordBatchMetadata(1 << 30, new long[][] {node(2, 0)},
                        new long[][] {buffer(0, 0), buffer(0, 8)}, 8),
                new byte[8])), "Inconsistent num records per column");
    }

    @Test
    public void converterRejectsBufferPastTheBody() {
        final ArrowToTableConverter converter = converterFor(INT_SCHEMA);
        assertInvalidArgument(() -> converter.addRecordBatch(WireMessages.ipc(
                WireMessages.recordBatchMetadata(1 << 28, new long[][] {node(1 << 28, 0)},
                        new long[][] {buffer(0, 0), buffer(0, 1L << 30)}, 8),
                new byte[8])), "lies outside the 8-byte message body");
    }

    @Test
    public void converterRejectsElementsThePayloadCannotHold() {
        final ArrowToTableConverter converter = converterFor(INT_SCHEMA);
        assertInvalidArgument(() -> converter.addRecordBatch(WireMessages.ipc(
                WireMessages.recordBatchMetadata(1 << 28, new long[][] {node(1 << 28, 0)},
                        new long[][] {buffer(0, 0), buffer(0, 8)}, 8),
                new byte[8])), "payload buffer holds 8 bytes");
    }

    @Test
    public void converterAcceptsAWellFormedBatch() {
        final ArrowToTableConverter converter = converterFor(INT_SCHEMA);
        final byte[] body = new byte[8];
        body[0] = 7;
        body[4] = 9;
        final BarrageProtoUtil.MessageInfo mi = ArrowToTableConverter.parseArrowIpcMessage(WireMessages.ipc(
                WireMessages.recordBatchMetadata(2, new long[][] {node(2, 0)},
                        new long[][] {buffer(0, 0), buffer(0, 8)}, 8),
                body));
        // decode without handing the message to the result table, which would hold it until an update cycle
        try (final BarrageMessage msg = converter.createBarrageMessage(mi, 1)) {
            assertThat(msg.length).isEqualTo(2);
            assertThat(msg.addColumnData[0].data.get(0).asIntChunk().get(0)).isEqualTo(7);
            assertThat(msg.addColumnData[0].data.get(0).asIntChunk().get(1)).isEqualTo(9);
        }
    }

    private static Schema decimalSchema(final int bitWidth, final int scale, final Class<?> type) {
        final Map<String, String> metadata = type == null
                ? Map.of()
                : Map.of(BarrageUtil.ATTR_DH_PREFIX + BarrageUtil.ATTR_TYPE_TAG, type.getCanonicalName());
        return new Schema(List.of(new Field("x",
                new FieldType(true, new ArrowType.Decimal(10, scale, bitWidth), null, metadata), null)));
    }

    @Test
    public void converterRejectsADecimalWidthArrowDoesNotSupport() {
        // Arrow rejects these widths as it converts the schema; the rejection must reach the peer as INVALID_ARGUMENT
        for (final int bitWidth : new int[] {0, -128, 40, 512}) {
            assertInvalidArgument(() -> converterFor(decimalSchema(bitWidth, 2, null)), "Invalid Arrow schema");
        }
    }

    @Test
    public void converterRejectsADecimalScaleTooLargeToReadAsABigInteger() {
        assertInvalidArgument(() -> converterFor(decimalSchema(128, 39, BigInteger.class)), "Decimal scale 39");
        assertInvalidArgument(() -> converterFor(decimalSchema(256, -77, BigInteger.class)), "Decimal scale -77");
        assertInvalidArgument(() -> converterFor(decimalSchema(128, Integer.MIN_VALUE, BigInteger.class)),
                "Decimal scale " + Integer.MIN_VALUE);
        // the widest scales a width allows are accepted
        converterFor(decimalSchema(128, -38, BigInteger.class));
        converterFor(decimalSchema(256, 76, BigInteger.class));
    }

    @Test
    public void converterReadsADecimalOfAnyScaleAsABigDecimal() {
        // a BigDecimal holds the unscaled value and the scale as they are, so no scale is too large
        assertThat(decodeDecimal(1, -39, BigDecimal.class)).isEqualTo(new BigDecimal("1E+39"));
        assertThat(decodeDecimal(7, Integer.MAX_VALUE, BigDecimal.class))
                .isEqualTo(BigDecimal.valueOf(7, Integer.MAX_VALUE));
        assertThat(decodeDecimal(7, Integer.MIN_VALUE, BigDecimal.class))
                .isEqualTo(BigDecimal.valueOf(7, Integer.MIN_VALUE));
    }

    /** Decodes one 128-bit decimal of {@code unscaled} at {@code scale}, read as {@code type}. */
    private static Object decodeDecimal(final long unscaled, final int scale, final Class<?> type) {
        final ArrowToTableConverter converter = converterFor(decimalSchema(128, scale, type));
        final ByteBuffer body = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN)
                .putLong(unscaled).putLong(unscaled < 0 ? -1 : 0);
        final BarrageProtoUtil.MessageInfo mi = ArrowToTableConverter.parseArrowIpcMessage(WireMessages.ipc(
                WireMessages.recordBatchMetadata(1, new long[][] {node(1, 0)},
                        new long[][] {buffer(0, 0), buffer(0, 16)}, 16),
                body.array()));
        try (final BarrageMessage msg = converter.createBarrageMessage(mi, 1)) {
            return msg.addColumnData[0].data.get(0).asObjectChunk().get(0);
        }
    }

    @Test
    public void converterScalesDecimalsReadAsBigIntegers() {
        assertThat(decodeDecimal(1234, 2, BigInteger.class)).isEqualTo(BigInteger.valueOf(12));
        assertThat(decodeDecimal(-1234, 2, BigInteger.class)).isEqualTo(BigInteger.valueOf(-12));
        // a negative scale multiplies the unscaled value
        assertThat(decodeDecimal(12, -2, BigInteger.class)).isEqualTo(BigInteger.valueOf(1200));
        assertThat(decodeDecimal(12, 0, BigInteger.class)).isEqualTo(BigInteger.valueOf(12));
        assertThat(decodeDecimal(1234, 2, BigDecimal.class)).isEqualTo(new BigDecimal("12.34"));
    }

    @Test
    public void converterRejectsAFixedSizeBinaryWidthThatIsNotPositive() {
        assertInvalidArgument(() -> converterFor(new Schema(List.of(Field.nullable("x",
                new ArrowType.FixedSizeBinary(-4))))), "byte width of -4");
        // every value of a zero-width column is the same empty array, which no bytes bound
        assertInvalidArgument(() -> converterFor(new Schema(List.of(Field.nullable("x",
                new ArrowType.FixedSizeBinary(0))))), "byte width of 0");
    }

    @Test
    public void converterRejectsAnEmptyFixedSizeList() {
        assertInvalidArgument(() -> converterFor(new Schema(List.of(new Field("x",
                FieldType.nullable(new ArrowType.FixedSizeList(0)),
                List.of(Field.nullable("item", new ArrowType.Int(32, true))))))), "list size of 0");
    }

    @Test
    public void converterRejectsADictionaryOfNullValues() {
        assertInvalidArgument(() -> converterFor(new Schema(List.of(new Field("x",
                new FieldType(true, ArrowType.Null.INSTANCE,
                        new DictionaryEncoding(1, false, new ArrowType.Int(32, true))),
                null)))), "has Null values");
    }

    @Test
    public void converterChecksTheColumnsAsListHeaderAgainstTheColumn() {
        final ArrowToTableConverter converter = new ArrowToTableConverter();
        converter.options = BarrageSubscriptionOptions.builder().columnsAsList(true).build();
        converter.setSchema(WireMessages.ipc(WireMessages.schemaMetadata(new Schema(List.of(new Field("x",
                FieldType.nullable(ArrowType.List.INSTANCE),
                List.of(Field.nullable("item", new ArrowType.Int(32, true))))))), new byte[0]));

        // the header's offsets run from 0 to 2^30, a billion rows, for a column of two; byte 7 is the high byte of
        // the little-endian end offset
        final byte[] body = new byte[16];
        body[7] = 0x40;
        assertInvalidArgument(() -> converter.addRecordBatch(WireMessages.ipc(
                WireMessages.recordBatchMetadata(1, new long[][] {node(1, 0), node(2, 0)},
                        new long[][] {buffer(0, 0), buffer(0, 8), buffer(8, 0), buffer(8, 8)}, 16),
                body)), "the header declares 1073741824 rows, but the column declares 2");
    }

    // endregion ArrowToTableConverter

    // region BarrageMessageReaderImpl

    private static final BarrageSubscriptionOptions OPTIONS = BarrageSubscriptionOptions.builder().build();

    private static BarrageMessage parse(final BarrageMessageReaderImpl reader, final InputStream stream) {
        return reader.safelyParseFrom(OPTIONS, new ChunkType[] {ChunkType.Long}, new Class<?>[] {long.class},
                new Class<?>[] {null}, stream);
    }

    private static BarrageMessageReaderImpl readerFor(final Schema schema) {
        final BarrageMessageReaderImpl reader = new BarrageMessageReaderImpl();
        assertThat(parse(reader, new WireMessages.KnownLengthStream(
                WireMessages.flightData(null, WireMessages.schemaMetadata(schema), -1, null)))).isNull();
        return reader;
    }

    @Test
    public void streamReaderDoesNotAllocateForRowsTheMetadataDeclares() {
        // the metadata declares two billion rows, but the batch brings two; the reader must wait for the rest
        // without allocating for them
        try (final BarrageMessageReaderImpl reader = readerFor(LONG_SCHEMA)) {
            final byte[] message = WireMessages.flightData(
                    WireMessages.updateMetadata(RowSetFactory.flat(Integer.MAX_VALUE - 16)),
                    WireMessages.recordBatchMetadata(2, new long[][] {node(2, 0)},
                            new long[][] {buffer(0, 0), buffer(0, 16)}, 16),
                    16, new byte[16]);
            assertThat(parse(reader, new WireMessages.KnownLengthStream(message))).isNull();
        }
    }

    @Test
    public void streamReaderCompletesAMessageSpreadOverBatches() {
        try (final BarrageMessageReaderImpl reader = readerFor(LONG_SCHEMA)) {
            final byte[] body = new byte[16];
            assertThat(parse(reader, new WireMessages.KnownLengthStream(WireMessages.flightData(
                    WireMessages.updateMetadata(RowSetFactory.flat(5)),
                    WireMessages.recordBatchMetadata(2, new long[][] {node(2, 0)},
                            new long[][] {buffer(0, 0), buffer(0, 16)}, 16),
                    16, body)))).isNull();
            final byte[] rest = new byte[24];
            rest[0] = 3;
            rest[8] = 4;
            rest[16] = 5;
            try (final BarrageMessage msg = parse(reader, new WireMessages.KnownLengthStream(WireMessages.flightData(
                    null,
                    WireMessages.recordBatchMetadata(3, new long[][] {node(3, 0)},
                            new long[][] {buffer(0, 0), buffer(0, 24)}, 24),
                    24, rest)))) {
                assertThat(msg).isNotNull();
                final long[] values = msg.addColumnData[0].data.stream()
                        .flatMapToLong(chunk -> java.util.stream.IntStream.range(0, chunk.size())
                                .mapToLong(ii -> chunk.asLongChunk().get(ii)))
                        .toArray();
                assertThat(values).containsExactly(0, 0, 3, 4, 5);
            }
        }
    }

    @Test
    public void streamReaderRejectsABodyLargerThanTheStream() {
        try (final BarrageMessageReaderImpl reader = readerFor(LONG_SCHEMA)) {
            final byte[] message = WireMessages.flightData(
                    WireMessages.updateMetadata(RowSetFactory.flat(2)),
                    WireMessages.recordBatchMetadata(2, new long[][] {node(2, 0)},
                            new long[][] {buffer(0, 0), buffer(0, 1 << 20)}, 1 << 20),
                    1 << 20, new byte[16]);
            assertThatThrownBy(() -> parse(reader, new WireMessages.KnownLengthStream(message)))
                    .isInstanceOf(GrpcMarshallingException.class)
                    .hasRootCauseInstanceOf(InvalidWireDataException.class)
                    .rootCause().hasMessageContaining("declares a body of 1048576 bytes");
        }
    }

    // endregion BarrageMessageReaderImpl
}
