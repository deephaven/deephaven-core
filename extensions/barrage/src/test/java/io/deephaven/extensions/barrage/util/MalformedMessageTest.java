//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import com.google.flatbuffers.FlatBufferBuilder;
import com.google.protobuf.CodedOutputStream;
import com.google.protobuf.WireFormat;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.ObjectChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.chunk.InvalidWireDataException;
import io.deephaven.extensions.barrage.table.BarrageAppendOnlyTable;
import io.deephaven.extensions.barrage.table.BarrageTable;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.apache.arrow.flatbuf.Endianness;
import org.apache.arrow.flatbuf.KeyValue;
import org.apache.arrow.flatbuf.Message;
import org.apache.arrow.flatbuf.MessageHeader;
import org.apache.arrow.flatbuf.MetadataVersion;
import org.apache.arrow.flatbuf.Type;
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
import java.util.function.ToIntFunction;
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

    /** A column of Null values that a dictionary encodes, with dictionary indices of {@code indexBits} bits. */
    private static Schema nullDictionarySchema(final int indexBits) {
        return new Schema(List.of(new Field("x",
                new FieldType(true, ArrowType.Null.INSTANCE,
                        new DictionaryEncoding(1, false, new ArrowType.Int(indexBits, true))),
                null)));
    }

    /** The metadata of a dictionary batch that declares {@code numValues} values of the Null type, without buffers. */
    private static byte[] nullDictionaryBatchMetadata(final int numValues, final boolean isDelta) {
        return WireMessages.dictionaryBatchMetadata(
                1, isDelta, numValues, new long[][] {node(numValues, numValues)}, new long[0][], 0);
    }

    private static ByteBuffer nullDictionaryBatch(final int numValues, final boolean isDelta) {
        return WireMessages.ipc(nullDictionaryBatchMetadata(numValues, isDelta), new byte[0]);
    }

    /**
     * The body of a record batch of one column of dictionary indices of {@code indexBits} bits: eight bytes of
     * validity, then the indices. A {@code null} index is a null row.
     */
    private static byte[] indexColumnBody(final int indexBits, final Long... indices) {
        final int width = indexBits / Byte.SIZE;
        final ByteBuffer body = ByteBuffer.allocate(Long.BYTES + ((indices.length * width + 7) & ~7))
                .order(ByteOrder.LITTLE_ENDIAN);
        long validity = 0;
        for (int ii = 0; ii < indices.length; ++ii) {
            if (indices[ii] == null) {
                continue;
            }
            validity |= 1L << ii;
            final int position = Long.BYTES + ii * width;
            switch (width) {
                case 1 -> body.put(position, (byte) (long) indices[ii]);
                case 2 -> body.putShort(position, (short) (long) indices[ii]);
                case 4 -> body.putInt(position, (int) (long) indices[ii]);
                default -> body.putLong(position, indices[ii]);
            }
        }
        body.putLong(0, validity);
        return body.array();
    }

    /** The metadata of the record batch whose body is {@code body}, from {@link #indexColumnBody}. */
    private static byte[] indexColumnMetadata(final int numRows, final byte[] body) {
        return WireMessages.recordBatchMetadata(numRows, new long[][] {node(numRows, 0)},
                new long[][] {buffer(0, Long.BYTES), buffer(Long.BYTES, body.length - Long.BYTES)}, body.length);
    }

    private static BarrageMessage decodeIndices(
            final ArrowToTableConverter converter,
            final int indexBits,
            final Long... indices) {
        final byte[] body = indexColumnBody(indexBits, indices);
        return converter.createBarrageMessage(ArrowToTableConverter.parseArrowIpcMessage(
                WireMessages.ipc(indexColumnMetadata(indices.length, body), body)), 1);
    }

    private static void assertDecodesNulls(final BarrageMessage msg, final int numRows) {
        assertThat(msg.length).isEqualTo(numRows);
        assertThat(msg.addColumnData[0].data).hasSize(1);
        final ObjectChunk<Object, Values> values = msg.addColumnData[0].data.get(0).asObjectChunk();
        assertThat(values.size()).isEqualTo(numRows);
        for (int ii = 0; ii < numRows; ++ii) {
            assertThat(values.get(ii)).isNull();
        }
    }

    @Test
    public void converterDecodesADictionaryOfNullValuesAsNulls() {
        // pandas makes this column of a categorical column whose values are all missing: the dictionary holds no
        // values, of the Null type, and the index of every row is null
        final ArrowToTableConverter converter = converterFor(nullDictionarySchema(8));
        converter.addRecordBatch(nullDictionaryBatch(0, false));
        try (final BarrageMessage msg = decodeIndices(converter, 8, null, null, null)) {
            assertDecodesNulls(msg, 3);
        }
    }

    @Test(timeout = 30_000)
    public void converterKeepsOnlyTheCountOfADictionaryOfNullValues() {
        // no bytes back the two billion values that the dictionary batch declares: decoding the values would allocate
        // a chunk of two billion nulls, which the test JVM's heap cannot hold
        final ArrowToTableConverter converter = converterFor(nullDictionarySchema(32));
        converter.addRecordBatch(nullDictionaryBatch(Integer.MAX_VALUE, false));
        try (final BarrageMessage msg = decodeIndices(converter, 32, 0L, null, Integer.MAX_VALUE - 1L)) {
            assertDecodesNulls(msg, 3);
        }
        // a delta batch may not grow the dictionary past the largest index
        assertInvalidArgument(() -> converter.addRecordBatch(nullDictionaryBatch(1, true)),
                "dictionary would grow past the limit");
    }

    @Test
    public void converterChecksIndicesAgainstTheCountOfADictionaryOfNullValues() {
        for (final int indexBits : new int[] {8, 16, 32, 64}) {
            final ArrowToTableConverter converter = converterFor(nullDictionarySchema(indexBits));
            converter.addRecordBatch(nullDictionaryBatch(2, false));
            try (final BarrageMessage msg = decodeIndices(converter, indexBits, 1L, null, 0L)) {
                assertDecodesNulls(msg, 3);
            }
            assertInvalidArgument(() -> decodeIndices(converter, indexBits, 0L, 2L).close(),
                    "row 1 refers to dictionary index 2, but the dictionary has 2 values");
            assertInvalidArgument(() -> decodeIndices(converter, indexBits, -1L).close(),
                    "row 0 refers to dictionary index -1, but the dictionary has 2 values");

            // a delta batch appends values, and any other batch replaces the values
            converter.addRecordBatch(nullDictionaryBatch(1, true));
            try (final BarrageMessage msg = decodeIndices(converter, indexBits, 2L)) {
                assertDecodesNulls(msg, 1);
            }
            converter.addRecordBatch(nullDictionaryBatch(1, false));
            assertInvalidArgument(() -> decodeIndices(converter, indexBits, 1L).close(),
                    "row 0 refers to dictionary index 1, but the dictionary has 1 values");
        }
    }

    private static final Schema NULL_SCHEMA = new Schema(List.of(Field.nullable("n", ArrowType.Null.INSTANCE)));

    @Test
    public void converterDoesNotDecodeANullColumn() {
        // two billion rows of a Null column, which has no buffers: decoding them would allocate a chunk of two billion
        // nulls, which the test JVM's heap cannot hold
        final int numRows = Integer.MAX_VALUE - 8;
        final ArrowToTableConverter converter = converterFor(NULL_SCHEMA);
        final BarrageProtoUtil.MessageInfo mi = ArrowToTableConverter.parseArrowIpcMessage(WireMessages.ipc(
                WireMessages.recordBatchMetadata(numRows, new long[][] {node(numRows, numRows)}, new long[0][], 0),
                new byte[0]));
        try (final BarrageMessage msg = converter.createBarrageMessage(mi, 1)) {
            assertThat(msg.length).isEqualTo(numRows);
            assertThat(msg.addColumnData[0].data).isEmpty();
        }
    }

    /** A schema without columns whose metadata declares the table attribute {@code attribute} to be true. */
    private static Schema columnlessSchemaWithAttribute(final String attribute) {
        return new Schema(List.of(), Map.of(
                BarrageUtil.ATTR_DH_PREFIX + "attribute." + attribute, "true",
                BarrageUtil.ATTR_DH_PREFIX + "attribute_type." + attribute, Boolean.class.getCanonicalName()));
    }

    /**
     * Sends {@code converter} two record batches that each declare the most rows a record batch can, and checks that
     * the result table holds every row. No bytes back the rows, so the result table must hold nothing for a row: at the
     * 8 bytes for each row of the cheapest row redirection, the test JVM's heap could not hold the four billion rows.
     */
    private static void assertHoldsNothingForDeclaredRows(final ArrowToTableConverter converter, final long[][] nodes)
            throws InterruptedException {
        for (int ii = 0; ii < 2; ++ii) {
            converter.addRecordBatch(WireMessages.ipc(
                    WireMessages.recordBatchMetadata(Integer.MAX_VALUE, nodes, new long[0][], 0), new byte[0]));
        }
        converter.onCompleted();
        final BarrageTable table = converter.getResultTable();
        assertThat(table).isInstanceOf(BarrageAppendOnlyTable.class);
        assertThat(table.size()).isEqualTo(2L * Integer.MAX_VALUE);
        assertThat(table.isFlat()).isTrue();
    }

    @Test(timeout = 30_000)
    public void converterHoldsNothingForTheRowsOfABatchWithoutColumns() throws InterruptedException {
        // a table of rows without columns is a valid upload; nothing in such a record batch bounds the row count
        assertHoldsNothingForDeclaredRows(converterFor(new Schema(List.of())), new long[0][]);
    }

    @Test(timeout = 30_000)
    public void converterHoldsNothingForTheRowsOfANullColumn() throws InterruptedException {
        assertHoldsNothingForDeclaredRows(converterFor(NULL_SCHEMA),
                new long[][] {node(Integer.MAX_VALUE, Integer.MAX_VALUE)});
    }

    @Test(timeout = 30_000)
    public void converterKeepsNoRowRedirectionWhateverAttributesTheSchemaDeclares() throws InterruptedException {
        // each of these attributes selects a row redirection for a table that mirrors an upstream table; the sender
        // of an upload controls the schema, so neither attribute may make an upload's rows cost anything
        for (final String attribute : List.of(Table.APPEND_ONLY_TABLE_ATTRIBUTE, BarrageUtil.TABLE_ATTRIBUTE_IS_FLAT)) {
            assertHoldsNothingForDeclaredRows(converterFor(columnlessSchemaWithAttribute(attribute)), new long[0][]);
        }
    }

    @Test
    public void converterReadsAListOfNullsAtTheLengthItsOffsetsUse() {
        // the child declares a billion nulls, which no buffer bounds, but the one row's offsets use none of them
        final ArrowToTableConverter converter = converterFor(new Schema(List.of(new Field("x",
                FieldType.nullable(ArrowType.List.INSTANCE),
                List.of(Field.nullable("item", ArrowType.Null.INSTANCE))))));
        final BarrageProtoUtil.MessageInfo mi = ArrowToTableConverter.parseArrowIpcMessage(WireMessages.ipc(
                WireMessages.recordBatchMetadata(1, new long[][] {node(1, 0), node(1 << 30, 1 << 30)},
                        new long[][] {buffer(0, 0), buffer(0, 8)}, 8),
                new byte[8]));
        try (final BarrageMessage msg = converter.createBarrageMessage(mi, 1)) {
            assertThat(msg.length).isEqualTo(1);
            assertThat((Object[]) msg.addColumnData[0].data.get(0).asObjectChunk().get(0)).isEmpty();
        }
    }

    @Test
    public void converterRejectsAFixedSizeListOfNulls() {
        assertInvalidArgument(() -> converterFor(new Schema(List.of(new Field("x",
                FieldType.nullable(new ArrowType.FixedSizeList(2)),
                List.of(Field.nullable("item", ArrowType.Null.INSTANCE)))))), "Fixed-size list of Null elements");
    }

    /** A fixed-size list of two Null elements that a dictionary encodes, with dictionary indices of 8 bits. */
    private static Schema fixedSizeListOfNullDictionarySchema() {
        return new Schema(List.of(new Field("x",
                FieldType.nullable(new ArrowType.FixedSizeList(2)),
                List.of(nullDictionarySchema(8).getFields().get(0)))));
    }

    @Test
    public void converterReadsAFixedSizeListOfADictionaryOfNullValues() {
        // unlike Null elements, dictionary-encoded Null elements have an index buffer, which bounds the rows
        final ArrowToTableConverter converter = converterFor(fixedSizeListOfNullDictionarySchema());
        converter.addRecordBatch(nullDictionaryBatch(1, false));
        // two rows of two elements each: the list's validity is absent, then the elements' validity and indices
        final byte[] body = indexColumnBody(8, 0L, null, null, 0L);
        final BarrageProtoUtil.MessageInfo mi = ArrowToTableConverter.parseArrowIpcMessage(WireMessages.ipc(
                WireMessages.recordBatchMetadata(2, new long[][] {node(2, 0), node(4, 2)},
                        new long[][] {buffer(0, 0), buffer(0, Long.BYTES),
                                buffer(Long.BYTES, body.length - Long.BYTES)},
                        body.length),
                body));
        try (final BarrageMessage msg = converter.createBarrageMessage(mi, 1)) {
            assertThat(msg.length).isEqualTo(2);
            final ObjectChunk<Object[], Values> rows = msg.addColumnData[0].data.get(0).asObjectChunk();
            assertThat(rows.size()).isEqualTo(2);
            assertThat(rows.get(0)).containsExactly(null, null);
            assertThat(rows.get(1)).containsExactly(null, null);
        }
    }

    @Test
    public void converterChecksAFixedSizeListOfADictionaryOfNullValuesAgainstItsIndices() {
        // a billion rows, with no indices to back the rows' elements
        final ArrowToTableConverter converter = converterFor(fixedSizeListOfNullDictionarySchema());
        converter.addRecordBatch(nullDictionaryBatch(1, false));
        assertInvalidArgument(() -> converter.addRecordBatch(WireMessages.ipc(
                WireMessages.recordBatchMetadata(1 << 30, new long[][] {node(1 << 30, 0), node(0, 0)},
                        new long[][] {buffer(0, 0), buffer(0, 0), buffer(0, 0)}, 0),
                new byte[0])), "fixed-size list of");
        // the indices that the elements' field node declares need the bytes of the index buffer
        assertInvalidArgument(() -> converter.addRecordBatch(WireMessages.ipc(
                WireMessages.recordBatchMetadata(1 << 28, new long[][] {node(1 << 28, 0), node(1 << 29, 0)},
                        new long[][] {buffer(0, 0), buffer(0, 0), buffer(0, 8)}, 8),
                new byte[8])), "payload buffer holds 8 bytes");
    }

    @Test
    public void converterRejectsAMapWithNullKeys() {
        assertInvalidArgument(() -> converterFor(new Schema(List.of(new Field("m",
                FieldType.nullable(new ArrowType.Map(false)),
                List.of(new Field("entries", FieldType.notNullable(ArrowType.Struct.INSTANCE), List.of(
                        Field.nullable("key", ArrowType.Null.INSTANCE),
                        Field.nullable("value", new ArrowType.Int(32, true))))))))),
                "Map with Null keys");
    }

    private static Schema runEndEncodedSchema(final Field runEnds, final Field values) {
        return new Schema(List.of(new Field("r", FieldType.nullable(new ArrowType.RunEndEncoded()),
                List.of(runEnds, values))));
    }

    @Test
    public void converterRejectsRunEndsThatAreNotIntegers() {
        // run ends of the Null type have no buffers to bound the run count
        assertInvalidArgument(() -> converterFor(runEndEncodedSchema(
                Field.nullable("run_ends", ArrowType.Null.INSTANCE),
                Field.nullable("values", new ArrowType.Int(32, true)))),
                "run ends must be 16, 32 or 64 bit integers");
    }

    @Test
    public void converterChecksRunEndEncodedNullValuesAgainstTheRunCount() {
        // one run, whose Null values child declares two billion values that no buffer bounds; a chunk of two billion
        // nulls would exhaust the test JVM's heap
        final int numValues = Integer.MAX_VALUE - 8;
        final ArrowToTableConverter converter = converterFor(runEndEncodedSchema(
                Field.notNullable("run_ends", new ArrowType.Int(32, true)),
                Field.nullable("values", ArrowType.Null.INSTANCE)));
        final byte[] body = new byte[8];
        body[0] = 1;
        assertInvalidArgument(() -> converter.addRecordBatch(WireMessages.ipc(
                WireMessages.recordBatchMetadata(1,
                        new long[][] {node(1, 0), node(1, 0), node(numValues, numValues)},
                        new long[][] {buffer(0, 0), buffer(0, 8)}, 8),
                body)), "1 run ends but " + numValues + " run values");
    }

    @Test
    public void converterChecksAFixedSizeListAgainstItsChildBeforeStoringValidity() {
        // a billion rows of one int each, with an empty child and no validity buffer
        final ArrowToTableConverter converter = converterFor(new Schema(List.of(new Field("x",
                FieldType.nullable(new ArrowType.FixedSizeList(1)),
                List.of(Field.nullable("item", new ArrowType.Int(32, true)))))));
        assertInvalidArgument(() -> converter.addRecordBatch(WireMessages.ipc(
                WireMessages.recordBatchMetadata(1 << 30, new long[][] {node(1 << 30, 0), node(0, 0)},
                        new long[][] {buffer(0, 0), buffer(0, 0), buffer(0, 0)}, 0),
                new byte[0])), "fixed-size list of");
    }

    @Test
    public void converterChecksTheLengthOfANullColumn() {
        final ArrowToTableConverter converter = converterFor(NULL_SCHEMA);
        assertInvalidArgument(() -> converter.addRecordBatch(WireMessages.ipc(
                WireMessages.recordBatchMetadata(6, new long[][] {node(5, 5)}, new long[0][], 0),
                new byte[0])), "Inconsistent num records per column: 6 != 5");
    }

    /** A schema of one column whose lists nest {@code depth} levels deep. */
    private static Schema nestedListSchema(final int depth) {
        Field field = Field.nullable("x", new ArrowType.Int(32, true));
        for (int level = 0; level < depth; ++level) {
            field = new Field("x", FieldType.nullable(ArrowType.List.INSTANCE), List.of(field));
        }
        return new Schema(List.of(field));
    }

    @Test
    public void converterRejectsASchemaThatNestsTooDeeply() {
        // 64 lists around an int nest 65 levels
        assertInvalidArgument(() -> converterFor(nestedListSchema(BarrageUtil.MAX_SCHEMA_NESTING_DEPTH)),
                "fields nest more than " + BarrageUtil.MAX_SCHEMA_NESTING_DEPTH + " levels deep");
        converterFor(nestedListSchema(3));
    }

    /**
     * A schema message whose one column is {@code depth} levels of structs around an int, where each struct's two
     * children are the same flatbuffer table, so that the schema's tree has 2^depth leaves but its bytes hold one table
     * per level. The int leaf carries one metadata value of {@code leafMetadataBytes} bytes.
     */
    private static byte[] sharedChildrenSchemaMetadata(final int depth, final int leafMetadataBytes) {
        return sharedChildrenSchemaMetadata(depth, builder -> {
            final int intType = org.apache.arrow.flatbuf.Int.createInt(builder, 32, true);
            int leafMetadata = 0;
            if (leafMetadataBytes > 0) {
                final int keyValue = KeyValue.createKeyValue(builder, builder.createString("k"),
                        builder.createString("v".repeat(leafMetadataBytes)));
                leafMetadata =
                        org.apache.arrow.flatbuf.Field.createCustomMetadataVector(builder, new int[] {keyValue});
            }
            return org.apache.arrow.flatbuf.Field.createField(builder, builder.createString("i"), true, Type.Int,
                    intType, 0, 0, leafMetadata);
        });
    }

    /** As {@link #sharedChildrenSchemaMetadata(int, int)}, around the leaf field that {@code leaf} builds. */
    private static byte[] sharedChildrenSchemaMetadata(final int depth, final ToIntFunction<FlatBufferBuilder> leaf) {
        final FlatBufferBuilder builder = new FlatBufferBuilder();
        int child = leaf.applyAsInt(builder);
        for (int level = 0; level < depth; ++level) {
            final int children =
                    org.apache.arrow.flatbuf.Field.createChildrenVector(builder, new int[] {child, child});
            org.apache.arrow.flatbuf.Struct_.startStruct_(builder);
            final int structType = org.apache.arrow.flatbuf.Struct_.endStruct_(builder);
            child = org.apache.arrow.flatbuf.Field.createField(builder, builder.createString("s"), true,
                    Type.Struct_, structType, 0, children, 0);
        }
        final int fields = org.apache.arrow.flatbuf.Schema.createFieldsVector(builder, new int[] {child});
        final int schema =
                org.apache.arrow.flatbuf.Schema.createSchema(builder, Endianness.Little, fields, 0, 0);
        builder.finish(Message.createMessage(builder, MetadataVersion.V5, MessageHeader.Schema, schema, 0, 0));
        return builder.sizedByteArray();
    }

    @Test(timeout = 30_000)
    public void converterRejectsASchemaWhoseFieldsShareChildren() {
        // converting this schema would visit 2^40 fields
        final ArrowToTableConverter converter = new ArrowToTableConverter();
        assertInvalidArgument(
                () -> converter.setSchema(WireMessages.ipc(sharedChildrenSchemaMetadata(40, 0), new byte[0])),
                "do not form a tree");
    }

    @Test(timeout = 30_000)
    public void converterRejectsASchemaWhoseSharedFieldsRepeatLargeMetadata() {
        // 2^10 fields is fewer than the schema's bytes hold, but converting this schema would copy the leaf's 64 KiB
        // of metadata 2^10 times
        final ArrowToTableConverter converter = new ArrowToTableConverter();
        assertInvalidArgument(
                () -> converter.setSchema(WireMessages.ipc(sharedChildrenSchemaMetadata(10, 1 << 16), new byte[0])),
                "do not form a tree");
    }

    @Test(timeout = 30_000)
    public void converterRejectsASchemaWhoseMetadataSharesAValue() {
        // 2^10 schema metadata entries share one 64 KiB value string; converting the schema would copy the value
        // 2^10 times
        final FlatBufferBuilder builder = new FlatBufferBuilder();
        final int value = builder.createString("v".repeat(1 << 16));
        final int[] keyValues = new int[1 << 10];
        for (int ii = 0; ii < keyValues.length; ++ii) {
            keyValues[ii] = KeyValue.createKeyValue(builder, builder.createString("k" + ii), value);
        }
        final int metadata = org.apache.arrow.flatbuf.Schema.createCustomMetadataVector(builder, keyValues);
        final int fields = org.apache.arrow.flatbuf.Schema.createFieldsVector(builder, new int[0]);
        final int schema =
                org.apache.arrow.flatbuf.Schema.createSchema(builder, Endianness.Little, fields, metadata, 0);
        builder.finish(Message.createMessage(builder, MetadataVersion.V5, MessageHeader.Schema, schema, 0, 0));
        final ArrowToTableConverter converter = new ArrowToTableConverter();
        assertInvalidArgument(
                () -> converter.setSchema(WireMessages.ipc(builder.sizedByteArray(), new byte[0])),
                "do not form a tree");
    }

    /** The marker that {@link #negativeUnionTypeIdsLeaf} stores as the union's one type id, to find its length. */
    private static final int TYPE_ID_MARKER = 0x5A5A5A5A;

    private static int negativeUnionTypeIdsLeaf(final FlatBufferBuilder builder) {
        final int typeIds =
                org.apache.arrow.flatbuf.Union.createTypeIdsVector(builder, new int[] {TYPE_ID_MARKER});
        final int unionType =
                org.apache.arrow.flatbuf.Union.createUnion(builder, org.apache.arrow.flatbuf.UnionMode.Sparse, typeIds);
        return org.apache.arrow.flatbuf.Field.createField(builder, builder.createString("u"), true, Type.Union,
                unionType, 0, 0, 0);
    }

    @Test(timeout = 30_000)
    public void converterRejectsAUnionWithANegativeTypeIdCount() {
        // a negative count must not credit the byte budget, which would let shared children visit exponentially many
        // fields
        final byte[] metadata = sharedChildrenSchemaMetadata(40, MalformedMessageTest::negativeUnionTypeIdsLeaf);
        final ByteBuffer buffer = ByteBuffer.wrap(metadata).order(ByteOrder.LITTLE_ENDIAN);
        int patched = 0;
        for (int ii = 0; ii + 8 <= metadata.length; ii += 4) {
            if (buffer.getInt(ii) == 1 && buffer.getInt(ii + 4) == TYPE_ID_MARKER) {
                buffer.putInt(ii, -1024);
                ++patched;
            }
        }
        assertThat(patched).isEqualTo(1);
        final ArrowToTableConverter converter = new ArrowToTableConverter();
        assertInvalidArgument(() -> converter.setSchema(WireMessages.ipc(metadata, new byte[0])),
                "declares -1024 union type ids");
    }

    @Test
    public void converterRejectsANegativeFieldCount() {
        final FlatBufferBuilder builder = new FlatBufferBuilder();
        final int intType = org.apache.arrow.flatbuf.Int.createInt(builder, 32, true);
        final int field = org.apache.arrow.flatbuf.Field.createField(builder, builder.createString("i"), true,
                Type.Int, intType, 0, 0, 0);
        final int fields = org.apache.arrow.flatbuf.Schema.createFieldsVector(builder, new int[] {field});
        final int schema = org.apache.arrow.flatbuf.Schema.createSchema(builder, Endianness.Little, fields, 0, 0);
        builder.finish(Message.createMessage(builder, MetadataVersion.V5, MessageHeader.Schema, schema, 0, 0));
        final byte[] metadata = builder.sizedByteArray();
        // a builder's offsets count back from the end of the buffer; the vector starts with its length
        final ByteBuffer buffer = ByteBuffer.wrap(metadata).order(ByteOrder.LITTLE_ENDIAN);
        assertThat(buffer.getInt(metadata.length - fields)).isEqualTo(1);
        buffer.putInt(metadata.length - fields, -5);

        assertInvalidArgument(() -> new ArrowToTableConverter().setSchema(WireMessages.ipc(metadata, new byte[0])),
                "declares -5 fields");
        try (final BarrageMessageReaderImpl reader = new BarrageMessageReaderImpl()) {
            assertThatThrownBy(() -> parse(reader,
                    new WireMessages.KnownLengthStream(WireMessages.flightData(null, metadata, -1, null))))
                    .isInstanceOf(GrpcMarshallingException.class)
                    .rootCause().hasMessageContaining("declares -5 fields");
        }
    }

    @Test
    public void converterRejectsAFieldWithoutItsTypeTable() {
        for (final byte typeType : new byte[] {Type.Timestamp, Type.Union, Type.Int}) {
            final FlatBufferBuilder builder = new FlatBufferBuilder();
            // the field names its type but omits the type's table
            final int field = org.apache.arrow.flatbuf.Field.createField(builder, builder.createString("t"), true,
                    typeType, 0, 0, 0, 0);
            final int fields = org.apache.arrow.flatbuf.Schema.createFieldsVector(builder, new int[] {field});
            final int schema =
                    org.apache.arrow.flatbuf.Schema.createSchema(builder, Endianness.Little, fields, 0, 0);
            builder.finish(Message.createMessage(builder, MetadataVersion.V5, MessageHeader.Schema, schema, 0, 0));
            assertInvalidArgument(() -> new ArrowToTableConverter().setSchema(
                    WireMessages.ipc(builder.sizedByteArray(), new byte[0])), "has no type table");
        }
    }

    /** Returns an action that decodes one row of a schema-typed binary column, whose value is {@code value}. */
    private static Runnable decodeSchemaValue(final byte[] value) {
        final ArrowToTableConverter converter = converterFor(new Schema(List.of(new Field("s",
                new FieldType(true, ArrowType.Binary.INSTANCE, null,
                        Map.of(BarrageUtil.ATTR_DH_PREFIX + BarrageUtil.ATTR_TYPE_TAG, Schema.class.getName())),
                null))));
        final int dataLength = (value.length + 7) & ~7;
        final ByteBuffer body = ByteBuffer.allocate(8 + dataLength).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(0).putInt(value.length).put(value);
        final BarrageProtoUtil.MessageInfo mi = ArrowToTableConverter.parseArrowIpcMessage(WireMessages.ipc(
                WireMessages.recordBatchMetadata(1, new long[][] {node(1, 0)},
                        new long[][] {buffer(0, 0), buffer(0, 8), buffer(8, dataLength)}, 8 + dataLength),
                body.array()));
        return () -> converter.createBarrageMessage(mi, 1).close();
    }

    /** An encapsulated IPC message: a continuation marker, the padded length, then the flatbuffer. */
    private static byte[] encapsulated(final byte[] flatbuffer) {
        final int paddedLength = (flatbuffer.length + 7) & ~7;
        return ByteBuffer.allocate(8 + paddedLength).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(-1).putInt(paddedLength).put(flatbuffer).array();
    }

    @Test(timeout = 30_000)
    public void converterRejectsASchemaValueWhoseFieldsShareChildren() {
        // a schema-typed binary column's value is itself a schema, which Arrow converts as the column is read
        assertInvalidArgument(decodeSchemaValue(encapsulated(sharedChildrenSchemaMetadata(40, 0))),
                "do not form a tree");
    }

    @Test
    public void converterRejectsASchemaValueThatDeclaresMoreMetadataThanItHolds() {
        // eight bytes that declare two gigabytes of metadata must not allocate two gigabytes
        final byte[] value = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(-1).putInt(0x7ffffff8).array();
        assertInvalidArgument(decodeSchemaValue(value), "a schema value is not a serialized schema");
    }

    @Test
    public void converterRejectsASchemaValueWhoseMetadataIsTooShortForAFlatbuffer() {
        // the continuation marker and a metadata length of one, then the one byte: too short for a flatbuffer's root
        final byte[] value = ByteBuffer.allocate(9).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(-1).putInt(1).put((byte) 0).array();
        assertInvalidArgument(decodeSchemaValue(value), "is not a flatbuffer message");
    }

    @Test
    public void converterRejectsASchemaValueThatIsNotASchemaMessage() {
        // a metadata length of zero after the continuation marker, and a negative metadata length without the marker
        assertInvalidArgument(decodeSchemaValue(ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(-1).putInt(0).array()), "the message declares 0 bytes of metadata");
        assertInvalidArgument(decodeSchemaValue(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(-8).array()), "the message declares -8 bytes of metadata");
        // a record batch message where a schema message belongs
        assertInvalidArgument(
                decodeSchemaValue(encapsulated(WireMessages.recordBatchMetadata(0, new long[0][], new long[0][], 0))),
                "the message header type is " + MessageHeader.RecordBatch);
        // a schema message whose flatbuffer omits the schema header
        assertInvalidArgument(decodeSchemaValue(encapsulated(messageWithoutItsHeader(MessageHeader.Schema))),
                "The schema message has no schema header");
    }

    /** A message of {@code headerType} whose header is missing. */
    private static byte[] messageWithoutItsHeader(final byte headerType) {
        final FlatBufferBuilder builder = new FlatBufferBuilder();
        builder.finish(Message.createMessage(builder, MetadataVersion.V5, headerType, 0, 0, 0));
        return builder.sizedByteArray();
    }

    @Test
    public void converterRejectsMessagesWithoutTheirHeaders() {
        assertInvalidArgument(() -> new ArrowToTableConverter().setSchema(
                WireMessages.ipc(messageWithoutItsHeader(MessageHeader.Schema), new byte[0])),
                "the message has no schema header");
        assertInvalidArgument(() -> converterFor(INT_SCHEMA).addRecordBatch(
                WireMessages.ipc(messageWithoutItsHeader(MessageHeader.RecordBatch), new byte[0])),
                "the message has no record batch header");
        assertInvalidArgument(() -> converterFor(INT_SCHEMA).addRecordBatch(
                WireMessages.ipc(messageWithoutItsHeader(MessageHeader.DictionaryBatch), new byte[0])),
                "the message has no dictionary batch header");
    }

    @Test
    public void converterRejectsASchemaValueOfATypeArrowDoesNotSupport() {
        assertInvalidArgument(
                decodeSchemaValue(encapsulated(WireMessages.schemaMetadata(decimalSchema(40, 2, null)))),
                "Invalid Arrow schema");
    }

    @Test
    public void converterRejectsATimestampOfAnUnknownUnit() {
        final FlatBufferBuilder builder = new FlatBufferBuilder();
        final int timestamp = org.apache.arrow.flatbuf.Timestamp.createTimestamp(builder, (short) -1, 0);
        final int field = org.apache.arrow.flatbuf.Field.createField(builder, builder.createString("t"), true,
                Type.Timestamp, timestamp, 0, 0, 0);
        final int fields = org.apache.arrow.flatbuf.Schema.createFieldsVector(builder, new int[] {field});
        final int schema = org.apache.arrow.flatbuf.Schema.createSchema(builder, Endianness.Little, fields, 0, 0);
        builder.finish(Message.createMessage(builder, MetadataVersion.V5, MessageHeader.Schema, schema, 0, 0));
        assertInvalidArgument(() -> new ArrowToTableConverter().setSchema(
                WireMessages.ipc(builder.sizedByteArray(), new byte[0])), "Invalid Arrow schema");
    }

    @Test
    public void converterAcceptsAFieldWithLargeMetadata() {
        // a field of a tree holds its metadata in bytes of its own, however large the metadata is
        converterFor(new Schema(List.of(new Field("x", new FieldType(true, new ArrowType.Int(32, true), null,
                Map.of("k", "v".repeat(1 << 20))), null))));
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

    /**
     * A columns-as-list batch of one Null column, whose header declares {@code headerRows} rows and whose field node
     * declares {@code columnRows}.
     */
    private static ByteBuffer columnsAsListNullBatch(final int headerRows, final int columnRows) {
        final byte[] body = ByteBuffer.allocate(8).order(ByteOrder.LITTLE_ENDIAN).putInt(0).putInt(headerRows).array();
        return WireMessages.ipc(
                WireMessages.recordBatchMetadata(1, new long[][] {node(1, 0), node(columnRows, columnRows)},
                        new long[][] {buffer(0, 0), buffer(0, 8)}, 8),
                body);
    }

    private static ArrowToTableConverter columnsAsListNullConverter() {
        final ArrowToTableConverter converter = new ArrowToTableConverter();
        converter.options = BarrageSubscriptionOptions.builder().columnsAsList(true).build();
        converter.setSchema(WireMessages.ipc(WireMessages.schemaMetadata(new Schema(List.of(new Field("n",
                FieldType.nullable(ArrowType.List.INSTANCE),
                List.of(Field.nullable("item", ArrowType.Null.INSTANCE)))))), new byte[0]));
        return converter;
    }

    @Test
    public void converterCountsAColumnsAsListNullColumnWithoutDecodingIt() {
        // two billion rows of a Null column under its list header, from eight body bytes: decoding them would allocate
        // a chunk of two billion nulls, which the test JVM's heap cannot hold
        final int numRows = Integer.MAX_VALUE - 8;
        final BarrageProtoUtil.MessageInfo mi =
                ArrowToTableConverter.parseArrowIpcMessage(columnsAsListNullBatch(numRows, numRows));
        try (final BarrageMessage msg = columnsAsListNullConverter().createBarrageMessage(mi, 1)) {
            assertThat(msg.length).isEqualTo(numRows);
            assertThat(msg.addColumnData[0].data).isEmpty();
        }
    }

    @Test
    public void converterChecksTheColumnsAsListHeaderAgainstANullColumn() {
        final ArrowToTableConverter converter = columnsAsListNullConverter();
        assertInvalidArgument(() -> converter.addRecordBatch(columnsAsListNullBatch(6, 5)),
                "the header declares 6 rows, but the column declares 5");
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

    @Test(timeout = 30_000)
    public void streamReaderKeepsOnlyTheCountOfADictionaryOfNullValues() {
        final ChunkType[] chunkTypes = {ChunkType.Object};
        final Class<?>[] types = {Object.class};
        final Class<?>[] componentTypes = {null};
        try (final BarrageMessageReaderImpl reader = new BarrageMessageReaderImpl()) {
            assertThat(reader.safelyParseFrom(OPTIONS, chunkTypes, types, componentTypes,
                    new WireMessages.KnownLengthStream(WireMessages.flightData(
                            null, WireMessages.schemaMetadata(nullDictionarySchema(32)), -1, null))))
                    .isNull();
            // no bytes back the two billion values that the dictionary batch declares, so none may be allocated
            assertThat(reader.safelyParseFrom(OPTIONS, chunkTypes, types, componentTypes,
                    new WireMessages.KnownLengthStream(WireMessages.flightData(
                            null, nullDictionaryBatchMetadata(Integer.MAX_VALUE, false), 0, new byte[0]))))
                    .isNull();

            final byte[] body = indexColumnBody(32, Integer.MAX_VALUE - 1L, null);
            try (final BarrageMessage msg = reader.safelyParseFrom(OPTIONS, chunkTypes, types, componentTypes,
                    new WireMessages.KnownLengthStream(WireMessages.flightData(
                            WireMessages.updateMetadata(RowSetFactory.flat(2)),
                            indexColumnMetadata(2, body), body.length, body)))) {
                assertThat(msg).isNotNull();
                assertDecodesNulls(msg, 2);
            }

            final byte[] badBody = indexColumnBody(32, (long) Integer.MAX_VALUE);
            assertThatThrownBy(() -> reader.safelyParseFrom(OPTIONS, chunkTypes, types, componentTypes,
                    new WireMessages.KnownLengthStream(WireMessages.flightData(
                            WireMessages.updateMetadata(RowSetFactory.flat(1)),
                            indexColumnMetadata(1, badBody), badBody.length, badBody))))
                    .isInstanceOf(GrpcMarshallingException.class)
                    .hasRootCauseInstanceOf(InvalidWireDataException.class)
                    .rootCause().hasMessageContaining("row 0 refers to dictionary index 2147483647");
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

    @Test(timeout = 30_000)
    public void streamReaderRejectsASchemaWhoseFieldsShareChildren() {
        // making the readers converts each field, which would visit 2^40 fields of this schema
        try (final BarrageMessageReaderImpl reader = new BarrageMessageReaderImpl()) {
            final byte[] message = WireMessages.flightData(null, sharedChildrenSchemaMetadata(40, 0), -1, null);
            assertThatThrownBy(() -> parse(reader, new WireMessages.KnownLengthStream(message)))
                    .isInstanceOf(GrpcMarshallingException.class)
                    .hasRootCauseInstanceOf(StatusRuntimeException.class)
                    .rootCause().hasMessageContaining("do not form a tree");
        }
    }

    @Test
    public void streamReaderRejectsASchemaMessageWithoutItsHeader() {
        try (final BarrageMessageReaderImpl reader = new BarrageMessageReaderImpl()) {
            final byte[] message =
                    WireMessages.flightData(null, messageWithoutItsHeader(MessageHeader.Schema), -1, null);
            assertThatThrownBy(() -> parse(reader, new WireMessages.KnownLengthStream(message)))
                    .isInstanceOf(GrpcMarshallingException.class)
                    .hasRootCauseInstanceOf(StatusRuntimeException.class)
                    .rootCause().hasMessageContaining("the message has no schema header");
        }
    }

    @Test
    public void streamReaderRejectsARecordBatchWithoutItsHeader() {
        try (final BarrageMessageReaderImpl reader = readerFor(LONG_SCHEMA)) {
            final byte[] message = WireMessages.flightData(WireMessages.updateMetadata(RowSetFactory.flat(1)),
                    messageWithoutItsHeader(MessageHeader.RecordBatch), 0, new byte[0]);
            assertThatThrownBy(() -> parse(reader, new WireMessages.KnownLengthStream(message)))
                    .hasStackTraceContaining("the message has no record batch header");
        }
    }

    // endregion BarrageMessageReaderImpl
}
