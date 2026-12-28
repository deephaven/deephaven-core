//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import com.google.common.io.LittleEndianDataInputStream;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.chunk.WritableShortChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.chunk.util.pools.ChunkPoolReleaseTracking;
import io.deephaven.extensions.barrage.BarrageOptions;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.BarrageTypeInfo;
import io.deephaven.util.type.TypeUtils;
import org.apache.arrow.vector.PeriodDuration;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.IntervalUnit;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.junit.Test;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.DataInput;
import java.io.IOException;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.LocalTime;
import java.time.Period;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.stream.LongStream;

import static io.deephaven.util.QueryConstants.NULL_SHORT;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Checks that the readers take a column's nulls from its validity buffer, so that a valid wire value whose bits equal
 * the Deephaven null value of the wire type is read as the value, and that a time value that does not fit in 64-bit
 * nanoseconds is rejected.
 */
public class WireValueNullTest {

    private static final BarrageOptions ARROW_NULLS = BarrageSubscriptionOptions.builder().build();
    private static final BarrageOptions DH_NULLS =
            BarrageSubscriptionOptions.builder().useDeephavenNulls(true).build();

    private static final ArrowType INT8 = new ArrowType.Int(8, true);
    private static final ArrowType INT16 = new ArrowType.Int(16, true);
    private static final ArrowType INT32 = new ArrowType.Int(32, true);
    private static final ArrowType INT64 = new ArrowType.Int(64, true);
    private static final ArrowType UINT8 = new ArrowType.Int(8, false);
    private static final ArrowType UINT16 = new ArrowType.Int(16, false);
    private static final ArrowType UINT32 = new ArrowType.Int(32, false);
    private static final ArrowType UINT64 = new ArrowType.Int(64, false);
    private static final ArrowType HALF = new ArrowType.FloatingPoint(FloatingPointPrecision.HALF);
    private static final ArrowType SINGLE = new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
    private static final ArrowType DOUBLE = new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
    private static final ArrowType DATE32 = new ArrowType.Date(DateUnit.DAY);
    private static final ArrowType DATE64 = new ArrowType.Date(DateUnit.MILLISECOND);
    private static final ArrowType MONTHS = new ArrowType.Interval(IntervalUnit.YEAR_MONTH);

    private static final BigInteger TWO_TO_THE_63 = BigInteger.ONE.shiftLeft(63);
    private static final long YEAR_3000_SECONDS = Instant.parse("3000-01-01T00:00:00Z").getEpochSecond();

    // region wire helpers

    private static Field field(final ArrowType type, final Field... children) {
        return new Field("x", FieldType.nullable(type), List.of(children));
    }

    private static int widthOf(final ArrowType type) {
        if (type instanceof ArrowType.Int) {
            return ((ArrowType.Int) type).getBitWidth() / 8;
        }
        if (type == HALF) {
            return 2;
        }
        return type == SINGLE || type == DATE32 || type == MONTHS ? 4 : 8;
    }

    private static ByteBuffer littleEndian(final int length) {
        // Arrow pads buffers to 8 bytes
        return ByteBuffer.allocate((length + 7) / 8 * 8).order(ByteOrder.LITTLE_ENDIAN);
    }

    private static byte[] payload(final int width, final long... values) {
        final ByteBuffer buffer = littleEndian(values.length * width);
        for (final long value : values) {
            switch (width) {
                case 1 -> buffer.put((byte) value);
                case 2 -> buffer.putShort((short) value);
                case 4 -> buffer.putInt((int) value);
                default -> buffer.putLong(value);
            }
        }
        return buffer.array();
    }

    private static byte[] validity(final boolean... valid) {
        final byte[] bytes = littleEndian((valid.length + 7) / 8).array();
        for (int ii = 0; ii < valid.length; ++ii) {
            if (valid[ii]) {
                bytes[ii / 8] |= (byte) (1 << (ii % 8));
            }
        }
        return bytes;
    }

    /** An absent validity buffer: every row is valid. */
    private static final byte[] ALL_VALID = new byte[0];

    private static DataInput body(final byte[]... buffers) {
        final ByteArrayOutputStream out = new ByteArrayOutputStream();
        for (final byte[] buffer : buffers) {
            out.writeBytes(buffer);
        }
        return new LittleEndianDataInputStream(new ByteArrayInputStream(out.toByteArray()));
    }

    private static <T extends WritableChunk<Values>> ChunkReader<T> reader(
            final BarrageOptions options, final Class<?> type, final Field field) {
        return DefaultChunkReaderFactory.INSTANCE.newReaderPojo(
                new BarrageTypeInfo<>(type, type.getComponentType(), field), options, true);
    }

    private static WritableChunk<Values> readChunk(
            final ChunkReader<? extends WritableChunk<Values>> reader,
            final int[] nodes,
            final WritableChunk<Values> outChunk,
            final int outOffset,
            final int totalRows,
            final byte[]... buffers) throws IOException {
        return reader.readChunk(
                Arrays.stream(nodes).mapToObj(n -> new ChunkWriter.FieldNodeInfo(n, 0)).iterator(),
                LongStream.of(Arrays.stream(buffers).mapToLong(b -> b.length).toArray()).iterator(),
                body(buffers), outChunk, outOffset, totalRows);
    }

    private static List<Object> read(
            final ChunkReader<? extends WritableChunk<Values>> reader,
            final int[] nodes,
            final byte[]... buffers) throws IOException {
        try (final WritableChunk<Values> chunk = readChunk(reader, nodes, null, 0, 0, buffers)) {
            return boxed(chunk);
        }
    }

    /** Reads a flat column of the given wire values, each a value's raw bits. */
    private static List<Object> read(
            final BarrageOptions options, final Class<?> type, final ArrowType arrowType, final long... wireValues)
            throws IOException {
        return read(reader(options, type, field(arrowType)), new int[] {wireValues.length}, ALL_VALID,
                payload(widthOf(arrowType), wireValues));
    }

    /** The chunk's values, with a Deephaven null as {@code null}. */
    private static List<Object> boxed(final WritableChunk<Values> chunk) {
        final List<Object> result = new ArrayList<>();
        for (int ii = 0; ii < chunk.size(); ++ii) {
            result.add(switch (chunk.getChunkType()) {
                case Byte -> TypeUtils.box(chunk.asByteChunk().get(ii));
                case Char -> TypeUtils.box(chunk.asCharChunk().get(ii));
                case Short -> TypeUtils.box(chunk.asShortChunk().get(ii));
                case Int -> TypeUtils.box(chunk.asIntChunk().get(ii));
                case Long -> TypeUtils.box(chunk.asLongChunk().get(ii));
                case Float -> TypeUtils.box(chunk.asFloatChunk().get(ii));
                case Double -> TypeUtils.box(chunk.asDoubleChunk().get(ii));
                default -> chunk.asObjectChunk().get(ii);
            });
        }
        return result;
    }

    // endregion wire helpers

    @Test
    public void unsignedValuesReadAsDefaultTypes() throws IOException {
        assertThat(read(ARROW_NULLS, short.class, UINT8, 0, 127, 128, 129, 255))
                .containsExactly((short) 0, (short) 127, (short) 128, (short) 129, (short) 255);
        assertThat(read(ARROW_NULLS, long.class, UINT32, 0, (1L << 31) - 1, 1L << 31, (1L << 31) + 1, (1L << 32) - 1))
                .containsExactly(0L, (1L << 31) - 1, 1L << 31, (1L << 31) + 1, (1L << 32) - 1);
        assertThat(read(ARROW_NULLS, BigInteger.class, UINT64, 0, Long.MAX_VALUE, Long.MIN_VALUE, -1))
                .containsExactly(BigInteger.ZERO, BigInteger.valueOf(Long.MAX_VALUE), TWO_TO_THE_63,
                        BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE));
    }

    @Test
    public void unsignedValuesReadAsOtherTypes() throws IOException {
        assertThat(read(ARROW_NULLS, char.class, UINT8, 128, 200)).containsExactly((char) 128, (char) 200);
        assertThat(read(ARROW_NULLS, int.class, UINT8, 128, 200)).containsExactly(128, 200);
        assertThat(read(ARROW_NULLS, long.class, UINT8, 128, 200)).containsExactly(128L, 200L);
        assertThat(read(ARROW_NULLS, float.class, UINT8, 128, 200)).containsExactly(128f, 200f);
        assertThat(read(ARROW_NULLS, double.class, UINT8, 128, 200)).containsExactly(128.0, 200.0);
        assertThat(read(ARROW_NULLS, BigInteger.class, UINT8, 128))
                .containsExactly(BigInteger.valueOf(128));
        assertThat(read(ARROW_NULLS, BigDecimal.class, UINT8, 128)).containsExactly(BigDecimal.valueOf(128));

        assertThat(read(ARROW_NULLS, int.class, UINT16, 32768, 65535)).containsExactly(32768, 65535);
        assertThat(read(ARROW_NULLS, long.class, UINT16, 32768, 65535)).containsExactly(32768L, 65535L);
        assertThat(read(ARROW_NULLS, float.class, UINT16, 32768, 65535)).containsExactly(32768f, 65535f);
        assertThat(read(ARROW_NULLS, double.class, UINT16, 32768, 65535)).containsExactly(32768.0, 65535.0);
        assertThat(read(ARROW_NULLS, BigInteger.class, UINT16, 65535)).containsExactly(BigInteger.valueOf(65535));
        assertThat(read(ARROW_NULLS, BigDecimal.class, UINT16, 65535)).containsExactly(BigDecimal.valueOf(65535));

        assertThat(read(ARROW_NULLS, float.class, UINT32, 1L << 31)).containsExactly(0x1p31f);
        assertThat(read(ARROW_NULLS, double.class, UINT32, 1L << 31, (1L << 31) + 1))
                .containsExactly(0x1p31, 0x1p31 + 1);
        assertThat(read(ARROW_NULLS, BigInteger.class, UINT32, 1L << 31))
                .containsExactly(BigInteger.valueOf(1L << 31));
        assertThat(read(ARROW_NULLS, BigDecimal.class, UINT32, 1L << 31))
                .containsExactly(BigDecimal.valueOf(1L << 31));

        assertThat(read(ARROW_NULLS, BigDecimal.class, UINT64, Long.MIN_VALUE, 5))
                .containsExactly(new BigDecimal(TWO_TO_THE_63), BigDecimal.valueOf(5));
    }

    /** Compares the uint64 conversions with BigInteger's correctly rounded ones, on random and halfway values. */
    @Test
    public void uint64RoundsToTheNearestFloatingPointValue() throws IOException {
        final Random random = new Random(0);
        final long[] values = new long[1000];
        for (int ii = 0; ii < values.length; ++ii) {
            values[ii] = random.nextLong();
        }
        values[0] = Long.MIN_VALUE;
        values[1] = -1;
        values[2] = Long.MIN_VALUE + (1L << 10); // halfway between two doubles
        values[3] = Long.MIN_VALUE + (1L << 10) + 1;
        values[4] = Long.MIN_VALUE + (1L << 39); // halfway between two floats
        values[5] = Long.MIN_VALUE + (1L << 39) + 1;
        final List<Object> doubles = read(ARROW_NULLS, double.class, UINT64, values);
        final List<Object> floats = read(ARROW_NULLS, float.class, UINT64, values);
        for (int ii = 0; ii < values.length; ++ii) {
            final BigInteger exact = new BigInteger(Long.toUnsignedString(values[ii]));
            assertThat(doubles.get(ii)).isEqualTo(exact.doubleValue());
            assertThat(floats.get(ii)).isEqualTo(exact.floatValue());
        }
    }

    @Test
    public void signedMinimumsReadAsWiderTypes() throws IOException {
        assertThat(read(ARROW_NULLS, short.class, INT8, -128)).containsExactly((short) -128);
        assertThat(read(ARROW_NULLS, int.class, INT8, -128)).containsExactly(-128);
        assertThat(read(ARROW_NULLS, int.class, INT16, Short.MIN_VALUE)).containsExactly((int) Short.MIN_VALUE);
        assertThat(read(ARROW_NULLS, long.class, INT32, Integer.MIN_VALUE)).containsExactly((long) Integer.MIN_VALUE);
        assertThat(read(ARROW_NULLS, double.class, INT32, Integer.MIN_VALUE)).containsExactly(-0x1p31);
        assertThat(read(ARROW_NULLS, BigInteger.class, INT64, Long.MIN_VALUE)).containsExactly(TWO_TO_THE_63.negate());
        assertThat(read(ARROW_NULLS, BigDecimal.class, INT64, Long.MIN_VALUE))
                .containsExactly(new BigDecimal(TWO_TO_THE_63.negate()));
    }

    /** These types have no room for one of the wire values, because the type's null value takes the value's place. */
    @Test
    public void valuesThatAreTheNullOfTheDestinationTypeStayNull() throws IOException {
        assertThat(read(ARROW_NULLS, char.class, UINT16, 65534, 65535)).containsExactly((char) 65534, null);
        assertThat(read(ARROW_NULLS, byte.class, INT8, -127, -128)).containsExactly((byte) -127, null);
        assertThat(read(ARROW_NULLS, short.class, INT16, Short.MIN_VALUE)).containsExactly((Object) null);
        assertThat(read(ARROW_NULLS, int.class, INT32, Integer.MIN_VALUE)).containsExactly((Object) null);
        assertThat(read(ARROW_NULLS, long.class, INT64, Long.MIN_VALUE)).containsExactly((Object) null);
    }

    @Test
    public void floatingPointValues() throws IOException {
        assertThat(read(ARROW_NULLS, float.class, HALF, 0x8000, 0x3c00, 0)).containsExactly(-0.0f, 1.0f, 0.0f);
        assertThat(read(ARROW_NULLS, double.class, HALF, 0x8000, 0x3c00)).containsExactly(-0.0, 1.0);
        assertThat(read(ARROW_NULLS, int.class, HALF, 0x8000, 0x3c00)).containsExactly(0, 1);
        final long minFloat = Float.floatToIntBits(-Float.MAX_VALUE);
        assertThat(read(ARROW_NULLS, double.class, SINGLE, minFloat)).containsExactly((double) -Float.MAX_VALUE);
        assertThat(read(ARROW_NULLS, BigDecimal.class, SINGLE, minFloat))
                .containsExactly(BigDecimal.valueOf(-Float.MAX_VALUE));
        final long minDouble = Double.doubleToLongBits(-Double.MAX_VALUE);
        assertThat(read(ARROW_NULLS, BigDecimal.class, DOUBLE, minDouble))
                .containsExactly(BigDecimal.valueOf(-Double.MAX_VALUE));
        assertThat(read(ARROW_NULLS, float.class, DOUBLE, minDouble, Double.doubleToLongBits(1.5)))
                .containsExactly(Float.NEGATIVE_INFINITY, 1.5f);
    }

    @Test
    public void datesAndMonthIntervals() throws IOException {
        assertThat(read(ARROW_NULLS, LocalDate.class, DATE32, Integer.MIN_VALUE, 1))
                .containsExactly(LocalDate.ofEpochDay(Integer.MIN_VALUE), LocalDate.ofEpochDay(1));
        assertThat(read(ARROW_NULLS, LocalDate.class, DATE64, Long.MIN_VALUE, 86_400_000))
                .containsExactly(LocalDate.ofEpochDay(Long.MIN_VALUE / 86_400_000), LocalDate.ofEpochDay(1));
        assertThat(read(ARROW_NULLS, Period.class, MONTHS, Integer.MIN_VALUE))
                .containsExactly(Period.ofMonths(Integer.MIN_VALUE));
        assertThat(read(ARROW_NULLS, PeriodDuration.class, MONTHS, Integer.MIN_VALUE))
                .containsExactly(new PeriodDuration(Period.ofMonths(Integer.MIN_VALUE), Duration.ZERO));
    }

    /** With Deephaven nulls, the null value on the wire is the only mark of a null row, so it stays null. */
    @Test
    public void deephavenNullsStayNull() throws IOException {
        assertThat(read(DH_NULLS, short.class, UINT8, 127, 128, 200)).containsExactly((short) 127, null, (short) 200);
        assertThat(read(DH_NULLS, int.class, UINT16, 32768, 65535)).containsExactly(32768, null);
        assertThat(read(DH_NULLS, long.class, UINT32, 1L << 31, 1)).containsExactly(null, 1L);
        assertThat(read(DH_NULLS, BigInteger.class, UINT64, Long.MIN_VALUE, 1)).containsExactly(null, BigInteger.ONE);
        assertThat(read(DH_NULLS, float.class, HALF, 0x8000, 0x3c00)).containsExactly(null, 1.0f);
        assertThat(read(DH_NULLS, double.class, SINGLE, Float.floatToIntBits(-Float.MAX_VALUE), 0))
                .containsExactly(null, 0.0);
        assertThat(read(DH_NULLS, LocalDate.class, DATE32, Integer.MIN_VALUE, 0))
                .containsExactly(null, LocalDate.EPOCH);
    }

    /**
     * Reads runs of null and valid rows across the 64-row words of the validity buffer, into a primitive and an object
     * chunk, at an offset and with rows that the wire does not cover.
     */
    @Test
    public void nullRowsAcrossValidityWords() throws IOException {
        final Random random = new Random(0);
        for (final int numRows : new int[] {1, 63, 64, 65, 128, 133, 300}) {
            // 0: all null, 1: all valid, 2: single rows, 3 and 4: runs of up to 100 rows
            for (int pattern = 0; pattern < 5; ++pattern) {
                final boolean[] valid = new boolean[numRows];
                boolean current = pattern == 1 || pattern == 4;
                for (int ii = 0; ii < numRows;) {
                    final int run = pattern < 2 ? numRows : pattern == 2 ? 1 : 1 + random.nextInt(100);
                    Arrays.fill(valid, ii, Math.min(numRows, ii + run), current);
                    ii += run;
                    current = !current;
                }
                final long[] values = random.longs(numRows, 120, 136).toArray();
                final List<Object> shorts = new ArrayList<>();
                final List<Object> bigInts = new ArrayList<>();
                final List<Object> dhShorts = new ArrayList<>();
                for (int ii = 0; ii < numRows; ++ii) {
                    shorts.add(valid[ii] ? (short) values[ii] : null);
                    bigInts.add(valid[ii] ? BigInteger.valueOf(values[ii]) : null);
                    dhShorts.add(values[ii] == 128 ? null : (short) values[ii]);
                }
                final byte[][] buffers = {validity(valid), payload(1, values)};
                final int[] nodes = {numRows};
                assertThat(read(reader(ARROW_NULLS, short.class, field(UINT8)), nodes, buffers)).isEqualTo(shorts);
                assertThat(read(reader(ARROW_NULLS, BigInteger.class, field(UINT8)), nodes, buffers))
                        .isEqualTo(bigInts);
                assertThat(read(DH_NULLS, short.class, UINT8, values)).isEqualTo(dhShorts);

                try (final WritableShortChunk<Values> out = WritableShortChunk.makeWritableChunk(numRows + 5)) {
                    out.fillWithValue(0, out.size(), (short) 7);
                    readChunk(reader(ARROW_NULLS, short.class, field(UINT8)), nodes, out, 3, numRows + 2, buffers);
                    final List<Object> all = boxed(out);
                    assertThat(all.subList(0, 3)).containsOnly((short) 7);
                    assertThat(all.subList(3, 3 + numRows)).isEqualTo(shorts);
                    assertThat(all.subList(3 + numRows, all.size())).isEqualTo(Arrays.asList(null, null));
                }
                try (final WritableObjectChunk<BigInteger, Values> out =
                        WritableObjectChunk.makeWritableChunk(numRows + 5)) {
                    out.fillWithValue(0, out.size(), BigInteger.TEN);
                    readChunk(reader(ARROW_NULLS, BigInteger.class, field(UINT8)), nodes, out, 3, numRows + 2,
                            buffers);
                    final List<Object> all = boxed(out);
                    assertThat(all.subList(0, 3)).containsOnly(BigInteger.TEN);
                    assertThat(all.subList(3, 3 + numRows)).isEqualTo(bigInts);
                    assertThat(all.subList(3 + numRows, all.size())).isEqualTo(Arrays.asList(null, null));
                }
            }
        }
    }

    @Test
    public void emptyColumn() throws IOException {
        assertThat(read(ARROW_NULLS, short.class, UINT8)).isEmpty();
        assertThat(read(ARROW_NULLS, BigInteger.class, UINT64)).isEmpty();
        assertThat(read(DH_NULLS, short.class, UINT8)).isEmpty();
    }

    /** The value in a null row is unspecified, and pandas leaves a NaN there, which BigDecimal cannot hold. */
    @Test
    public void valuesInNullRowsAreNotConverted() throws IOException {
        final long nan = Double.doubleToLongBits(Double.NaN);
        final byte[] secondRowNull = validity(true, false);
        assertThat(read(reader(ARROW_NULLS, BigDecimal.class, field(DOUBLE)), new int[] {2}, secondRowNull,
                payload(8, Double.doubleToLongBits(1.5), nan))).containsExactly(BigDecimal.valueOf(1.5), null);
        for (final Class<?> type : List.of(long.class, Instant.class, ZonedDateTime.class, LocalDateTime.class)) {
            assertThat(read(reader(ARROW_NULLS, type, field(new ArrowType.Timestamp(TimeUnit.SECOND, "UTC"))),
                    new int[] {2}, secondRowNull, payload(8, 0, Long.MAX_VALUE)).get(1)).isNull();
        }
        assertThat(read(reader(ARROW_NULLS, Duration.class, field(new ArrowType.Duration(TimeUnit.SECOND))),
                new int[] {2}, secondRowNull, payload(8, 0, Long.MAX_VALUE))).containsExactly(Duration.ZERO, null);
    }

    @Test
    public void listElements() throws IOException {
        final List<Object> rows = read(
                reader(ARROW_NULLS, short[].class, field(new ArrowType.List(), field(UINT8))), new int[] {2, 3},
                ALL_VALID, payload(4, 0, 2, 3), validity(true, true, false), payload(1, 128, 129, 5));
        assertThat((short[]) rows.get(0)).containsExactly((short) 128, (short) 129);
        assertThat((short[]) rows.get(1)).containsExactly(NULL_SHORT);
    }

    @Test
    public void runEndEncodedValues() throws IOException {
        final Field runEnds = new Field("run_ends", FieldType.notNullable(INT32), null);
        assertThat(read(
                reader(ARROW_NULLS, short.class, field(new ArrowType.RunEndEncoded(), runEnds, field(UINT8))),
                new int[] {4, 3, 3},
                ALL_VALID, payload(4, 2, 3, 4), validity(true, true, false), payload(1, 128, 129, 5)))
                .containsExactly((short) 128, (short) 128, (short) 129, null);
    }

    private static List<Object> readDictionary(
            final BarrageOptions options, final ArrowType indexType, final long[] values, final long... indices)
            throws IOException {
        final Field field = new Field("x",
                new FieldType(true, UINT16, new DictionaryEncoding(1, false, (ArrowType.Int) indexType)), null);
        final Map<Long, ChunkReader<? extends WritableChunk<Values>>> valuesReaders = new HashMap<>();
        try (final DictionaryReaderRegistry registry = new DictionaryReaderRegistry()) {
            final ChunkReader<WritableChunk<Values>> reader = DefaultChunkReaderFactory.INSTANCE.newReaderPojo(
                    new BarrageTypeInfo<>(int.class, null, field), options, true, registry, valuesReaders);
            final byte[] payload = payload(2, values);
            registry.readAndUpdate(1, valuesReaders.get(1L),
                    Collections.singleton(new ChunkWriter.FieldNodeInfo(values.length, 0)).iterator(),
                    LongStream.of(0, payload.length).iterator(), body(payload), false);
            return read(reader, new int[] {indices.length}, ALL_VALID, payload(widthOf(indexType), indices));
        }
    }

    @Test
    public void dictionaryValuesAndUnsignedIndices() throws IOException {
        final long[] values = LongStream.rangeClosed(0, 65535).toArray();
        assertThat(readDictionary(ARROW_NULLS, INT32, values, 0, 65535)).containsExactly(0, 65535);
        assertThat(readDictionary(ARROW_NULLS, UINT8, values, 0, 127, 128, 255)).containsExactly(0, 127, 128, 255);
        assertThat(readDictionary(ARROW_NULLS, UINT16, values, 0, 32767, 32768, 65535))
                .containsExactly(0, 32767, 32768, 65535);
        assertThat(readDictionary(ARROW_NULLS, UINT32, values, 0, 65535)).containsExactly(0, 65535);
        assertThat(readDictionary(ARROW_NULLS, UINT64, values, 0, 65535)).containsExactly(0, 65535);
        assertThatThrownBy(() -> readDictionary(ARROW_NULLS, UINT8, new long[] {1}, 128))
                .isInstanceOf(InvalidWireDataException.class);
        // a writer marks a null index with the null value of the signed index type
        assertThat(readDictionary(DH_NULLS, UINT8, new long[] {5}, 0, 128)).containsExactly(5, null);
        assertThat(readDictionary(DH_NULLS, UINT16, new long[] {5}, 0, 32768)).containsExactly(5, null);
    }

    @Test
    public void timesOutOfRangeAreRejected() {
        final ArrowType seconds = new ArrowType.Timestamp(TimeUnit.SECOND, "UTC");
        for (final BarrageOptions options : List.of(ARROW_NULLS, DH_NULLS)) {
            for (final Class<?> type : List.of(long.class, Instant.class, ZonedDateTime.class, LocalDateTime.class)) {
                assertOutOfRange(options, type, seconds, YEAR_3000_SECONDS, "timestamp");
                assertOutOfRange(options, type, seconds, -YEAR_3000_SECONDS, "timestamp");
                assertOutOfRange(options, type, new ArrowType.Timestamp(TimeUnit.MILLISECOND, "UTC"),
                        YEAR_3000_SECONDS * 1000, "timestamp");
                assertOutOfRange(options, type, new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC"),
                        YEAR_3000_SECONDS * 1000_000, "timestamp");
            }
            assertOutOfRange(options, Duration.class, new ArrowType.Duration(TimeUnit.SECOND), 10_000_000_000L,
                    "duration");
            // wraps to 384 ns, a valid time of day
            assertOutOfRange(options, LocalTime.class, new ArrowType.Time(TimeUnit.MICROSECOND, 64),
                    18_446_744_073_709_552L, "time");
        }
    }

    private static void assertOutOfRange(
            final BarrageOptions options, final Class<?> type, final ArrowType arrowType, final long value,
            final String kind) {
        ChunkPoolReleaseTracking.enableStrict();
        try {
            assertThatThrownBy(() -> read(options, type, arrowType, 0, value))
                    .isInstanceOf(InvalidWireDataException.class)
                    .hasMessageStartingWith("a " + kind + " of " + value)
                    .hasMessageContaining("does not fit in 64-bit nanoseconds");
        } finally {
            ChunkPoolReleaseTracking.checkAndDisable();
        }
    }

    @Test
    public void timesAtTheLimitsOfTheRange() throws IOException {
        final long maxSeconds = Long.MAX_VALUE / 1_000_000_000;
        final ArrowType seconds = new ArrowType.Timestamp(TimeUnit.SECOND, "UTC");
        final Instant max = Instant.ofEpochSecond(maxSeconds);
        final Instant min = Instant.ofEpochSecond(-maxSeconds);
        final ZoneId utc = ZoneId.of("UTC");
        assertThat(read(ARROW_NULLS, long.class, seconds, maxSeconds, -maxSeconds))
                .containsExactly(maxSeconds * 1_000_000_000, -maxSeconds * 1_000_000_000);
        assertThat(read(ARROW_NULLS, Instant.class, seconds, maxSeconds, -maxSeconds)).containsExactly(max, min);
        assertThat(read(ARROW_NULLS, ZonedDateTime.class, seconds, maxSeconds)).containsExactly(max.atZone(utc));
        assertThat(read(ARROW_NULLS, Duration.class, new ArrowType.Duration(TimeUnit.SECOND), maxSeconds))
                .containsExactly(Duration.ofSeconds(maxSeconds));
    }
}
