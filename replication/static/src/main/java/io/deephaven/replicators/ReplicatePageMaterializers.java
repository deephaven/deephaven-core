//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.replicators;

import io.deephaven.replication.ReplicationUtils;
import org.apache.commons.io.FileUtils;

import java.io.File;
import java.io.IOException;
import java.nio.charset.Charset;
import java.util.List;

import static io.deephaven.replication.ReplicatePrimitiveCode.charToByte;
import static io.deephaven.replication.ReplicatePrimitiveCode.replaceAll;
import static io.deephaven.replication.ReplicationUtils.replicatedOutputPath;

/**
 * Code generation for basic ToPage implementations.
 */
public class ReplicatePageMaterializers {
    private static final String TASK = "replicatePageMaterializers";

    private static final String[] NO_EXCEPTIONS = new String[0];

    private static final String MATERIALIZER_DIR =
            "extensions/parquet/base/src/main/java/io/deephaven/parquet/base/materializers/";

    // the directory that holds the output of this replicator, for the generated materializers that are also inputs
    private static final String REPLICATED_DIR = replicatedOutputPath(TASK, MATERIALIZER_DIR);

    private static final String CHAR_MATERIALIZER_PATH = MATERIALIZER_DIR + "CharMaterializer.java";
    private static final String SHORT_MATERIALIZER_PATH = REPLICATED_DIR + "ShortMaterializer.java";
    private static final String INT_MATERIALIZER_PATH = REPLICATED_DIR + "IntMaterializer.java";
    private static final String LONG_MATERIALIZER_BASE_PATH = MATERIALIZER_DIR + "LongMaterializerBase.java";
    private static final String LONG_MATERIALIZER_PATH = MATERIALIZER_DIR + "LongMaterializer.java";
    // the Int, Short and Double materializers are themselves generated from the Long materializer
    private static final String LONG_MATERIALIZER_CLASS_NAME = ReplicationUtils.className(LONG_MATERIALIZER_PATH);
    private static final String LONG_FROM_INT_MATERIALIZER_PATH = MATERIALIZER_DIR + "LongFromIntMaterializer.java";
    private static final String LONG_FROM_UNSIGNED_SHORT_MATERIALIZER_PATH =
            MATERIALIZER_DIR + "LongFromUnsignedShortMaterializer.java";
    private static final String DOUBLE_MATERIALIZER_PATH = REPLICATED_DIR + "DoubleMaterializer.java";
    private static final String LOCAL_TIME_FROM_MICROS_MATERIALIZER_PATH =
            MATERIALIZER_DIR + "LocalTimeFromMicrosMaterializer.java";
    private static final String LOCAL_DATE_TIME_FROM_MILLIS_MATERIALIZER_PATH =
            MATERIALIZER_DIR + "LocalDateTimeFromMillisMaterializer.java";
    private static final String INSTANT_NANOS_FROM_MICROS_MATERIALIZER_PATH =
            MATERIALIZER_DIR + "InstantNanosFromMicrosMaterializer.java";
    private static final String BIG_DECIMAL_FROM_LONG_MATERIALIZER_PATH =
            MATERIALIZER_DIR + "BigDecimalFromLongMaterializer.java";
    private static final String BIG_DECIMAL_FROM_BYTES_MATERIALIZER_PATH =
            MATERIALIZER_DIR + "BigDecimalFromBytesMaterializer.java";
    private static final String BIG_INTEGER_MATERIALIZER_PATH = REPLICATED_DIR + "BigIntegerMaterializer.java";

    private static final String PLAIN_LONG_VALUES_READER_PATH = MATERIALIZER_DIR + "PlainLongValuesReader.java";

    public static void main(String... args) throws IOException {
        // PlainLong -> PlainInt, PlainFloat, PlainDouble
        replaceAll(TASK, PLAIN_LONG_VALUES_READER_PATH, null, NO_EXCEPTIONS, new String[][] {
                {"PlainLongValuesReader", "PlainIntValuesReader"},
                {"readLong", "readInteger"},
                {"Long", "Int"},
                {"long", "int"}
        });
        replaceAll(TASK, PLAIN_LONG_VALUES_READER_PATH, null, NO_EXCEPTIONS, new String[][] {
                {"Long", "Float"},
                {"long", "float"}
        });
        replaceAll(TASK, PLAIN_LONG_VALUES_READER_PATH, null, NO_EXCEPTIONS, new String[][] {
                {"Long", "Double"},
                {"long", "double"}
        });

        charToByte(TASK, CHAR_MATERIALIZER_PATH, NO_EXCEPTIONS);

        // LongBase -> IntBase
        String[][] pairs = new String[][] {
                {"Long", "Int"},
                {"long", "int"},
        };
        replaceAll(TASK, LONG_MATERIALIZER_BASE_PATH, null, NO_EXCEPTIONS, pairs);

        // Long -> Int
        pairs = new String[][] {
                {"readLong", "readInteger"},
                {"Long", "Int"},
                {"long", "int"}
        };
        replaceAll(TASK, LONG_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // Int -> IntFromBoolean
        pairs = new String[][] {
                {"IntMaterializer", "IntFromBooleanMaterializer"},
                {"readInteger\\(\\)", "readBoolean()"},
                {"int value", "boolean value"},
                {"return value", "return value ? 1 : 0"}
        };
        ReplicationUtils.fixupChainedFileHeader(TASK,
                removePlainReader(
                        replaceAll(TASK, INT_MATERIALIZER_PATH, null, new String[] {"IntMaterializerBase"}, pairs)),
                LONG_MATERIALIZER_CLASS_NAME);

        // LongBase -> ShortBase
        pairs = new String[][] {
                {"Long", "Short"},
                {"long", "short"},
        };
        replaceAll(TASK, LONG_MATERIALIZER_BASE_PATH, null, NO_EXCEPTIONS, pairs);

        // Long -> Short
        pairs = new String[][] {
                {"PlainLongValuesReader", "PlainIntValuesReader"},
                {"dataReader.readLong", "dataReader.readInteger"},
                {"long value", "int value"},
                {"return value", "return (short) value"},
                {"dataReader, 0, numValues", "dataReader, (short) 0, numValues"},
                {"Long", "Short"},
                {"long", "short"}
        };
        convertPlainCopy(replaceAll(TASK, LONG_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs), "int", "readIntegers");

        // Long -> LongFromInt
        pairs = new String[][] {
                {"LongMaterializer", "LongFromIntMaterializer"},
                {"PlainLongValuesReader", "PlainIntValuesReader"},
                {"readLong", "readInteger"},
                {"long value", "int value"}
        };
        convertPlainCopy(replaceAll(TASK, LONG_MATERIALIZER_PATH, LONG_FROM_INT_MATERIALIZER_PATH, null,
                new String[] {"LongMaterializerBase"}, pairs), "int", "readIntegers");

        // Long -> LongFromBoolean
        pairs = new String[][] {
                {"LongMaterializer", "LongFromBooleanMaterializer"},
                {"readLong\\(\\)", "readBoolean()"},
                {"long value", "boolean value"},
                {"return value", "return value ? 1 : 0"}
        };
        removePlainReader(replaceAll(TASK, LONG_MATERIALIZER_PATH, null, new String[] {"LongMaterializerBase"}, pairs));

        // LongFromUnsignedShort -> LongFromUnsignedByte
        pairs = new String[][] {
                {"Short", "Byte"},
                {"short", "byte"}
        };
        replaceAll(TASK, LONG_FROM_UNSIGNED_SHORT_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // LongFromUnsignedShort -> LongFromUnsignedInt
        pairs = new String[][] {
                {"Short.toUnsignedLong", "Integer.toUnsignedLong"},
                {"Short", "Int"},
                {"short", "int"}
        };
        replaceAll(TASK, LONG_FROM_UNSIGNED_SHORT_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // LongFromUnsignedShort -> IntFromUnsignedShort
        pairs = new String[][] {
                {"LongFromUnsignedShort", "IntFromUnsignedShort"},
                {"Long", "Int"},
                {"long", "int"}
        };
        replaceAll(TASK, LONG_FROM_UNSIGNED_SHORT_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // LongFromUnsignedShort -> IntFromUnsignedByte
        pairs = new String[][] {
                {"Short", "Byte"},
                {"short", "byte"},
                {"Long", "Int"},
                {"long", "int"}
        };
        replaceAll(TASK, LONG_FROM_UNSIGNED_SHORT_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // LongBase -> DoubleBase
        pairs = new String[][] {
                {"Long", "Double"},
                {"long", "double"},
        };
        replaceAll(TASK, LONG_MATERIALIZER_BASE_PATH, null, NO_EXCEPTIONS, pairs);

        // Long -> Double
        pairs = new String[][] {
                {"dataReader.readLong", "dataReader.readDouble"},
                {"Long", "Double"},
                {"long", "double"}
        };
        replaceAll(TASK, LONG_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // Double -> DoubleFromFloat
        pairs = new String[][] {
                {"DoubleMaterializer", "DoubleFromFloatMaterializer"},
                {"double value", "float value"},
                {"Double", "Float"}
        };
        ReplicationUtils.fixupChainedFileHeader(TASK,
                convertPlainCopy(
                        replaceAll(TASK, DOUBLE_MATERIALIZER_PATH, null, new String[] {"DoubleMaterializerBase"},
                                pairs),
                        "float", "readFloats"),
                LONG_MATERIALIZER_CLASS_NAME);

        // Short -> ShortFromBoolean
        pairs = new String[][] {
                {"ShortMaterializer", "ShortFromBooleanMaterializer"},
                {"readInteger", "readBoolean"},
                {"int value", "boolean value"},
                {"return \\(short\\) value", "return \\(short\\) (value ? 1 : 0)"}
        };
        ReplicationUtils.fixupChainedFileHeader(TASK,
                removePlainReader(
                        replaceAll(TASK, SHORT_MATERIALIZER_PATH, null, new String[] {"ShortMaterializerBase"}, pairs)),
                LONG_MATERIALIZER_CLASS_NAME);

        // LocalTimeFromMicros -> LocalTimeFromMillis
        // We change from Micros to Millis and not the other way since converting from Long to Integer has fewer
        // exceptions than the other way around.
        pairs = new String[][] {
                {"Micros", "Millis"},
                {"MICRO", "MILLI"},
                {"micros", "millis"},
                {"PlainLongValuesReader", "PlainIntValuesReader"},
                {"long\\[", "int["},
                {"readLong", "readInteger"},
                {"long value", "int value"}
        };
        replaceAll(TASK, LOCAL_TIME_FROM_MICROS_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // LocalTimeFromMicros -> LocalTimeFromNanos
        pairs = new String[][] {
                {"MICRO", "NANO"},
                {"Micros", "Nanos"},
                {"micros", "nanos"},
        };
        replaceAll(TASK, LOCAL_TIME_FROM_MICROS_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // LocalDateTimeFromMillis -> LocalDateTimeFromMicros
        pairs = new String[][] {
                {"Milli", "Micro"},
                {"milli", "micro"},
                {"MILLI", "MICRO"},
                {"1_000", "1_000_000"},
        };
        replaceAll(TASK, LOCAL_DATE_TIME_FROM_MILLIS_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // LocalDateTimeFromMillis -> LocalDateTimeFromNanos
        pairs = new String[][] {
                {"Millis", "Nanos"},
                {"millis", "nanos"},
                {"MILLI", "NANO"},
                {"1_000", "1_000_000_000"},
        };
        replaceAll(TASK, LOCAL_DATE_TIME_FROM_MILLIS_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // InstantNanosFromMicros -> InstantNanosFromMillis
        pairs = new String[][] {
                {"Micros", "Millis"},
                {"micros", "millis"},
                {"MICRO", "MILLI"}
        };
        replaceAll(TASK, INSTANT_NANOS_FROM_MICROS_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // BigDecimalFromLong -> BigDecimalFromInt
        pairs = new String[][] {
                {"long\\[", "int["},
                {"readLong", "readInteger"},
                {"Long", "Int"}
        };
        replaceAll(TASK, BIG_DECIMAL_FROM_LONG_MATERIALIZER_PATH, null, NO_EXCEPTIONS, pairs);

        // BigDecimal -> BigInteger
        pairs = new String[][] {
                {"BigDecimalFromBytes", "BigInteger"},
                {"BigDecimal", "BigInteger"}
        };
        replaceAll(TASK,
                BIG_DECIMAL_FROM_BYTES_MATERIALIZER_PATH,
                BIG_INTEGER_MATERIALIZER_PATH,
                null, NO_EXCEPTIONS, pairs);
    }

    /**
     * Boolean pages are bit-packed, so they never get a PLAIN fixed-width reader; drop the plain path along with its
     * region markers and the {@code Nullable} import that only the plain reader uses.
     */
    private static String removePlainReader(final String path) throws IOException {
        final File file = new File(path);
        final List<String> lines =
                ReplicationUtils.removeRegion(FileUtils.readLines(file, Charset.defaultCharset()), "plainReader");
        lines.removeIf(line -> line.trim().matches("// (end)?region plainReader")
                || line.equals("import org.jetbrains.annotations.Nullable;"));
        FileUtils.writeLines(file, lines);
        return path;
    }

    /**
     * The template copies PLAIN values straight into {@code data}; a materializer that converts them copies runs
     * through the reader's scratch buffer instead.
     */
    private static String convertPlainCopy(final String path, final String scratchType, final String readMethod)
            throws IOException {
        final File file = new File(path);
        final List<String> lines = ReplicationUtils.replaceRegion(
                FileUtils.readLines(file, Charset.defaultCharset()), "plainCopy", List.of(
                        "            final " + scratchType + "[] scratch = plainReader.scratch();",
                        "            for (int ii = startIndex; ii < endIndex;) {",
                        "                final int length = Math.min(endIndex - ii, scratch.length);",
                        "                plainReader." + readMethod + "(scratch, 0, length);",
                        "                for (int jj = 0; jj < length; jj++) {",
                        "                    data[ii + jj] = convertValue(scratch[jj]);",
                        "                }",
                        "                ii += length;",
                        "            }"));
        FileUtils.writeLines(file, lines);
        return path;
    }
}

