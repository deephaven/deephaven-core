//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.chunk;

import com.google.common.base.Charsets;
import com.google.rpc.Code;
import io.deephaven.chunk.ByteChunk;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.WritableByteChunk;
import io.deephaven.chunk.WritableCharChunk;
import io.deephaven.chunk.WritableChunk;
import io.deephaven.chunk.WritableDoubleChunk;
import io.deephaven.chunk.WritableFloatChunk;
import io.deephaven.chunk.WritableIntChunk;
import io.deephaven.chunk.WritableLongChunk;
import io.deephaven.chunk.WritableObjectChunk;
import io.deephaven.chunk.WritableShortChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.engine.table.impl.lang.QueryLanguageFunctionUtils;
import io.deephaven.extensions.barrage.BarrageOptions;
import io.deephaven.extensions.barrage.BarrageTypeInfo;
import io.deephaven.extensions.barrage.chunk.array.ArrayExpansionKernel;
import io.deephaven.extensions.barrage.chunk.vector.VectorExpansionKernel;
import io.deephaven.extensions.barrage.util.ArrowIpcUtil;
import io.deephaven.extensions.barrage.util.BarrageUtil;
import io.deephaven.extensions.barrage.util.Float16;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.proto.util.Exceptions;
import io.deephaven.time.DateTimeUtils;
import io.deephaven.util.BooleanUtils;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.type.TypeUtils;
import io.deephaven.vector.ByteVector;
import io.deephaven.vector.ByteVectorDirect;
import io.deephaven.vector.Vector;
import org.apache.arrow.vector.PeriodDuration;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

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
import java.util.EnumMap;
import java.util.HashMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.PrimitiveIterator;
import java.util.Set;
import java.util.stream.Collectors;

import static io.deephaven.extensions.barrage.chunk.FactoryHelper.factorForTimeUnit;
import static io.deephaven.extensions.barrage.chunk.FactoryHelper.toNanos;

/**
 * JVM implementation of {@link ChunkReader.Factory}, suitable for use in Java clients and servers. This default
 * implementation may not round trip flight types in a stable way, but will round trip Deephaven table definitions and
 * table data. Neither of these is a required/expected property of being a Flight/Barrage/Deephaven client.
 */
public class DefaultChunkReaderFactory implements ChunkReader.Factory {
    static final boolean LITTLE_ENDIAN = ByteOrder.nativeOrder() == ByteOrder.LITTLE_ENDIAN;
    static final Set<ArrowType.ArrowTypeID> SPECIAL_TYPES = Set.of(
            ArrowType.ArrowTypeID.List,
            ArrowType.ArrowTypeID.ListView,
            ArrowType.ArrowTypeID.FixedSizeList,
            ArrowType.ArrowTypeID.Map,
            ArrowType.ArrowTypeID.RunEndEncoded,
            ArrowType.ArrowTypeID.Struct,
            ArrowType.ArrowTypeID.Union,
            ArrowType.ArrowTypeID.Null);

    private static final BigInteger TWO_TO_THE_64 = BigInteger.ONE.shiftLeft(64);

    public static final Logger log = LoggerFactory.getLogger(DefaultChunkReaderFactory.class);
    public static final DefaultChunkReaderFactory INSTANCE = new DefaultChunkReaderFactory();

    /**
     * Factory method to create a new {@link ChunkReader} for the given type and options.
     */
    public interface ChunkReaderFactory {
        ChunkReader<? extends WritableChunk<Values>> make(
                final ArrowType arrowType,
                final BarrageTypeInfo<Field> typeInfo,
                final BarrageOptions options);
    }

    private final Map<ArrowType.ArrowTypeID, Map<Class<?>, ChunkReaderFactory>> registeredFactories =
            new EnumMap<>(ArrowType.ArrowTypeID.class);

    protected DefaultChunkReaderFactory() {
        register(ArrowType.ArrowTypeID.Timestamp, long.class, DefaultChunkReaderFactory::timestampToLong);
        register(ArrowType.ArrowTypeID.Timestamp, Instant.class, DefaultChunkReaderFactory::timestampToInstant);
        register(ArrowType.ArrowTypeID.Timestamp, ZonedDateTime.class,
                DefaultChunkReaderFactory::timestampToZonedDateTime);
        register(ArrowType.ArrowTypeID.Timestamp, LocalDateTime.class,
                DefaultChunkReaderFactory::timestampToLocalDateTime);
        register(ArrowType.ArrowTypeID.Utf8, String.class, DefaultChunkReaderFactory::utf8ToString);
        register(ArrowType.ArrowTypeID.Duration, Duration.class, DefaultChunkReaderFactory::durationToDuration);
        register(ArrowType.ArrowTypeID.FloatingPoint, byte.class, DefaultChunkReaderFactory::fpToByte);
        register(ArrowType.ArrowTypeID.FloatingPoint, char.class, DefaultChunkReaderFactory::fpToChar);
        register(ArrowType.ArrowTypeID.FloatingPoint, short.class, DefaultChunkReaderFactory::fpToShort);
        register(ArrowType.ArrowTypeID.FloatingPoint, int.class, DefaultChunkReaderFactory::fpToInt);
        register(ArrowType.ArrowTypeID.FloatingPoint, long.class, DefaultChunkReaderFactory::fpToLong);
        register(ArrowType.ArrowTypeID.FloatingPoint, BigInteger.class, DefaultChunkReaderFactory::fpToBigInteger);
        register(ArrowType.ArrowTypeID.FloatingPoint, float.class, DefaultChunkReaderFactory::fpToFloat);
        register(ArrowType.ArrowTypeID.FloatingPoint, double.class, DefaultChunkReaderFactory::fpToDouble);
        register(ArrowType.ArrowTypeID.FloatingPoint, BigDecimal.class, DefaultChunkReaderFactory::fpToBigDecimal);
        register(ArrowType.ArrowTypeID.Binary, byte[].class, DefaultChunkReaderFactory::binaryToByteArray);
        register(ArrowType.ArrowTypeID.Binary, ByteVector.class, DefaultChunkReaderFactory::binaryToByteVector);
        register(ArrowType.ArrowTypeID.Binary, ByteBuffer.class, DefaultChunkReaderFactory::binaryToByteBuffer);
        register(ArrowType.ArrowTypeID.Time, LocalTime.class, DefaultChunkReaderFactory::timeToLocalTime);
        register(ArrowType.ArrowTypeID.Decimal, byte.class, DefaultChunkReaderFactory::decimalToByte);
        register(ArrowType.ArrowTypeID.Decimal, char.class, DefaultChunkReaderFactory::decimalToChar);
        register(ArrowType.ArrowTypeID.Decimal, short.class, DefaultChunkReaderFactory::decimalToShort);
        register(ArrowType.ArrowTypeID.Decimal, int.class, DefaultChunkReaderFactory::decimalToInt);
        register(ArrowType.ArrowTypeID.Decimal, long.class, DefaultChunkReaderFactory::decimalToLong);
        register(ArrowType.ArrowTypeID.Decimal, BigInteger.class, DefaultChunkReaderFactory::decimalToBigInteger);
        register(ArrowType.ArrowTypeID.Decimal, float.class, DefaultChunkReaderFactory::decimalToFloat);
        register(ArrowType.ArrowTypeID.Decimal, double.class, DefaultChunkReaderFactory::decimalToDouble);
        register(ArrowType.ArrowTypeID.Decimal, BigDecimal.class, DefaultChunkReaderFactory::decimalToBigDecimal);
        register(ArrowType.ArrowTypeID.Int, byte.class, DefaultChunkReaderFactory::intToByte);
        register(ArrowType.ArrowTypeID.Int, char.class, DefaultChunkReaderFactory::intToChar);
        register(ArrowType.ArrowTypeID.Int, short.class, DefaultChunkReaderFactory::intToShort);
        register(ArrowType.ArrowTypeID.Int, int.class, DefaultChunkReaderFactory::intToInt);
        register(ArrowType.ArrowTypeID.Int, long.class, DefaultChunkReaderFactory::intToLong);
        register(ArrowType.ArrowTypeID.Int, BigInteger.class, DefaultChunkReaderFactory::intToBigInt);
        register(ArrowType.ArrowTypeID.Int, float.class, DefaultChunkReaderFactory::intToFloat);
        register(ArrowType.ArrowTypeID.Int, double.class, DefaultChunkReaderFactory::intToDouble);
        register(ArrowType.ArrowTypeID.Int, BigDecimal.class, DefaultChunkReaderFactory::intToBigDecimal);
        register(ArrowType.ArrowTypeID.Bool, boolean.class, DefaultChunkReaderFactory::boolToBoolean);
        register(ArrowType.ArrowTypeID.Bool, Boolean.class, DefaultChunkReaderFactory::boolToBoolean);
        // note that we hold boolean's in ByteChunks, so it's identical logic to read boolean as bytes.
        register(ArrowType.ArrowTypeID.Bool, byte.class, DefaultChunkReaderFactory::boolToBoolean);
        register(ArrowType.ArrowTypeID.FixedSizeBinary, byte[].class,
                DefaultChunkReaderFactory::fixedSizeBinaryToByteArray);
        register(ArrowType.ArrowTypeID.FixedSizeBinary, ByteVector.class,
                DefaultChunkReaderFactory::fixedSizeBinaryToByteVector);
        register(ArrowType.ArrowTypeID.FixedSizeBinary, ByteBuffer.class,
                DefaultChunkReaderFactory::fixedSizeBinaryToByteBuffer);
        register(ArrowType.ArrowTypeID.Date, LocalDate.class, DefaultChunkReaderFactory::dateToLocalDate);
        register(ArrowType.ArrowTypeID.Interval, Duration.class, DefaultChunkReaderFactory::intervalToDuration);
        register(ArrowType.ArrowTypeID.Interval, Period.class, DefaultChunkReaderFactory::intervalToPeriod);
        register(ArrowType.ArrowTypeID.Interval, PeriodDuration.class,
                DefaultChunkReaderFactory::intervalToPeriodDuration);

        // These are DH custom wire formats
        register(ArrowType.ArrowTypeID.Binary, String.class, DefaultChunkReaderFactory::utf8ToString);
        register(ArrowType.ArrowTypeID.Binary, BigDecimal.class, DefaultChunkReaderFactory::binaryToBigDecimal);
        register(ArrowType.ArrowTypeID.Binary, BigInteger.class, DefaultChunkReaderFactory::binaryToBigInt);
        register(ArrowType.ArrowTypeID.Binary, Schema.class, DefaultChunkReaderFactory::binaryToSchema);
    }

    protected Map<Class<?>, ChunkReaderFactory> lookupReaderFactory(
            final ArrowType.ArrowTypeID typeId) {
        return registeredFactories.get(typeId);
    }

    @Override
    public <T extends WritableChunk<Values>> ChunkReader<T> newReader(
            @NotNull final BarrageTypeInfo<org.apache.arrow.flatbuf.Field> typeInfo,
            @NotNull final BarrageOptions options) {
        final BarrageTypeInfo<Field> fieldTypeInfo = new BarrageTypeInfo<>(
                typeInfo.type(),
                typeInfo.componentType(),
                Field.convertField(typeInfo.arrowField()));
        return newReaderPojo(fieldTypeInfo, options, true);
    }

    /** Like {@link #newReader} but also wires dictionary registry and values-reader collection. */
    public <T extends WritableChunk<Values>> ChunkReader<T> newReader(
            @NotNull final BarrageTypeInfo<org.apache.arrow.flatbuf.Field> typeInfo,
            @NotNull final BarrageOptions options,
            @Nullable final DictionaryReaderRegistry registry,
            @Nullable final Map<Long, ChunkReader<? extends WritableChunk<Values>>> dictValuesReaders) {
        final BarrageTypeInfo<Field> fieldTypeInfo = new BarrageTypeInfo<>(
                typeInfo.type(),
                typeInfo.componentType(),
                Field.convertField(typeInfo.arrowField()));
        return newReaderPojo(fieldTypeInfo, options, true, registry, dictValuesReaders);
    }


    /** Shim for internal (non-dict-aware) callers; delegates to the registry-aware overload with null registry. */
    public <T extends WritableChunk<Values>> ChunkReader<T> newReaderPojo(
            @NotNull final BarrageTypeInfo<Field> typeInfo,
            @NotNull final BarrageOptions options,
            final boolean isTopLevel) {
        return newReaderPojo(typeInfo, options, isTopLevel, null, null);
    }

    /**
     * Creates a chunk reader for a schema field, supporting dictionary-encoded fields.
     *
     * @param typeInfo field metadata
     * @param options barrage options
     * @param isTopLevel whether this is a top-level column (as opposed to a nested child)
     * @param registry per-stream dictionary registry; {@code null} means dictionary encoding is not supported and a
     *        dict-encoded field will throw
     * @param dictValuesReaders if non-null, populated with {@code (dictId -> valuesReader)} entries for each
     *        dictionary-encoded field encountered; callers use these to decode DictionaryBatch bodies
     */
    public <T extends WritableChunk<Values>> ChunkReader<T> newReaderPojo(
            @NotNull final BarrageTypeInfo<Field> typeInfo,
            @NotNull final BarrageOptions options,
            final boolean isTopLevel,
            @Nullable final DictionaryReaderRegistry registry,
            @Nullable final java.util.Map<Long, ChunkReader<? extends WritableChunk<Values>>> dictValuesReaders) {
        final Field field = typeInfo.arrowField();

        if (BarrageUtil.isDictionaryEncoded(field)) {
            final org.apache.arrow.vector.types.pojo.DictionaryEncoding dictEncoding = field.getDictionary();
            if (registry == null) {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Dictionary-encoded field '" + field.getName()
                                + "' requires a DictionaryReaderRegistry; none was provided");
            }
            // noinspection unchecked
            return (ChunkReader<T>) makeDictionaryChunkReader(
                    typeInfo, field, dictEncoding, options, registry, dictValuesReaders);
        }

        // TODO (deephaven/deephaven-core#): Utf8View Support
        // TODO (deephaven/deephaven-core#): BinaryView Support


        final ArrowType.ArrowTypeID typeId = field.getType().getTypeID();
        final boolean isSpecialType = SPECIAL_TYPES.contains(typeId);

        // TODO (deephaven/deephaven-core#6038): these arrow types require 64-bit offset support
        if (typeId == ArrowType.ArrowTypeID.LargeUtf8
                || typeId == ArrowType.ArrowTypeID.LargeBinary
                || typeId == ArrowType.ArrowTypeID.LargeList
                || typeId == ArrowType.ArrowTypeID.LargeListView) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, String.format(
                    "No support for 64-bit offsets to map arrow type %s to %s.",
                    field.getType().toString(),
                    typeInfo.type().getCanonicalName()));
        }

        final Map<Class<?>, ChunkReaderFactory> knownReaders = lookupReaderFactory(typeId);
        if (knownReaders == null && !isSpecialType) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, String.format(
                    "No known Barrage ChunkReader for arrow type %s to %s.",
                    field.getType().toString(),
                    typeInfo.type().getCanonicalName()));
        }

        final ChunkReaderFactory chunkReaderFactory = knownReaders == null ? null : knownReaders.get(typeInfo.type());
        if (chunkReaderFactory != null) {
            // noinspection unchecked
            final ChunkReader<T> reader = (ChunkReader<T>) chunkReaderFactory.make(field.getType(), typeInfo, options);
            if (reader != null) {
                return reader;
            }
        } else if (!isSpecialType) {
            if (field.getType().getTypeID() == ArrowType.ArrowTypeID.Utf8) {
                // Server wants to send us utf8 for some column type, but we don't have a way to handle it, give a
                // useful error
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, String.format(
                        "Column with type %s cannot be serialized directly. Consider an updateView() expression to convert to String or registering ChunkReaderFactory/ChunkWriterFactory types for custom serialization.",
                        typeInfo.type().getCanonicalName()));
            }
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, String.format(
                    "No known Barrage ChunkReader for arrow type %s to %s. \nSupported types: \n\t%s",
                    field.getType().toString(),
                    typeInfo.type().getCanonicalName(),
                    knownReaders.keySet().stream().map(Object::toString).collect(Collectors.joining(",\n\t"))));
        }

        if (typeId == ArrowType.ArrowTypeID.Null) {
            return new NullChunkReader<>(typeInfo.type());
        }

        if (typeId == ArrowType.ArrowTypeID.List
                || typeId == ArrowType.ArrowTypeID.ListView
                || typeId == ArrowType.ArrowTypeID.FixedSizeList) {
            // noinspection unchecked
            return (ChunkReader<T>) makeListChunkReader(typeInfo, field, typeId, options, isTopLevel, registry,
                    dictValuesReaders);
        }

        if (typeId == ArrowType.ArrowTypeID.Map) {
            // noinspection unchecked
            return (ChunkReader<T>) makeMapChunkReader(field, options, registry, dictValuesReaders);
        }

        if (typeId == ArrowType.ArrowTypeID.RunEndEncoded) {
            // noinspection unchecked
            return (ChunkReader<T>) makeRunEndEncodedChunkReader(typeInfo, field, options, registry,
                    dictValuesReaders);
        }

        // TODO (DH-18679): struct support
        // expose @FunctionInterface of Map<String, Chunk<Values>> -> T
        // maybe defaults to Map<String, Object>?
        // if (typeId == ArrowType.ArrowTypeID.Struct) {

        if (typeId == ArrowType.ArrowTypeID.Union) {
            // noinspection unchecked
            return (ChunkReader<T>) makeUnionChunkReader(field, options, registry, dictValuesReaders);
        }

        throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, String.format(
                "No known Barrage ChunkReader for arrow type %s to %s. \nArrow types supported: \n\t%s",
                field.getType().toString(),
                typeInfo.type().getCanonicalName(),
                knownReaders == null ? "none"
                        : knownReaders.keySet().stream()
                                .map(Object::toString)
                                .collect(Collectors.joining(",\n\t"))));
    }

    private ChunkReader<? extends WritableChunk<Values>> makeListChunkReader(
            @NotNull final BarrageTypeInfo<Field> typeInfo,
            @NotNull final Field field,
            @NotNull final ArrowType.ArrowTypeID typeId,
            @NotNull final BarrageOptions options,
            final boolean isTopLevel,
            @Nullable final DictionaryReaderRegistry registry,
            @Nullable final Map<Long, ChunkReader<? extends WritableChunk<Values>>> dictValuesReaders) {
        int fixedSizeLength = 0;
        final ListChunkReader.Mode mode;
        if (typeId == ArrowType.ArrowTypeID.List) {
            mode = ListChunkReader.Mode.VARIABLE;
        } else if (typeId == ArrowType.ArrowTypeID.ListView) {
            mode = ListChunkReader.Mode.VIEW;
        } else {
            mode = ListChunkReader.Mode.FIXED;
            fixedSizeLength = ((ArrowType.FixedSizeList) field.getType()).getListSize();
            // every row of an empty fixed-size list is the same empty array, which the list's buffers do not bound
            if (fixedSizeLength < 1) {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Fixed-size list declares a list size of " + fixedSizeLength + "; the size must be positive");
            }
            // every row of a fixed-size list of Null elements is the same array of nulls, which no buffer bounds;
            // the index buffer of dictionary-encoded Null elements does bound the rows
            final Field elementField = field.getChildren().get(0);
            if (elementField.getType().getTypeID() == ArrowType.ArrowTypeID.Null
                    && !BarrageUtil.isDictionaryEncoded(elementField)) {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Fixed-size list of Null elements; every row is the same array of nulls");
            }
        }

        final BarrageTypeInfo<Field> componentTypeInfo;
        final boolean useVectorKernels = Vector.class.isAssignableFrom(typeInfo.type());
        if (isTopLevel && options.columnsAsList()) {
            // check columns-as-list first; just in case they have an annotated type
            final BarrageTypeInfo<Field> realTypeInfo = new BarrageTypeInfo<>(
                    typeInfo.type(),
                    typeInfo.componentType(),
                    typeInfo.arrowField().getChildren().get(0));
            final ChunkReader<WritableChunk<Values>> componentReader =
                    newReaderPojo(realTypeInfo, options, false, registry, dictValuesReaders);
            // noinspection unchecked,rawtypes
            return new SingleElementListHeaderReader(componentReader);
        } else if (useVectorKernels) {
            final Class<?> componentType =
                    VectorExpansionKernel.getComponentType(typeInfo.type(), typeInfo.componentType());
            componentTypeInfo = new BarrageTypeInfo<>(
                    componentType,
                    componentType.getComponentType(),
                    typeInfo.arrowField().getChildren().get(0));
        } else if (typeInfo.type().isArray()) {
            final Class<?> componentType = typeInfo.componentType();
            // noinspection DataFlowIssue
            componentTypeInfo = new BarrageTypeInfo<>(
                    componentType,
                    componentType.getComponentType(),
                    typeInfo.arrowField().getChildren().get(0));
        } else {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, String.format(
                    "No known Barrage ChunkReader for arrow type %s to %s. Expected destination type to be an array.",
                    field.getType().toString(),
                    typeInfo.type().getCanonicalName()));
        }

        final ChunkType chunkType = ListChunkReader.getChunkTypeFor(componentTypeInfo.type());
        final ExpansionKernel<?> kernel;
        if (useVectorKernels) {
            kernel = VectorExpansionKernel.makeExpansionKernel(chunkType, componentTypeInfo.type());
        } else {
            kernel = ArrayExpansionKernel.makeExpansionKernel(chunkType, componentTypeInfo.type());
        }
        final ChunkReader<WritableChunk<Values>> componentReader =
                newReaderPojo(componentTypeInfo, options, false, registry, dictValuesReaders);

        return new ListChunkReader<>(mode, fixedSizeLength, kernel, componentReader);
    }

    private MapChunkReader<?> makeMapChunkReader(
            @NotNull final Field field,
            @NotNull final BarrageOptions options,
            @Nullable final DictionaryReaderRegistry registry,
            @Nullable final Map<Long, ChunkReader<? extends WritableChunk<Values>>> dictValuesReaders) {
        // TODO (DH-18680): user controlled destination map type (such as immutable map)
        final Field structField = field.getChildren().get(0);
        // a map's keys must not be null; with keys of the Null type, neither child's buffers would bound the entries
        if (structField.getChildren().get(0).getType().getTypeID() == ArrowType.ArrowTypeID.Null) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                    "Map with Null keys; a map's keys must not be null");
        }
        final BarrageTypeInfo<Field> keyTypeInfo = BarrageUtil.getDefaultType(structField.getChildren().get(0));
        final BarrageTypeInfo<Field> valueTypeInfo = BarrageUtil.getDefaultType(structField.getChildren().get(1));

        final ChunkReader<? extends WritableChunk<Values>> keyReader = booleansAsObjects(keyTypeInfo,
                newReaderPojo(keyTypeInfo, options, false, registry, dictValuesReaders));
        final ChunkReader<? extends WritableChunk<Values>> valueReader = booleansAsObjects(valueTypeInfo,
                newReaderPojo(valueTypeInfo, options, false, registry, dictValuesReaders));

        return new MapChunkReader<>(keyReader, valueReader);
    }

    /**
     * Wraps the reader of a nested Bool field, a union branch or a map key or value, so that the reader returns
     * {@link Boolean} objects: the Boolean reader returns bytes, which a nested field would otherwise box as
     * {@link Byte}. A dictionary-encoded Bool field has a {@link DictionaryChunkReader}, which returns bytes too, so
     * the wrapper converts the byte chunk of any reader.
     *
     * @param typeInfo the nested field's default type information
     * @param reader the nested field's reader
     * @return a reader of {@link Boolean} objects for a Bool field, otherwise {@code reader}
     */
    private static ChunkReader<? extends WritableChunk<Values>> booleansAsObjects(
            @NotNull final BarrageTypeInfo<Field> typeInfo,
            @NotNull final ChunkReader<? extends WritableChunk<Values>> reader) {
        if ((typeInfo.type() != boolean.class && typeInfo.type() != Boolean.class)
                || typeInfo.arrowField().getType().getTypeID() != ArrowType.ArrowTypeID.Bool) {
            return reader;
        }
        return (fieldNodeIter, bufferInfoIter, is, outChunk, outOffset, totalRows) -> {
            try (final WritableChunk<Values> inner = reader.readChunk(fieldNodeIter, bufferInfoIter, is, null, 0, 0)) {
                final ByteChunk<Values> bytes = inner.asByteChunk();
                final WritableObjectChunk<Boolean, Values> chunk = BaseChunkReader.castOrCreateChunk(
                        outChunk, outOffset, bytes.size(), totalRows,
                        WritableObjectChunk::makeWritableChunk, WritableChunk::asWritableObjectChunk);
                for (int ii = 0; ii < bytes.size(); ++ii) {
                    chunk.set(outOffset + ii, BooleanUtils.byteAsBoolean(bytes.get(ii)));
                }
                return chunk;
            }
        };
    }

    private RunEndEncodedChunkReader makeRunEndEncodedChunkReader(
            @NotNull final BarrageTypeInfo<Field> typeInfo,
            @NotNull final Field field,
            @NotNull final BarrageOptions options,
            @Nullable final DictionaryReaderRegistry registry,
            @Nullable final Map<Long, ChunkReader<? extends WritableChunk<Values>>> dictValuesReaders) {
        // the run ends' buffers bound the run count, so the run ends must be integers; a run ends child of a type that
        // has no buffers, such as the Null type, would let a batch declare runs that no bytes back
        final ArrowType runEndsType = field.getChildren().get(0).getType();
        if (runEndsType.getTypeID() != ArrowType.ArrowTypeID.Int) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                    "Run-end-encoded field '" + field.getName() + "' has run ends of type " + runEndsType
                            + "; run ends must be 16, 32 or 64 bit integers");
        }
        final BarrageTypeInfo<Field> runEndsTypeInfo = BarrageUtil.getDefaultType(field.getChildren().get(0));
        // Like the writer, read the values child as the requested Deephaven type, which may be a reinterpreted type
        // (e.g. long for an Instant column), and expand runs into that chunk type rather than the field's default type.
        final BarrageTypeInfo<Field> valuesTypeInfo =
                new BarrageTypeInfo<>(typeInfo.type(), typeInfo.componentType(), field.getChildren().get(1));

        // run_ends is a plain integer child; the values child may be dictionary-encoded (REE<Dictionary<...>>), so it
        // must receive the registry and values-reader collector.
        final ChunkReader<WritableChunk<Values>> runEndsReader = newReaderPojo(runEndsTypeInfo, options, false);
        final ChunkReader<WritableChunk<Values>> valuesReader =
                newReaderPojo(valuesTypeInfo, options, false, registry, dictValuesReaders);

        return new RunEndEncodedChunkReader(runEndsReader, valuesReader, valuesTypeInfo.chunkType());
    }

    private UnionChunkReader<?> makeUnionChunkReader(
            @NotNull final Field field,
            @NotNull final BarrageOptions options,
            @Nullable final DictionaryReaderRegistry registry,
            @Nullable final Map<Long, ChunkReader<? extends WritableChunk<Values>>> dictValuesReaders) {
        final ArrowType.Union unionType = (ArrowType.Union) field.getType();
        final List<ChunkReader<? extends WritableChunk<Values>>> innerReaders = new ArrayList<>();
        final Map<Byte, Integer> typeToIndex = new HashMap<>();

        final int[] typeIds = unionType.getTypeIds();
        for (int ii = 0; ii < typeIds.length; ++ii) {
            typeToIndex.put((byte) typeIds[ii], ii);
        }

        for (int ii = 0; ii < field.getChildren().size(); ++ii) {
            final Field childField = field.getChildren().get(ii);
            final BarrageTypeInfo<Field> childTypeInfo = BarrageUtil.getDefaultType(childField);
            innerReaders.add(booleansAsObjects(childTypeInfo,
                    newReaderPojo(childTypeInfo, options, false, registry, dictValuesReaders)));
        }

        return new UnionChunkReader<>(UnionChunkReader.mode(unionType.getMode()), innerReaders, typeToIndex);
    }

    private DictionaryChunkReader makeDictionaryChunkReader(
            @NotNull final BarrageTypeInfo<Field> typeInfo,
            @NotNull final Field field,
            @NotNull final org.apache.arrow.vector.types.pojo.DictionaryEncoding dictEncoding,
            @NotNull final BarrageOptions options,
            @NotNull final DictionaryReaderRegistry registry,
            @Nullable final java.util.Map<Long, ChunkReader<? extends WritableChunk<Values>>> dictValuesReaders) {
        final long dictId = dictEncoding.getId();
        final ArrowType.Int indexArrowType = dictEncoding.getIndexType();
        final int indexBitWidth = indexArrowType.getBitWidth();
        // An 8 or 16 bit unsigned index is widened to an int, or the upper half of the index's range would be read as
        // negative indices and one index as null. Deephaven nulls mark a null index with the signed type's null value,
        // so the index is then read as signed. A wider unsigned index needs no widening: a dictionary holds at most
        // Integer.MAX_VALUE values, so no valid index reaches the upper half.
        final boolean widenIndex =
                !indexArrowType.getIsSigned() && indexBitWidth < Integer.SIZE && !options.useDeephavenNulls();
        final Class<?> indexJavaType = widenIndex ? int.class : switch (indexBitWidth) {
            case 8 -> byte.class;
            case 16 -> short.class;
            case 64 -> long.class;
            default -> int.class;
        };
        final Field indexField = new Field("",
                new org.apache.arrow.vector.types.pojo.FieldType(
                        true, new ArrowType.Int(indexBitWidth, !widenIndex), null),
                java.util.Collections.emptyList());
        final ChunkReader<? extends WritableChunk<Values>> indexReader = newReaderPojo(
                new BarrageTypeInfo<>(indexJavaType, null, indexField),
                options, false, null, null);

        final Field valuesField = new Field(field.getName(),
                new org.apache.arrow.vector.types.pojo.FieldType(
                        field.isNullable(), field.getType(), null, field.getMetadata()),
                field.getChildren());
        final BarrageTypeInfo<Field> valuesTypeInfo =
                new BarrageTypeInfo<>(typeInfo.type(), typeInfo.componentType(), valuesField);
        // The values reader produces chunks of the requested Deephaven type, which may be a reinterpreted type (e.g.
        // long for an Instant column), so expand indices into that chunk type rather than the field's default type.
        final ChunkType valuesChunkType = valuesTypeInfo.chunkType();
        // Values of the Null type get a NullChunkReader. No buffers bound the count of such values, so
        // DictionaryReaderRegistry#readAndUpdate does not decode the values: the dictionary keeps only the count.
        if (dictValuesReaders != null) {
            dictValuesReaders.computeIfAbsent(dictId,
                    id -> newReaderPojo(valuesTypeInfo, options, false, null, null));
        }

        return new DictionaryChunkReader(dictId, indexReader, valuesChunkType, registry);
    }

    @SuppressWarnings("unchecked")
    public void register(
            final ArrowType.ArrowTypeID arrowType,
            final Class<?> deephavenType,
            final ChunkReaderFactory chunkReaderFactory) {
        registeredFactories.computeIfAbsent(arrowType, k -> new HashMap<>())
                .put(deephavenType, chunkReaderFactory);

        // if primitive automatically register the boxed version of this mapping, too
        if (deephavenType == byte.class) {
            registeredFactories.computeIfAbsent(arrowType, k -> new HashMap<>())
                    .put(Byte.class, (at, typeInfo, options) -> transformToObject(
                            (ChunkReader<WritableByteChunk<Values>>) chunkReaderFactory.make(at, typeInfo, options),
                            (src, dst, dstOffset) -> {
                                for (int ii = 0; ii < src.size(); ++ii) {
                                    dst.set(dstOffset + ii, TypeUtils.box(src.get(ii)));
                                }
                            }));
        } else if (deephavenType == short.class) {
            registeredFactories.computeIfAbsent(arrowType, k -> new HashMap<>())
                    .put(Short.class, (at, typeInfo, options) -> transformToObject(
                            (ChunkReader<WritableShortChunk<Values>>) chunkReaderFactory.make(at, typeInfo, options),
                            (src, dst, dstOffset) -> {
                                for (int ii = 0; ii < src.size(); ++ii) {
                                    dst.set(dstOffset + ii, TypeUtils.box(src.get(ii)));
                                }
                            }));
        } else if (deephavenType == int.class) {
            registeredFactories.computeIfAbsent(arrowType, k -> new HashMap<>())
                    .put(Integer.class, (at, typeInfo, options) -> transformToObject(
                            (ChunkReader<WritableIntChunk<Values>>) chunkReaderFactory.make(at, typeInfo, options),
                            (src, dst, dstOffset) -> {
                                for (int ii = 0; ii < src.size(); ++ii) {
                                    dst.set(dstOffset + ii, TypeUtils.box(src.get(ii)));
                                }
                            }));
        } else if (deephavenType == long.class) {
            registeredFactories.computeIfAbsent(arrowType, k -> new HashMap<>())
                    .put(Long.class, (at, typeInfo, options) -> transformToObject(
                            (ChunkReader<WritableLongChunk<Values>>) chunkReaderFactory.make(at, typeInfo, options),
                            (src, dst, dstOffset) -> {
                                for (int ii = 0; ii < src.size(); ++ii) {
                                    dst.set(dstOffset + ii, TypeUtils.box(src.get(ii)));
                                }
                            }));
        } else if (deephavenType == char.class) {
            registeredFactories.computeIfAbsent(arrowType, k -> new HashMap<>())
                    .put(Character.class, (at, typeInfo, options) -> transformToObject(
                            (ChunkReader<WritableCharChunk<Values>>) chunkReaderFactory.make(at, typeInfo, options),
                            (src, dst, dstOffset) -> {
                                for (int ii = 0; ii < src.size(); ++ii) {
                                    dst.set(dstOffset + ii, TypeUtils.box(src.get(ii)));
                                }
                            }));
        } else if (deephavenType == float.class) {
            registeredFactories.computeIfAbsent(arrowType, k -> new HashMap<>())
                    .put(Float.class, (at, typeInfo, options) -> transformToObject(
                            (ChunkReader<WritableFloatChunk<Values>>) chunkReaderFactory.make(at, typeInfo, options),
                            (src, dst, dstOffset) -> {
                                for (int ii = 0; ii < src.size(); ++ii) {
                                    dst.set(dstOffset + ii, TypeUtils.box(src.get(ii)));
                                }
                            }));
        } else if (deephavenType == double.class) {
            registeredFactories.computeIfAbsent(arrowType, k -> new HashMap<>())
                    .put(Double.class, (at, typeInfo, options) -> transformToObject(
                            (ChunkReader<WritableDoubleChunk<Values>>) chunkReaderFactory.make(at, typeInfo, options),
                            (src, dst, dstOffset) -> {
                                for (int ii = 0; ii < src.size(); ++ii) {
                                    dst.set(dstOffset + ii, TypeUtils.box(src.get(ii)));
                                }
                            }));
        }
    }

    private static ChunkReader<WritableLongChunk<Values>> timestampToLong(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        // we always reinterpret Instant's to longs; so we need to explicit support to long (nanos)
        final long factor = factorForTimeUnit(((ArrowType.Timestamp) arrowType).getUnit());
        return new LongChunkReader(options) {
            @Override
            public WritableLongChunk<Values> readChunk(
                    @NotNull final Iterator<ChunkWriter.FieldNodeInfo> fieldNodeIter,
                    @NotNull final PrimitiveIterator.OfLong bufferInfoIter,
                    @NotNull final DataInput is,
                    @Nullable final WritableChunk<Values> outChunk,
                    final int outOffset,
                    final int totalRows) throws IOException {
                final WritableLongChunk<Values> values =
                        super.readChunk(fieldNodeIter, bufferInfoIter, is, outChunk, outOffset, totalRows);
                try {
                    for (int ii = outOffset; ii < values.size(); ++ii) {
                        if (!values.isNull(ii)) {
                            values.set(ii, toNanos("timestamp", values.get(ii), factor));
                        }
                    }
                } catch (final Throwable t) {
                    // a rejected column returns no chunk, so release the chunk if this reader allocated it
                    if (outChunk == null) {
                        values.close();
                    }
                    throw t;
                }
                return values;
            }
        };
    }

    private static ChunkReader<WritableObjectChunk<Instant, Values>> timestampToInstant(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final long factor = factorForTimeUnit(((ArrowType.Timestamp) arrowType).getUnit());
        return new FixedWidthChunkReader<>(Long.BYTES, true, options, io -> {
            final long value = io.readLong();
            if (value == QueryConstants.NULL_LONG) {
                return null;
            }
            return DateTimeUtils.epochNanosToInstant(toNanos("timestamp", value, factor));
        });
    }

    private static ChunkReader<WritableObjectChunk<ZonedDateTime, Values>> timestampToZonedDateTime(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Timestamp tsType = (ArrowType.Timestamp) arrowType;
        final String timezone = tsType.getTimezone();
        final ZoneId tz = timezone == null ? ZoneId.systemDefault() : DateTimeUtils.parseTimeZone(timezone);
        final long factor = factorForTimeUnit(tsType.getUnit());
        return new FixedWidthChunkReader<>(Long.BYTES, true, options, io -> {
            final long value = io.readLong();
            if (value == QueryConstants.NULL_LONG) {
                return null;
            }
            return DateTimeUtils.epochNanosToZonedDateTime(toNanos("timestamp", value, factor), tz);
        });
    }

    private static ChunkReader<WritableObjectChunk<LocalDateTime, Values>> timestampToLocalDateTime(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Timestamp tsType = (ArrowType.Timestamp) arrowType;
        final String timezone = tsType.getTimezone();
        final ZoneId tz = timezone == null ? ZoneId.of("UTC") : DateTimeUtils.parseTimeZone(timezone);
        final long factor = factorForTimeUnit(tsType.getUnit());
        return new FixedWidthChunkReader<>(Long.BYTES, true, options, io -> {
            final long value = io.readLong();
            if (value == QueryConstants.NULL_LONG) {
                return null;
            }
            // noinspection DataFlowIssue
            return DateTimeUtils.epochNanosToZonedDateTime(toNanos("timestamp", value, factor), tz).toLocalDateTime();
        });
    }

    private static ChunkReader<WritableObjectChunk<String, Values>> utf8ToString(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return new VarBinaryChunkReader<>((buf, off, len) -> new String(buf, off, len, Charsets.UTF_8));
    }

    private static ChunkReader<WritableObjectChunk<Duration, Values>> durationToDuration(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final long factor = factorForTimeUnit(((ArrowType.Duration) arrowType).getUnit());
        return transformToObject(new LongChunkReader(options), (src, dst, dstOffset) -> {
            for (int ii = 0; ii < src.size(); ++ii) {
                long value = src.get(ii);
                dst.set(dstOffset + ii, value == QueryConstants.NULL_LONG ? null
                        : Duration.ofNanos(toNanos("duration", value, factor)));
            }
        });
    }

    private static ChunkReader<WritableByteChunk<Values>> fpToByte(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.FloatingPoint fpType = (ArrowType.FloatingPoint) typeInfo.arrowField().getType();
        switch (fpType.getPrecision()) {
            case HALF:
                return toByteChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (byte) Float16.toFloat(value));
                    }
                });

            case SINGLE:
                return toByteChunk(new FloatChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final float value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (byte) value);
                    }
                });

            case DOUBLE:
                return toByteChunk(new DoubleChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final double value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (byte) value);
                    }
                });

            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected floating point precision: " + fpType.getPrecision());
        }
    }

    private static ChunkReader<WritableCharChunk<Values>> fpToChar(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.FloatingPoint fpType = (ArrowType.FloatingPoint) typeInfo.arrowField().getType();
        switch (fpType.getPrecision()) {
            case HALF:
                return toCharChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (char) Float16.toFloat(value));
                    }
                });

            case SINGLE:
                return toCharChunk(new FloatChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final float value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (char) value);
                    }
                });

            case DOUBLE:
                return toCharChunk(new DoubleChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final double value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (char) value);
                    }
                });

            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected floating point precision: " + fpType.getPrecision());
        }
    }

    private static ChunkReader<WritableShortChunk<Values>> fpToShort(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.FloatingPoint fpType = (ArrowType.FloatingPoint) typeInfo.arrowField().getType();
        switch (fpType.getPrecision()) {
            case HALF:
                return toShortChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (short) Float16.toFloat(value));
                    }
                });

            case SINGLE:
                return toShortChunk(new FloatChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final float value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (short) value);
                    }
                });

            case DOUBLE:
                return toShortChunk(new DoubleChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final double value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (short) value);
                    }
                });

            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected floating point precision: " + fpType.getPrecision());
        }
    }

    private static ChunkReader<WritableIntChunk<Values>> fpToInt(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.FloatingPoint fpType = (ArrowType.FloatingPoint) typeInfo.arrowField().getType();
        switch (fpType.getPrecision()) {
            case HALF:
                return toIntChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (int) Float16.toFloat(value));
                    }
                });

            case SINGLE:
                return toIntChunk(new FloatChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final float value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (int) value);
                    }
                });

            case DOUBLE:
                return toIntChunk(new DoubleChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final double value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (int) value);
                    }
                });

            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected floating point precision: " + fpType.getPrecision());
        }
    }

    private static ChunkReader<WritableLongChunk<Values>> fpToLong(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.FloatingPoint fpType = (ArrowType.FloatingPoint) typeInfo.arrowField().getType();
        switch (fpType.getPrecision()) {
            case HALF:
                return toLongChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (long) Float16.toFloat(value));
                    }
                });

            case SINGLE:
                return toLongChunk(new FloatChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final float value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (long) value);
                    }
                });

            case DOUBLE:
                return toLongChunk(new DoubleChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final double value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (long) value);
                    }
                });

            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected floating point precision: " + fpType.getPrecision());
        }
    }

    private static ChunkReader<WritableObjectChunk<BigInteger, Values>> fpToBigInteger(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.FloatingPoint fpType = (ArrowType.FloatingPoint) typeInfo.arrowField().getType();
        switch (fpType.getPrecision()) {
            case HALF:
                return toObjectChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigDecimal.valueOf(Float16.toFloat(value)).toBigInteger());
                    }
                });

            case SINGLE:
                return toObjectChunk(new FloatChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final float value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigDecimal.valueOf(value).toBigInteger());
                    }
                });

            case DOUBLE:
                return toObjectChunk(new DoubleChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final double value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigDecimal.valueOf(value).toBigInteger());
                    }
                });

            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected floating point precision: " + fpType.getPrecision());
        }
    }

    private static ChunkReader<WritableFloatChunk<Values>> fpToFloat(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.FloatingPoint fpType = (ArrowType.FloatingPoint) typeInfo.arrowField().getType();
        switch (fpType.getPrecision()) {
            case HALF:
                return toFloatChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, Float16.toFloat(value));
                    }
                });

            case SINGLE:
                return new FloatChunkReader(options);

            case DOUBLE:
                return toFloatChunk(new DoubleChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final double value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (float) value);
                    }
                });

            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected floating point precision: " + fpType.getPrecision());
        }
    }

    private static ChunkReader<WritableDoubleChunk<Values>> fpToDouble(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.FloatingPoint fpType = (ArrowType.FloatingPoint) typeInfo.arrowField().getType();
        switch (fpType.getPrecision()) {
            case HALF:
                return toDoubleChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, Float16.toFloat(value));
                    }
                });

            case SINGLE:
                return toDoubleChunk(new FloatChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final float value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value);
                    }
                });

            case DOUBLE:
                return new DoubleChunkReader(options);

            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected floating point precision: " + fpType.getPrecision());
        }
    }

    private static ChunkReader<WritableObjectChunk<BigDecimal, Values>> fpToBigDecimal(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.FloatingPoint fpType = (ArrowType.FloatingPoint) typeInfo.arrowField().getType();
        switch (fpType.getPrecision()) {
            case HALF:
                return toObjectChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigDecimal.valueOf(Float16.toFloat(value)));
                    }
                });

            case SINGLE:
                return toObjectChunk(new FloatChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final float value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigDecimal.valueOf(value));
                    }
                });

            case DOUBLE:
                return toObjectChunk(new DoubleChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final double value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigDecimal.valueOf(value));
                    }
                });

            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected floating point precision: " + fpType.getPrecision());
        }
    }

    private static ChunkReader<WritableObjectChunk<byte[], Values>> binaryToByteArray(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return new VarBinaryChunkReader<>((buf, off, len) -> Arrays.copyOfRange(buf, off, off + len));
    }

    private static ChunkReader<WritableObjectChunk<ByteVector, Values>> binaryToByteVector(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return new VarBinaryChunkReader<>(
                (buf, off, len) -> new ByteVectorDirect(Arrays.copyOfRange(buf, off, off + len)));
    }

    private static ChunkReader<WritableObjectChunk<ByteBuffer, Values>> binaryToByteBuffer(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return new VarBinaryChunkReader<>((buf, off, len) -> ByteBuffer.wrap(Arrays.copyOfRange(buf, off, off + len)));
    }

    private static ChunkReader<WritableObjectChunk<BigInteger, Values>> binaryToBigInt(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return new VarBinaryChunkReader<>(BigInteger::new);
    }

    private static ChunkReader<WritableObjectChunk<BigDecimal, Values>> binaryToBigDecimal(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return new VarBinaryChunkReader<>((final byte[] buf, final int offset, final int length) -> {
            // read the int scale value as little endian, arrow's endianness.
            final byte b1 = buf[offset];
            final byte b2 = buf[offset + 1];
            final byte b3 = buf[offset + 2];
            final byte b4 = buf[offset + 3];
            final int scale = b4 << 24 | (b3 & 0xFF) << 16 | (b2 & 0xFF) << 8 | (b1 & 0xFF);
            return new BigDecimal(new BigInteger(buf, offset + 4, length - 4), scale);
        });
    }

    private static ChunkReader<WritableObjectChunk<Schema, Values>> binaryToSchema(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return new VarBinaryChunkReader<>((buf, offset, length) -> {
            try {
                return ArrowIpcUtil.deserialize(buf, offset, length);
            } catch (final IOException e) {
                // the value is the peer's: a value that does not hold a whole schema message is invalid wire data
                throw new InvalidWireDataException("a schema value is not a serialized schema: " + e.getMessage());
            }
        });
    }

    private static ChunkReader<WritableObjectChunk<LocalTime, Values>> timeToLocalTime(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        /*
         * Time is either a 32-bit or 64-bit signed integer type representing an elapsed time since midnight, stored in
         * either of four units: seconds, milliseconds, microseconds or nanoseconds.
         *
         * The integer `bitWidth` depends on the `unit` and must be one of the following:
         * @formatter:off
         * - SECOND and MILLISECOND: 32 bits
         * - MICROSECOND and NANOSECOND: 64 bits
         * @formatter:on
         *
         * The allowed values are between 0 (inclusive) and 86400 (=24*60*60) seconds (exclusive), adjusted for the time
         * unit (for example, up to 86400000 exclusive for the MILLISECOND unit). This definition doesn't allow for leap
         * seconds. Time values from measurements with leap seconds will need to be corrected when ingesting into Arrow
         * (for example by replacing the value 86400 with 86399).
         */

        final ArrowType.Time timeType = (ArrowType.Time) arrowType;
        final int bitWidth = timeType.getBitWidth();
        final long factor = factorForTimeUnit(timeType.getUnit());
        switch (bitWidth) {
            case 32:
                return transformToObject(new IntChunkReader(options), (src, dst, dstOffset) -> {
                    for (int ii = 0; ii < src.size(); ++ii) {
                        int value = src.get(ii);
                        dst.set(dstOffset + ii,
                                value == QueryConstants.NULL_INT ? null : LocalTime.ofNanoOfDay(value * factor));
                    }
                });

            case 64:
                return transformToObject(new LongChunkReader(options), (src, dst, dstOffset) -> {
                    for (int ii = 0; ii < src.size(); ++ii) {
                        long value = src.get(ii);
                        dst.set(dstOffset + ii,
                                value == QueryConstants.NULL_LONG ? null
                                        : LocalTime.ofNanoOfDay(toNanos("time", value, factor)));
                    }
                });

            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Unexpected bit width: " + bitWidth);
        }
    }

    private static ChunkReader<WritableByteChunk<Values>> decimalToByte(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return ByteChunkReader.transformFrom(decimalToBigDecimal(arrowType, typeInfo, options),
                (src, dst, dstOffset) -> {
                    for (int ii = 0; ii < src.size(); ++ii) {
                        dst.set(dstOffset + ii, QueryLanguageFunctionUtils.byteCast(src.get(ii)));
                    }
                });
    }

    private static ChunkReader<WritableCharChunk<Values>> decimalToChar(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return CharChunkReader.transformFrom(decimalToBigDecimal(arrowType, typeInfo, options),
                (src, dst, dstOffset) -> {
                    for (int ii = 0; ii < src.size(); ++ii) {
                        final BigDecimal value = src.get(ii);
                        final long longVal = QueryLanguageFunctionUtils.longCast(value);
                        // convert first to long then to char since char is not convertible from Number
                        dst.set(dstOffset + ii, QueryLanguageFunctionUtils.charCast(longVal));
                    }
                });
    }

    private static ChunkReader<WritableShortChunk<Values>> decimalToShort(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return ShortChunkReader.transformFrom(decimalToBigDecimal(arrowType, typeInfo, options),
                (src, dst, dstOffset) -> {
                    for (int ii = 0; ii < src.size(); ++ii) {
                        dst.set(dstOffset + ii, QueryLanguageFunctionUtils.shortCast(src.get(ii)));
                    }
                });
    }

    private static ChunkReader<WritableIntChunk<Values>> decimalToInt(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return IntChunkReader.transformFrom(decimalToBigDecimal(arrowType, typeInfo, options),
                (src, dst, dstOffset) -> {
                    for (int ii = 0; ii < src.size(); ++ii) {
                        dst.set(dstOffset + ii, QueryLanguageFunctionUtils.intCast(src.get(ii)));
                    }
                });
    }

    private static ChunkReader<WritableLongChunk<Values>> decimalToLong(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return LongChunkReader.transformFrom(decimalToBigDecimal(arrowType, typeInfo, options),
                (src, dst, dstOffset) -> {
                    for (int ii = 0; ii < src.size(); ++ii) {
                        dst.set(dstOffset + ii, QueryLanguageFunctionUtils.longCast(src.get(ii)));
                    }
                });
    }

    /**
     * Returns the byte width of a decimal column's values, after checking the bit width that the schema declares. Arrow
     * decimals are 32, 64, 128 or 256 bits wide. Any scale is valid: a {@link BigDecimal} holds the unscaled value and
     * the scale as they are.
     */
    private static int decimalByteWidth(final ArrowType.Decimal decimalType) {
        final int bitWidth = decimalType.getBitWidth();
        return switch (bitWidth) {
            case 32, 64, 128, 256 -> bitWidth / 8;
            default -> throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                    "Unexpected decimal bit width: " + bitWidth);
        };
    }

    /**
     * Returns the power of ten by which a decimal read as a {@link BigInteger} is scaled. The power, and the integer
     * that a negative scale produces, grow with the scale, so the scale's magnitude may not exceed the most digits that
     * a value of the decimal's width holds; a larger positive scale would truncate every value to zero anyway.
     */
    private static BigInteger bigIntegerScaleFactor(final ArrowType.Decimal decimalType) {
        final int bitWidth = decimalType.getBitWidth();
        final int maxDigits = switch (bitWidth) {
            case 32 -> 9;
            case 64 -> 18;
            case 128 -> 38;
            // 256 bits: decimalByteWidth has rejected every other width
            default -> 76;
        };
        final int scale = decimalType.getScale();
        if (scale < -maxDigits || scale > maxDigits) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Decimal scale " + scale
                    + " is outside [-" + maxDigits + ", " + maxDigits + "] for a " + bitWidth
                    + "-bit decimal read as a BigInteger");
        }
        return BigInteger.TEN.pow(Math.abs(scale));
    }

    private static ChunkReader<WritableObjectChunk<BigInteger, Values>> decimalToBigInteger(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        // note this mapping is particularly useful if scale == 0
        final ArrowType.Decimal decimalType = (ArrowType.Decimal) arrowType;
        final int byteWidth = decimalByteWidth(decimalType);
        final int scale = decimalType.getScale();
        // computed once for the column, not once per value; a negative scale multiplies the unscaled value
        final BigInteger scaleFactor = bigIntegerScaleFactor(decimalType);

        return new FixedWidthChunkReader<>(byteWidth, false, options, dataInput -> {
            final byte[] value = new byte[byteWidth];
            dataInput.readFully(value);
            if (LITTLE_ENDIAN) {
                // Decimal stored as native endian, need to swap bytes to make BigDecimal if native endian is LE
                byte temp;
                for (int i = 0; i < byteWidth / 2; i++) {
                    temp = value[i];
                    value[i] = value[(byteWidth - 1) - i];
                    value[(byteWidth - 1) - i] = temp;
                }
            }

            BigInteger unscaledValue = new BigInteger(value);
            if (scale == 0) {
                return unscaledValue;
            }
            return scale > 0 ? unscaledValue.divide(scaleFactor) : unscaledValue.multiply(scaleFactor);
        });
    }

    private static ChunkReader<WritableFloatChunk<Values>> decimalToFloat(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return FloatChunkReader.transformFrom(decimalToBigDecimal(arrowType, typeInfo, options),
                (src, dst, dstOffset) -> {
                    for (int ii = 0; ii < src.size(); ++ii) {
                        dst.set(dstOffset + ii, QueryLanguageFunctionUtils.floatCast(src.get(ii)));
                    }
                });
    }

    private static ChunkReader<WritableDoubleChunk<Values>> decimalToDouble(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return DoubleChunkReader.transformFrom(decimalToBigDecimal(arrowType, typeInfo, options),
                (src, dst, dstOffset) -> {
                    for (int ii = 0; ii < src.size(); ++ii) {
                        dst.set(dstOffset + ii, QueryLanguageFunctionUtils.doubleCast(src.get(ii)));
                    }
                });
    }

    private static ChunkReader<WritableObjectChunk<BigDecimal, Values>> decimalToBigDecimal(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Decimal decimalType = (ArrowType.Decimal) arrowType;
        final int byteWidth = decimalByteWidth(decimalType);
        final int scale = decimalType.getScale();

        return new FixedWidthChunkReader<>(byteWidth, false, options, dataInput -> {
            final byte[] value = new byte[byteWidth];
            dataInput.readFully(value);
            if (LITTLE_ENDIAN) {
                // Decimal stored as native endian, need to swap bytes to make BigDecimal if native endian is LE
                for (int ii = 0; ii < byteWidth / 2; ++ii) {
                    byte temp = value[ii];
                    value[ii] = value[byteWidth - 1 - ii];
                    value[byteWidth - 1 - ii] = temp;
                }
            }

            BigInteger unscaledValue = new BigInteger(value);
            return new BigDecimal(unscaledValue, scale);
        });
    }

    private static ChunkReader<WritableByteChunk<Values>> intToByte(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Int intType = (ArrowType.Int) arrowType;
        final int bitWidth = intType.getBitWidth();
        final boolean unsigned = !intType.getIsSigned();

        switch (bitWidth) {
            case 8:
                // note unsigned mappings to byte will overflow; but user has asked for this
                return new ByteChunkReader(options);
            case 16:
                // note chars/shorts may overflow; but user has asked for this
                if (unsigned) {
                    return toByteChunk(new CharChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                        for (int ii = 0; ii < length; ++ii) {
                            final char value = src.get(srcOffset + ii);
                            dst.set(dstOffset + ii, (byte) value);
                        }
                    });
                }
                return toByteChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (byte) value);
                    }
                });
            case 32:
                // note ints may overflow; but user has asked for this
                return toByteChunk(new IntChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final int value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (byte) value);
                    }
                });
            case 64:
                // note longs may overflow; but user has asked for this
                return toByteChunk(new LongChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final long value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (byte) value);
                    }
                });
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Unexpected bit width: " + bitWidth);
        }
    }

    private static ChunkReader<WritableShortChunk<Values>> intToShort(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Int intType = (ArrowType.Int) arrowType;
        final int bitWidth = intType.getBitWidth();
        final boolean unsigned = !intType.getIsSigned();

        switch (bitWidth) {
            case 8:
                final int byteMask = unsigned ? 0xFF : -1;
                return toShortChunk(new ByteChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final byte value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (short) (value & byteMask));
                    }
                });
            case 16:
                if (unsigned) {
                    return toShortChunk(new CharChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                        for (int ii = 0; ii < length; ++ii) {
                            final char value = src.get(srcOffset + ii);
                            dst.set(dstOffset + ii, (short) value);
                        }
                    });
                }
                return new ShortChunkReader(options);
            case 32:
                // note ints may overflow; but user has asked for this
                return toShortChunk(new IntChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final int value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (short) value);
                    }
                });
            case 64:
                // note longs may overflow; but user has asked for this
                return toShortChunk(new LongChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final long value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (short) value);
                    }
                });
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Unexpected bit width: " + bitWidth);
        }
    }

    private static ChunkReader<WritableIntChunk<Values>> intToInt(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Int intType = (ArrowType.Int) arrowType;
        final int bitWidth = intType.getBitWidth();
        final boolean unsigned = !intType.getIsSigned();

        switch (bitWidth) {
            case 8:
                final int byteMask = unsigned ? 0xFF : -1;
                return toIntChunk(new ByteChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final byte value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value & byteMask);
                    }
                });
            case 16:
                if (unsigned) {
                    return toIntChunk(new CharChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                        for (int ii = 0; ii < length; ++ii) {
                            final char value = src.get(srcOffset + ii);
                            dst.set(dstOffset + ii, value);
                        }
                    });
                }
                return toIntChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value);
                    }
                });
            case 32:
                // note unsigned int may overflow; but user has asked for this
                return new IntChunkReader(options);
            case 64:
                // note longs may overflow; but user has asked for this
                return toIntChunk(new LongChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final long value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (int) value);
                    }
                });
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Unexpected bit width: " + bitWidth);
        }
    }

    private static ChunkReader<WritableLongChunk<Values>> intToLong(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Int intType = (ArrowType.Int) arrowType;
        final int bitWidth = intType.getBitWidth();
        final boolean unsigned = !intType.getIsSigned();

        switch (bitWidth) {
            case 8:
                final int byteMask = unsigned ? 0xFF : -1;
                return toLongChunk(new ByteChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final byte value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value & byteMask);
                    }
                });
            case 16:
                if (unsigned) {
                    return toLongChunk(new CharChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                        for (int ii = 0; ii < length; ++ii) {
                            final char value = src.get(srcOffset + ii);
                            dst.set(dstOffset + ii, value);
                        }
                    });
                }
                return toLongChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value);
                    }
                });
            case 32:
                final long intMask = unsigned ? 0xFFFFFFFFL : -1L;
                return toLongChunk(new IntChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final int value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value & intMask);
                    }
                });
            case 64:
                // note unsigned long may overflow; but user has asked for this
                return new LongChunkReader(options);
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Unexpected bit width: " + bitWidth);
        }
    }

    private static ChunkReader<WritableObjectChunk<BigInteger, Values>> intToBigInt(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Int intType = (ArrowType.Int) arrowType;
        final int bitWidth = intType.getBitWidth();
        final boolean unsigned = !intType.getIsSigned();

        switch (bitWidth) {
            case 8:
                final int byteMask = unsigned ? 0xFF : -1;
                return toObjectChunk(new ByteChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final byte value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigInteger.valueOf(value & byteMask));
                    }
                });
            case 16:
                if (unsigned) {
                    return toObjectChunk(new CharChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                        for (int ii = 0; ii < length; ++ii) {
                            final char value = src.get(srcOffset + ii);
                            dst.set(dstOffset + ii, BigInteger.valueOf(value));
                        }
                    });
                }
                return toObjectChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigInteger.valueOf(value));
                    }
                });
            case 32:
                final long intMask = unsigned ? 0xFFFFFFFFL : -1L;
                return toObjectChunk(new IntChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final int value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigInteger.valueOf(value & intMask));
                    }
                });
            case 64:
                if (unsigned) {
                    return toObjectChunk(new LongChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                        for (int ii = 0; ii < length; ++ii) {
                            final long value = src.get(srcOffset + ii);
                            dst.set(dstOffset + ii, unsignedToBigInteger(value));
                        }
                    });
                }
                return toObjectChunk(new LongChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final long value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigInteger.valueOf(value));
                    }
                });
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Unexpected bit width: " + bitWidth);
        }
    }

    private static ChunkReader<WritableFloatChunk<Values>> intToFloat(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Int intType = (ArrowType.Int) arrowType;
        final int bitWidth = intType.getBitWidth();
        final boolean unsigned = !intType.getIsSigned();

        switch (bitWidth) {
            case 8:
                final int byteMask = unsigned ? 0xFF : -1;
                return toFloatChunk(new ByteChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final byte value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value & byteMask);
                    }
                });
            case 16:
                if (unsigned) {
                    return toFloatChunk(new CharChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                        for (int ii = 0; ii < length; ++ii) {
                            final char value = src.get(srcOffset + ii);
                            dst.set(dstOffset + ii, value);
                        }
                    });
                }
                return toFloatChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value);
                    }
                });
            case 32:
                if (unsigned) {
                    // the bits are read as a signed value, so an upper-half value is negative, and 2^31 is null
                    return FloatChunkReader.transformFrom(new IntChunkReader(options), (src, dst, dstOffset) -> {
                        for (int ii = 0; ii < src.size(); ++ii) {
                            dst.set(dstOffset + ii, QueryLanguageFunctionUtils.floatCast(src.get(ii)));
                        }
                    });
                }
                return toFloatChunk(new IntChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final int value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value);
                    }
                });
            case 64:
                if (unsigned) {
                    // the bits are read as a signed value, so an upper-half value is negative, and 2^63 is null
                    return FloatChunkReader.transformFrom(new LongChunkReader(options), (src, dst, dstOffset) -> {
                        for (int ii = 0; ii < src.size(); ++ii) {
                            dst.set(dstOffset + ii, QueryLanguageFunctionUtils.floatCast(src.get(ii)));
                        }
                    });
                }
                return toFloatChunk(new LongChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final long value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value);
                    }
                });
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Unexpected bit width: " + bitWidth);
        }
    }

    private static ChunkReader<WritableDoubleChunk<Values>> intToDouble(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Int intType = (ArrowType.Int) arrowType;
        final int bitWidth = intType.getBitWidth();
        final boolean unsigned = !intType.getIsSigned();

        switch (bitWidth) {
            case 8:
                final int byteMask = unsigned ? 0xFF : -1;
                return toDoubleChunk(new ByteChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final byte value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value & byteMask);
                    }
                });
            case 16:
                if (unsigned) {
                    return toDoubleChunk(new CharChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                        for (int ii = 0; ii < length; ++ii) {
                            final char value = src.get(srcOffset + ii);
                            dst.set(dstOffset + ii, value);
                        }
                    });
                }
                return toDoubleChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value);
                    }
                });
            case 32:
                if (unsigned) {
                    // the bits are read as a signed value, so an upper-half value is negative, and 2^31 is null
                    return DoubleChunkReader.transformFrom(new IntChunkReader(options), (src, dst, dstOffset) -> {
                        for (int ii = 0; ii < src.size(); ++ii) {
                            dst.set(dstOffset + ii, QueryLanguageFunctionUtils.doubleCast(src.get(ii)));
                        }
                    });
                }
                return toDoubleChunk(new IntChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final int value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value);
                    }
                });
            case 64:
                if (unsigned) {
                    // the bits are read as a signed value, so an upper-half value is negative, and 2^63 is null
                    return DoubleChunkReader.transformFrom(new LongChunkReader(options), (src, dst, dstOffset) -> {
                        for (int ii = 0; ii < src.size(); ++ii) {
                            dst.set(dstOffset + ii, QueryLanguageFunctionUtils.doubleCast(src.get(ii)));
                        }
                    });
                }
                return toDoubleChunk(new LongChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final long value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, value);
                    }
                });
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Unexpected bit width: " + bitWidth);
        }
    }

    private static ChunkReader<WritableObjectChunk<BigDecimal, Values>> intToBigDecimal(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Int intType = (ArrowType.Int) arrowType;
        final int bitWidth = intType.getBitWidth();
        final boolean unsigned = !intType.getIsSigned();

        switch (bitWidth) {
            case 8:
                final int byteMask = unsigned ? 0xFF : -1;
                return toObjectChunk(new ByteChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final byte value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigDecimal.valueOf(value & byteMask));
                    }
                });
            case 16:
                if (unsigned) {
                    return toObjectChunk(new CharChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                        for (int ii = 0; ii < length; ++ii) {
                            final char value = src.get(srcOffset + ii);
                            dst.set(dstOffset + ii, BigDecimal.valueOf(value));
                        }
                    });
                }
                return toObjectChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigDecimal.valueOf(value));
                    }
                });
            case 32:
                final long intMask = unsigned ? 0xFFFFFFFFL : -1L;
                return toObjectChunk(new IntChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final int value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigDecimal.valueOf(value & intMask));
                    }
                });
            case 64:
                if (unsigned) {
                    return toObjectChunk(new LongChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                        for (int ii = 0; ii < length; ++ii) {
                            final long value = src.get(srcOffset + ii);
                            dst.set(dstOffset + ii, new BigDecimal(unsignedToBigInteger(value)));
                        }
                    });
                }
                return toObjectChunk(new LongChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final long value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, BigDecimal.valueOf(value));
                    }
                });
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Unexpected bit width: " + bitWidth);
        }
    }

    private static ChunkReader<WritableCharChunk<Values>> intToChar(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final ArrowType.Int intType = (ArrowType.Int) arrowType;
        final int bitWidth = intType.getBitWidth();
        final boolean unsigned = !intType.getIsSigned();

        switch (bitWidth) {
            case 8:
                if (unsigned) {
                    // the bits are read as a signed value, so 128 is null and 255 becomes 65535, the null char
                    return CharChunkReader.transformFrom(new ByteChunkReader(options), (src, dst, dstOffset) -> {
                        for (int ii = 0; ii < src.size(); ++ii) {
                            dst.set(dstOffset + ii, QueryLanguageFunctionUtils.charCast(src.get(ii)));
                        }
                    });
                }
                return toCharChunk(new ByteChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final byte value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (char) value);
                    }
                });
            case 16:
                if (unsigned) {
                    return new CharChunkReader(options);
                }
                return toCharChunk(new ShortChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final short value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (char) value);
                    }
                });
            case 32:
                // note ints may overflow; but user has asked for this
                return toCharChunk(new IntChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final int value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (char) value);
                    }
                });
            case 64:
                // note longs may overflow; but user has asked for this
                return toCharChunk(new LongChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final long value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, (char) value);
                    }
                });
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Unexpected bit width: " + bitWidth);
        }
    }

    private static ChunkReader<WritableByteChunk<Values>> boolToBoolean(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        return new BooleanChunkReader();
    }

    /**
     * Returns the byte width of a fixed-size binary column's values, after checking that the schema declares a positive
     * width. Every value of a zero-width column is the same empty array, which the column's buffers do not bound, so
     * that a peer could make the reader allocate one array per declared row from a message of a few bytes.
     */
    private static int fixedSizeBinaryWidth(final ArrowType.FixedSizeBinary fixedSizeBinary) {
        final int byteWidth = fixedSizeBinary.getByteWidth();
        if (byteWidth < 1) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                    "Fixed-size binary declares a byte width of " + byteWidth + "; the width must be positive");
        }
        return byteWidth;
    }

    private static ChunkReader<WritableObjectChunk<byte[], Values>> fixedSizeBinaryToByteArray(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final int elementWidth = fixedSizeBinaryWidth((ArrowType.FixedSizeBinary) arrowType);
        return new FixedWidthChunkReader<>(elementWidth, false, options, (dataInput) -> {
            final byte[] value = new byte[elementWidth];
            dataInput.readFully(value);
            return value;
        });
    }

    private static ChunkReader<WritableObjectChunk<ByteVector, Values>> fixedSizeBinaryToByteVector(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final int elementWidth = fixedSizeBinaryWidth((ArrowType.FixedSizeBinary) arrowType);
        return new FixedWidthChunkReader<>(elementWidth, false, options, (dataInput) -> {
            final byte[] value = new byte[elementWidth];
            dataInput.readFully(value);
            return new ByteVectorDirect(value);
        });
    }

    private static ChunkReader<WritableObjectChunk<ByteBuffer, Values>> fixedSizeBinaryToByteBuffer(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        final int elementWidth = fixedSizeBinaryWidth((ArrowType.FixedSizeBinary) arrowType);
        return new FixedWidthChunkReader<>(elementWidth, false, options, (dataInput) -> {
            final byte[] value = new byte[elementWidth];
            dataInput.readFully(value);
            return ByteBuffer.wrap(value);
        });
    }

    private static ChunkReader<WritableObjectChunk<LocalDate, Values>> dateToLocalDate(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        /*
         * Date is either a 32-bit or 64-bit signed integer type representing an elapsed time since UNIX epoch
         * (1970-01-01), stored in either of two units:
         *
         * @formatter:off
         * - Milliseconds (64 bits) indicating UNIX time elapsed since the epoch (no leap seconds), where the values are
         * evenly divisible by 86400000
         * - Days (32 bits) since the UNIX epoch
         * @formatter:on
         */
        final ArrowType.Date dateType = (ArrowType.Date) arrowType;
        switch (dateType.getUnit()) {
            case DAY:
                return toObjectChunk(new IntChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final int value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, LocalDate.ofEpochDay(value));
                    }
                });
            case MILLISECOND:
                final long factor = Duration.ofDays(1).toMillis();
                return toObjectChunk(new LongChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final long value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, LocalDate.ofEpochDay(value / factor));
                    }
                });
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected date unit: " + dateType.getUnit());
        }
    }

    private static ChunkReader<WritableObjectChunk<Duration, Values>> intervalToDuration(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        // See intervalToPeriod's comment for more information on wire format.

        final ArrowType.Interval intervalType = (ArrowType.Interval) arrowType;
        switch (intervalType.getUnit()) {
            case YEAR_MONTH:
            case MONTH_DAY_NANO:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, String.format(
                        "Do not support %s interval to Duration conversion", intervalType));

            case DAY_TIME:
                return new FixedWidthChunkReader<>(Integer.BYTES * 2, false, options, dataInput -> {
                    final int days = dataInput.readInt();
                    final int millis = dataInput.readInt();
                    return Duration.ofSeconds(days * (24 * 60 * 60L), millis * 1_000_000L);
                });

            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected interval unit: " + intervalType.getUnit());
        }
    }

    private static ChunkReader<WritableObjectChunk<Period, Values>> intervalToPeriod(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        /*
         * A "calendar" interval which models types that don't necessarily have a precise duration without the context
         * of a base timestamp (e.g. days can differ in length during day light savings time transitions). All integers
         * in the types below are stored in the endianness indicated by the schema.
         *
         * @formatter:off
         * YEAR_MONTH:
         * Indicates the number of elapsed whole months, stored as 4-byte signed integers.
         *
         * DAY_TIME:
         * Indicates the number of elapsed days and milliseconds (no leap seconds), stored as 2 contiguous 32-bit signed
         * integers (8-bytes in total).
         *
         * MONTH_DAY_NANO:
         * A triple of the number of elapsed months, days, and nanoseconds. The values are stored
         * contiguously in 16-byte blocks. Months and days are encoded as 32-bit signed integers and nanoseconds is
         * encoded as a 64-bit signed integer. Nanoseconds does not allow for leap seconds.
         * @formatter:on
         *
         * Note: Period does not handle the time portion of DAY_TIME and MONTH_DAY_NANO. Arrow stores these in
         * PeriodDuration pairs.
         */
        final ArrowType.Interval intervalType = (ArrowType.Interval) arrowType;
        switch (intervalType.getUnit()) {
            case YEAR_MONTH:
                return toObjectChunk(new IntChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final int value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, Period.ofMonths(value));
                    }
                });
            case DAY_TIME:
                final long factor = Duration.ofDays(1).toMillis();
                return new FixedWidthChunkReader<>(Integer.BYTES * 2, false, options, dataInput -> {
                    final int days = dataInput.readInt();
                    final int millis = dataInput.readInt();
                    return Period.ofDays(days).plusDays(millis / factor);
                });
            case MONTH_DAY_NANO:
                final long nsPerDay = Duration.ofDays(1).toNanos();
                return new FixedWidthChunkReader<>(Integer.BYTES * 2 + Long.BYTES, false, options, dataInput -> {
                    final int months = dataInput.readInt();
                    final int days = dataInput.readInt();
                    final long nanos = dataInput.readLong();
                    return Period.of(0, months, days).plusDays(nanos / (nsPerDay));
                });
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected interval unit: " + intervalType.getUnit());
        }
    }

    private static ChunkReader<WritableObjectChunk<PeriodDuration, Values>> intervalToPeriodDuration(
            final ArrowType arrowType,
            final BarrageTypeInfo<Field> typeInfo,
            final BarrageOptions options) {
        // See intervalToPeriod's comment for more information on wire format.

        final ArrowType.Interval intervalType = (ArrowType.Interval) arrowType;
        switch (intervalType.getUnit()) {
            case YEAR_MONTH:
                return toObjectChunk(new IntChunkReader(options), (src, srcOffset, dst, dstOffset, length) -> {
                    for (int ii = 0; ii < length; ++ii) {
                        final int value = src.get(srcOffset + ii);
                        dst.set(dstOffset + ii, new PeriodDuration(Period.ofMonths(value), Duration.ZERO));
                    }
                });
            case DAY_TIME:
                return new FixedWidthChunkReader<>(Integer.BYTES * 2, false, options, dataInput -> {
                    final int days = dataInput.readInt();
                    final int millis = dataInput.readInt();
                    return new PeriodDuration(Period.ofDays(days), Duration.ofMillis(millis));
                });
            case MONTH_DAY_NANO:
                return new FixedWidthChunkReader<>(Integer.BYTES * 2 + Long.BYTES, false, options, dataInput -> {
                    final int months = dataInput.readInt();
                    final int days = dataInput.readInt();
                    final long nanos = dataInput.readLong();
                    return new PeriodDuration(Period.of(0, months, days), Duration.ofNanos(nanos));
                });
            default:
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "Unexpected interval unit: " + intervalType.getUnit());
        }
    }

    private static BigInteger unsignedToBigInteger(final long value) {
        final BigInteger signed = BigInteger.valueOf(value);
        return value < 0 ? signed.add(TWO_TO_THE_64) : signed;
    }

    // The helpers below convert the wire values before the null rows are set, so a value that has the bits of the wire
    // type's null value is not read as null.

    private static <WIRE extends WritableChunk<Values>> ChunkReader<WritableByteChunk<Values>> toByteChunk(
            final WireValueReader<WIRE> wireReader,
            final WireValueConvertingChunkReader.Converter<WIRE, WritableByteChunk<Values>> converter) {
        return new WireValueConvertingChunkReader<>(wireReader, WritableByteChunk::makeWritableChunk,
                WritableChunk::asWritableByteChunk, true, converter);
    }

    private static <WIRE extends WritableChunk<Values>> ChunkReader<WritableCharChunk<Values>> toCharChunk(
            final WireValueReader<WIRE> wireReader,
            final WireValueConvertingChunkReader.Converter<WIRE, WritableCharChunk<Values>> converter) {
        return new WireValueConvertingChunkReader<>(wireReader, WritableCharChunk::makeWritableChunk,
                WritableChunk::asWritableCharChunk, true, converter);
    }

    private static <WIRE extends WritableChunk<Values>> ChunkReader<WritableShortChunk<Values>> toShortChunk(
            final WireValueReader<WIRE> wireReader,
            final WireValueConvertingChunkReader.Converter<WIRE, WritableShortChunk<Values>> converter) {
        return new WireValueConvertingChunkReader<>(wireReader, WritableShortChunk::makeWritableChunk,
                WritableChunk::asWritableShortChunk, true, converter);
    }

    private static <WIRE extends WritableChunk<Values>> ChunkReader<WritableIntChunk<Values>> toIntChunk(
            final WireValueReader<WIRE> wireReader,
            final WireValueConvertingChunkReader.Converter<WIRE, WritableIntChunk<Values>> converter) {
        return new WireValueConvertingChunkReader<>(wireReader, WritableIntChunk::makeWritableChunk,
                WritableChunk::asWritableIntChunk, true, converter);
    }

    private static <WIRE extends WritableChunk<Values>> ChunkReader<WritableLongChunk<Values>> toLongChunk(
            final WireValueReader<WIRE> wireReader,
            final WireValueConvertingChunkReader.Converter<WIRE, WritableLongChunk<Values>> converter) {
        return new WireValueConvertingChunkReader<>(wireReader, WritableLongChunk::makeWritableChunk,
                WritableChunk::asWritableLongChunk, true, converter);
    }

    private static <WIRE extends WritableChunk<Values>> ChunkReader<WritableFloatChunk<Values>> toFloatChunk(
            final WireValueReader<WIRE> wireReader,
            final WireValueConvertingChunkReader.Converter<WIRE, WritableFloatChunk<Values>> converter) {
        return new WireValueConvertingChunkReader<>(wireReader, WritableFloatChunk::makeWritableChunk,
                WritableChunk::asWritableFloatChunk, true, converter);
    }

    private static <WIRE extends WritableChunk<Values>> ChunkReader<WritableDoubleChunk<Values>> toDoubleChunk(
            final WireValueReader<WIRE> wireReader,
            final WireValueConvertingChunkReader.Converter<WIRE, WritableDoubleChunk<Values>> converter) {
        return new WireValueConvertingChunkReader<>(wireReader, WritableDoubleChunk::makeWritableChunk,
                WritableChunk::asWritableDoubleChunk, true, converter);
    }

    private static <T, WIRE extends WritableChunk<Values>> ChunkReader<WritableObjectChunk<T, Values>> toObjectChunk(
            final WireValueReader<WIRE> wireReader,
            final WireValueConvertingChunkReader.Converter<WIRE, WritableObjectChunk<T, Values>> converter) {
        // skips the null rows: converting one would allocate for nothing, and can throw, as BigDecimal does for a NaN
        return new WireValueConvertingChunkReader<>(wireReader, WritableObjectChunk::makeWritableChunk,
                WritableChunk::asWritableObjectChunk, false, converter);
    }

    public static <T, WIRE_CHUNK_TYPE extends WritableChunk<Values>, CR extends ChunkReader<WIRE_CHUNK_TYPE>> ChunkReader<WritableObjectChunk<T, Values>> transformToObject(
            final CR wireReader,
            final BaseChunkReader.ChunkTransformer<WIRE_CHUNK_TYPE, WritableObjectChunk<T, Values>> wireTransform) {
        return new TransformingChunkReader<>(
                wireReader,
                WritableObjectChunk::makeWritableChunk,
                WritableChunk::asWritableObjectChunk,
                wireTransform);
    }
}
