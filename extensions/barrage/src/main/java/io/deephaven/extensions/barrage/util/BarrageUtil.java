//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import com.google.flatbuffers.Constants;
import com.google.flatbuffers.FlatBufferBuilder;
import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.ByteStringAccess;
import com.google.rpc.Code;
import io.deephaven.UncheckedDeephavenException;
import io.deephaven.api.util.NameValidator;
import io.deephaven.barrage.flatbuf.BarrageMessageType;
import io.deephaven.barrage.flatbuf.BarrageMessageWrapper;
import io.deephaven.barrage.flatbuf.BarrageSnapshotRequest;
import io.deephaven.barrage.flatbuf.BarrageSubscriptionRequest;
import io.deephaven.base.ArrayUtil;
import io.deephaven.base.ClassUtil;
import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.ObjectChunk;
import io.deephaven.chunk.WritableBooleanChunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.util.hashing.ChunkEquals;
import io.deephaven.engine.rowset.RowSequence;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetBuilderSequential;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.rowset.WritableRowSet;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.GridAttributes;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.impl.BaseTable;
import io.deephaven.engine.table.impl.UncoalescedTable;
import io.deephaven.engine.table.impl.ComparatorRegistry;
import io.deephaven.engine.table.impl.remote.ConstructSnapshot;
import io.deephaven.engine.table.impl.sources.ReinterpretUtils;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import io.deephaven.engine.table.impl.NotificationStepSource;
import io.deephaven.engine.exceptions.CancellationException;
import io.deephaven.engine.exceptions.SnapshotUnsuccessfulException;
import io.deephaven.engine.updategraph.ClockInconsistencyException;
import io.deephaven.engine.updategraph.UpdateGraph;
import io.deephaven.engine.updategraph.UpdateGraphWaitForbiddenException;
import io.deephaven.engine.updategraph.impl.PeriodicUpdateGraph;
import io.deephaven.extensions.barrage.BarrageMessageWriter;
import io.deephaven.extensions.barrage.BarrageMessageWriterImpl;
import io.deephaven.extensions.barrage.BarrageOptions;
import io.deephaven.extensions.barrage.ColumnEncoding;
import io.deephaven.engine.util.ColumnFormatting;
import io.deephaven.engine.util.input.InputTableUpdater;
import io.deephaven.extensions.barrage.BarragePerformanceLog;
import io.deephaven.extensions.barrage.BarrageSnapshotOptions;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.extensions.barrage.BarrageTypeInfo;
import io.deephaven.extensions.barrage.chunk.ChunkWriter;
import io.deephaven.extensions.barrage.chunk.DefaultChunkWriterFactory;
import io.deephaven.extensions.barrage.chunk.DictionaryWriterRegistryImpl;
import io.deephaven.extensions.barrage.chunk.ChunkReader;
import io.deephaven.extensions.barrage.chunk.vector.VectorExpansionKernel;
import io.deephaven.engine.table.impl.sources.NullValueColumnSource;
import io.deephaven.engine.table.impl.sources.SingleValueColumnSource;
import io.deephaven.engine.table.impl.sources.regioned.SymbolTableSource;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.proto.backplane.grpc.DeephavenTableMetadata;
import io.deephaven.proto.backplane.grpc.ExportedTableCreationResponse;
import io.deephaven.proto.backplane.grpc.InputTableMetadata;
import io.deephaven.proto.backplane.grpc.InputTableColumnInfo;
import io.deephaven.proto.flight.util.MessageHelper;
import io.deephaven.proto.flight.util.SchemaHelper;
import io.deephaven.proto.util.Exceptions;
import io.deephaven.util.mutable.MutableLong;
import io.deephaven.util.type.TypeUtils;
import io.deephaven.vector.ObjectVector;
import io.deephaven.vector.Vector;
import io.grpc.stub.StreamObserver;
import org.apache.arrow.flatbuf.KeyValue;
import org.apache.arrow.flatbuf.Message;
import org.apache.arrow.util.Collections2;
import org.apache.arrow.vector.PeriodDuration;
import org.apache.arrow.vector.types.IntervalUnit;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.commons.lang3.mutable.MutableObject;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.lang.reflect.Array;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.Period;
import java.time.ZonedDateTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.BitSet;
import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.BiConsumer;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.IntFunction;
import java.util.function.ToIntFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.util.stream.Stream;

public class BarrageUtil {
    /**
     * Re-usable constant for the "true" value.
     */
    private static final String TRUE_STRING = Boolean.toString(true);

    public static final BarrageSubscriptionOptions DEFAULT_SUBSCRIPTION_OPTIONS =
            BarrageSubscriptionOptions.builder().build();
    public static final BarrageSnapshotOptions DEFAULT_SNAPSHOT_OPTIONS =
            BarrageSnapshotOptions.builder().build();

    public static final long FLATBUFFER_MAGIC = 0x6E687064;

    private static final Logger log = LoggerFactory.getLogger(BarrageUtil.class);

    public static final double TARGET_SNAPSHOT_PERCENTAGE =
            Configuration.getInstance().getDoubleForClassWithDefault(BarrageUtil.class,
                    "targetSnapshotPercentage", 0.25);

    public static final long MIN_SNAPSHOT_CELL_COUNT =
            Configuration.getInstance().getLongForClassWithDefault(BarrageUtil.class,
                    "minSnapshotCellCount", 1L << 13);
    public static final long MAX_SNAPSHOT_CELL_COUNT =
            Configuration.getInstance().getLongForClassWithDefault(BarrageUtil.class,
                    "maxSnapshotCellCount", 1L << 24);

    /** Global switch: when false, auto-inference never selects REE; user-supplied schema REE is always honored. */
    static final boolean REE_AUTO_DETECT_ENABLED =
            Configuration.getInstance().getBooleanWithDefault("BarrageUtil.ree.autoDetectEnabled", true);

    /**
     * Global switch: when false, auto-inference never selects dictionary encoding; user-supplied schema dictionary
     * encoding is always honored. Only String and other Object columns are eligible for dictionary auto-detection.
     */
    static final boolean DICT_AUTO_DETECT_ENABLED =
            Configuration.getInstance().getBooleanWithDefault("BarrageUtil.dictionary.autoDetectEnabled", true);

    /**
     * Whether to sample columns at schema-inference time to detect low-cardinality patterns for dictionary
     * auto-encoding. Symbol-table-backed columns are detected structurally regardless of this switch.
     */
    static final boolean DICT_SAMPLING_ENABLED =
            Configuration.getInstance().getBooleanWithDefault("BarrageUtil.dictionary.samplingEnabled", true);

    /**
     * Maximum ratio of (estimated distinct values / sampled rows) that triggers dictionary auto-encoding for a String
     * or Object column. At the default of 0.1, at least 90% of the sampled rows must be repeats of an already-seen
     * value.
     */
    private static final double DICT_CARDINALITY_RATIO_THRESHOLD =
            Configuration.getInstance().getDoubleWithDefault("BarrageUtil.dictionary.cardinalityRatioThreshold", 0.1);

    /** Whether to sample columns at schema-inference time to detect run patterns for REE auto-encoding. */
    static final boolean REE_SAMPLING_ENABLED =
            Configuration.getInstance().getBooleanWithDefault("BarrageUtil.ree.samplingEnabled", true);

    /** Number of rows to sample per column when estimating run ratios. */
    private static final int REE_SAMPLE_SIZE =
            Configuration.getInstance().getIntegerWithDefault("BarrageUtil.ree.sampleSize", 1024);

    /**
     * Maximum ratio of (estimated runs / sampled rows) that triggers REE auto-encoding. At the default of 0.5, a column
     * must average at least 2 rows per run to be encoded.
     */
    private static final double REE_RUN_RATIO_THRESHOLD =
            Configuration.getInstance().getDoubleWithDefault("BarrageUtil.ree.runRatioThreshold", 0.5);

    /**
     * Minimum table row count before sampling is attempted; too few rows make the estimate noisy. Must be strictly less
     * than {@link #REE_SAMPLE_SIZE}.
     */
    static final int REE_MIN_SAMPLE_SIZE =
            Configuration.getInstance().getIntegerWithDefault("BarrageUtil.ree.minSampleSize", 16);

    /**
     * Note that arrow's wire format states that Timestamps without timezones are not UTC -- that they are no timezone
     * at all. It's very important that we mark these times as UTC.
     */
    public static final ArrowType.Timestamp NANO_SINCE_EPOCH_TYPE =
            new ArrowType.Timestamp(TimeUnit.NANOSECOND, "UTC");

    /**
     * By default we'll use nanosecond resolution for Duration columns.
     */
    public static final ArrowType.Duration NANO_DURATION_TYPE =
            new ArrowType.Duration(TimeUnit.NANOSECOND);

    /**
     * The name of the attribute that indicates that a table is flat.
     */
    public static final String TABLE_ATTRIBUTE_IS_FLAT = "IsFlat";

    /**
     * The Apache Arrow metadata prefix for Deephaven attributes.
     */
    public static final String ATTR_DH_PREFIX = "deephaven:";

    /**
     * The deephaven metadata tag to indicate an attribute.
     */
    private static final String ATTR_ATTR_TAG = "attribute";

    /**
     * The deephaven metadata tag to indicate an attribute's type.
     */
    private static final String ATTR_ATTR_TYPE_TAG = "attribute_type";

    /**
     * The deephaven metadata tag to indicate the deephaven column type.
     */
    public static final String ATTR_TYPE_TAG = "type";

    /**
     * The deephaven metadata tag to indicate the deephaven column component type.
     */
    public static final String ATTR_COMPONENT_TYPE_TAG = "componentType";

    /**
     * The deephaven metadata tag to indicate the input table information.
     */
    public static final String ATTR_PROTO_METADATA_TAG = "tableMetadata";

    private static final boolean ENFORCE_FLATBUFFER_VERSION_CHECK =
            Configuration.getInstance().getBooleanWithDefault("barrage.version.check", true);

    static {
        verifyFlatbufferCompatibility(Message.class);
        verifyFlatbufferCompatibility(BarrageMessageWrapper.class);
    }

    private static void verifyFlatbufferCompatibility(Class<?> clazz) {
        try {
            clazz.getMethod("ValidateVersion").invoke(null);
        } catch (InvocationTargetException e) {
            Throwable targetException = e.getTargetException();
            if (targetException instanceof NoSuchMethodError) {
                // Caused when the reflective method is found and cannot be used because the flatbuffer version doesn't
                // match
                String requiredVersion = extractFlatBufferVersion(targetException.getMessage())
                        .orElseThrow(() -> new UncheckedDeephavenException(
                                "FlatBuffers version mismatch, can't read expected version", targetException));
                Optional<String> foundVersion = Arrays.stream(Constants.class.getDeclaredMethods())
                        .map(Method::getName)
                        .map(BarrageUtil::extractFlatBufferVersion)
                        .filter(Optional::isPresent)
                        .map(Optional::get)
                        .findFirst();
                String dependentLibrary = clazz.getPackage().getSpecificationTitle();
                final String message;
                if (foundVersion.isEmpty()) {
                    message = "Library '" + dependentLibrary + "' requires FlatBuffer " + requiredVersion
                            + ", cannot detect present version";
                } else {
                    message = "Library '" + dependentLibrary + "' requires FlatBuffer " + requiredVersion + ", found "
                            + foundVersion.get();
                }
                if (ENFORCE_FLATBUFFER_VERSION_CHECK) {
                    throw new UncheckedDeephavenException(message);
                } else {
                    log.warn().append(message).endl();
                }
            } else {
                throw new UncheckedDeephavenException("Cannot validate flatbuffer compatibility, unexpected exception",
                        targetException);
            }
        } catch (IllegalAccessException e) {
            throw new UncheckedDeephavenException(
                    "Cannot validate flatbuffer compatibility, " + clazz + "'s ValidateVersion() isn't accessible!", e);
        } catch (NoSuchMethodException e) {
            // Caused when the type isn't actually a flatbuffer Table (or the codegen format has changed)
            throw new UncheckedDeephavenException(
                    "Cannot validate flatbuffer compatibility, " + clazz + " is not a flatbuffer table!", e);
        }
    }

    private static Optional<String> extractFlatBufferVersion(String method) {
        Matcher matcher = Pattern.compile("FLATBUFFERS_([0-9]+)_([0-9]+)_([0-9]+)").matcher(method);

        if (matcher.find()) {
            if (Integer.valueOf(matcher.group(1)) <= 2) {
                // semver, third decimal doesn't matter
                return Optional.of(matcher.group(1) + "." + matcher.group(2) + ".x");
            }
            // "date" version, all three components should be shown
            return Optional.of(matcher.group(1) + "." + matcher.group(2) + "." + matcher.group(3));
        }
        return Optional.empty();
    }

    /**
     * These are the types that get special encoding but are otherwise not primitives. TODO (core#58): add custom
     * barrage serialization/deserialization support
     */
    @SuppressWarnings("unchecked")
    private static final Set<Class<?>> supportedTypes = new HashSet<>(Collections2.asImmutableList(
            BigDecimal.class,
            BigInteger.class,
            Boolean.class,
            Duration.class,
            Instant.class,
            LocalDate.class,
            LocalTime.class,
            Period.class,
            PeriodDuration.class,
            Schema.class,
            String.class,
            ZonedDateTime.class));

    /**
     * Create a subscription request payload to be sent via DoExchange.
     *
     * @param ticketId the ticket id of the table to subscribe to
     * @param options the barrage options
     * @return the subscription request payload
     */
    public static byte[] createSubscriptionRequestMetadataBytes(
            final byte @NotNull [] ticketId,
            @Nullable final BarrageSubscriptionOptions options) {
        return createSubscriptionRequestMetadataBytes(ticketId, options, null, null, false);
    }

    /**
     * Create a subscription request payload to be sent via DoExchange.
     *
     * @param ticketId the ticket id of the table to subscribe to
     * @param options the barrage options
     * @param viewport the viewport to subscribe to
     * @param columns the columns to subscribe to
     * @param reverseViewport whether to reverse the viewport
     * @return the subscription request payload
     */
    public static byte[] createSubscriptionRequestMetadataBytes(
            final byte @NotNull [] ticketId,
            @Nullable final BarrageSubscriptionOptions options,
            @Nullable final RowSet viewport,
            @Nullable final BitSet columns,
            final boolean reverseViewport) {
        return createSubscriptionRequestMetadataBytes(ticketId, options,
                viewport != null ? BarrageProtoUtil.toByteBuffer(viewport) : null,
                columns == null ? null : columns.toByteArray(), reverseViewport,
                BarrageMessageType.BarrageSubscriptionRequest);
    }

    /**
     * Create a subscription request payload to be sent via DoExchange.
     *
     * @param ticketId the ticket id of the table to subscribe to
     * @param options the barrage options
     * @param viewportBuffer the viewport to subscribe to, already converted to a ByteBuffer
     * @param columns the columns to subscribe to
     * @param reverseViewport whether to reverse the viewport
     * @param requestType the type of the request
     * @return the subscription request payload
     */
    public static byte[] createSubscriptionRequestMetadataBytes(
            final byte @NotNull [] ticketId,
            @Nullable final BarrageSubscriptionOptions options,
            final @Nullable ByteBuffer viewportBuffer,
            final byte @Nullable [] columns,
            final boolean reverseViewport,
            final byte requestType) {

        final FlatBufferBuilder metadata = new FlatBufferBuilder();

        int colOffset = 0;
        if (columns != null) {
            colOffset = BarrageSubscriptionRequest.createColumnsVector(metadata, columns);
        }
        int vpOffset = 0;
        if (viewportBuffer != null) {
            vpOffset = BarrageSubscriptionRequest.createViewportVector(
                    metadata, viewportBuffer);
        }
        int optOffset = 0;
        if (options != null) {
            optOffset = options.appendTo(metadata);
        }

        final int ticOffset = BarrageSubscriptionRequest.createTicketVector(metadata, ticketId);
        BarrageSubscriptionRequest.startBarrageSubscriptionRequest(metadata);
        BarrageSubscriptionRequest.addColumns(metadata, colOffset);
        BarrageSubscriptionRequest.addViewport(metadata, vpOffset);
        BarrageSubscriptionRequest.addSubscriptionOptions(metadata, optOffset);
        BarrageSubscriptionRequest.addTicket(metadata, ticOffset);
        BarrageSubscriptionRequest.addReverseViewport(metadata, reverseViewport);
        metadata.finish(BarrageSubscriptionRequest.endBarrageSubscriptionRequest(metadata));

        final FlatBufferBuilder wrapper = new FlatBufferBuilder();
        final int innerOffset = wrapper.createByteVector(metadata.dataBuffer());
        wrapper.finish(BarrageMessageWrapper.createBarrageMessageWrapper(
                wrapper,
                BarrageUtil.FLATBUFFER_MAGIC,
                requestType,
                innerOffset));
        return wrapper.sizedByteArray();
    }

    /**
     * Create a snapshot request payload to be sent via DoExchange.
     *
     * @param ticketId the ticket id of the table to subscribe to
     * @param options the barrage options
     * @return the subscription request payload
     */
    public static byte[] createSnapshotRequestMetadataBytes(
            final byte @NotNull [] ticketId,
            @Nullable final BarrageSnapshotOptions options) {
        return createSnapshotRequestMetadataBytes(ticketId, options, null, null, false);
    }

    /**
     * Create a subscription request payload to be sent via DoExchange.
     *
     * @param ticketId the ticket id of the table to subscribe to
     * @param options the barrage options
     * @param viewport the viewport to subscribe to
     * @param columns the columns to subscribe to
     * @param reverseViewport whether to reverse the viewport
     * @return the subscription request payload
     */
    static public byte[] createSnapshotRequestMetadataBytes(
            final byte @NotNull [] ticketId,
            @Nullable final BarrageSnapshotOptions options,
            @Nullable final RowSet viewport,
            @Nullable final BitSet columns,
            final boolean reverseViewport) {

        final FlatBufferBuilder metadata = new FlatBufferBuilder();

        int colOffset = 0;
        if (columns != null) {
            colOffset = BarrageSnapshotRequest.createColumnsVector(metadata, columns.toByteArray());
        }
        int vpOffset = 0;
        if (viewport != null) {
            vpOffset = BarrageSnapshotRequest.createViewportVector(
                    metadata, BarrageProtoUtil.toByteBuffer(viewport));
        }
        int optOffset = 0;
        if (options != null) {
            optOffset = options.appendTo(metadata);
        }

        final int ticOffset = BarrageSnapshotRequest.createTicketVector(metadata, ticketId);
        BarrageSnapshotRequest.startBarrageSnapshotRequest(metadata);
        BarrageSnapshotRequest.addColumns(metadata, colOffset);
        BarrageSnapshotRequest.addViewport(metadata, vpOffset);
        BarrageSnapshotRequest.addSnapshotOptions(metadata, optOffset);
        BarrageSnapshotRequest.addTicket(metadata, ticOffset);
        BarrageSnapshotRequest.addReverseViewport(metadata, reverseViewport);
        metadata.finish(BarrageSnapshotRequest.endBarrageSnapshotRequest(metadata));

        final FlatBufferBuilder wrapper = new FlatBufferBuilder();
        final int innerOffset = wrapper.createByteVector(metadata.dataBuffer());
        wrapper.finish(BarrageMessageWrapper.createBarrageMessageWrapper(
                wrapper,
                BarrageUtil.FLATBUFFER_MAGIC,
                BarrageMessageType.BarrageSnapshotRequest,
                innerOffset));
        return wrapper.sizedByteArray();
    }

    /**
     * Create a snapshot request payload to be sent via DoExchange.
     *
     * @param ticketId the ticket id of the table to subscribe to
     * @param options the barrage options
     * @return the subscription request payload
     */
    public static byte[] createSerializationOptionsMetadataBytes(
            final byte @NotNull [] ticketId,
            @Nullable final BarrageSubscriptionOptions options) {
        final FlatBufferBuilder metadata = new FlatBufferBuilder();

        int optOffset = 0;
        if (options != null) {
            optOffset = options.appendTo(metadata);
        }

        final int ticOffset = BarrageSubscriptionRequest.createTicketVector(metadata, ticketId);
        BarrageSubscriptionRequest.startBarrageSubscriptionRequest(metadata);
        BarrageSubscriptionRequest.addColumns(metadata, 0);
        BarrageSubscriptionRequest.addViewport(metadata, 0);
        BarrageSubscriptionRequest.addSubscriptionOptions(metadata, optOffset);
        BarrageSubscriptionRequest.addTicket(metadata, ticOffset);
        BarrageSubscriptionRequest.addReverseViewport(metadata, false);
        metadata.finish(BarrageSubscriptionRequest.endBarrageSubscriptionRequest(metadata));

        final FlatBufferBuilder wrapper = new FlatBufferBuilder();
        final int innerOffset = wrapper.createByteVector(metadata.dataBuffer());
        wrapper.finish(BarrageMessageWrapper.createBarrageMessageWrapper(
                wrapper,
                BarrageUtil.FLATBUFFER_MAGIC,
                BarrageMessageType.BarrageSerializationOptions,
                innerOffset));
        return wrapper.sizedByteArray();
    }

    public static ByteString schemaBytesFromTable(@NotNull final Table table) {
        return schemaBytes(fbb -> makeTableSchemaPayload(fbb, DEFAULT_SNAPSHOT_OPTIONS, table));
    }

    public static ByteString schemaBytesFromTableDefinition(
            @NotNull final TableDefinition tableDefinition,
            @NotNull final Map<String, Object> attributes,
            final boolean isFlat) {
        return schemaBytes(fbb -> makeSchema(DEFAULT_SNAPSHOT_OPTIONS, tableDefinition, attributes, isFlat)
                .getSchema(fbb));
    }

    public static Schema schemaFromTable(@NotNull final Table table) {
        return schemaForTable(DEFAULT_SNAPSHOT_OPTIONS, table);
    }

    /**
     * Returns the schema {@code table} is written with under {@code options}. A request that sends a schema message and
     * then a snapshot should compute this once and pass it to both, through
     * {@link #createAndSendSnapshot(BarrageMessageWriter.Factory, BaseTable, BitSet, RowSet, boolean, BarrageSnapshotOptions, Schema, StreamObserver, BarragePerformanceLog.SnapshotMetricsHelper)}:
     * inferred encodings come from sampling the table's current data, so two computations for a ticking table may
     * choose different encodings, and the client would then be told one encoding and sent another.
     *
     * @param options the options the table is written with
     * @param table the table
     * @return the schema
     */
    public static Schema schemaFromTable(@NotNull final BarrageOptions options, @NotNull final Table table) {
        return schemaForTable(options, table);
    }

    /**
     * Returns column {@code column}'s encoding in {@code schema}: the run-end encoding, dictionary encoding, or both
     * that the field applies over the column's wire type. {@code schema} may be any Barrage schema, such as one from
     * {@link BarrageSchemaBuilder#build()}, an uploaded table's {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}, or
     * {@link #schemaFromTable(Table)}, which shows the encodings auto-detection picks for a table without an attribute.
     *
     * @param schema the schema
     * @param column the column name
     * @return the encoding, or empty when the column is sent unencoded
     * @throws IllegalArgumentException if {@code schema} has no field named {@code column}, or the field is run-end
     *         encoded but breaks {@link #runEndFieldProblem(Field) the run-end rule}
     */
    public static Optional<ColumnEncoding> schemaColumnEncoding(
            @NotNull final Schema schema,
            @NotNull final String column) {
        return Optional.ofNullable(encodingOf(schemaField(schema, column)));
    }

    /**
     * Returns column {@code column}'s unencoded field in {@code schema}: the wire type, with children, nullability, and
     * metadata, without the run-end or top-level dictionary encoding {@link #schemaColumnEncoding(Schema, String)}
     * returns. For a run-end encoded field, the metadata merges the field's own metadata with the values child's, the
     * child's keys winning.
     *
     * @param schema the schema
     * @param column the column name
     * @return the unencoded field
     * @throws IllegalArgumentException if {@code schema} has no field named {@code column}, or the field is run-end
     *         encoded but breaks {@link #runEndFieldProblem(Field) the run-end rule}
     */
    public static Field schemaWireField(@NotNull final Schema schema, @NotNull final String column) {
        return decodeField(schemaField(schema, column)).logical;
    }

    /**
     * Checks {@code schema} as the {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} of {@code table}. Same as
     * {@link #schemaCheckCompatibility(Schema, TableDefinition) schemaCheckCompatibility(schema,
     * table.getDefinition())}.
     *
     * @param schema the schema
     * @param table the table the schema is for
     * @throws IllegalArgumentException listing every problem found
     */
    public static void schemaCheckCompatibility(@NotNull final Schema schema, @NotNull final Table table) {
        Objects.requireNonNull(table, "table");
        schemaCheckCompatibility(schema, table.getDefinition());
    }

    /**
     * Checks {@code schema} as the {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} of a table with {@code definition}, and
     * reports every problem at once, so a schema can be fixed before an export fails. The checks:
     * <ul>
     * <li>each field names a different column of {@code definition}, as the export requires; the export sends the
     * fields in schema order and leaves out a column the schema does not name;</li>
     * <li>the server can write each column's Java type as the column's wire type;</li>
     * <li>each encoding applies to the column's wire type and Java type: no dictionary over a list, a union, or a map,
     * or on an array, {@code Vector}, or {@code Map} column, and no unsigned dictionary index.</li>
     * </ul>
     * {@code schema} may come from {@link BarrageSchemaBuilder#build()} or from anywhere else.
     *
     * @param schema the schema
     * @param definition the definition of the table the schema is for
     * @throws IllegalArgumentException listing every problem found
     */
    public static void schemaCheckCompatibility(
            @NotNull final Schema schema,
            @NotNull final TableDefinition definition) {
        BarrageSchemaBuilder.checkCompatibility(
                Objects.requireNonNull(schema, "schema"), Objects.requireNonNull(definition, "definition"));
    }

    private static Field schemaField(@NotNull final Schema schema, @NotNull final String column) {
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(column, "column");
        for (final Field field : schema.getFields()) {
            if (field.getName().equals(column)) {
                return field;
            }
        }
        throw new IllegalArgumentException("The schema has no field " + column + "; fields are "
                + schema.getFields().stream().map(Field::getName).collect(Collectors.toList()));
    }

    private static Schema schemaForTable(
            @NotNull final BarrageOptions options,
            @NotNull final Table table) {
        // An explicit schema is followed exactly, so auto-detection never overrides an explicit choice. Otherwise the
        // encodings come from the live table data when either the REE or the dictionary auto-detect enable is set. In
        // both cases the export adds Deephaven field metadata from the table definition so clients always receive
        // complete type information.
        final boolean encodingsFromAttribute = table.hasAttribute(Table.BARRAGE_SCHEMA_ATTRIBUTE);
        final Schema baseSchema = encodingsFromAttribute
                ? attributeBaseSchema(table.getAttributes(), table.getDefinition())
                : BarrageSchemaBuilder.from(table, true).build();
        final Schema schema =
                makeExportSchema(options, table.getDefinition(), table.getAttributes(), table.isFlat(), baseSchema);
        logSchemaForTable(table, baseSchema, encodingsFromAttribute, schema);
        return schema;
    }

    /**
     * Returns the fields an explicit {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} sends, before the export adds metadata: the
     * attribute's fields, in the attribute's order, as {@link BarrageSchemaBuilder#build()} writes them, with every
     * dictionary numbered from 0. As {@link BarrageSchemaBuilder#from(Schema)} does, the import drops the
     * {@code deephaven:} keys the export generates from the table, so the table, not the attribute, supplies the
     * descriptions, sortability, and other display metadata; {@code deephaven:type}, {@code deephaven:componentType},
     * and keys outside the {@code deephaven:} prefix are kept.
     *
     * @param attributes the attributes of the table being exported, holding the schema attribute
     * @param definition the definition of the table being exported
     * @return the attribute's fields, encoded
     * @throws IllegalStateException if the attribute is not a schema
     * @throws IllegalArgumentException if the attribute does not fit the table, listing every problem
     *         {@link #schemaCheckCompatibility(Schema, TableDefinition)} reports; the server's error transformer hides
     *         the message from a remote client, which sees only "Details Logged w/ID"
     */
    private static Schema attributeBaseSchema(
            @NotNull final Map<String, Object> attributes,
            @NotNull final TableDefinition definition) {
        final Object attribute = attributes.get(Table.BARRAGE_SCHEMA_ATTRIBUTE);
        if (!(attribute instanceof Schema)) {
            throw new IllegalStateException(Table.BARRAGE_SCHEMA_ATTRIBUTE + " must hold an Arrow Schema, not "
                    + (attribute == null ? "null" : attribute.getClass().getName()));
        }
        final Schema schema = (Schema) attribute;
        // verify compatibility here instead of waiting for the export to fail
        BarrageSchemaBuilder.checkCompatibility(schema, definition);
        return attributeBaseSchema(schema);
    }

    /**
     * Returns {@code schema}'s fields as {@link BarrageSchemaBuilder#build()} writes them, without checking the fields
     * against a table.
     *
     * @param schema a {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}
     * @return the attribute's fields, encoded
     * @throws IllegalStateException if two fields share a name, or a field cannot be sent
     */
    private static Schema attributeBaseSchema(@NotNull final Schema schema) {
        try {
            return BarrageSchemaBuilder.from(schema).build();
        } catch (final IllegalArgumentException e) {
            throw new IllegalStateException(Table.BARRAGE_SCHEMA_ATTRIBUTE + " cannot be sent: " + e.getMessage()
                    + ". Run BarrageUtil.schemaCheckCompatibility(schema, table) to list every problem.", e);
        }
    }

    /**
     * Logs the wire encodings chosen for {@code table} at DEBUG, and the complete Arrow schema at TRACE. Enable either
     * by raising the level of this class's logger; neither the encoding summary nor the (much larger) schema text is
     * rendered unless the corresponding level is enabled, so a quiet logger costs only the level check.
     *
     * @param table the table being exported
     * @param baseSchema the fields sent for {@code table}, encoded, before the export adds metadata
     * @param encodingsFromAttribute whether the encodings came from an explicit {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}
     *        rather than from auto-detection
     * @param schema the resulting schema
     */
    private static void logSchemaForTable(
            @NotNull final Table table,
            @NotNull final Schema baseSchema,
            final boolean encodingsFromAttribute,
            @NotNull final Schema schema) {
        if (!log.isDebugEnabled()) {
            return;
        }

        // Prefer the key the user already uses to name this table in the Barrage performance logs.
        final String performanceKey = BarragePerformanceLog.getKeyFor(table);
        final String tableKey = performanceKey == null ? table.getDescription() : performanceKey;

        final String source;
        if (encodingsFromAttribute) {
            source = "explicit " + Table.BARRAGE_SCHEMA_ATTRIBUTE;
        } else if (REE_AUTO_DETECT_ENABLED || DICT_AUTO_DETECT_ENABLED) {
            source = "auto-detection";
        } else {
            source = "auto-detection (disabled)";
        }

        final StringBuilder encodingSummary = new StringBuilder();
        for (final Field field : baseSchema.getFields()) {
            final ColumnEncoding encoding = encodingOf(field);
            if (encoding == null) {
                continue;
            }
            if (encodingSummary.length() > 0) {
                encodingSummary.append(", ");
            }
            encodingSummary.append(field.getName()).append('=');
            if (encoding.isRunEndEncoded()) {
                encodingSummary.append("REE(").append(encoding.runEndWidth()).append(')');
            }
            if (encoding.isDictionaryEncoded()) {
                if (encoding.isRunEndEncoded()) {
                    encodingSummary.append('+');
                }
                encodingSummary.append("DICT(").append(encoding.dictWidth()).append(')');
            }
        }
        if (encodingSummary.length() == 0) {
            encodingSummary.append("none");
        }

        log.debug().append("Barrage schema for ").append(tableKey)
                .append(": ").append(baseSchema.getFields().size())
                .append(" columns, encodings from ").append(source)
                .append(": ").append(encodingSummary).endl();

        if (log.isTraceEnabled()) {
            // Schema.toString() renders every field (and its encoding) on a single line; Schema.toJson() would be
            // more detailed, but embeds newlines in the log entry.
            log.trace().append("Barrage schema for ").append(tableKey)
                    .append(": ").append(schema.toString()).endl();
        }
    }

    /**
     * Returns the encoding {@code field} carries, or {@code null} when the field is neither run-end nor dictionary
     * encoded. Run-end encoding is expressed on the field itself; the dictionary, if any, lives on the run-end encoded
     * field's values child, or on the field itself for a column that is only dictionary encoded.
     *
     * @param field a top-level schema field
     * @return the field's encoding, or {@code null} for none
     */
    @Nullable
    private static ColumnEncoding encodingOf(@NotNull final Field field) {
        ColumnEncoding encoding = null;
        final Field dictBearingField;
        if (field.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded) {
            final String problem = runEndFieldProblem(field);
            if (problem != null) {
                throw new IllegalArgumentException("Run-end encoded field " + field.getName() + ": " + problem);
            }
            final List<Field> children = field.getChildren();
            final int bitWidth = ((ArrowType.Int) children.get(0).getType()).getBitWidth();
            encoding = ColumnEncoding.of(ColumnEncoding.RunEndWidth.fromBitWidth(bitWidth), null);
            dictBearingField = children.get(1);
        } else {
            dictBearingField = field;
        }

        if (dictBearingField != null && isDictionaryEncoded(dictBearingField)) {
            final org.apache.arrow.vector.types.pojo.DictionaryEncoding dict = dictBearingField.getDictionary();
            final int bitWidth = (dict.getIndexType() instanceof ArrowType.Int)
                    ? dict.getIndexType().getBitWidth()
                    : 32; // 32 bit if not specified
            final ColumnEncoding.DictWidth dictWidth = ColumnEncoding.DictWidth.fromBitWidth(bitWidth);
            encoding = encoding == null
                    ? ColumnEncoding.of(null, dictWidth)
                    : encoding.withDictionary(dictWidth);
        }
        return encoding;
    }

    /**
     * Checks a run-end encoded field against the Arrow format and what Deephaven sends: exactly a {@code run_ends} and
     * a {@code values} child, with {@code run_ends} a signed 16, 32, or 64 bit integer that is not dictionary encoded,
     * and no dictionary on the run-end field itself. The writer and the reader size the run ends from the
     * {@code run_ends} type, and the writer sends plain run ends, so a field that breaks the rule fails only when data
     * is sent. A dictionary on the run-end field itself saves nothing, and the export would drop the dictionary.
     *
     * @param field a run-end encoded field
     * @return what breaks the rule, or {@code null} when the field follows the rule
     */
    @Nullable
    static String runEndFieldProblem(@NotNull final Field field) {
        if (field.getDictionary() != null) {
            return "the dictionary must be on the values child (RunEndEncoded<Dictionary<values>>), not on the run-end"
                    + " field";
        }
        final List<Field> children = field.getChildren();
        if (children.size() != 2) {
            return "a run-end field needs exactly a run_ends and a values child, not " + children.size() + " children";
        }
        final ArrowType runEnds = children.get(0).getType();
        if (!(runEnds instanceof ArrowType.Int) || !((ArrowType.Int) runEnds).getIsSigned()
                || ((ArrowType.Int) runEnds).getBitWidth() < 16) {
            return "run_ends must be a signed 16, 32, or 64 bit integer, not " + runEnds;
        }
        if (children.get(0).getDictionary() != null) {
            return "run_ends must not be dictionary encoded";
        }
        return null;
    }

    /**
     * A top-level schema field split into the unencoded field and the encoding applied to the unencoded field; see
     * {@link #decodeField(Field)}.
     */
    static final class DecodedField {
        /** The field without run-end or dictionary encoding, named after the column. */
        final Field logical;
        /** The encoding of the original field, or {@code null} for none. */
        @Nullable
        final ColumnEncoding encoding;

        DecodedField(@NotNull final Field logical, @Nullable final ColumnEncoding encoding) {
            this.logical = logical;
            this.encoding = encoding;
        }
    }

    /**
     * Splits a top-level schema field into the unencoded field and the field's encoding; the inverse of
     * {@link #applyEncoding(Field, ColumnEncoding, AtomicInteger)}. A run-end encoded field is replaced by the
     * {@code values} child, renamed after the column, and a {@code DictionaryEncoding} is removed. The dictionary id is
     * not kept: the field gets a new id when the encoding is applied again.
     * <p>
     * The unencoded field of a run-end encoded field takes the run-end field's metadata merged with the {@code values}
     * child's, the child's keys winning, as the export merges them.
     *
     * @param field a top-level schema field
     * @return the unencoded field and the encoding
     * @throws IllegalArgumentException if {@code field} is run-end encoded but breaks {@link #runEndFieldProblem(Field)
     *         the run-end rule}
     */
    static DecodedField decodeField(@NotNull final Field field) {
        final ColumnEncoding encoding = encodingOf(field);
        Field values = field;
        if (field.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded) {
            // encodingOf has checked the run_ends and values children
            values = field.getChildren().get(1);
        }
        final Map<String, String> metadata;
        if (values == field) {
            metadata = field.getMetadata();
        } else {
            metadata = new HashMap<>(field.getMetadata());
            metadata.putAll(values.getMetadata());
        }
        final Field logical = new Field(field.getName(),
                new FieldType(values.isNullable(), values.getType(), null, metadata),
                values.getChildren());
        return new DecodedField(logical, encoding);
    }

    /**
     * Describes how {@code fieldNames} fails to name a subset of {@code columnNames}: the fields that match no column,
     * and the field names used more than once. A column with no field is not a difference: the export does not send the
     * column. Order does not matter, since the export pairs fields with columns by name. Used by
     * {@link BarrageSchemaBuilder#checkCompatibility}, which the export also runs on an attribute.
     *
     * @param fieldNames the schema's field names, in schema order
     * @param columnNames the table's column names, in table order
     * @return the differences, joined with {@code "; "}, or {@code null} when each field names a different column
     */
    @Nullable
    static String describeCoverageMismatch(
            @NotNull final List<String> fieldNames,
            @NotNull final List<String> columnNames) {
        if (fieldNames.equals(columnNames)) {
            return null;
        }

        final Set<String> columnNameSet = new HashSet<>(columnNames);
        final List<String> extra = fieldNames.stream()
                .filter(name -> !columnNameSet.contains(name))
                .collect(Collectors.toList());
        final Set<String> seen = new HashSet<>();
        final List<String> duplicates = fieldNames.stream()
                .filter(name -> !seen.add(name))
                .distinct()
                .collect(Collectors.toList());

        final List<String> differences = new ArrayList<>();
        if (!extra.isEmpty()) {
            differences.add("fields that match no column " + extra);
        }
        if (!duplicates.isEmpty()) {
            differences.add("fields named more than once " + duplicates);
        }
        return differences.isEmpty() ? null : String.join("; ", differences);
    }

    public static ByteString schemaBytes(@NotNull final ToIntFunction<FlatBufferBuilder> schemaPayloadWriter) {

        // note that flight expects the Schema to be wrapped in a Message prefixed by a 4-byte identifier
        // (to detect end-of-stream in some cases) followed by the size of the flatbuffer message

        final FlatBufferBuilder builder = new FlatBufferBuilder();
        final int schemaOffset = schemaPayloadWriter.applyAsInt(builder);
        builder.finish(MessageHelper.wrapInMessage(builder, schemaOffset,
                org.apache.arrow.flatbuf.MessageHeader.Schema));

        return ByteStringAccess.wrap(MessageHelper.toIpcBytes(builder));
    }

    public static int makeTableSchemaPayload(
            @NotNull final FlatBufferBuilder builder,
            @NotNull final BarrageOptions options,
            @NotNull final Table table) {
        return schemaForTable(options, table).getSchema(builder);
    }

    /**
     * Wraps each field of {@code base} in an outer Arrow {@code List} type, mirroring the columnsAsList wire
     * transformation applied by {@link io.deephaven.extensions.barrage.BarrageMessageWriterImpl}. Use this when the
     * schema message must match data that will be sent with columnsAsList=true but the base schema was computed without
     * that option (e.g. in {@code io.deephaven.server.barrage.BarrageMessageProducer}).
     */
    public static Schema schemaWithColumnsAsList(@NotNull final Schema base) {
        final List<Field> wrapped = base.getFields().stream()
                .map(f -> new Field(f.getName(),
                        new FieldType(false, Types.MinorType.LIST.getType(), null, f.getMetadata()),
                        Collections.singletonList(f)))
                .collect(Collectors.toList());
        return new Schema(wrapped, base.getCustomMetadata());
    }

    /**
     * Returns the schema an export sends for a table with {@code tableDefinition} and {@code attributes}, without
     * encoding auto-detection: the {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}'s fields, in the attribute's order, when
     * {@code attributes} holds one, and otherwise one unencoded field per column.
     *
     * @param options the options the table is written with
     * @param tableDefinition the table's definition
     * @param attributes the table's attributes
     * @param isFlat whether the table is flat
     * @return the schema
     */
    public static Schema makeSchema(
            @NotNull final BarrageOptions options,
            @NotNull final TableDefinition tableDefinition,
            @NotNull final Map<String, Object> attributes,
            final boolean isFlat) {
        final Schema baseSchema = attributes.containsKey(Table.BARRAGE_SCHEMA_ATTRIBUTE)
                ? attributeBaseSchema(attributes, tableDefinition)
                : BarrageSchemaBuilder.from(tableDefinition).build();
        return makeExportSchema(options, tableDefinition, attributes, isFlat, baseSchema);
    }

    /**
     * Returns the schema an export sends for a table with {@code tableDefinition} and no
     * {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}, when the columns in {@code encodings} are encoded as given.
     */
    static Schema makeSchema(
            @NotNull final BarrageOptions options,
            @NotNull final TableDefinition tableDefinition,
            @NotNull final Map<String, Object> attributes,
            final boolean isFlat,
            @NotNull final Map<String, ColumnEncoding> encodings) {
        final BarrageSchemaBuilder builder = BarrageSchemaBuilder.from(tableDefinition);
        encodings.forEach(builder::putEncoding);
        return makeExportSchema(options, tableDefinition, attributes, isFlat, builder.build());
    }

    /**
     * Returns the schema an export sends: {@code baseSchema}'s fields, in order, with the Deephaven metadata the export
     * generates from the table, and the schema metadata from {@code attributes}. Metadata on a field of
     * {@code baseSchema} wins over the generated metadata.
     *
     * @param options the options the table is written with
     * @param tableDefinition the table's definition, which has a column for each field of {@code baseSchema}
     * @param attributes the table's attributes
     * @param isFlat whether the table is flat
     * @param baseSchema the fields to send, encoded, as {@link BarrageSchemaBuilder#build()} writes them
     * @return the schema
     */
    private static Schema makeExportSchema(
            @NotNull final BarrageOptions options,
            @NotNull final TableDefinition tableDefinition,
            @NotNull final Map<String, Object> attributes,
            final boolean isFlat,
            @NotNull final Schema baseSchema) {
        final List<ColumnDefinition<?>> sentColumns = baseSchema.getFields().stream()
                .map(field -> tableDefinition.getColumn(field.getName()))
                .collect(Collectors.toList());
        final TableDefinition sentDefinition = sentColumns.equals(tableDefinition.getColumns())
                ? tableDefinition
                : TableDefinition.of(sentColumns);
        final Map<String, String> schemaMetadata = attributesToMetadata(attributes, isFlat);
        final Map<String, String> descriptions = GridAttributes.getColumnDescriptions(attributes);
        final InputTableUpdater inputTableUpdater = (InputTableUpdater) attributes.get(Table.INPUT_TABLE_ATTRIBUTE);
        maybeAddInputTableMetadata(sentDefinition, schemaMetadata, inputTableUpdater);
        final List<Field> fields = decorateFields(descriptions, inputTableUpdater, sentDefinition,
                sentDefinition.getColumns(), baseSchema.getFields(), ignored -> new HashMap<>(), attributes,
                options.columnsAsList())
                .collect(Collectors.toList());
        return new Schema(fields, schemaMetadata);
    }

    private static void maybeAddInputTableMetadata(@NotNull TableDefinition tableDefinition,
            Map<String, String> schemaMetadata, InputTableUpdater inputTableUpdater) {
        if (inputTableUpdater == null) {
            return;
        }

        final InputTableMetadata.Builder builder = InputTableMetadata.newBuilder();

        for (final ColumnDefinition<?> columnDefinition : tableDefinition.getColumns()) {
            final String name = columnDefinition.getName();

            final InputTableColumnInfo.Builder columnBuilder = InputTableColumnInfo.newBuilder();

            if (inputTableUpdater.getKeyNames().contains(name)) {
                columnBuilder.setKind(InputTableColumnInfo.Kind.KIND_KEY);
            } else if (inputTableUpdater.getValueNames().contains(name)) {
                columnBuilder.setKind(InputTableColumnInfo.Kind.KIND_VALUE);
            } else {
                continue;
            }

            final List<Any> columnRestrictions = inputTableUpdater.getColumnRestrictions(name);
            if (columnRestrictions != null) {
                columnBuilder.addAllRestrictions(columnRestrictions);
            }

            builder.putColumnInfo(name, columnBuilder.build());
        }

        final DeephavenTableMetadata metadata =
                DeephavenTableMetadata.newBuilder().setInputTableMetadata(builder).build();

        final byte[] bytes = metadata.toByteArray();
        final String base64 = Base64.getEncoder().encodeToString(bytes);
        putMetadata(schemaMetadata, ATTR_PROTO_METADATA_TAG, base64);
    }

    @NotNull
    public static Map<String, String> attributesToMetadata(@NotNull final Map<String, Object> attributes) {
        return attributesToMetadata(attributes, false);
    }

    @NotNull
    public static Map<String, String> attributesToMetadata(
            @NotNull final Map<String, Object> attributes,
            final boolean isFlat) {
        final Map<String, String> metadata = new HashMap<>();
        if (isFlat) {
            putMetadata(metadata, ATTR_ATTR_TAG + "." + TABLE_ATTRIBUTE_IS_FLAT, TRUE_STRING);
            putMetadata(metadata, ATTR_ATTR_TYPE_TAG + "." + TABLE_ATTRIBUTE_IS_FLAT,
                    Boolean.class.getCanonicalName());
        }
        for (final Map.Entry<String, Object> entry : attributes.entrySet()) {
            final String key = entry.getKey();
            final Object val = entry.getValue();
            if (val instanceof Byte || val instanceof Short || val instanceof Integer ||
                    val instanceof Long || val instanceof Float || val instanceof Double ||
                    val instanceof Character || val instanceof Boolean || val instanceof String) {
                // Copy primitives as strings
                putMetadata(metadata, ATTR_ATTR_TAG + "." + key, val.toString());
                putMetadata(metadata, ATTR_ATTR_TYPE_TAG + "." + key, val.getClass().getCanonicalName());
            } else {
                // Mote which attributes have a value we couldn't send
                putMetadata(metadata, "unsent." + ATTR_ATTR_TAG + "." + key, "");
            }
        }
        return metadata;
    }

    public static Stream<Field> columnDefinitionsToFields(
            @NotNull final Map<String, String> columnDescriptions,
            @Nullable final InputTableUpdater inputTableUpdater,
            @NotNull final TableDefinition tableDefinition,
            @NotNull final Collection<ColumnDefinition<?>> columnDefinitions,
            @NotNull final Function<String, Map<String, String>> fieldMetadataFactory,
            @NotNull final Map<String, Object> attributes) {
        return columnDefinitionsToFields(columnDescriptions, inputTableUpdater, tableDefinition, columnDefinitions,
                fieldMetadataFactory, attributes, false);
    }

    private static boolean isDataTypeSortable(final Class<?> dataType) {
        return dataType.isPrimitive() || Comparable.class.isAssignableFrom(dataType)
                || ComparatorRegistry.INSTANCE.getComparator(dataType) != null;
    }

    /**
     * Returns one field per column of {@code columnDefinitions}, in order, each with the Deephaven metadata the export
     * generates: the field of a {@link Table#BARRAGE_SCHEMA_ATTRIBUTE} in {@code attributes} for a column the attribute
     * names, and otherwise the column's default unencoded field. A caller such as a hierarchical table schema sends
     * data for every column in {@code columnDefinitions} order, so the attribute neither reorders nor leaves out a
     * column here; the table export applies the attribute's order and omissions itself.
     */
    public static Stream<Field> columnDefinitionsToFields(
            @NotNull final Map<String, String> columnDescriptions,
            @Nullable final InputTableUpdater inputTableUpdater,
            @NotNull final TableDefinition tableDefinition,
            @NotNull final Collection<ColumnDefinition<?>> columnDefinitions,
            @NotNull final Function<String, Map<String, String>> fieldMetadataFactory,
            @NotNull final Map<String, Object> attributes,
            final boolean columnsAsList) {
        final Map<String, Field> attributeFields = new HashMap<>();
        final Object attribute = attributes.get(Table.BARRAGE_SCHEMA_ATTRIBUTE);
        if (attribute instanceof Schema) {
            attributeBaseSchema((Schema) attribute).getFields()
                    .forEach(field -> attributeFields.put(field.getName(), field));
        }
        final List<Field> baseFields = columnDefinitions.stream()
                .map(column -> {
                    final Field attributeField = attributeFields.get(column.getName());
                    return attributeField != null
                            ? attributeField
                            : defaultField(column.getName(), column.getDataType(), column.getComponentType(),
                                    Collections.emptyMap());
                })
                .collect(Collectors.toList());
        return decorateFields(columnDescriptions, inputTableUpdater, tableDefinition, columnDefinitions, baseFields,
                fieldMetadataFactory, attributes, columnsAsList);
    }

    /**
     * Adds the Deephaven metadata the export generates to each of {@code baseFields} that names one of
     * {@code columnDefinitions}, in the order of {@code baseFields}, and leaves out the other fields. Metadata already
     * on a field wins over the generated metadata. With {@code columnsAsList}, each field is wrapped in a list.
     */
    private static Stream<Field> decorateFields(
            @NotNull final Map<String, String> columnDescriptions,
            @Nullable final InputTableUpdater inputTableUpdater,
            @NotNull final TableDefinition tableDefinition,
            @NotNull final Collection<ColumnDefinition<?>> columnDefinitions,
            @NotNull final List<Field> baseFields,
            @NotNull final Function<String, Map<String, String>> fieldMetadataFactory,
            @NotNull final Map<String, Object> attributes,
            final boolean columnsAsList) {
        final Map<String, ColumnDefinition<?>> columnsByName = new LinkedHashMap<>();
        columnDefinitions.forEach(column -> columnsByName.put(column.getName(), column));
        final List<Field> sentFields = baseFields.stream()
                .filter(field -> columnsByName.containsKey(field.getName()))
                .collect(Collectors.toList());

        // Find columns that are sortable
        final Set<String> sortableColumns;
        if (attributes.containsKey(GridAttributes.SORTABLE_COLUMNS_ATTRIBUTE)) {
            final String[] restrictedSortColumns =
                    attributes.get(GridAttributes.SORTABLE_COLUMNS_ATTRIBUTE).toString().split(",");
            sortableColumns = Arrays.stream(restrictedSortColumns)
                    .map(tableDefinition::getColumn)
                    .filter(column -> column != null && isDataTypeSortable(column.getDataType()))
                    .map(ColumnDefinition::getName)
                    .collect(Collectors.toSet());
        } else {
            sortableColumns = columnDefinitions.stream()
                    .filter(column -> isDataTypeSortable(column.getDataType()))
                    .map(ColumnDefinition::getName)
                    .collect(Collectors.toSet());
        }

        // Find the format columns
        final Set<String> formatColumns = sentFields.stream()
                .map(Field::getName)
                .filter(ColumnFormatting::isFormattingColumn)
                .collect(Collectors.toSet());

        return sentFields.stream().map(baseField -> {
            final ColumnDefinition<?> column = columnsByName.get(baseField.getName());
            final String name = column.getName();
            Class<?> dataType = column.getDataType();
            Class<?> componentType = column.getComponentType();
            final Map<String, String> metadata = fieldMetadataFactory.apply(name);

            if (column.isPartitioning()) {
                putMetadata(metadata, "isPartitioning", TRUE_STRING);
            }
            if (sortableColumns.contains(name)) {
                putMetadata(metadata, "isSortable", TRUE_STRING);
            }

            // Wire up style and format column references
            final String styleFormatName = ColumnFormatting.getStyleFormatColumn(name);
            if (formatColumns.contains(styleFormatName)) {
                putMetadata(metadata, "styleColumn", styleFormatName);
            }
            final String numberFormatName = ColumnFormatting.getNumberFormatColumn(name);
            if (formatColumns.contains(numberFormatName)) {
                putMetadata(metadata, "numberFormatColumn", numberFormatName);
            }
            final String dateFormatName = ColumnFormatting.getDateFormatColumn(name);
            if (formatColumns.contains(dateFormatName)) {
                putMetadata(metadata, "dateFormatColumn", dateFormatName);
            }

            // Add type information. The tags follow from the column's type alone, not from whether the table carries a
            // BARRAGE_SCHEMA_ATTRIBUTE, so an attribute holding the default fields exports exactly what no attribute
            // does. A caller who sends a different component type puts the tag on the attribute's field, and that
            // metadata wins below.
            // A value of a type with neither native support nor a registered writer is sent through toString(), so a
            // list of such values arrives as a list of strings, nested as deeply as the column's arrays. The component
            // tag names the type a reader builds for the list's elements. When the column's own type cannot hold that
            // component type (a UUID[] cannot hold Strings), the type tag names the array of the component type
            // instead, so a reader can build a column definition from the two tags.
            if (componentType == null) {
                putMetadata(metadata, ATTR_TYPE_TAG, dataType.getCanonicalName());
            } else {
                final Class<?> sentComponentType = typeSentFor(componentType, elementField(baseField));
                final Class<?> sentType = dataType.isArray() && !componentType.isAssignableFrom(sentComponentType)
                        ? Array.newInstance(sentComponentType, 0).getClass()
                        : dataType;
                putMetadata(metadata, ATTR_TYPE_TAG, sentType.getCanonicalName());
                putMetadata(metadata, ATTR_COMPONENT_TYPE_TAG, sentComponentType.getCanonicalName());
            }

            // Only one of these will be true, if any are true the column will not be visible
            if (ColumnFormatting.isRowStyleFormatColumn(name)) {
                putMetadata(metadata, "isRowStyle", TRUE_STRING);
            }
            if (ColumnFormatting.isStyleFormatColumn(name)) {
                putMetadata(metadata, "isStyle", TRUE_STRING);
            }
            if (ColumnFormatting.isNumberFormatColumn(name)) {
                putMetadata(metadata, "isNumberFormat", TRUE_STRING);
            }
            if (ColumnFormatting.isDateFormatColumn(name)) {
                putMetadata(metadata, "isDateFormat", TRUE_STRING);
            }

            final String columnDescription = columnDescriptions.get(name);
            if (columnDescription != null) {
                putMetadata(metadata, "description", columnDescription);
            }
            if (inputTableUpdater != null) {
                if (inputTableUpdater.getKeyNames().contains(name)) {
                    putMetadata(metadata, "inputtable.isKey", TRUE_STRING);
                }
                if (inputTableUpdater.getValueNames().contains(name)) {
                    putMetadata(metadata, "inputtable.isValue", TRUE_STRING);
                }
            }

            final FieldType origType = baseField.getFieldType();
            // metadata already on the field, such as an attribute's, wins over the generated metadata
            metadata.putAll(baseField.getMetadata());
            final FieldType newType =
                    new FieldType(origType.isNullable(), origType.getType(), origType.getDictionary(), metadata);
            List<Field> children = baseField.getChildren();
            if (origType.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded && children.size() == 2) {
                // Readers take a run-end encoded column's type from the values child, so the values child gets the
                // same metadata as the run-end encoded field; the values child's own metadata still wins.
                final Field values = children.get(1);
                final Map<String, String> valuesMetadata = new HashMap<>(metadata);
                valuesMetadata.putAll(values.getMetadata());
                children = List.of(children.get(0), new Field(values.getName(),
                        new FieldType(values.isNullable(), values.getType(), values.getDictionary(), valuesMetadata),
                        values.getChildren()));
            }
            Field field = new Field(baseField.getName(), newType, children);

            // columnsAsList only adds the outer list: the column's own field is the same as without it, as in the
            // subscription schema (schemaWithColumnsAsList) and in an attribute built by BarrageSchemaBuilder.
            if (columnsAsList) {
                final boolean nullable = false;
                final FieldType wrappedType =
                        new FieldType(nullable, Types.MinorType.LIST.getType(), null, field.getMetadata());
                field = new Field(field.getName(), wrappedType, Collections.singletonList(field));
            }
            return field;
        });
    }

    /**
     * Returns the field a default export sends for a column of {@code dataType}: the default Arrow type for the Java
     * type, with children for array and {@code Vector} types, and no encoding. A {@code columnsAsList} export wraps
     * this field in a list; the field itself does not change.
     *
     * @param name the field name
     * @param dataType the column's Java type
     * @param componentType the column's component type, or {@code null}
     * @param metadata the field metadata
     * @return the default field
     */
    static Field defaultField(
            @NotNull final String name,
            @NotNull final Class<?> dataType,
            @Nullable final Class<?> componentType,
            @NotNull final Map<String, String> metadata) {
        if (Vector.class.isAssignableFrom(dataType)) {
            return arrowFieldForVectorType(name, dataType, componentType, metadata);
        }
        return arrowFieldFor(name, dataType, componentType, metadata, false);
    }

    public static void putMetadata(final Map<String, String> metadata, final String key, final String value) {
        metadata.put(ATTR_DH_PREFIX + key, value);
    }

    public static BarrageTypeInfo<Field> getDefaultType(@NotNull final Field field) {

        Class<?> explicitClass = null;
        final String explicitClassName = field.getMetadata().get(ATTR_DH_PREFIX + ATTR_TYPE_TAG);
        if (explicitClassName != null) {
            try {
                explicitClass = ClassUtil.lookupClass(explicitClassName);
            } catch (final ClassNotFoundException e) {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        String.format("BarrageUtil could not find class: %s", explicitClassName));
            }
        }

        final String explicitComponentTypeName = field.getMetadata().get(ATTR_DH_PREFIX + ATTR_COMPONENT_TYPE_TAG);
        Class<?> columnComponentType = null;
        if (explicitComponentTypeName != null) {
            try {
                columnComponentType = ClassUtil.lookupClass(explicitComponentTypeName);
            } catch (final ClassNotFoundException e) {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        String.format("BarrageUtil could not find class: %s", explicitComponentTypeName));
            }
        }

        if (field.getType().getTypeID() == ArrowType.ArrowTypeID.Map) {
            return new BarrageTypeInfo<>(Map.class, null, field);
        }

        if (field.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded) {
            // The Deephaven column type is determined by the values child (child[1]); the run_ends
            // child (child[0]) is purely an index. Delegate to the values child so that its
            // deephaven:type / deephaven:componentType metadata are honoured.
            return getDefaultType(field.getChildren().get(1));
        }

        final Class<?> columnType = getDefaultType(field, explicitClass);
        if (columnComponentType == null && columnType.isArray()) {
            columnComponentType = columnType.getComponentType();
        }

        return new BarrageTypeInfo<>(columnType, columnComponentType, field);
    }

    private static Class<?> getDefaultType(
            final Field arrowField,
            final Class<?> explicitType) {
        if (explicitType != null) {
            return explicitType;
        }

        final String exMsg = "Schema did not include `" + ATTR_DH_PREFIX + ATTR_TYPE_TAG + "` metadata for field";
        switch (arrowField.getType().getTypeID()) {
            case Int:
                final ArrowType.Int intType = (ArrowType.Int) arrowField.getType();
                if (intType.getIsSigned()) {
                    // SIGNED
                    switch (intType.getBitWidth()) {
                        case 8:
                            return byte.class;
                        case 16:
                            return short.class;
                        case 32:
                            return int.class;
                        case 64:
                            return long.class;
                    }
                } else {
                    // UNSIGNED
                    switch (intType.getBitWidth()) {
                        case 8:
                            return short.class;
                        case 16:
                            return char.class;
                        case 32:
                            return long.class;
                        case 64:
                            return BigInteger.class;
                    }
                }
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, exMsg +
                        " of intType(signed=" + intType.getIsSigned() + ", bitWidth=" + intType.getBitWidth() + ")");
            case Bool:
                if (arrowField.isNullable()) {
                    return Boolean.class;
                }
                return boolean.class;
            case Duration:
                return Duration.class;
            case Time:
                return LocalTime.class;
            case Date:
                return LocalDate.class;
            case Timestamp:
                final ArrowType.Timestamp timestampType = (ArrowType.Timestamp) arrowField.getType();
                final String tz = timestampType.getTimezone();
                if ((tz == null || "UTC".equals(tz))) {
                    return Instant.class;
                } else {
                    return ZonedDateTime.class;
                }
            case FloatingPoint:
                final ArrowType.FloatingPoint floatingPointType = (ArrowType.FloatingPoint) arrowField.getType();
                switch (floatingPointType.getPrecision()) {
                    case HALF:
                    case SINGLE:
                        return float.class;
                    case DOUBLE:
                        return double.class;
                    default:
                        throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, exMsg +
                                " of floatingPointType(Precision=" + floatingPointType.getPrecision() + ")");
                }
            case Decimal:
                return BigDecimal.class;
            case Utf8:
                return java.lang.String.class;
            case Binary:
            case FixedSizeBinary:
                return byte[].class;
            case Interval:
                final ArrowType.Interval intervalType = (ArrowType.Interval) arrowField.getType();
                switch (intervalType.getUnit()) {
                    case DAY_TIME:
                        return Duration.class;
                    case YEAR_MONTH:
                        return Period.class;
                    case MONTH_DAY_NANO:
                        return PeriodDuration.class;
                    default:
                        throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, exMsg +
                                " of intervalType(IntervalUnit=" + intervalType.getUnit() + ")");
                }
            case Map:
                return Map.class;
            case RunEndEncoded:
                // Delegate to the values child (child[1]); run_ends (child[0]) is just an index.
                return getDefaultType(arrowField.getChildren().get(1), null);
            case Union:
            case Null:
                return Object.class;
            default:
                if (arrowField.getType().getTypeID() == ArrowType.ArrowTypeID.List
                        || arrowField.getType().getTypeID() == ArrowType.ArrowTypeID.ListView
                        || arrowField.getType().getTypeID() == ArrowType.ArrowTypeID.FixedSizeList) {
                    final Class<?> childType = getDefaultType(arrowField.getChildren().get(0), null);
                    return Array.newInstance(childType, 0).getClass();
                }
                if (arrowField.getType().getTypeID() == ArrowType.ArrowTypeID.Union) {
                    return Object.class;
                }
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, exMsg +
                        " of type " + arrowField.getType().getTypeID().toString());
        }
    }

    public static class ConvertedArrowSchema {
        public final TableDefinition tableDef;
        public final Schema arrowSchema;
        public final Map<String, Object> attributes = new HashMap<>();

        private ConvertedArrowSchema(
                @NotNull final TableDefinition tableDef,
                @NotNull final Schema arrowSchema) {
            this.tableDef = tableDef;
            this.arrowSchema = arrowSchema;
        }

        /**
         * Whether column {@code columnIndex} has the Arrow Null type: every value of such a column is null, so the
         * column needs no storage, and its values need not be decoded.
         */
        public boolean isNullColumn(final int columnIndex) {
            final Field field = arrowSchema.getFields().get(columnIndex);
            return field.getType().getTypeID() == ArrowType.ArrowTypeID.Null && field.getDictionary() == null;
        }

        public ChunkType[] computeWireChunkTypes() {
            return tableDef.getColumnStream()
                    .map(def -> {
                        final Field field = arrowSchema.findField(def.getName());
                        if (field != null && field.getType().getTypeID() == ArrowType.ArrowTypeID.Timestamp) {
                            // An Arrow timestamp is a long; so we should interpret it as such.
                            return ChunkType.Long;
                        }
                        return ReinterpretUtils.maybeConvertToWritablePrimitiveChunkType(def.getDataType());
                    })
                    .toArray(ChunkType[]::new);
        }

        public Class<?>[] computeWireTypes() {
            return tableDef.getColumnStream()
                    .map(ColumnDefinition::getDataType)
                    .map(ReinterpretUtils::maybeConvertToPrimitiveDataType)
                    .toArray(Class[]::new);
        }

        public Class<?>[] computeWireComponentTypes() {
            return tableDef.getColumnStream()
                    .map(ColumnDefinition::getComponentType).toArray(Class[]::new);
        }

        public ChunkReader<? extends Values>[] computeChunkReaders(
                @NotNull final ChunkReader.Factory chunkReaderFactory,
                @NotNull final org.apache.arrow.flatbuf.Schema schema,
                @NotNull final BarrageOptions barrageOptions) {
            // noinspection unchecked
            final ChunkReader<? extends Values>[] readers =
                    (ChunkReader<? extends Values>[]) new ChunkReader[tableDef.numColumns()];

            final List<ColumnDefinition<?>> columns = tableDef.getColumns();
            for (int ii = 0; ii < tableDef.numColumns(); ++ii) {
                final ColumnDefinition<?> columnDefinition = ReinterpretUtils.maybeConvertToPrimitive(columns.get(ii));
                final BarrageTypeInfo<org.apache.arrow.flatbuf.Field> typeInfo = BarrageTypeInfo.make(
                        columnDefinition.getDataType(), columnDefinition.getComponentType(), schema.fields(ii));
                readers[ii] = chunkReaderFactory.newReader(typeInfo, barrageOptions);
            }

            return readers;
        }
    }

    public static TableDefinition convertTableDefinition(@NotNull final ExportedTableCreationResponse response) {
        return convertArrowSchema(SchemaHelper.flatbufSchema(response)).tableDef;
    }

    public static ConvertedArrowSchema convertArrowSchema(@NotNull final ExportedTableCreationResponse response) {
        return convertArrowSchema(SchemaHelper.flatbufSchema(response));
    }

    public static ConvertedArrowSchema convertArrowSchema(@NotNull final org.apache.arrow.flatbuf.Schema schema) {
        return convertArrowSchema(schema, null);
    }

    public static ConvertedArrowSchema convertArrowSchema(
            @NotNull final org.apache.arrow.flatbuf.Schema schema,
            @Nullable final BarrageOptions options) {
        return convertArrowSchema(
                convertFlatbufSchema(schema),
                options,
                schema.fieldsLength(),
                i -> Field.convertField(schema.fields(i)),
                i -> visitor -> {
                    final org.apache.arrow.flatbuf.Field field = schema.fields(i);
                    for (int j = 0; j < field.customMetadataLength(); j++) {
                        final KeyValue keyValue = field.customMetadata(j);
                        visitor.accept(keyValue.key(), keyValue.value());
                    }
                },
                visitor -> {
                    for (int j = 0; j < schema.customMetadataLength(); j++) {
                        final KeyValue keyValue = schema.customMetadata(j);
                        visitor.accept(keyValue.key(), keyValue.value());
                    }
                });
    }

    /**
     * The deepest nesting of fields that a peer's schema may declare, as in Arrow's own IPC reader. Converting a schema
     * and building its readers both recurse once per level, so the depth must be bounded before either runs.
     */
    static final int MAX_SCHEMA_NESTING_DEPTH = 64;

    /**
     * Checks the shape of a peer's schema before Arrow converts it, or readers are made for its fields: no field may
     * nest deeper than {@link #MAX_SCHEMA_NESTING_DEPTH}, and the fields and metadata must form a tree. A flatbuffer
     * can point several child slots at one field, or several metadata entries at one string, so that converting the
     * schema, which builds a tree and copies every field's name, metadata and type parameters, would visit
     * exponentially many fields, or copy one string many times over.
     * <p>
     * In a tree, every field's table and the strings and vectors that the field or the schema holds are bytes of their
     * own, so the walk charges each field and each schema metadata entry what it holds against the schema's bytes, and
     * a schema that holds more than its bytes do is rejected. The charge counts only table headers and the contents of
     * strings and vectors, which is less than the bytes that a writer that shares no table or string spends.
     *
     * @throws io.grpc.StatusRuntimeException with {@code INVALID_ARGUMENT} when the schema's shape is invalid, or its
     *         flatbuffer cannot be read
     */
    static void checkSchemaShape(@NotNull final org.apache.arrow.flatbuf.Schema schema) {
        if (schema.getByteBuffer() == null) {
            // a message's header accessor leaves the schema unset, and returns null, when the message has no header
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                    "Invalid Arrow schema: the message has no schema header");
        }
        final MutableLong byteBudget = new MutableLong(schema.getByteBuffer().capacity());
        try {
            final int numMetadata = vectorLength("schema metadata entries", schema.customMetadataLength());
            for (int ii = 0; ii < numMetadata; ++ii) {
                chargeKeyValue(byteBudget, schema.customMetadata(ii));
            }
            final int numFields = vectorLength("fields", schema.fieldsLength());
            for (int ii = 0; ii < numFields; ++ii) {
                checkFieldShape(schema.fields(ii), 1, byteBudget);
            }
        } catch (final IllegalArgumentException | IndexOutOfBoundsException e) {
            // a string or vector whose declared length runs past the buffer
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Invalid Arrow schema: " + e.getMessage());
        }
    }

    /**
     * Checks {@code field}, at {@code depth} (a top-level field is at depth 1), and its children, charging each field
     * the bytes that the field holds against {@code byteBudget}. The recursion is itself bounded by
     * {@link #MAX_SCHEMA_NESTING_DEPTH}.
     */
    private static void checkFieldShape(
            final org.apache.arrow.flatbuf.Field field,
            final int depth,
            final MutableLong byteBudget) {
        if (depth > MAX_SCHEMA_NESTING_DEPTH) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                    "Invalid Arrow schema: fields nest more than " + MAX_SCHEMA_NESTING_DEPTH + " levels deep");
        }
        chargeSchemaBytes(byteBudget, Integer.BYTES + byteLength(field.nameAsByteBuffer()));
        final int numMetadata = vectorLength("field metadata entries", field.customMetadataLength());
        for (int ii = 0; ii < numMetadata; ++ii) {
            chargeKeyValue(byteBudget, field.customMetadata(ii));
        }
        // every Arrow type is a table, even one without parameters, and converting the field reads the table
        if (field.type(new com.google.flatbuffers.Table()) == null) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                    "Invalid Arrow schema: a field of type " + field.typeType() + " has no type table");
        }
        // the types whose tables hold a string or a vector; every other type's table has a fixed size
        if (field.typeType() == org.apache.arrow.flatbuf.Type.Timestamp) {
            final org.apache.arrow.flatbuf.Timestamp timestamp =
                    (org.apache.arrow.flatbuf.Timestamp) field.type(new org.apache.arrow.flatbuf.Timestamp());
            chargeSchemaBytes(byteBudget, Integer.BYTES + byteLength(timestamp.timezoneAsByteBuffer()));
        } else if (field.typeType() == org.apache.arrow.flatbuf.Type.Union) {
            final org.apache.arrow.flatbuf.Union union =
                    (org.apache.arrow.flatbuf.Union) field.type(new org.apache.arrow.flatbuf.Union());
            final int numTypeIds = vectorLength("union type ids", union.typeIdsLength());
            chargeSchemaBytes(byteBudget, Integer.BYTES + (long) numTypeIds * Integer.BYTES);
        }
        final int numChildren = vectorLength("children", field.childrenLength());
        for (int ii = 0; ii < numChildren; ++ii) {
            checkFieldShape(field.children(ii), depth + 1, byteBudget);
        }
    }

    /** Returns {@code length}, the declared length of a flatbuffer vector of {@code what}, after checking its sign. */
    private static int vectorLength(final String what, final int length) {
        if (length < 0) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                    "Invalid Arrow schema: declares " + length + " " + what);
        }
        return length;
    }

    private static void chargeKeyValue(final MutableLong byteBudget, final KeyValue keyValue) {
        chargeSchemaBytes(byteBudget, Integer.BYTES + byteLength(keyValue.keyAsByteBuffer())
                + byteLength(keyValue.valueAsByteBuffer()));
    }

    /**
     * The length of a flatbuffer string or vector, or zero when the table omits it. A declared length that runs past
     * the buffer makes the flatbuffer accessor throw, and a negative one leaves the contents empty.
     */
    private static long byteLength(@Nullable final ByteBuffer contents) {
        return contents == null ? 0 : contents.remaining();
    }

    private static void chargeSchemaBytes(final MutableLong byteBudget, final long bytes) {
        byteBudget.subtract(bytes);
        if (byteBudget.get() < 0) {
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                    "Invalid Arrow schema: its fields and metadata do not form a tree that its bytes can hold");
        }
    }

    /**
     * Converts a schema that a peer sent. Arrow rejects a type it does not support, such as a decimal whose bit width
     * is not 128 or 256, with an unchecked exception; the peer is at fault, so the rejection becomes
     * {@code INVALID_ARGUMENT}. The schema's fields convert again, one at a time, once this conversion succeeds.
     */
    static Schema convertFlatbufSchema(@NotNull final org.apache.arrow.flatbuf.Schema schema) {
        checkSchemaShape(schema);
        try {
            return Schema.convertSchema(schema);
        } catch (final IllegalArgumentException | UnsupportedOperationException | IndexOutOfBoundsException e) {
            // an index error comes of an enum value that Arrow looks up without checking, such as a time unit
            throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT, "Invalid Arrow schema: " + e.getMessage());
        }
    }

    public static ConvertedArrowSchema convertArrowSchema(final Schema schema) {
        return convertArrowSchema(schema, null);
    }

    public static ConvertedArrowSchema convertArrowSchema(
            final Schema schema,
            final BarrageOptions options) {
        return convertArrowSchema(
                schema,
                options,
                schema.getFields().size(),
                i -> schema.getFields().get(i),
                i -> visitor -> {
                    schema.getFields().get(i).getMetadata().forEach(visitor);
                },
                visitor -> schema.getCustomMetadata().forEach(visitor));
    }

    private static ConvertedArrowSchema convertArrowSchema(
            @NotNull final Schema schema,
            @Nullable final BarrageOptions options,
            final int numColumns,
            @NotNull final IntFunction<Field> getField,
            @NotNull final IntFunction<Consumer<BiConsumer<String, String>>> columnMetadataVisitor,
            @NotNull final Consumer<BiConsumer<String, String>> tableMetadataVisitor) {
        final ColumnDefinition<?>[] columns = new ColumnDefinition[numColumns];

        for (int i = 0; i < numColumns; ++i) {
            Field field = getField.apply(i);
            final String origName = field.getName();
            final String name = NameValidator.legalizeColumnName(origName);
            final MutableObject<Class<?>> type = new MutableObject<>();
            final MutableObject<Class<?>> componentType = new MutableObject<>();

            columnMetadataVisitor.apply(i).accept((key, value) -> {
                if (key.equals(ATTR_DH_PREFIX + ATTR_TYPE_TAG)) {
                    try {
                        type.setValue(ClassUtil.lookupClass(value));
                    } catch (final ClassNotFoundException e) {
                        throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                                String.format("BarrageUtil could not find class: %s", value));
                    }
                } else if (key.equals(ATTR_DH_PREFIX + ATTR_COMPONENT_TYPE_TAG)) {
                    try {
                        componentType.setValue(ClassUtil.lookupClass(value));
                    } catch (final ClassNotFoundException e) {
                        throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                                String.format("BarrageUtil could not find class: %s", value));
                    }
                }
            });

            // this has side effects such as type validation; must call even if dest type is well known
            if (options != null && options.columnsAsList()) {
                field = field.getChildren().get(0);
            }
            Class<?> defaultType = getDefaultType(field, type.get());

            if (type.get() == null) {
                type.setValue(defaultType);
            } else if (type.get() == boolean.class || type.get() == Boolean.class) {
                // force to boxed boolean to allow nullability in the column sources
                type.setValue(Boolean.class);
            }
            if (defaultType == ObjectVector.class && componentType.get() == null) {
                componentType.setValue(getDefaultType(field.getChildren().get(0), null));
            }
            columns[i] = ColumnDefinition.fromGenericType(name, type.get(), componentType.get());
        }

        final Schema resultSchema;
        if (options == null || !options.columnsAsList()) {
            resultSchema = schema;
        } else {
            // must unwrap each column's list wrapper
            final List<Field> unwrappedFields = new ArrayList<>(numColumns);
            for (final Field wrappedCol : schema.getFields()) {
                Assert.eq(wrappedCol.getType().getTypeID(), "wrappedCol.getType().getTypeID()",
                        ArrowType.ArrowTypeID.List, "ArrowType.ArrowTypeID.List");
                final Field realCol = wrappedCol.getChildren().get(0);
                unwrappedFields.add(new Field(wrappedCol.getName(), realCol.getFieldType(), realCol.getChildren()));
            }
            resultSchema = new Schema(unwrappedFields, schema.getCustomMetadata());
        }
        final ConvertedArrowSchema result = new ConvertedArrowSchema(TableDefinition.of(columns), resultSchema);

        final HashMap<String, String> attributeTypeMap = new HashMap<>();
        tableMetadataVisitor.accept((key, value) -> {
            final String isAttributePrefix = ATTR_DH_PREFIX + ATTR_ATTR_TAG + ".";
            final String isAttributeTypePrefix = ATTR_DH_PREFIX + ATTR_ATTR_TYPE_TAG + ".";
            if (key.startsWith(isAttributePrefix)) {
                result.attributes.put(key.substring(isAttributePrefix.length()), value);
            } else if (key.startsWith(isAttributeTypePrefix)) {
                attributeTypeMap.put(key.substring(isAttributeTypePrefix.length()), value);
            }
        });

        attributeTypeMap.forEach((attrKey, attrType) -> {
            if (!result.attributes.containsKey(attrKey)) {
                // ignore if we receive a type for an unsent key (server code won't do this)
                log.warn().append("Schema included ").append(ATTR_ATTR_TYPE_TAG).append(" tag but not a corresponding ")
                        .append(ATTR_ATTR_TAG).append(" tag for key ").append(attrKey).append(".").endl();
                return;
            }

            Object currValue = result.attributes.get(attrKey);
            if (!(currValue instanceof String)) {
                // we just inserted this as a string in the block above
                throw new IllegalStateException();
            }

            final String stringValue = (String) currValue;
            switch (attrType) {
                case "java.lang.Byte":
                    result.attributes.put(attrKey, Byte.valueOf(stringValue));
                    break;
                case "java.lang.Short":
                    result.attributes.put(attrKey, Short.valueOf(stringValue));
                    break;
                case "java.lang.Integer":
                    result.attributes.put(attrKey, Integer.valueOf(stringValue));
                    break;
                case "java.lang.Long":
                    result.attributes.put(attrKey, Long.valueOf(stringValue));
                    break;
                case "java.lang.Float":
                    result.attributes.put(attrKey, Float.valueOf(stringValue));
                    break;
                case "java.lang.Double":
                    result.attributes.put(attrKey, Double.valueOf(stringValue));
                    break;
                case "java.lang.Character":
                    result.attributes.put(attrKey, stringValue.isEmpty() ? (char) 0 : stringValue.charAt(0));
                    break;
                case "java.lang.Boolean":
                    result.attributes.put(attrKey, Boolean.valueOf(stringValue));
                    break;
                case "java.lang.String":
                    // leave as is
                    break;
                default:
                    log.warn().append("Schema included unsupported ").append(ATTR_ATTR_TYPE_TAG).append(" tag of '")
                            .append(attrType).append("' for key ").append(attrKey).append(".").endl();
            }
        });

        return result;
    }

    /**
     * Returns the type a reader receives for values of {@code type} sent as {@code field}: {@code type} itself when the
     * server sends the type natively, sends {@code field} as a list, map, struct, union, or null, or has a writer
     * registered for the type and {@code field}'s wire type; {@code String} when the server sends each value through
     * {@code toString()}; and for an array, the array of the type received for the array's component type, so
     * {@code UUID[][]} is received as {@code String[][]}.
     *
     * @param type the type of the values sent
     * @param field the field the values are sent as, or {@code null} when unknown
     * @return the type a reader receives for the values
     */
    private static Class<?> typeSentFor(@NotNull final Class<?> type, @Nullable final Field field) {
        if (type.isArray() && !type.getComponentType().isPrimitive()) {
            final Class<?> sentComponentType = typeSentFor(type.getComponentType(), elementField(field));
            return sentComponentType == type.getComponentType()
                    ? type
                    : Array.newInstance(sentComponentType, 0).getClass();
        }
        if (isTypeNativelySupported(type)) {
            return type;
        }
        final Field valuesField = runEndValues(field);
        if (valuesField == null) {
            return String.class;
        }
        // The list, map, struct, union, and null writers are chosen by wire type rather than registered per Java type,
        // and the factory's toString() fallback applies only to a value with neither those nor a registered writer.
        final ArrowType wireType = valuesField.getType();
        return wireType.isComplex() || wireType.getTypeID() == ArrowType.ArrowTypeID.Null
                || DefaultChunkWriterFactory.INSTANCE.hasRegisteredWriter(wireType.getTypeID(), type)
                        ? type
                        : String.class;
    }

    /**
     * Returns the element field of {@code field}, a list sent for an array or {@code Vector}, looking through a run-end
     * encoding, or {@code null} when {@code field} is {@code null} or is not a list with one element child.
     */
    @Nullable
    private static Field elementField(@Nullable final Field field) {
        final Field list = runEndValues(field);
        if (list == null || list.getChildren().size() != 1) {
            return null;
        }
        switch (list.getType().getTypeID()) {
            case List:
            case ListView:
            case FixedSizeList:
                return list.getChildren().get(0);
            default:
                return null;
        }
    }

    /**
     * Returns the values child of a run-end encoded {@code field}, or {@code field} itself when {@code field} is not
     * run-end encoded or is malformed.
     */
    @Nullable
    private static Field runEndValues(@Nullable final Field field) {
        if (field != null && field.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded
                && field.getChildren().size() == 2) {
            return field.getChildren().get(1);
        }
        return field;
    }

    private static boolean isTypeNativelySupported(final Class<?> typ) {
        if (typ.isPrimitive() || TypeUtils.isBoxedType(typ) || supportedTypes.contains(typ)
                || Vector.class.isAssignableFrom(typ) || Instant.class == typ || ZonedDateTime.class == typ) {
            return true;
        }
        if (typ.isArray()) {
            return isTypeNativelySupported(typ.getComponentType());
        }
        return false;
    }

    /**
     * Returns {@code true} when the given Arrow SDK field is Run-End Encoded with Int16 (16-bit signed) run_ends. Used
     * to detect whether any column's chunk writer is constrained to batches of at most {@link Short#MAX_VALUE} rows.
     */
    public static boolean isReeInt16Field(final Field field) {
        if (!(field.getType() instanceof ArrowType.RunEndEncoded)) {
            return false;
        }
        final List<Field> children = field.getChildren();
        if (children.isEmpty()) {
            return false;
        }
        final Field runEnds = children.get(0);
        return (runEnds.getType() instanceof ArrowType.Int)
                && ((ArrowType.Int) runEnds.getType()).getBitWidth() == 16;
    }

    /**
     * Applies {@code encoding} to {@code field}, composing facets inner-to-outer: dictionary encoding is applied to the
     * value field first, then that (possibly dictionary-encoded) field is wrapped in run-end encoding. The result is
     * {@code RunEndEncoded<Dictionary<values>>} when both facets are present, a single layer when only one is present,
     * or the field unchanged when neither is.
     */
    static Field applyEncoding(final Field field, final ColumnEncoding encoding,
            final AtomicInteger nextDictId) {
        // An already-run-end-encoded field carries its dictionary, if any, on the values child; re-applying would
        // erroneously attach a dictionary to the RunEndEncoded parent. Treat such a field as fully encoded.
        if (field.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded) {
            return field;
        }
        Field result = field;
        if (encoding.isDictionaryEncoded()) {
            result = toDictionaryField(result, encoding, nextDictId.getAndIncrement());
        }
        if (encoding.isRunEndEncoded()) {
            result = toReeField(result, encoding);
        }
        return result;
    }

    private static Field toReeField(final Field field, final ColumnEncoding encoding) {
        if (field.getType().getTypeID() == ArrowType.ArrowTypeID.RunEndEncoded) {
            return field;
        }
        final ArrowType runEndsType;
        if (encoding.runEndWidth() == ColumnEncoding.RunEndWidth.INT16) {
            runEndsType = Types.MinorType.SMALLINT.getType();
        } else if (encoding.runEndWidth() == ColumnEncoding.RunEndWidth.INT64) {
            runEndsType = Types.MinorType.BIGINT.getType();
        } else {
            runEndsType = Types.MinorType.INT.getType();
        }
        final Field runEndsField = new Field(
                "run_ends",
                new FieldType(false, runEndsType, null),
                Collections.emptyList());
        final Field valuesField = new Field(
                "values",
                new FieldType(field.isNullable(), field.getType(), field.getDictionary(), field.getMetadata()),
                field.getChildren());
        return new Field(
                field.getName(),
                new FieldType(false, new ArrowType.RunEndEncoded(), null, field.getMetadata()),
                List.of(runEndsField, valuesField));
    }

    /**
     * Returns {@code true} if {@code field} carries a {@link org.apache.arrow.vector.types.pojo.DictionaryEncoding},
     * i.e. it is dictionary-encoded. Dictionary encoding is identified by the presence of a DictionaryEncoding on the
     * field, not by its Arrow type ID.
     */
    public static boolean isDictionaryEncoded(@NotNull final org.apache.arrow.vector.types.pojo.Field field) {
        return field.getDictionary() != null;
    }

    /**
     * Wraps {@code field} in an Arrow dictionary-encoded field. The field keeps its logical value type; a
     * {@link org.apache.arrow.vector.types.pojo.DictionaryEncoding} is set on it that dictates the integer index type
     * (Int16, Int32, or Int64). The dictionary id is derived from the field's existing dictionary if present, or
     * synthesised sequentially by the caller (see {@code makeSchema}).
     */
    private static Field toDictionaryField(final Field field, final ColumnEncoding encoding, final long dictId) {
        if (isDictionaryEncoded(field)) {
            // Already dictionary-encoded — honour the existing id and index type.
            return field;
        }
        final ArrowType indexType;
        if (encoding.dictWidth() == ColumnEncoding.DictWidth.INT8) {
            indexType = Types.MinorType.TINYINT.getType();
        } else if (encoding.dictWidth() == ColumnEncoding.DictWidth.INT16) {
            indexType = Types.MinorType.SMALLINT.getType();
        } else if (encoding.dictWidth() == ColumnEncoding.DictWidth.INT64) {
            indexType = Types.MinorType.BIGINT.getType();
        } else {
            indexType = Types.MinorType.INT.getType();
        }
        final org.apache.arrow.vector.types.pojo.DictionaryEncoding dictEncoding =
                new org.apache.arrow.vector.types.pojo.DictionaryEncoding(dictId, false,
                        (ArrowType.Int) indexType);
        return new Field(field.getName(),
                new FieldType(field.isNullable(), field.getType(), dictEncoding, field.getMetadata()),
                field.getChildren());
    }

    /**
     * Chooses the wire encodings for {@code table} from the table's structure and from a sample of the table's data.
     * Each detection runs only when the detection's configuration property enables the detection
     * ({@code BarrageUtil.ree.autoDetectEnabled}, {@code BarrageUtil.dictionary.autoDetectEnabled}, and the related
     * sampling properties), so with every detection disabled the result is empty and no table data is read.
     * <p>
     * An {@link UncoalescedTable} is neither coalesced nor sampled here, and gets no inferred encodings. Building a
     * schema must not coalesce a table: an export response or a schema request for a partitioned source table would
     * otherwise size every location and read data from locations that a later filter would have pruned, and an
     * unreadable location would fail the request. An existing coalesced result is not sampled either, so the schema of
     * an uncoalesced table does not depend on whether something else coalesced the table first. Paths that send data
     * coalesce the table and then build the schema of the coalesced table.
     *
     * @param table the table to choose encodings for
     * @return the chosen encodings, keyed by column name
     */
    static Map<String, ColumnEncoding> inferEncodings(@NotNull final Table table) {
        if (table instanceof UncoalescedTable) {
            return Map.of();
        }
        return inferEncodingsFromCoalescedTable(table);
    }

    /**
     * Chooses the wire encodings for {@code table}, a coalesced table whose row set and column sources can be read
     * directly, from the table's structure and from a sample of the table's data.
     *
     * @param table the table to choose encodings for
     * @return the chosen encodings, keyed by column name
     */
    private static Map<String, ColumnEncoding> inferEncodingsFromCoalescedTable(@NotNull final Table table) {
        final Map<String, ColumnEncoding> encodings = new HashMap<>();

        // Structural REE detection inspects only attributes and source types; no snapshot required.
        if (REE_AUTO_DETECT_ENABLED) {
            detectStructuralRunEndEncoding(table, encodings);
        }

        // The remaining detection reads live data and must run under a consistent snapshot. It works from a single
        // sampled row set: structural dictionary detection probes each column's regions through the sample (which
        // bounds the number of regions inspected while remaining a good low-cardinality hint), and REE/dictionary
        // sampling estimates run length and cardinality from the same rows.
        final boolean detectStructuralDict = DICT_AUTO_DETECT_ENABLED;
        final boolean reeSample = REE_AUTO_DETECT_ENABLED && REE_SAMPLING_ENABLED;
        final boolean dictSample = DICT_AUTO_DETECT_ENABLED && DICT_SAMPLING_ENABLED;
        if (detectStructuralDict || reeSample || dictSample) {
            // The snapshot retries an attempt that proves inconsistent. Each attempt therefore starts from the
            // structural choices made above, and only the attempt the snapshot accepts, which is the last, is kept.
            final MutableObject<Map<String, ColumnEncoding>> acceptedEncodings = new MutableObject<>();
            ConstructSnapshot.callDataSnapshotFunction("BarrageUtil.inferEncodings",
                    ConstructSnapshot.makeSnapshotControl(false, table.isRefreshing(),
                            (NotificationStepSource) table),
                    (usePrev, beforeClockValue) -> {
                        acceptedEncodings.setValue(detectEncodingsFromData(table, encodings, usePrev,
                                detectStructuralDict, reeSample, dictSample));
                        return true;
                    });
            return acceptedEncodings.getValue();
        }

        return encodings;
    }

    /**
     * Runs the encoding detection that reads live data, for one attempt of the snapshot in {@link #inferEncodings}. The
     * result starts from a copy of {@code startingEncodings}, which this does not change, so that an attempt the
     * snapshot rejects leaves no choices behind for the next attempt to treat as settled.
     *
     * @param table the table to detect encodings for
     * @param startingEncodings the encodings chosen before the snapshot, without reading data
     * @param usePrev whether to read previous values
     * @param detectStructuralDict whether to detect dictionary encoding from symbol-table-backed sources
     * @param reeSample whether to sample for run-end encoding
     * @param dictSample whether to sample for dictionary encoding
     * @return {@code startingEncodings} plus the encodings detected from the data
     */
    static Map<String, ColumnEncoding> detectEncodingsFromData(
            @NotNull final Table table,
            @NotNull final Map<String, ColumnEncoding> startingEncodings,
            final boolean usePrev,
            final boolean detectStructuralDict,
            final boolean reeSample,
            final boolean dictSample) {
        final Map<String, ColumnEncoding> encodings = new HashMap<>(startingEncodings);
        final RowSet rowSetToUse = usePrev ? table.getRowSet().prev() : table.getRowSet();
        try (final WritableRowSet sampleRowSet = buildEncodingSampleRowSet(rowSetToUse)) {
            if (sampleRowSet != null) {
                // Structural dictionary detection is a cheap, high-confidence hint; run it first so a
                // symbol-table-backed column is marked without needing the cardinality pass.
                if (detectStructuralDict) {
                    detectStructuralDictionaryEncoding(table, sampleRowSet, encodings);
                }
                if (reeSample || dictSample) {
                    sampleColumnsForEncoding(table, encodings, usePrev, sampleRowSet, reeSample, dictSample);
                }
            }
        }
        return encodings;
    }

    /**
     * Builds a row set sampling {@code rowSetToUse}: up to {@link #REE_SAMPLE_SIZE} rows drawn as
     * {@link #REE_MIN_SAMPLE_SIZE}-row chunks evenly distributed across the row set. Returns {@code null} when the row
     * set has fewer than {@link #REE_MIN_SAMPLE_SIZE} rows (too few to sample meaningfully). The returned row set is
     * owned by the caller and must be closed.
     */
    @Nullable
    static WritableRowSet buildEncodingSampleRowSet(@NotNull final RowSet rowSetToUse) {
        if (rowSetToUse.size() < REE_MIN_SAMPLE_SIZE) {
            return null;
        }
        // Build a single RowSet of REE_MIN_SAMPLE_SIZE chunks evenly distributed across the rowset.
        final int chunkSize = (int) Math.min(REE_MIN_SAMPLE_SIZE, rowSetToUse.size());
        final int sampleSize = (int) Math.min(REE_SAMPLE_SIZE, rowSetToUse.size());
        final int numChunks = sampleSize / chunkSize;
        final int stride = (int) rowSetToUse.size() / numChunks;
        final RowSetBuilderSequential builder = RowSetFactory.builderSequential();
        try (final RowSequence.Iterator it = rowSetToUse.getRowSequenceIterator()) {
            while (it.hasMore()) {
                final RowSequence rows = it.getNextRowSequenceWithLength(chunkSize);
                builder.appendRowSequence(rows);
                it.getNextRowSequenceWithLength(stride - chunkSize);
            }
        }
        return builder.build();
    }

    /**
     * Marks columns that are structurally constant for run-end encoding: single-value (or null) sources. Other columns
     * get run-end encoding only when sampling finds long runs.
     */
    static void detectStructuralRunEndEncoding(
            @NotNull final Table table,
            @NotNull final Map<String, ColumnEncoding> encodings) {
        // Single-value sources are an obvious win, should always be encoded.
        table.getColumnSourceMap().forEach((name, source) -> {
            if (source instanceof NullValueColumnSource || source instanceof SingleValueColumnSource) {
                encodings.put(name, ColumnEncoding.RUN_END_ENCODED_INT32);
            }
        });
    }

    /**
     * Marks columns whose sources are backed by a dictionary/symbol table (e.g. regioned String columns) for dictionary
     * encoding. A symbol-table-backed source stores a small set of distinct values behind integer identifiers, so it is
     * a reliable low-cardinality hint that a wire dictionary will pay off. This does not reuse the source's dictionary
     * -- the writer rebuilds its own from the materialized values -- so it is purely a benefit heuristic, not a
     * correctness requirement. Accordingly it probes only {@code sampleRowSet}, bounding the number of regions
     * inspected.
     */
    static void detectStructuralDictionaryEncoding(
            @NotNull final Table table,
            @NotNull final RowSet sampleRowSet,
            @NotNull final Map<String, ColumnEncoding> encodings) {
        table.getColumnSourceMap().forEach((name, source) -> {
            final boolean hasSymbolTable;
            try {
                hasSymbolTable = SymbolTableSource.hasSymbolTable(source, sampleRowSet);
            } catch (final RuntimeException failure) {
                throwIfCancellationOrSnapshotControl(failure);
                logEncodingDetectionFailure(table, name, "dictionary encoding detection", failure);
                return;
            }
            if (!hasSymbolTable) {
                return;
            }
            // Augment rather than replace.
            encodings.compute(name, (k, existing) -> existing == null
                    ? ColumnEncoding.DICTIONARY_ENCODED_INT32
                    : existing.withDictionary(ColumnEncoding.DictWidth.INT32));
        });
    }

    static void sampleColumnsForEncoding(
            @NotNull final Table table,
            @NotNull final Map<String, ColumnEncoding> encodings,
            final boolean usePrev,
            @NotNull final RowSet sampleRowSet,
            final boolean detectRee,
            final boolean detectDict) {
        final int actualSampleSize = sampleRowSet.intSize();
        try (final WritableBooleanChunk<Values> isEqualNext = detectRee
                ? WritableBooleanChunk.makeWritableChunk(actualSampleSize - 1)
                : null) {
            table.getColumnSourceMap().forEach((name, source) -> {
                // Augment rather than replace.
                final ColumnEncoding existing = encodings.get(name);
                boolean useRee = existing != null && existing.isRunEndEncoded();
                boolean useDict = existing != null && existing.isDictionaryEncoded();
                try (final ColumnSource.GetContext context = source.makeGetContext(actualSampleSize)) {
                    final Chunk<? extends Values> chunk = usePrev
                            ? source.getPrevChunk(context, sampleRowSet)
                            : source.getChunk(context, sampleRowSet);
                    // We only auto-detect dictionary on Object columns, and not on every one of those.
                    if (source.getChunkType() == ChunkType.Object) {
                        final boolean sampleDict = detectDict && isDictionaryCandidate(source.getType());
                        // Compute the run count and distinct-value cardinality in a single pass.
                        final ObjectChunk<?, ? extends Values> objectChunk = chunk.asObjectChunk();
                        final HashSet<Object> distinct = sampleDict ? new HashSet<>() : null;
                        int numRuns = 1;
                        Object prev = objectChunk.get(0);
                        if (sampleDict) {
                            distinct.add(prev);
                        }
                        for (int i = 1; i < objectChunk.size(); ++i) {
                            final Object next = objectChunk.get(i);
                            if (detectRee && !Objects.equals(prev, next)) {
                                ++numRuns;
                            }
                            if (sampleDict) {
                                distinct.add(next);
                            }
                            prev = next;
                        }
                        // REE and dictionary are independent facets: when sampling shows an advantage for both,
                        // the column is doubly-encoded as RunEndEncoded<Dictionary<...>>.
                        useRee |= detectRee && (double) numRuns / chunk.size() < REE_RUN_RATIO_THRESHOLD;
                        // A dictionary only makes sense with at least two distinct values, otherwise REE-only is better
                        // (and will have been detected).
                        useDict |= sampleDict && distinct.size() > 1
                                && (double) distinct.size() / chunk.size() < DICT_CARDINALITY_RATIO_THRESHOLD;
                    } else if (detectRee) {
                        ChunkEquals.makeEqual(source.getChunkType()).equalNext(chunk, isEqualNext);
                        int numRuns = 1;
                        for (int i = 0; i < isEqualNext.size(); ++i) {
                            if (!isEqualNext.get(i)) {
                                ++numRuns;
                            }
                        }
                        useRee |= (double) numRuns / chunk.size() < REE_RUN_RATIO_THRESHOLD;
                    }
                } catch (final RuntimeException failure) {
                    // Leave the column with the encodings chosen before its data was read.
                    throwIfCancellationOrSnapshotControl(failure);
                    logEncodingDetectionFailure(table, name, "encoding sampling", failure);
                    return;
                }
                if (useRee || useDict) {
                    encodings.put(name, ColumnEncoding.of(
                            useRee ? ColumnEncoding.RunEndWidth.INT32 : null,
                            useDict ? ColumnEncoding.DictWidth.INT32 : null));
                }
            });
        }
    }

    /**
     * Whether sampling may choose dictionary encoding for a column of {@code type}. Arrays, vectors and maps are not
     * candidates: an array's equality is its identity, so the sampled cardinality of an array column says nothing about
     * repeated values, and all three travel as Arrow lists or maps, which few consumers can read through a dictionary.
     */
    private static boolean isDictionaryCandidate(@NotNull final Class<?> type) {
        return !type.isArray() && !Vector.class.isAssignableFrom(type) && !Map.class.isAssignableFrom(type);
    }

    /**
     * Rethrows {@code failure} when a column's encoding detection must not fall back to no encoding: a cancellation or
     * interruption, which must stop the work, or an exception that drives the {@link ConstructSnapshot} protocol the
     * detection runs under, which the snapshot must see to retry the attempt or to fall back to the update graph lock.
     *
     * @param failure the failure from reading a column during encoding detection
     */
    private static void throwIfCancellationOrSnapshotControl(@NotNull final RuntimeException failure) {
        if (CancellationException.isCancellation(failure)
                || failure instanceof ConstructSnapshot.NoSnapshotAllowedException
                || failure instanceof ClockInconsistencyException
                || failure instanceof SnapshotUnsuccessfulException
                || failure instanceof UpdateGraphWaitForbiddenException) {
            throw failure;
        }
    }

    /**
     * Logs that reading {@code columnName} of {@code table} failed while choosing the column's encoding. Choosing an
     * encoding is an optimization, so the column is sent without the encoding the failed step would have chosen.
     *
     * @param table the table whose encodings are being chosen
     * @param columnName the column whose data could not be read
     * @param step the detection step that failed
     * @param failure the failure
     */
    private static void logEncodingDetectionFailure(
            @NotNull final Table table,
            @NotNull final String columnName,
            @NotNull final String step,
            @NotNull final RuntimeException failure) {
        log.warn().append("BarrageUtil: ").append(step).append(" failed for column ").append(columnName)
                .append(" of table ").append(table.getDescription())
                .append("; sending the column without the encoding that step would choose: ").append(failure).endl();
    }

    public static Field arrowFieldFor(
            final String name,
            final Class<?> type,
            final Class<?> componentType,
            final Map<String, String> metadata,
            final boolean columnAsList) {
        List<Field> children = Collections.emptyList();

        final FieldType fieldType = arrowFieldTypeFor(type, metadata, columnAsList);
        if (fieldType.getType().isComplex()) {
            if (type.isArray()) {
                // the component type may be narrower than the array's, as ColumnDefinition allows: a reader builds an
                // Object[] column with String components from an Object[] column sent as a list of strings
                Assert.assertion(componentType != null && type.getComponentType().isAssignableFrom(componentType),
                        "type.getComponentType().isAssignableFrom(componentType)", componentType, "componentType",
                        type.getComponentType(), "type.getComponentType()");
                children = Collections.singletonList(arrowFieldFor(
                        "", componentType, componentType.getComponentType(),
                        Collections.emptyMap(),
                        false));
            } else if (Vector.class.isAssignableFrom(type)) {
                Class<?> vectorComponentType =
                        componentType == null ? VectorExpansionKernel.getComponentType(type, null) : componentType;
                children = Collections.singletonList(arrowFieldFor(
                        "", vectorComponentType,
                        vectorComponentType == null ? null : vectorComponentType.getComponentType(),
                        Collections.emptyMap(),
                        false));
            } else {
                throw Exceptions.statusRuntimeException(Code.INVALID_ARGUMENT,
                        "No default mapping for Arrow complex type: " + fieldType.getType());
            }
        }

        return new Field(name, fieldType, children);
    }

    public static org.apache.arrow.flatbuf.Field flatbufFieldFor(
            final ColumnDefinition<?> columnDefinition,
            final Map<String, String> metadata) {
        return flatbufFieldFor(
                columnDefinition.getName(),
                columnDefinition.getDataType(),
                columnDefinition.getComponentType(),
                metadata);
    }

    public static org.apache.arrow.flatbuf.Field flatbufFieldFor(
            final String name,
            final Class<?> type,
            final Class<?> componentType,
            final Map<String, String> metadata) {
        final Field field = arrowFieldFor(name, type, componentType, metadata, false);
        final FlatBufferBuilder builder = new FlatBufferBuilder();
        builder.finish(field.getField(builder));
        return org.apache.arrow.flatbuf.Field.getRootAsField(builder.dataBuffer());
    }

    private static FieldType arrowFieldTypeFor(
            final Class<?> type,
            final Map<String, String> metadata,
            final boolean columnAsList) {
        return new FieldType(true, arrowTypeFor(type, columnAsList), null, metadata);
    }

    private static ArrowType arrowTypeFor(
            Class<?> type,
            final boolean columnAsList) {
        if (TypeUtils.isBoxedType(type)) {
            type = TypeUtils.getUnboxedType(type);
        }
        final ChunkType chunkType = ChunkType.fromElementType(type);
        switch (chunkType) {
            case Boolean:
                return Types.MinorType.BIT.getType();
            case Char:
                return Types.MinorType.UINT2.getType();
            case Byte:
                return Types.MinorType.TINYINT.getType();
            case Short:
                return Types.MinorType.SMALLINT.getType();
            case Int:
                return Types.MinorType.INT.getType();
            case Long:
                return Types.MinorType.BIGINT.getType();
            case Float:
                return Types.MinorType.FLOAT4.getType();
            case Double:
                return Types.MinorType.FLOAT8.getType();
            case Object:
                if (type != null) {
                    if (type.isArray()) {
                        if (type.getComponentType() == byte.class && !columnAsList) {
                            return Types.MinorType.VARBINARY.getType();
                        }
                        return Types.MinorType.LIST.getType();
                    }
                    if (Vector.class.isAssignableFrom(type)) {
                        return Types.MinorType.LIST.getType();
                    }
                    if (type == LocalDate.class) {
                        return Types.MinorType.DATEMILLI.getType();
                    }
                    if (type == LocalTime.class) {
                        return Types.MinorType.TIMENANO.getType();
                    }
                    if (type == BigDecimal.class
                            || type == BigInteger.class
                            || type == Schema.class) {
                        return Types.MinorType.VARBINARY.getType();
                    }
                    if (type == Instant.class || type == ZonedDateTime.class) {
                        // Note: We are choosing to discard the time zone for a ZonedDateTime here.
                        return NANO_SINCE_EPOCH_TYPE;
                    }
                    if (type == Duration.class) {
                        return NANO_DURATION_TYPE;
                    }
                    if (type == Period.class) {
                        // TODO: DH-22159: Period support with Flight/barrage. (MONTH_DAY_NANO is probably a better
                        // choice; captures full precision of Period.)
                        return new ArrowType.Interval(IntervalUnit.YEAR_MONTH);
                    }
                    if (type == PeriodDuration.class) {
                        return new ArrowType.Interval(IntervalUnit.MONTH_DAY_NANO);
                    }
                }

                // everything gets converted to a string
                return Types.MinorType.VARCHAR.getType(); // aka Utf8
        }
        throw new IllegalStateException("No ArrowType for type: " + type + " w/chunkType: " + chunkType);
    }

    private static Field arrowFieldForVectorType(
            final String name, final Class<?> type, final Class<?> knownComponentType,
            final Map<String, String> metadata) {

        // Vectors are always lists.
        final FieldType fieldType = new FieldType(true, Types.MinorType.LIST.getType(), null, metadata);
        final Class<?> componentType = VectorExpansionKernel.getComponentType(type, knownComponentType);
        final Class<?> innerComponentType = componentType == null ? null : componentType.getComponentType();

        final List<Field> children = Collections.singletonList(arrowFieldFor(
                "", componentType, innerComponentType, Collections.emptyMap(), false));

        return new Field(name, fieldType, children);
    }

    /**
     * Returns the maximum batch size imposed by the schema: {@link Short#MAX_VALUE} when any field uses Int16 Run-End
     * Encoding, otherwise {@link BarrageMessageWriterImpl#DEFAULT_BATCH_SIZE}.
     */
    private static int maxBatchSizeForSchema(@NotNull final Schema schema) {
        return schema.getFields().stream().anyMatch(BarrageUtil::isReeInt16Field)
                ? Short.MAX_VALUE
                : BarrageMessageWriterImpl.DEFAULT_BATCH_SIZE;
    }

    /**
     * Converts an Arrow SDK schema to a column-name → flatbuf-Field map for use by chunk writers.
     */
    private static Map<String, org.apache.arrow.flatbuf.Field> buildFlatbufFieldMap(
            @NotNull final Schema schema) {
        final Map<String, org.apache.arrow.flatbuf.Field> fieldFor = new HashMap<>();
        // noinspection DataFlowIssue
        schema.getFields().forEach(f -> {
            final FlatBufferBuilder fbb = new FlatBufferBuilder();
            final int offset = f.getField(fbb);
            fbb.finish(offset);
            fieldFor.put(f.getName(), org.apache.arrow.flatbuf.Field.getRootAsField(fbb.dataBuffer()));
        });
        return fieldFor;
    }

    /**
     * Returns snapshot options whose effective batch size does not exceed {@code maxBatchSize}. When
     * {@code maxBatchSize} equals {@link BarrageMessageWriterImpl#DEFAULT_BATCH_SIZE} the original options are returned
     * unchanged.
     */
    private static BarrageSnapshotOptions effectiveSnapshotOptions(
            @NotNull final BarrageSnapshotOptions options,
            final int maxBatchSize) {
        if (maxBatchSize == BarrageMessageWriterImpl.DEFAULT_BATCH_SIZE) {
            return options;
        }
        final int requested = options.batchSize();
        final int effective = requested <= 0 ? maxBatchSize : Math.min(requested, maxBatchSize);
        if (effective == requested) {
            return options;
        }
        return options.withBatchSize(effective);
    }

    public static void createAndSendStaticSnapshot(
            BarrageMessageWriter.Factory bmwFactory,
            BaseTable<?> table,
            BitSet columns,
            RowSet viewport,
            boolean reverseViewport,
            BarrageSnapshotOptions snapshotRequestOptions,
            StreamObserver<BarrageMessageWriter.MessageView> listener,
            BarragePerformanceLog.SnapshotMetricsHelper metrics) {
        createAndSendStaticSnapshot(bmwFactory, table, columns, viewport, reverseViewport, snapshotRequestOptions,
                schemaForTable(snapshotRequestOptions, table), listener, metrics);
    }

    /**
     * Like
     * {@link #createAndSendStaticSnapshot(BarrageMessageWriter.Factory, BaseTable, BitSet, RowSet, boolean, BarrageSnapshotOptions, StreamObserver, BarragePerformanceLog.SnapshotMetricsHelper)},
     * but writes the columns as {@code effectiveSchema} describes them; see
     * {@link #schemaFromTable(BarrageOptions, Table)}.
     */
    public static void createAndSendStaticSnapshot(
            BarrageMessageWriter.Factory bmwFactory,
            BaseTable<?> table,
            BitSet columns,
            RowSet viewport,
            boolean reverseViewport,
            BarrageSnapshotOptions snapshotRequestOptions,
            @NotNull final Schema effectiveSchema,
            StreamObserver<BarrageMessageWriter.MessageView> listener,
            BarragePerformanceLog.SnapshotMetricsHelper metrics) {
        // start with small value and grow
        long snapshotTargetCellCount = MIN_SNAPSHOT_CELL_COUNT;
        double snapshotNanosPerCell = 0.0;

        final Map<String, org.apache.arrow.flatbuf.Field> fieldFor = buildFlatbufFieldMap(effectiveSchema);
        snapshotRequestOptions =
                effectiveSnapshotOptions(snapshotRequestOptions, maxBatchSizeForSchema(effectiveSchema));

        // the request counts columns in schema order; the snapshot counts them in table order
        final SchemaColumnMap columnMap = SchemaColumnMap.of(table.getDefinition(), effectiveSchema);
        final BitSet tableColumns = columnMap.toTableColumns(columns);
        // noinspection unchecked
        final ChunkWriter<Chunk<Values>>[] chunkWriters =
                Arrays.stream(columnMap.columnDefinitions(table.getDefinition()))
                        .map(cd -> DefaultChunkWriterFactory.INSTANCE.newWriter(BarrageTypeInfo.make(
                                ReinterpretUtils.maybeConvertToPrimitiveDataType(cd.getDataType()),
                                cd.getComponentType(),
                                fieldFor.getOrDefault(cd.getName(), flatbufFieldFor(cd, Map.of())))))
                        .toArray(ChunkWriter[]::new);

        final long columnCount = Math.max(1, columns != null ? columns.cardinality() : columnMap.size());

        try (final WritableRowSet snapshotViewport = RowSetFactory.empty();
                final WritableRowSet targetViewport = RowSetFactory.empty()) {
            // compute the target viewport
            if (viewport == null) {
                if (!table.isEmpty()) {
                    targetViewport.insertRange(0, table.size() - 1);
                }
            } else if (!reverseViewport) {
                targetViewport.insert(viewport);
            } else {
                // compute the forward version of the reverse viewport
                try (final RowSet rowKeys = table.getRowSet().subSetForReversePositions(viewport);
                        final RowSet inverted = table.getRowSet().invert(rowKeys)) {
                    targetViewport.insert(inverted);
                }
            }

            try (final RowSequence.Iterator rsIt = targetViewport.getRowSequenceIterator()) {
                while (rsIt.hasMore()) {
                    // compute the next range to snapshot
                    final long cellCount = Math.max(
                            MIN_SNAPSHOT_CELL_COUNT, Math.min(snapshotTargetCellCount, MAX_SNAPSHOT_CELL_COUNT));
                    final long numRows = Math.min(Math.max(1, cellCount / columnCount), ArrayUtil.MAX_ARRAY_SIZE);

                    final RowSequence snapshotPartialViewport = rsIt.getNextRowSequenceWithLength(numRows);
                    // add these ranges to the running total
                    snapshotPartialViewport.forAllRowKeyRanges(snapshotViewport::insertRange);

                    // grab the snapshot and measure elapsed time for next projections
                    long start = System.nanoTime();
                    final BarrageMessage msg = ConstructSnapshot.constructBackplaneSnapshotInPositionSpace(
                            log, table, tableColumns, snapshotPartialViewport, null);
                    columnMap.toSchemaOrder(msg);
                    msg.modColumnData = BarrageMessage.ZERO_MOD_COLUMNS; // no mod column data for DoGet
                    long elapsed = System.nanoTime() - start;
                    // accumulate snapshot time in the metrics
                    metrics.snapshotNanos += elapsed;

                    // send out the data. Note that although a `BarrageUpdateMetaData` object will
                    // be provided with each unique snapshot, vanilla Flight clients will ignore
                    // these and see only an incoming stream of batches
                    try (final BarrageMessageWriter bmw = bmwFactory.newMessageWriter(msg, chunkWriters, metrics)) {
                        if (rsIt.hasMore()) {
                            listener.onNext(bmw.getSnapshotView(snapshotRequestOptions,
                                    snapshotViewport, false,
                                    msg.rowsIncluded, columns,
                                    new DictionaryWriterRegistryImpl()));
                        } else {
                            listener.onNext(bmw.getSnapshotView(snapshotRequestOptions,
                                    viewport, reverseViewport,
                                    msg.rowsIncluded, columns,
                                    new DictionaryWriterRegistryImpl()));
                        }
                    }

                    if (!msg.rowsIncluded.isEmpty()) {
                        final long targetNanos = targetSnapshotTime(table.getUpdateGraph());

                        long nanosPerCell = elapsed / (msg.rowsIncluded.size() * columnCount);

                        // apply an exponential moving average to filter the data
                        if (snapshotNanosPerCell == 0) {
                            snapshotNanosPerCell = nanosPerCell; // initialize to first value
                        } else {
                            // EMA smoothing factor is 0.1 (N = 10)
                            snapshotNanosPerCell =
                                    (snapshotNanosPerCell * 0.9) + (nanosPerCell * 0.1);
                        }

                        snapshotTargetCellCount =
                                (long) (targetNanos / Math.max(1, snapshotNanosPerCell));
                    }
                }
            }
        }
    }

    /**
     * Very simplistic logic to take the last snapshot and extrapolate max number of rows that will not exceed the
     * target update graph processing time percentage.
     * 
     * @param updateGraph the update graph for the table
     * @return the target snapshot time, in nanos
     */
    public static long targetSnapshotTime(final UpdateGraph updateGraph) {
        long targetCycleDurationMillis;
        if (updateGraph instanceof PeriodicUpdateGraph) {
            final PeriodicUpdateGraph periodicUpdateGraph = updateGraph.cast();
            targetCycleDurationMillis = periodicUpdateGraph.getTargetCycleDurationMillis();
        } else {
            targetCycleDurationMillis = PeriodicUpdateGraph.getDefaultTargetCycleDurationMillis();
        }
        return (long) (TARGET_SNAPSHOT_PERCENTAGE * targetCycleDurationMillis * 1000000);
    }

    public static void createAndSendSnapshot(
            BarrageMessageWriter.Factory bwmFactory,
            BaseTable<?> table,
            BitSet columns, RowSet viewport, boolean reverseViewport,
            BarrageSnapshotOptions options,
            StreamObserver<BarrageMessageWriter.MessageView> listener,
            BarragePerformanceLog.SnapshotMetricsHelper metrics) {
        createAndSendSnapshot(bwmFactory, table, columns, viewport, reverseViewport, options,
                schemaForTable(options, table), listener, metrics);
    }

    /**
     * Like
     * {@link #createAndSendSnapshot(BarrageMessageWriter.Factory, BaseTable, BitSet, RowSet, boolean, BarrageSnapshotOptions, StreamObserver, BarragePerformanceLog.SnapshotMetricsHelper)},
     * but writes the columns as {@code effectiveSchema} describes them. Pass the schema that was sent to the client;
     * see {@link #schemaFromTable(BarrageOptions, Table)}.
     */
    public static void createAndSendSnapshot(
            BarrageMessageWriter.Factory bwmFactory,
            BaseTable<?> table,
            BitSet columns, RowSet viewport, boolean reverseViewport,
            BarrageSnapshotOptions options,
            @NotNull final Schema effectiveSchema,
            StreamObserver<BarrageMessageWriter.MessageView> listener,
            BarragePerformanceLog.SnapshotMetricsHelper metrics) {

        // if the table is static and a full snapshot is requested, we can make and send multiple
        // snapshots to save memory and operate more efficiently
        if (!table.isRefreshing()) {
            createAndSendStaticSnapshot(bwmFactory, table, columns, viewport, reverseViewport,
                    options, effectiveSchema, listener, metrics);
            return;
        }

        final Map<String, org.apache.arrow.flatbuf.Field> fieldFor = buildFlatbufFieldMap(effectiveSchema);
        options = effectiveSnapshotOptions(options, maxBatchSizeForSchema(effectiveSchema));

        // the request counts columns in schema order; the snapshot counts them in table order
        final SchemaColumnMap columnMap = SchemaColumnMap.of(table.getDefinition(), effectiveSchema);
        final BitSet tableColumns = columnMap.toTableColumns(columns);
        // noinspection unchecked
        final ChunkWriter<Chunk<Values>>[] chunkWriters =
                Arrays.stream(columnMap.columnDefinitions(table.getDefinition()))
                        .map(cd -> DefaultChunkWriterFactory.INSTANCE.newWriter(BarrageTypeInfo.make(
                                ReinterpretUtils.maybeConvertToPrimitiveDataType(cd.getDataType()),
                                cd.getComponentType(),
                                fieldFor.getOrDefault(cd.getName(), flatbufFieldFor(cd, Map.of())))))
                        .toArray(ChunkWriter[]::new);

        // otherwise snapshot the entire request and send to the client
        final BarrageMessage msg;

        final long snapshotStartTm = System.nanoTime();
        if (reverseViewport) {
            msg = ConstructSnapshot.constructBackplaneSnapshotInPositionSpace(log, table,
                    tableColumns, null, viewport);
        } else {
            msg = ConstructSnapshot.constructBackplaneSnapshotInPositionSpace(log, table,
                    tableColumns, viewport, null);
        }
        columnMap.toSchemaOrder(msg);
        metrics.snapshotNanos = System.nanoTime() - snapshotStartTm;

        msg.modColumnData = BarrageMessage.ZERO_MOD_COLUMNS; // no mod column data

        // translate the viewport to keyspace and make the call
        try (final BarrageMessageWriter bmw = bwmFactory.newMessageWriter(msg, chunkWriters, metrics);
                final RowSet keySpaceViewport = viewport != null
                        ? msg.rowsAdded.subSetForPositions(viewport, reverseViewport)
                        : null) {
            listener.onNext(bmw.getSnapshotView(options, viewport, reverseViewport, keySpaceViewport, columns,
                    new DictionaryWriterRegistryImpl()));
        }
    }
}
