//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.sort.megamerge;

import com.palantir.javapoet.AnnotationSpec;
import com.palantir.javapoet.ArrayTypeName;
import com.palantir.javapoet.ClassName;
import com.palantir.javapoet.CodeBlock;
import com.palantir.javapoet.FieldSpec;
import com.palantir.javapoet.JavaFile;
import com.palantir.javapoet.MethodSpec;
import com.palantir.javapoet.ParameterSpec;
import com.palantir.javapoet.ParameterizedTypeName;
import com.palantir.javapoet.TypeName;
import com.palantir.javapoet.TypeSpec;
import com.palantir.javapoet.TypeVariableName;
import com.palantir.javapoet.WildcardTypeName;
import io.deephaven.UncheckedDeephavenException;
import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.attributes.Any;
import io.deephaven.chunk.attributes.Indices;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryCompilerRequest;
import io.deephaven.engine.table.WritableColumnSource;
import io.deephaven.engine.table.impl.SortingOrder;
import io.deephaven.engine.table.impl.sort.LongMegaMergeKernel;
import io.deephaven.engine.table.impl.sort.MultiColumnMegaMergeKernel;
import io.deephaven.engine.table.impl.sort.timsort.TimsortUtils;
import io.deephaven.engine.table.impl.sort.timsort.indirect.IndirectTimsortKernelFactory.ColumnType;
import io.deephaven.engine.table.impl.sources.ByteArraySource;
import io.deephaven.engine.table.impl.sources.CharacterArraySource;
import io.deephaven.engine.table.impl.sources.DoubleArraySource;
import io.deephaven.engine.table.impl.sources.FloatArraySource;
import io.deephaven.engine.table.impl.sources.IntegerArraySource;
import io.deephaven.engine.table.impl.sources.LongArraySource;
import io.deephaven.engine.table.impl.sources.ObjectArraySource;
import io.deephaven.engine.table.impl.sources.ShortArraySource;
import org.jetbrains.annotations.NotNull;

import javax.lang.model.element.Modifier;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.util.Arrays;
import java.util.Comparator;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

/**
 * Provides the MegaMerge kernels, which merge a sorted chunk of rows into a sorted run of rows held in one array source
 * per sort column, with a parallel LongArraySource of row keys.
 *
 * <p>
 * The single-column kernels are pregenerated into this package by {@code GenerateMegaMergeKernels}, which calls
 * {@link #generateKernelType}, and are selected by {@link LongMegaMergeKernel#makeContext}. A multi-column kernel
 * compares the first column, then each later column in turn on ties. Every multi-column shape is generated with the
 * same emitter and compiled on demand, as the multi-column timsort kernels are; the compiled kernels are cached by
 * class name.
 */
public class MegaMergeKernelFactory {
    private static final String PACKAGE = "io.deephaven.engine.table.impl.sort.megamerge";
    private static final String RUNTIME_PACKAGE_ROOT = PACKAGE + ".gen";
    /** The indentation of the kernel classes' members, for wrapping their javadoc. */
    private static final int MEMBER_INDENT = 4;

    private static final ClassName ANY = ClassName.get(Any.class);
    private static final ClassName INDICES = ClassName.get(Indices.class);
    private static final ClassName CHUNK = ClassName.get(Chunk.class);
    private static final ClassName LONG_CHUNK = ClassName.get(LongChunk.class);
    private static final ClassName LONG_ARRAY_SOURCE = ClassName.get(LongArraySource.class);
    private static final ClassName WRITABLE_COLUMN_SOURCE = ClassName.get(WritableColumnSource.class);
    private static final ClassName LONG_MEGA_MERGE_KERNEL = ClassName.get(LongMegaMergeKernel.class);
    private static final ClassName MULTI_COLUMN_MEGA_MERGE_KERNEL = ClassName.get(MultiColumnMegaMergeKernel.class);
    private static final ClassName TIMSORT_UTILS = ClassName.get(TimsortUtils.class);
    private static final ClassName COMPARATOR = ClassName.get(Comparator.class);

    private static final AnnotationSpec SAME_PARAMETER_VALUE = AnnotationSpec.builder(SuppressWarnings.class)
            .addMember("value", "$S", "SameParameterValue")
            .build();

    /**
     * The JVM's limit on the parameter slots of a method. A long or double parameter takes two slots, and an instance
     * method's receiver takes one.
     */
    public static final int MAXIMUM_PARAMETER_SLOTS = 255;

    /** Cached createContext methods of runtime-compiled kernels, keyed by kernel class name. */
    private static final Map<String, Method> COMPILED_KERNELS = new ConcurrentHashMap<>();

    /**
     * Wraps the text of a javadoc comment whose lines begin at the given indentation. The checked-in kernels wrap their
     * javadoc to the source line width; the compiled kernels leave it as written.
     */
    @FunctionalInterface
    public interface JavadocWrapper {
        String wrap(String javadoc, int indent);
    }

    /**
     * Returns a merge kernel for rows sorted by the given column chunk types, sort directions, and comparators,
     * comparing the first column, then each later column in turn on ties. A single column uses the pregenerated kernel;
     * two or more columns use a generated kernel, compiled on demand.
     *
     * @param chunkTypes the chunk type of each sort column; {@link #hasKernel} must accept them, and a multi-column
     *        kernel's methods must have at most {@link #MAXIMUM_PARAMETER_SLOTS} parameter slots
     * @param order the direction of each sort column
     * @param comparators the comparator of each sort column, or null for a column in its natural order; only an Object
     *        column may have a comparator
     * @return a merge kernel for the sort columns
     */
    public static <ATTR extends Any, KEY_INDICES extends Indices> MultiColumnMegaMergeKernel<ATTR, KEY_INDICES> makeContext(
            final ChunkType[] chunkTypes, final SortingOrder[] order, @NotNull final Comparator[] comparators) {
        Assert.assertion(hasKernel(chunkTypes), "hasKernel(chunkTypes)");
        for (int ci = 0; ci < chunkTypes.length; ++ci) {
            Assert.assertion(comparators[ci] == null || chunkTypes[ci] == ChunkType.Object,
                    "comparators[ci] == null || chunkTypes[ci] == ChunkType.Object");
        }
        if (chunkTypes.length == 1) {
            final LongMegaMergeKernel<ATTR, KEY_INDICES> kernel =
                    LongMegaMergeKernel.makeContext(chunkTypes[0], order[0], comparators[0]);
            return (destinationKeys, destinationValues, destinationOffset, destinationSize, keysToMerge,
                    valuesToMerge) -> kernel.merge(destinationKeys, destinationValues[0], destinationOffset,
                            destinationSize, keysToMerge, valuesToMerge[0]);
        }
        Assert.leq(kernelParameterSlots(chunkTypes, order, comparators), "kernelParameterSlots",
                MAXIMUM_PARAMETER_SLOTS, "MAXIMUM_PARAMETER_SLOTS");
        final Method createContext = ensureCompiled(chunkTypes, order, comparatorColumns(comparators));
        try {
            if (Arrays.stream(comparators).allMatch(Objects::isNull)) {
                // noinspection unchecked
                return (MultiColumnMegaMergeKernel<ATTR, KEY_INDICES>) createContext.invoke(null);
            }
            // a comparator column compares in the ascending sense; a descending column reverses its comparator
            final Comparator[] ascendingComparators = new Comparator[comparators.length];
            for (int ci = 0; ci < comparators.length; ++ci) {
                if (comparators[ci] != null) {
                    ascendingComparators[ci] =
                            order[ci] == SortingOrder.Ascending ? comparators[ci] : comparators[ci].reversed();
                }
            }
            // noinspection unchecked
            return (MultiColumnMegaMergeKernel<ATTR, KEY_INDICES>) createContext.invoke(null,
                    (Object) ascendingComparators);
        } catch (IllegalAccessException | InvocationTargetException e) {
            throw new UncheckedDeephavenException(
                    "Could not create compiled merge kernel context " + createContext.getDeclaringClass().getName(),
                    e);
        }
    }

    /**
     * Whether {@link #makeContext} provides a merge kernel for the given column chunk types: there is at least one
     * column, and no column is a boolean chunk.
     */
    public static boolean hasKernel(final ChunkType[] chunkTypes) {
        return chunkTypes.length > 0
                && Arrays.stream(chunkTypes).allMatch(chunkType -> ColumnType.forChunkType(chunkType) != null);
    }

    /**
     * Compile and cache the kernel that {@link #makeContext} uses for two or more columns of the given chunk types,
     * sort directions, and comparators, so that a later merge on a thread whose ExecutionContext cannot compile, an
     * update graph thread, finds it. Single-column kernels are pregenerated, and shapes that {@link #hasKernel} rejects
     * or whose kernel's methods would have more than {@link #MAXIMUM_PARAMETER_SLOTS} parameter slots have no kernel.
     */
    public static void prepareKernel(final ChunkType[] chunkTypes, final SortingOrder[] order,
            @NotNull final Comparator[] comparators) {
        if (chunkTypes.length > 1 && hasKernel(chunkTypes)
                && kernelParameterSlots(chunkTypes, order, comparators) <= MAXIMUM_PARAMETER_SLOTS) {
            ensureCompiled(chunkTypes, order, comparatorColumns(comparators));
        }
    }

    /**
     * The most parameter slots of any method of the kernel for the given sort columns, which compiles only when this is
     * at most {@link #MAXIMUM_PARAMETER_SLOTS}. A kernel's comparisons take each column's value of two rows, so a
     * kernel of 64 long or double columns has a method of more than 255 slots.
     *
     * @param chunkTypes the chunk type of each sort column; {@link #hasKernel} must accept them
     * @param order the direction of each sort column
     * @param comparators the comparator of each sort column, or null for a column in its natural order
     * @return the most parameter slots of any method of the kernel
     */
    public static int kernelParameterSlots(final ChunkType[] chunkTypes, final SortingOrder[] order,
            @NotNull final Comparator[] comparators) {
        return maximumParameterSlots(generateKernelType(chunkTypes, order, comparatorColumns(comparators), PACKAGE,
                (javadoc, indent) -> javadoc));
    }

    private static int maximumParameterSlots(final TypeSpec type) {
        int maximumSlots = 0;
        for (final MethodSpec method : type.methodSpecs()) {
            int slots = method.modifiers().contains(Modifier.STATIC) ? 0 : 1;
            for (final ParameterSpec parameter : method.parameters()) {
                slots += parameter.type().equals(TypeName.LONG) || parameter.type().equals(TypeName.DOUBLE) ? 2 : 1;
            }
            maximumSlots = Math.max(maximumSlots, slots);
        }
        for (final TypeSpec nested : type.typeSpecs()) {
            maximumSlots = Math.max(maximumSlots, maximumParameterSlots(nested));
        }
        return maximumSlots;
    }

    /** Whether each sort column has a comparator. */
    private static boolean[] comparatorColumns(final Comparator[] comparators) {
        final boolean[] hasComparator = new boolean[comparators.length];
        for (int ci = 0; ci < comparators.length; ++ci) {
            hasComparator[ci] = comparators[ci] != null;
        }
        return hasComparator;
    }

    private static Method ensureCompiled(final ChunkType[] chunkTypes, final SortingOrder[] order,
            final boolean[] hasComparator) {
        final String className = kernelName(chunkTypes, order, hasComparator);
        return COMPILED_KERNELS.computeIfAbsent(className, name -> {
            final JavaFile javaFile = JavaFile
                    .builder(PACKAGE, generateKernelType(chunkTypes, order, hasComparator, PACKAGE,
                            (javadoc, indent) -> javadoc))
                    .indent("    ")
                    .build();
            final String classBody = Arrays.stream(javaFile.toString().split("\n"))
                    .filter(line -> !line.startsWith("package "))
                    .collect(Collectors.joining("\n"));
            final Class<?> clazz = ExecutionContext.getContext().getQueryCompiler()
                    .compile(QueryCompilerRequest.builder()
                            .description("MegaMergeKernelFactory: " + name)
                            .className(name)
                            .classBody(classBody)
                            .packageNameRoot(RUNTIME_PACKAGE_ROOT)
                            .build());
            try {
                boolean anyComparator = false;
                for (final boolean columnHasComparator : hasComparator) {
                    anyComparator |= columnHasComparator;
                }
                return anyComparator
                        ? clazz.getDeclaredMethod("createContext", Comparator[].class)
                        : clazz.getDeclaredMethod("createContext");
            } catch (NoSuchMethodException e) {
                throw new UncheckedDeephavenException("Compiled kernel " + name + " has no createContext method", e);
            }
        });
    }

    /**
     * The kernel class name for the given column chunk types, sort directions, and comparator columns. A single-column
     * kernel is named for its column type, with {@code Descending} for a descending kernel; a multi-column kernel names
     * each column's type in turn, appending {@code Desc} for a descending column. A comparator column is named
     * {@code Comparator}, whatever its direction, as a descending column reverses its comparator.
     */
    public static String kernelName(final ChunkType[] chunkTypes, final SortingOrder[] order,
            final boolean[] hasComparator) {
        if (chunkTypes.length == 1) {
            if (hasComparator[0]) {
                return "ComparatorLongMegaMergeKernel";
            }
            return ColumnType.forChunkType(chunkTypes[0]).namePart
                    + (order[0] == SortingOrder.Descending ? "LongMegaMergeDescendingKernel" : "LongMegaMergeKernel");
        }
        final StringBuilder builder = new StringBuilder();
        for (int ci = 0; ci < chunkTypes.length; ++ci) {
            if (hasComparator[ci]) {
                builder.append("Comparator");
                continue;
            }
            builder.append(ColumnType.forChunkType(chunkTypes[ci]).namePart);
            if (order[ci] == SortingOrder.Descending) {
                builder.append("Desc");
            }
        }
        return builder.append("LongMegaMergeKernel").toString();
    }

    /**
     * Generates the kernel class for the given column chunk types, sort directions, and comparator columns; used both
     * by the replicator to pregenerate the single-column kernels and at runtime to compile the multi-column kernels on
     * demand.
     *
     * @param chunkTypes the chunk type of each sort column
     * @param order the direction of each sort column
     * @param hasComparator whether each sort column has a comparator, which the kernel holds and compares with in the
     *        ascending sense
     * @param packageName the package of the kernel class
     * @param javadocWrapper wraps the kernel's javadoc comments
     * @return the kernel class
     */
    public static TypeSpec generateKernelType(final ChunkType[] chunkTypes, final SortingOrder[] order,
            final boolean[] hasComparator, final String packageName, final JavadocWrapper javadocWrapper) {
        return new KernelEmitter(chunkTypes, order, hasComparator, packageName, javadocWrapper).emit();
    }

    /** The array source that holds the merged values of a column of the given chunk type. */
    private static TypeName arraySource(final ChunkType chunkType) {
        switch (chunkType) {
            case Char:
                return ClassName.get(CharacterArraySource.class);
            case Byte:
                return ClassName.get(ByteArraySource.class);
            case Short:
                return ClassName.get(ShortArraySource.class);
            case Int:
                return ClassName.get(IntegerArraySource.class);
            case Long:
                return ClassName.get(LongArraySource.class);
            case Float:
                return ClassName.get(FloatArraySource.class);
            case Double:
                return ClassName.get(DoubleArraySource.class);
            case Object:
                return ParameterizedTypeName.get(ClassName.get(ObjectArraySource.class), ClassName.OBJECT);
            default:
                throw new IllegalArgumentException("No merge kernel for chunk type " + chunkType);
        }
    }

    /** The plural name of the values of a column of the given chunk type, for the kernel's javadoc. */
    private static String plural(final ChunkType chunkType) {
        switch (chunkType) {
            case Char:
                return "Characters";
            case Int:
                return "Integers";
            default:
                return ColumnType.forChunkType(chunkType).namePart + "s";
        }
    }

    /**
     * Emits one kernel class. A kernel without comparator columns has a context singleton and static merge, gallop, and
     * search methods. A kernel with comparator columns holds their comparators; each context wraps a kernel instance,
     * and the methods that compare are instance methods. The kernel holds the values of each sort column in its own
     * array source and chunk. Its merge keeps the values of the rows at the destination and chunk cursors in locals,
     * one per column; its searches read a later column of a probed row only when the earlier columns tie.
     */
    private static final class KernelEmitter {
        private final ChunkType[] chunkTypes;
        private final SortingOrder[] order;
        private final boolean[] hasComparator;
        /** Whether any column compares with the kernel's comparator, making the comparing methods instance methods. */
        private final boolean instanceState;
        private final ColumnType[] columns;
        private final int columnCount;
        private final JavadocWrapper javadocWrapper;

        private final TypeVariableName attr = TypeVariableName.get("ATTR", ANY);
        private final TypeVariableName keyIndices = TypeVariableName.get("KEY_INDICES", INDICES);
        private final ClassName kernelClass;
        private final ClassName contextClass;

        private KernelEmitter(final ChunkType[] chunkTypes, final SortingOrder[] order, final boolean[] hasComparator,
                final String packageName, final JavadocWrapper javadocWrapper) {
            this.chunkTypes = chunkTypes;
            this.order = order;
            this.hasComparator = hasComparator;
            boolean anyComparator = false;
            for (final boolean columnHasComparator : hasComparator) {
                anyComparator |= columnHasComparator;
            }
            this.instanceState = anyComparator;
            this.columns = Arrays.stream(chunkTypes).map(ColumnType::forChunkType).toArray(ColumnType[]::new);
            this.columnCount = chunkTypes.length;
            this.javadocWrapper = javadocWrapper;

            final String className = kernelName(chunkTypes, order, hasComparator);
            this.kernelClass = ClassName.get(packageName, className);
            this.contextClass = kernelClass.nestedClass(className + "Context");
        }

        private boolean singleColumn() {
            return columnCount == 1;
        }

        /** The modifiers of a method that compares values: static unless a comparison reads a comparator. */
        private Modifier[] comparingModifiers(final Modifier visibility) {
            return instanceState ? new Modifier[] {visibility} : new Modifier[] {visibility, Modifier.STATIC};
        }

        /** The kernel's field holding a comparator column's comparator. */
        private String comparatorField(final int column) {
            return singleColumn() ? "comparator" : "comparator" + column;
        }

        /** The name of a per-column variable: the base name for a single-column kernel, else the base and column. */
        private String name(final String base, final int column) {
            return singleColumn() ? base : base + column;
        }

        /** The names of a per-column variable for every column, separated by commas. */
        private String names(final String base) {
            return joinColumns(column -> name(base, column));
        }

        /** The local holding a column's value of the row at the destination cursor. */
        private String destValue(final int column) {
            return singleColumn() ? "val1" : "destValue" + column;
        }

        /** The local holding a column's value of the row at the chunk cursor. */
        private String chunkValue(final int column) {
            return singleColumn() ? "val2" : "chunkValue" + column;
        }

        private String joinColumns(final Function<Integer, String> perColumn) {
            return IntStream.range(0, columnCount).mapToObj(perColumn::apply).collect(Collectors.joining(", "));
        }

        private TypeName valueType(final int column) {
            return columns[column].elementType;
        }

        private TypeName valueSource(final int column) {
            return arraySource(chunkTypes[column]);
        }

        private TypeName valuesChunk(final int column) {
            final ColumnType columnType = columns[column];
            return columnType.isObject
                    ? ParameterizedTypeName.get(columnType.chunkName, ClassName.OBJECT, attr)
                    : ParameterizedTypeName.get(columnType.chunkName, attr);
        }

        private TypeName keysChunk() {
            return ParameterizedTypeName.get(LONG_CHUNK, keyIndices);
        }

        private boolean anyObjectColumn() {
            return Arrays.stream(columns).anyMatch(columnType -> columnType.isObject);
        }

        /** Adds a parameter per column, of the type the function gives for the column, named for base and column. */
        private void addColumnParameters(final MethodSpec.Builder builder, final Function<Integer, TypeName> type,
                final String base) {
            for (int column = 0; column < columnCount; ++column) {
                builder.addParameter(type.apply(column), name(base, column));
            }
        }

        private String describeColumns() {
            return joinColumns(column -> hasComparator[column]
                    ? "Object by comparator"
                    : columns[column].namePart
                            + (order[column] == SortingOrder.Descending ? " descending" : " ascending"));
        }

        TypeSpec emit() {
            final String javadoc = singleColumn()
                    ? String.format("Merges a sorted chunk of %s into a sorted run of %s in %s, moving the parallel "
                            + "long row keys with their values.\n",
                            plural(chunkTypes[0]), plural(chunkTypes[0]),
                            hasComparator[0] ? "the order of the kernel's comparator"
                                    : order[0] == SortingOrder.Descending ? "descending order" : "ascending order")
                    : String.format("Merges a sorted chunk of rows into a sorted run of rows, ordered by the "
                            + "columns (%s) in turn, moving the parallel long row keys with their values.\n",
                            describeColumns());
            final TypeSpec.Builder builder = TypeSpec.classBuilder(kernelClass)
                    .addModifiers(Modifier.PUBLIC)
                    .addJavadoc("$L", javadocWrapper.wrap(javadoc, 0));
            if (instanceState) {
                final MethodSpec.Builder constructor = MethodSpec.constructorBuilder()
                        .addModifiers(Modifier.PRIVATE);
                if (singleColumn()) {
                    constructor.addParameter(ParameterSpec.builder(COMPARATOR, "comparator", Modifier.FINAL).build())
                            .addStatement("this.comparator = comparator");
                } else {
                    constructor.addParameter(
                            ParameterSpec.builder(ArrayTypeName.of(COMPARATOR), "comparators", Modifier.FINAL).build());
                    for (int column = 0; column < columnCount; ++column) {
                        if (hasComparator[column]) {
                            constructor.addStatement("$L = comparators[$L]", comparatorField(column), column);
                        }
                    }
                }
                for (int column = 0; column < columnCount; ++column) {
                    if (hasComparator[column]) {
                        builder.addField(FieldSpec.builder(COMPARATOR, comparatorField(column), Modifier.PRIVATE,
                                Modifier.FINAL).build());
                    }
                }
                builder.addMethod(constructor.build());
            } else {
                builder.addMethod(MethodSpec.constructorBuilder()
                        .addModifiers(Modifier.PRIVATE)
                        .addStatement("throw new $T()", UnsupportedOperationException.class)
                        .build());
            }
            builder.addType(emitContext())
                    .addMethod(emitCreateContext())
                    .addMethod(emitMerge())
                    .addMethod(emitCopyChunkToDest())
                    .addMethod(emitMoveInDest());
            if (singleColumn()) {
                builder.addMethod(emitColumnComparison("doComparison", 0));
            } else {
                for (int column = 0; column < columnCount; ++column) {
                    builder.addMethod(emitColumnComparison("doComparison" + column, column));
                }
                builder.addMethod(emitDoComparison())
                        .addMethod(emitCompareAt(this::valueSource, long.class, "getUnsafe"))
                        .addMethod(emitCompareAt(column -> columns[column].chunkOfWildcard(), int.class, "get"));
            }
            return builder
                    .addMethod(emitGeq())
                    .addMethod(emitUpperBound())
                    .addMethod(emitSourceBound())
                    .addMethod(emitSourceGallopBackward())
                    .addMethod(emitChunkGallopBackward())
                    .addMethod(emitChunkBound())
                    .build();
        }

        private TypeSpec emitContext() {
            final MethodSpec.Builder merge = MethodSpec.methodBuilder("merge")
                    .addAnnotation(Override.class)
                    .addModifiers(Modifier.PUBLIC);
            final TypeName wildcardSource =
                    ParameterizedTypeName.get(WRITABLE_COLUMN_SOURCE, WildcardTypeName.subtypeOf(ClassName.OBJECT));
            final ClassName kernelInterface;
            if (singleColumn()) {
                kernelInterface = LONG_MEGA_MERGE_KERNEL;
                merge.addParameter(LONG_ARRAY_SOURCE, "indexDestinationSource")
                        .addParameter(wildcardSource, "valuesDestinationSource")
                        .addParameter(long.class, "destinationOffset")
                        .addParameter(long.class, "destinationSize")
                        .addParameter(keysChunk(), "indexKeys")
                        .addParameter(ParameterizedTypeName.get(CHUNK, attr), "valuesToMerge")
                        .addStatement("$L.merge(indexDestinationSource, ($T) valuesDestinationSource, "
                                + "destinationOffset, destinationSize, indexKeys, valuesToMerge.$L())",
                                kernelReference(), valueSource(0), columns[0].asChunkMethod());
            } else {
                kernelInterface = MULTI_COLUMN_MEGA_MERGE_KERNEL;
                final StringBuilder call = new StringBuilder("$L.merge(destinationKeys, ");
                final Object[] formatArgs = new Object[columnCount + 1];
                formatArgs[0] = kernelReference();
                for (int column = 0; column < columnCount; ++column) {
                    call.append("($T) destinationValues[").append(column).append("], ");
                    formatArgs[column + 1] = valueSource(column);
                }
                call.append("destinationOffset, destinationSize, keysToMerge, ")
                        .append(joinColumns(column -> "valuesToMerge[" + column + "]."
                                + columns[column].asChunkMethod() + "()"))
                        .append(")");
                merge.addParameter(LONG_ARRAY_SOURCE, "destinationKeys")
                        .addParameter(ArrayTypeName.of(wildcardSource), "destinationValues")
                        .addParameter(long.class, "destinationOffset")
                        .addParameter(long.class, "destinationSize")
                        .addParameter(keysChunk(), "keysToMerge")
                        .addParameter(ArrayTypeName.of(ParameterizedTypeName.get(CHUNK, attr)), "valuesToMerge")
                        .addStatement(call.toString(), formatArgs);
            }
            if (anyObjectColumn()) {
                merge.addAnnotation(AnnotationSpec.builder(SuppressWarnings.class)
                        .addMember("value", "$S", "unchecked")
                        .build());
            }

            final TypeSpec.Builder context = TypeSpec.classBuilder(contextClass)
                    .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
                    .addTypeVariable(attr)
                    .addTypeVariable(keyIndices)
                    .addSuperinterface(ParameterizedTypeName.get(kernelInterface, attr, keyIndices));
            if (instanceState) {
                context.addField(FieldSpec.builder(kernelClass, "kernel", Modifier.PRIVATE, Modifier.FINAL).build())
                        .addMethod(MethodSpec.constructorBuilder()
                                .addModifiers(Modifier.PRIVATE)
                                .addParameter(ParameterSpec.builder(kernelClass, "kernel", Modifier.FINAL).build())
                                .addStatement("this.kernel = kernel")
                                .build());
            } else {
                context.addField(FieldSpec.builder(contextClass, "INSTANCE", Modifier.PRIVATE, Modifier.STATIC,
                        Modifier.FINAL)
                        .addAnnotation(AnnotationSpec.builder(SuppressWarnings.class)
                                .addMember("value", "$S", "rawtypes")
                                .build())
                        .initializer("new $T()", contextClass)
                        .build());
            }
            return context.addMethod(merge.build()).build();
        }

        /** The receiver of the context's call to merge: the kernel instance, or the kernel class when it is static. */
        private CodeBlock kernelReference() {
            return instanceState ? CodeBlock.of("kernel") : CodeBlock.of("$T", kernelClass);
        }

        private MethodSpec emitCreateContext() {
            final MethodSpec.Builder builder = MethodSpec.methodBuilder("createContext");
            if (instanceState) {
                final ParameterSpec comparators = singleColumn()
                        ? ParameterSpec.builder(COMPARATOR, "comparator", Modifier.FINAL).build()
                        : ParameterSpec.builder(ArrayTypeName.of(COMPARATOR), "comparators", Modifier.FINAL).build();
                builder.addJavadoc("$L", javadocWrapper.wrap(singleColumn()
                        ? "Create a context that merges values in the order of comparator.\n"
                                + "\n@param comparator the comparator, already reversed for a descending merge"
                                + "\n@return a context holding a kernel that compares with comparator\n"
                        : "Create a context that merges rows, comparing each comparator column with its comparator.\n"
                                + "\n@param comparators the comparator of each comparator column, already reversed "
                                + "for a descending column, by column position"
                                + "\n@return a context holding a kernel that compares with comparators\n",
                        MEMBER_INDENT))
                        .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
                        .addTypeVariable(attr)
                        .addTypeVariable(keyIndices)
                        .returns(ParameterizedTypeName.get(contextClass, attr, keyIndices))
                        .addParameter(comparators)
                        .addStatement("return new $T<>(new $T($N))", contextClass, kernelClass, comparators);
                return builder.build();
            }
            return builder.addAnnotation(AnnotationSpec.builder(SuppressWarnings.class)
                    .addMember("value", "$S", "unchecked")
                    .build())
                    .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
                    .addTypeVariable(attr)
                    .addTypeVariable(keyIndices)
                    .returns(ParameterizedTypeName.get(contextClass, attr, keyIndices))
                    .addStatement("return $T.INSTANCE", contextClass)
                    .build();
        }

        /** Assigns each column's local for the row at the destination cursor. */
        private void loadDestValues(final MethodSpec.Builder builder, final boolean declare) {
            for (int column = 0; column < columnCount; ++column) {
                if (declare) {
                    builder.addStatement("$T $L = $L.getUnsafe(destCursor)", valueType(column), destValue(column),
                            name("destinationValues", column));
                } else {
                    builder.addStatement("$L = $L.getUnsafe(destCursor)", destValue(column),
                            name("destinationValues", column));
                }
            }
        }

        /** Assigns each column's local for the row at the chunk cursor. */
        private void loadChunkValues(final MethodSpec.Builder builder, final boolean declare) {
            for (int column = 0; column < columnCount; ++column) {
                if (declare) {
                    builder.addStatement("$T $L = $L.get(chunkCursor)", valueType(column), chunkValue(column),
                            name("valuesChunk", column));
                } else {
                    builder.addStatement("$L = $L.get(chunkCursor)", chunkValue(column), name("valuesChunk", column));
                }
            }
        }

        /** Writes the locals of the row at one cursor to position ii of every destination column. */
        private void storeValues(final MethodSpec.Builder builder, final Function<Integer, String> value) {
            for (int column = 0; column < columnCount; ++column) {
                builder.addStatement("$L.set(ii, $L)", name("destinationValues", column), value.apply(column));
            }
        }

        private MethodSpec emitMerge() {
            final String destinationValues = names("destinationValues");
            final String valuesChunks = names("valuesChunk");
            final String firstValuesChunk = name("valuesChunk", 0);
            final MethodSpec.Builder builder = MethodSpec.methodBuilder("merge")
                    .addModifiers(comparingModifiers(Modifier.PUBLIC))
                    .addTypeVariable(attr)
                    .addTypeVariable(keyIndices)
                    .addParameter(LONG_ARRAY_SOURCE, "destinationKeys");
            addColumnParameters(builder, this::valueSource, "destinationValues");
            builder.addParameter(long.class, "destinationOffset")
                    .addParameter(long.class, "destinationSize")
                    .addParameter(keysChunk(), "keysChunk");
            addColumnParameters(builder, this::valuesChunk, "valuesChunk");

            builder.addStatement("destinationKeys.ensureCapacity(destinationOffset + destinationSize + "
                    + "keysChunk.size(), false)");
            for (int column = 0; column < columnCount; ++column) {
                builder.addStatement("$L.ensureCapacity(destinationOffset + destinationSize + $L.size(), false)",
                        name("destinationValues", column), name("valuesChunk", column));
            }
            builder.addComment("find the location of run2[0] in run1");
            for (int column = 0; column < columnCount; ++column) {
                builder.addStatement("final $T $L = $L.get(0)", valueType(column), name("run2lo", column),
                        name("valuesChunk", column));
            }
            builder.addStatement("final long mergeStartPosition = upperBound(" + destinationValues
                    + ", destinationOffset, destinationOffset + destinationSize, " + names("run2lo") + ")")
                    .beginControlFlow("if (mergeStartPosition == destinationOffset + destinationSize)")
                    .addStatement("copyChunkToDest(keysChunk, " + valuesChunks + ", destinationKeys, "
                            + destinationValues + ", 0, destinationSize + destinationOffset, " + firstValuesChunk
                            + ".size())")
                    .addStatement("return")
                    .endControlFlow()
                    .addStatement("final long mergeLength = destinationSize + " + firstValuesChunk + ".size()")
                    .addStatement("long destCursor = destinationOffset + destinationSize - 1")
                    .addStatement("int chunkCursor = keysChunk.size() - 1");
            loadDestValues(builder, true);
            loadChunkValues(builder, true);
            builder.addStatement("final long mergeEnd = destinationOffset + mergeLength")
                    .addStatement("long ii = mergeEnd - 1")
                    .addStatement("int minGallop = $T.INITIAL_GALLOP", TIMSORT_UTILS)
                    .beginControlFlow("no_data_left: while (ii >= mergeStartPosition)")
                    .addStatement("int destWins = 0")
                    .addStatement("int chunkWins = 0")
                    .beginControlFlow("if (minGallop < 2)")
                    .addStatement("minGallop = 2")
                    .endControlFlow()
                    .beginControlFlow("while (destWins < minGallop && chunkWins < minGallop)")
                    .beginControlFlow("if (geq(" + joinColumns(this::chunkValue) + ", "
                            + joinColumns(this::destValue) + "))");
            storeValues(builder, this::chunkValue);
            builder.addStatement("destinationKeys.set(ii--, keysChunk.get(chunkCursor))")
                    .beginControlFlow("if (--chunkCursor < 0)")
                    .addStatement("break no_data_left")
                    .endControlFlow();
            loadChunkValues(builder, false);
            builder.addStatement("chunkWins++")
                    .addStatement("destWins = 0")
                    .nextControlFlow("else");
            storeValues(builder, this::destValue);
            builder.addStatement("destinationKeys.set(ii--, destinationKeys.getLong(destCursor))")
                    .beginControlFlow("if (--destCursor < mergeStartPosition)")
                    .addStatement("break no_data_left")
                    .endControlFlow();
            loadDestValues(builder, false);
            builder.addStatement("destWins++")
                    .addStatement("chunkWins = 0")
                    .endControlFlow()
                    .endControlFlow()
                    .addComment("we are in galloping mode now, if we had run out of data then we should have already "
                            + "bailed out to")
                    .addComment("no_data_left")
                    .beginControlFlow("while (ii >= mergeStartPosition)")
                    .addComment("if we had a lot of things from run2, we take the next thing from run1 then find it "
                            + "in run2")
                    .addStatement("final int copyUntil2 = gallopBackward(" + valuesChunks + ", 0, chunkCursor, "
                            + joinColumns(this::destValue) + ", true)")
                    .addStatement("final int gallopLength2 = chunkCursor - copyUntil2 + 1")
                    .beginControlFlow("if (gallopLength2 > 1)")
                    .addStatement("copyChunkToDest(keysChunk, " + valuesChunks + ", destinationKeys, "
                            + destinationValues + ", copyUntil2, ii - gallopLength2 + 1, gallopLength2)")
                    .addStatement("chunkCursor -= gallopLength2")
                    .addStatement("ii -= gallopLength2")
                    .beginControlFlow("if (chunkCursor < 0)")
                    .addStatement("break no_data_left")
                    .endControlFlow();
            loadChunkValues(builder, false);
            builder.addStatement("minGallop--")
                    .endControlFlow()
                    .addComment("if we had a lot of things from run1, we take the next thing from run2 and then find "
                            + "it in run1")
                    .addStatement("final long copyUntil1 = gallopBackward(" + destinationValues
                            + ", mergeStartPosition, destCursor, " + joinColumns(this::chunkValue) + ", false)")
                    .addStatement("final long gallopLength1 = destCursor - copyUntil1 + 1")
                    .beginControlFlow("if (gallopLength1 > 1)")
                    .addStatement("moveInDest(destinationKeys, " + destinationValues
                            + ", copyUntil1, ii - gallopLength1 + 1, gallopLength1)")
                    .addStatement("destCursor -= gallopLength1")
                    .addStatement("ii -= gallopLength1")
                    .beginControlFlow("if (destCursor < mergeStartPosition)")
                    .addStatement("break no_data_left")
                    .endControlFlow();
            loadDestValues(builder, false);
            return builder.addStatement("minGallop--")
                    .endControlFlow()
                    .beginControlFlow(
                            "if (gallopLength1 < $T.INITIAL_GALLOP && gallopLength2 < $T.INITIAL_GALLOP)",
                            TIMSORT_UTILS, TIMSORT_UTILS)
                    .addComment("undo the possible subtraction from above")
                    .addStatement("minGallop += 2")
                    .addStatement("break")
                    .endControlFlow()
                    .endControlFlow()
                    .endControlFlow()
                    .beginControlFlow("if (chunkCursor >= 0)")
                    .addStatement("copyChunkToDest(keysChunk, " + valuesChunks + ", destinationKeys, "
                            + destinationValues + ", 0, ii - chunkCursor, chunkCursor + 1)")
                    .endControlFlow()
                    .build();
        }

        private MethodSpec emitCopyChunkToDest() {
            final MethodSpec.Builder builder = MethodSpec.methodBuilder("copyChunkToDest")
                    .addAnnotation(AnnotationSpec.builder(SuppressWarnings.class)
                            .addMember("value", "$S", "rawtypes")
                            .build())
                    .addModifiers(Modifier.PRIVATE, Modifier.STATIC)
                    .addTypeVariable(attr)
                    .addTypeVariable(keyIndices)
                    .addParameter(keysChunk(), "keysChunk");
            addColumnParameters(builder, this::valuesChunk, "valuesChunk");
            builder.addParameter(LONG_ARRAY_SOURCE, "destinationKeys");
            addColumnParameters(builder, this::valueSource, "destinationValues");
            builder.addParameter(int.class, "sourceStart")
                    .addParameter(long.class, "destStart")
                    .addParameter(int.class, "length");
            for (int column = 0; column < columnCount; ++column) {
                // the values chunk's attribute is not Values, which copyFromChunk requires
                builder.addStatement("$L.copyFromChunk(destStart, length, ($T) $L, sourceStart)",
                        name("destinationValues", column), columns[column].chunkName, name("valuesChunk", column));
            }
            return builder.addStatement("destinationKeys.copyFromChunk(destStart, length, keysChunk, sourceStart)")
                    .build();
        }

        private MethodSpec emitMoveInDest() {
            final MethodSpec.Builder builder = MethodSpec.methodBuilder("moveInDest")
                    .addModifiers(Modifier.PRIVATE, Modifier.STATIC)
                    .addParameter(LONG_ARRAY_SOURCE, "destinationKeys");
            addColumnParameters(builder, this::valueSource, "destinationValues");
            builder.addParameter(long.class, "sourceStart")
                    .addParameter(long.class, "destStart")
                    .addParameter(long.class, "length")
                    .addStatement("destinationKeys.move(sourceStart, destStart, length)");
            for (int column = 0; column < columnCount; ++column) {
                builder.addStatement("$L.move(sourceStart, destStart, length)", name("destinationValues", column));
            }
            return builder.build();
        }

        /** Emits the comparison of one column's values, named methodName, with parameters lhs and rhs. */
        private MethodSpec emitColumnComparison(final String methodName, final int column) {
            final MethodSpec.Builder builder = MethodSpec.methodBuilder(methodName)
                    .addModifiers(comparingModifiers(Modifier.PRIVATE))
                    .returns(int.class)
                    .addParameter(valueType(column), "lhs")
                    .addParameter(valueType(column), "rhs");
            if (hasComparator[column]) {
                // the comparator is raw, as contexts are created for comparators of any element type; it compares in
                // the ascending sense, as a descending column reverses it when the context is created
                return builder.addAnnotation(AnnotationSpec.builder(SuppressWarnings.class)
                        .addMember("value", "$S", "unchecked")
                        .build())
                        .addStatement("return $L.compare(lhs, rhs)", comparatorField(column))
                        .build();
            }
            if (order[column] == SortingOrder.Descending) {
                builder.addComment(singleColumn()
                        ? "note that this is a descending kernel, thus the comparisons here are backwards"
                        : "note that this is a descending column, thus the comparisons here are backwards");
            }
            return builder.addStatement("return $L", columns[column].comparisonExpression(order[column])).build();
        }

        /** Emits the comparison of two rows' values, comparing each later column only when the earlier ones tie. */
        private MethodSpec emitDoComparison() {
            final MethodSpec.Builder builder = MethodSpec.methodBuilder("doComparison")
                    .addModifiers(comparingModifiers(Modifier.PRIVATE))
                    .returns(int.class);
            addColumnParameters(builder, this::valueType, "lhs");
            addColumnParameters(builder, this::valueType, "rhs");
            addLazyComparison(builder, column -> "lhs" + column, column -> "rhs" + column);
            return builder.build();
        }

        /**
         * Emits the comparison of the row at a position of values with the search row, reading a later column of the
         * row only when the earlier ones tie.
         */
        private MethodSpec emitCompareAt(final Function<Integer, TypeName> valuesType, final Class<?> positionType,
                final String getter) {
            final MethodSpec.Builder builder = MethodSpec.methodBuilder("compareAt")
                    .addModifiers(comparingModifiers(Modifier.PRIVATE))
                    .returns(int.class);
            addColumnParameters(builder, valuesType, "values");
            builder.addParameter(positionType, "position");
            addColumnParameters(builder, this::valueType, "searchValue");
            addLazyComparison(builder, column -> "values" + column + "." + getter + "(position)",
                    column -> "searchValue" + column);
            return builder.build();
        }

        /** Adds statements that return the first nonzero comparison of the columns' lhs and rhs, in column order. */
        private void addLazyComparison(final MethodSpec.Builder builder, final Function<Integer, String> lhs,
                final Function<Integer, String> rhs) {
            for (int column = 0; column < columnCount - 1; ++column) {
                builder.addStatement("final int comparison$L = doComparison$L($L, $L)", column, column,
                        lhs.apply(column), rhs.apply(column))
                        .beginControlFlow("if (comparison$L != 0)", column)
                        .addStatement("return comparison$L", column)
                        .endControlFlow();
            }
            final int lastColumn = columnCount - 1;
            builder.addStatement("return doComparison$L($L, $L)", lastColumn, lhs.apply(lastColumn),
                    rhs.apply(lastColumn));
        }

        private MethodSpec emitGeq() {
            final MethodSpec.Builder builder = MethodSpec.methodBuilder("geq")
                    .addModifiers(comparingModifiers(Modifier.PRIVATE))
                    .returns(boolean.class);
            addColumnParameters(builder, this::valueType, "lhs");
            addColumnParameters(builder, this::valueType, "rhs");
            return builder.addStatement("return doComparison(" + names("lhs") + ", " + names("rhs") + ") >= 0")
                    .build();
        }

        private ParameterSpec lowerParam() {
            return ParameterSpec.builder(boolean.class, "lower", Modifier.FINAL)
                    .addAnnotation(SAME_PARAMETER_VALUE)
                    .build();
        }

        private MethodSpec emitUpperBound() {
            final MethodSpec.Builder builder = MethodSpec.methodBuilder("upperBound")
                    .addJavadoc("$L", javadocWrapper.wrap("When we binary search in run 1, we must identify a "
                            + "position for the search value that is <em>after</em> our test values, because the "
                            + "values from run 2 may never be inserted before an equal value from run 1.\n"
                            + "\n@param lo the inclusive lower bound of the search"
                            + "\n@param hi the exclusive upper bound of the search"
                            + "\n@return the position of the first element that is > searchValue, or hi if there is "
                            + "no such element\n", MEMBER_INDENT))
                    .addModifiers(comparingModifiers(Modifier.PRIVATE))
                    .returns(long.class);
            addColumnParameters(builder, this::valueSource, "values");
            builder.addParameter(long.class, "lo")
                    .addParameter(long.class, "hi");
            addColumnParameters(builder, this::valueType, "searchValue");
            return builder.addStatement("return bound(" + names("values") + ", lo, hi, " + names("searchValue")
                    + ", false)")
                    .build();
        }

        private MethodSpec emitSourceBound() {
            return emitBound(this::valueSource, long.class, "getUnsafe");
        }

        private MethodSpec emitChunkBound() {
            return emitBound(column -> columns[column].chunkOfWildcard(), int.class, "get");
        }

        /**
         * The comparison of the row at position of the valuesToSort parameters with the searchValue parameters; a
         * single column compares the value read at the position directly.
         */
        private String probeComparison(final String getter, final String position) {
            if (singleColumn()) {
                return "doComparison(valuesToSort." + getter + "(" + position + "), searchValue)";
            }
            return "compareAt(" + names("valuesToSort") + ", " + position + ", " + names("searchValue") + ")";
        }

        private MethodSpec emitBound(final Function<Integer, TypeName> valuesType, final Class<?> positionType,
                final String getter) {
            final MethodSpec.Builder builder = MethodSpec.methodBuilder("bound")
                    .addModifiers(comparingModifiers(Modifier.PRIVATE))
                    .returns(positionType);
            addColumnParameters(builder, valuesType, "valuesToSort");
            builder.addParameter(positionType, "lo")
                    .addParameter(positionType, "hi");
            addColumnParameters(builder, this::valueType, "searchValue");
            builder.addParameter(lowerParam())
                    .addComment("lt or leq")
                    .addStatement("final int compareLimit = lower ? -1 : 0")
                    .beginControlFlow("while (lo < hi)")
                    .addStatement("final $T mid = (lo + hi) >>> 1", positionType);
            if (singleColumn()) {
                builder.addStatement("final $T testValue = valuesToSort.$L(mid)", valueType(0), getter)
                        .addStatement("final boolean moveLo = doComparison(testValue, searchValue) <= compareLimit");
            } else {
                builder.addStatement("final boolean moveLo = " + probeComparison(getter, "mid") + " <= compareLimit");
            }
            return builder.beginControlFlow("if (moveLo)")
                    .addComment("For bound, (testValue OP searchValue) means that the result somewhere later than "
                            + "'mid' [OP=lt or leq]")
                    .addStatement("lo = mid + 1")
                    .nextControlFlow("else")
                    .addStatement("hi = mid")
                    .endControlFlow()
                    .endControlFlow()
                    .addStatement("return lo")
                    .build();
        }

        private static final String GALLOP_BACKWARD_JAVADOC =
                "Returns {@code bound(valuesToSort, lo, hi, searchValue, lower)}, probing hi - 1, hi - 2, hi - 4, "
                        + "hi - 8, ... before the binary search, so the number of comparisons is logarithmic in the "
                        + "distance from the result to hi.\n<p>\n";

        private MethodSpec emitSourceGallopBackward() {
            return emitGallopBackward(this::valueSource, long.class, "getUnsafe", false,
                    "The search in run 1 passes lower = false, as values from run 2 may never be inserted before an "
                            + "equal value from run 1.\n");
        }

        private MethodSpec emitChunkGallopBackward() {
            return emitGallopBackward(column -> columns[column].chunkOfWildcard(), int.class, "get", true,
                    "The search in run 2 passes lower = true, as values from run 1 may never be inserted after an "
                            + "equal value from run 2.\n");
        }

        private MethodSpec emitGallopBackward(final Function<Integer, TypeName> valuesType,
                final Class<?> positionType, final String getter, final boolean loSameValue,
                final String javadocTail) {
            final ParameterSpec.Builder lo = ParameterSpec.builder(positionType, "lo");
            if (loSameValue) {
                lo.addAnnotation(SAME_PARAMETER_VALUE);
            }
            final MethodSpec.Builder builder = MethodSpec.methodBuilder("gallopBackward")
                    .addJavadoc("$L", javadocWrapper.wrap(GALLOP_BACKWARD_JAVADOC + javadocTail, MEMBER_INDENT))
                    .addModifiers(comparingModifiers(Modifier.PRIVATE))
                    .returns(positionType);
            addColumnParameters(builder, valuesType, "valuesToSort");
            builder.addParameter(lo.build())
                    .addParameter(positionType, "hi");
            addColumnParameters(builder, this::valueType, "searchValue");
            return builder.addParameter(lowerParam())
                    .addComment("lt or leq")
                    .addStatement("final int compareLimit = lower ? -1 : 0")
                    .addStatement("final $T maxDistance = hi - lo", positionType)
                    .addComment("every element at or after searchHi is after the result")
                    .addStatement("$T searchHi = hi", positionType)
                    .addStatement("$T distance = 0", positionType)
                    .beginControlFlow("while (distance < maxDistance && "
                            + probeComparison(getter, "hi - 1 - distance") + " > compareLimit)")
                    .addStatement("searchHi = hi - 1 - distance")
                    .addStatement("distance = distance < (maxDistance >> 1) ? (distance << 1) + 1 : maxDistance")
                    .endControlFlow()
                    .addStatement("return bound(" + names("valuesToSort") + ", hi - distance, searchHi, "
                            + names("searchValue") + ", lower)")
                    .build();
        }
    }
}
