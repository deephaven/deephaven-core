//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.sort.megamerge;

import com.palantir.javapoet.AnnotationSpec;
import com.palantir.javapoet.ClassName;
import com.palantir.javapoet.FieldSpec;
import com.palantir.javapoet.MethodSpec;
import com.palantir.javapoet.ParameterSpec;
import com.palantir.javapoet.ParameterizedTypeName;
import com.palantir.javapoet.TypeName;
import com.palantir.javapoet.TypeSpec;
import com.palantir.javapoet.TypeVariableName;
import com.palantir.javapoet.WildcardTypeName;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.ChunkType;
import io.deephaven.chunk.LongChunk;
import io.deephaven.chunk.attributes.Any;
import io.deephaven.chunk.attributes.Indices;
import io.deephaven.engine.table.WritableColumnSource;
import io.deephaven.engine.table.impl.SortingOrder;
import io.deephaven.engine.table.impl.sort.LongMegaMergeKernel;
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

import javax.lang.model.element.Modifier;

/**
 * Generates the MegaMerge kernels, which merge a sorted chunk into a sorted array source with a parallel array of row
 * keys, for each value type and sort direction using JavaPoet.
 *
 * <p>
 * The kernels are pregenerated into this package by {@code GenerateMegaMergeKernels}, which calls
 * {@link #generateKernelType}. The value types and their comparisons are those of the timsort kernels, so a MegaMerge
 * kernel orders values exactly as the timsort kernel that sorted the chunks being merged.
 */
public class MegaMergeKernelFactory {
    /** The indentation of the kernel classes' members, for wrapping their javadoc. */
    private static final int MEMBER_INDENT = 4;

    private static final ClassName ANY = ClassName.get(Any.class);
    private static final ClassName INDICES = ClassName.get(Indices.class);
    private static final ClassName CHUNK = ClassName.get(Chunk.class);
    private static final ClassName LONG_CHUNK = ClassName.get(LongChunk.class);
    private static final ClassName LONG_ARRAY_SOURCE = ClassName.get(LongArraySource.class);
    private static final ClassName WRITABLE_COLUMN_SOURCE = ClassName.get(WritableColumnSource.class);
    private static final ClassName LONG_MEGA_MERGE_KERNEL = ClassName.get(LongMegaMergeKernel.class);
    private static final ClassName TIMSORT_UTILS = ClassName.get(TimsortUtils.class);

    private static final AnnotationSpec SAME_PARAMETER_VALUE = AnnotationSpec.builder(SuppressWarnings.class)
            .addMember("value", "$S", "SameParameterValue")
            .build();

    /** Wraps the text of a javadoc comment whose lines begin at the given indentation. */
    @FunctionalInterface
    public interface JavadocWrapper {
        String wrap(String javadoc, int indent);
    }

    /**
     * The kernel class name for the given column chunk type and sort direction: the column type, with
     * {@code Descending} for a descending kernel.
     */
    public static String kernelName(final ChunkType chunkType, final SortingOrder order) {
        return ColumnType.forChunkType(chunkType).namePart
                + (order == SortingOrder.Descending ? "LongMegaMergeDescendingKernel" : "LongMegaMergeKernel");
    }

    /**
     * Generates the kernel class for the given column chunk type and sort direction.
     *
     * @param chunkType the chunk type of the sort column
     * @param order the direction of the sort column
     * @param packageName the package of the kernel class
     * @param javadocWrapper wraps the kernel's javadoc comments
     * @return the kernel class
     */
    public static TypeSpec generateKernelType(final ChunkType chunkType, final SortingOrder order,
            final String packageName, final JavadocWrapper javadocWrapper) {
        return new KernelEmitter(chunkType, order, packageName, javadocWrapper).emit();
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

    /** Emits one kernel class: a stateless context singleton and static merge, gallop, and search methods. */
    private static final class KernelEmitter {
        private final ChunkType chunkType;
        private final ColumnType columnType;
        private final SortingOrder order;
        private final JavadocWrapper javadocWrapper;

        private final TypeVariableName attr = TypeVariableName.get("ATTR", ANY);
        private final TypeVariableName keyIndices = TypeVariableName.get("KEY_INDICES", INDICES);
        private final ClassName kernelClass;
        private final ClassName contextClass;

        private KernelEmitter(final ChunkType chunkType, final SortingOrder order, final String packageName,
                final JavadocWrapper javadocWrapper) {
            this.chunkType = chunkType;
            this.columnType = ColumnType.forChunkType(chunkType);
            this.order = order;
            this.javadocWrapper = javadocWrapper;

            final String className = kernelName(chunkType, order);
            this.kernelClass = ClassName.get(packageName, className);
            this.contextClass = kernelClass.nestedClass(className + "Context");
        }

        private TypeName valueType() {
            return columnType.elementType;
        }

        private TypeName valueSource() {
            return arraySource(chunkType);
        }

        private TypeName valuesChunk() {
            return columnType.isObject
                    ? ParameterizedTypeName.get(columnType.chunkName, ClassName.OBJECT, attr)
                    : ParameterizedTypeName.get(columnType.chunkName, attr);
        }

        private TypeName keysChunk() {
            return ParameterizedTypeName.get(LONG_CHUNK, keyIndices);
        }

        TypeSpec emit() {
            return TypeSpec.classBuilder(kernelClass)
                    .addModifiers(Modifier.PUBLIC)
                    .addJavadoc("$L", javadocWrapper.wrap(String.format(
                            "Merges a sorted chunk of %s into a sorted run of %s in %s order, moving the parallel "
                                    + "long row keys with their values.\n",
                            plural(chunkType), plural(chunkType),
                            order == SortingOrder.Descending ? "descending" : "ascending"), 0))
                    .addMethod(MethodSpec.constructorBuilder()
                            .addModifiers(Modifier.PRIVATE)
                            .addStatement("throw new $T()", UnsupportedOperationException.class)
                            .build())
                    .addType(emitContext())
                    .addMethod(emitCreateContext())
                    .addMethod(emitMerge())
                    .addMethod(emitCopyChunkToDest())
                    .addMethod(emitMoveInDest())
                    .addMethod(emitDoComparison())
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
                    .addModifiers(Modifier.PUBLIC)
                    .addParameter(LONG_ARRAY_SOURCE, "indexDestinationSource")
                    .addParameter(ParameterizedTypeName.get(WRITABLE_COLUMN_SOURCE, WildcardTypeName.subtypeOf(
                            ClassName.OBJECT)), "valuesDestinationSource")
                    .addParameter(long.class, "destinationOffset")
                    .addParameter(long.class, "destinationSize")
                    .addParameter(keysChunk(), "indexKeys")
                    .addParameter(ParameterizedTypeName.get(CHUNK, attr), "valuesToMerge")
                    .addStatement("$T.merge(indexDestinationSource, ($T) valuesDestinationSource, destinationOffset, "
                            + "destinationSize, indexKeys, valuesToMerge.$L())",
                            kernelClass, valueSource(), columnType.asChunkMethod());
            if (columnType.isObject) {
                merge.addAnnotation(AnnotationSpec.builder(SuppressWarnings.class)
                        .addMember("value", "$S", "unchecked")
                        .build());
            }

            return TypeSpec.classBuilder(contextClass)
                    .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
                    .addTypeVariable(attr)
                    .addTypeVariable(keyIndices)
                    .addSuperinterface(ParameterizedTypeName.get(LONG_MEGA_MERGE_KERNEL, attr, keyIndices))
                    .addField(FieldSpec.builder(contextClass, "INSTANCE", Modifier.PRIVATE, Modifier.STATIC,
                            Modifier.FINAL)
                            .addAnnotation(AnnotationSpec.builder(SuppressWarnings.class)
                                    .addMember("value", "$S", "rawtypes")
                                    .build())
                            .initializer("new $T()", contextClass)
                            .build())
                    .addMethod(merge.build())
                    .build();
        }

        private MethodSpec emitCreateContext() {
            return MethodSpec.methodBuilder("createContext")
                    .addAnnotation(AnnotationSpec.builder(SuppressWarnings.class)
                            .addMember("value", "$S", "unchecked")
                            .build())
                    .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
                    .addTypeVariable(attr)
                    .addTypeVariable(keyIndices)
                    .returns(ParameterizedTypeName.get(contextClass, attr, keyIndices))
                    .addStatement("return $T.INSTANCE", contextClass)
                    .build();
        }

        private MethodSpec emitMerge() {
            final TypeName valueType = valueType();
            return MethodSpec.methodBuilder("merge")
                    .addModifiers(Modifier.PUBLIC, Modifier.STATIC)
                    .addTypeVariable(attr)
                    .addTypeVariable(keyIndices)
                    .addParameter(LONG_ARRAY_SOURCE, "destinationKeys")
                    .addParameter(valueSource(), "destinationValues")
                    .addParameter(long.class, "destinationOffset")
                    .addParameter(long.class, "destinationSize")
                    .addParameter(keysChunk(), "keysChunk")
                    .addParameter(valuesChunk(), "valuesChunk")
                    .addStatement("destinationKeys.ensureCapacity(destinationOffset + destinationSize + "
                            + "keysChunk.size(), false)")
                    .addStatement("destinationValues.ensureCapacity(destinationOffset + destinationSize + "
                            + "valuesChunk.size(), false)")
                    .addComment("find the location of run2[0] in run1")
                    .addStatement("final $T run2lo = valuesChunk.get(0)", valueType)
                    .addStatement("final long mergeStartPosition = "
                            + "upperBound(destinationValues, destinationOffset, destinationOffset + destinationSize, "
                            + "run2lo)")
                    .beginControlFlow("if (mergeStartPosition == destinationOffset + destinationSize)")
                    .addStatement("copyChunkToDest(keysChunk, valuesChunk, destinationKeys, destinationValues, 0, "
                            + "destinationSize + destinationOffset, valuesChunk.size())")
                    .addStatement("return")
                    .endControlFlow()
                    .addStatement("final long mergeLength = destinationSize + valuesChunk.size()")
                    .addStatement("long destCursor = destinationOffset + destinationSize - 1")
                    .addStatement("int chunkCursor = keysChunk.size() - 1")
                    .addStatement("$T val1 = destinationValues.getUnsafe(destCursor)", valueType)
                    .addStatement("$T val2 = valuesChunk.get(chunkCursor)", valueType)
                    .addStatement("final long mergeEnd = destinationOffset + mergeLength")
                    .addStatement("long ii = mergeEnd - 1")
                    .addStatement("int minGallop = $T.INITIAL_GALLOP", TIMSORT_UTILS)
                    .beginControlFlow("no_data_left: while (ii >= mergeStartPosition)")
                    .addStatement("int destWins = 0")
                    .addStatement("int chunkWins = 0")
                    .beginControlFlow("if (minGallop < 2)")
                    .addStatement("minGallop = 2")
                    .endControlFlow()
                    .beginControlFlow("while (destWins < minGallop && chunkWins < minGallop)")
                    .beginControlFlow("if (geq(val2, val1))")
                    .addStatement("destinationValues.set(ii, val2)")
                    .addStatement("destinationKeys.set(ii--, keysChunk.get(chunkCursor))")
                    .beginControlFlow("if (--chunkCursor < 0)")
                    .addStatement("break no_data_left")
                    .endControlFlow()
                    .addStatement("val2 = valuesChunk.get(chunkCursor)")
                    .addStatement("chunkWins++")
                    .addStatement("destWins = 0")
                    .nextControlFlow("else")
                    .addStatement("destinationValues.set(ii, val1)")
                    .addStatement("destinationKeys.set(ii--, destinationKeys.getLong(destCursor))")
                    .beginControlFlow("if (--destCursor < mergeStartPosition)")
                    .addStatement("break no_data_left")
                    .endControlFlow()
                    .addStatement("val1 = destinationValues.getUnsafe(destCursor)")
                    .addStatement("destWins++")
                    .addStatement("chunkWins = 0")
                    .endControlFlow()
                    .endControlFlow()
                    .addComment("we are in galloping mode now, if we had run out of data then we should have already "
                            + "bailed out to")
                    .addComment("no_data_left")
                    .beginControlFlow("while (ii >= mergeStartPosition)")
                    .addComment("if we had a lot of things from run2, we take the next thing from run1 then find it "
                            + "in run2")
                    .addStatement("final int copyUntil2 = gallopBackward(valuesChunk, 0, chunkCursor, val1, true)")
                    .addStatement("final int gallopLength2 = chunkCursor - copyUntil2 + 1")
                    .beginControlFlow("if (gallopLength2 > 1)")
                    .addStatement("copyChunkToDest(keysChunk, valuesChunk, destinationKeys, destinationValues, "
                            + "copyUntil2, ii - gallopLength2 + 1, gallopLength2)")
                    .addStatement("chunkCursor -= gallopLength2")
                    .addStatement("ii -= gallopLength2")
                    .beginControlFlow("if (chunkCursor < 0)")
                    .addStatement("break no_data_left")
                    .endControlFlow()
                    .addStatement("val2 = valuesChunk.get(chunkCursor)")
                    .addStatement("minGallop--")
                    .endControlFlow()
                    .addComment("if we had a lot of things from run1, we take the next thing from run2 and then find "
                            + "it in run1")
                    .addStatement("final long copyUntil1 = gallopBackward(destinationValues, mergeStartPosition, "
                            + "destCursor, val2, false)")
                    .addStatement("final long gallopLength1 = destCursor - copyUntil1 + 1")
                    .beginControlFlow("if (gallopLength1 > 1)")
                    .addStatement("moveInDest(destinationKeys, destinationValues, copyUntil1, ii - gallopLength1 + 1, "
                            + "gallopLength1)")
                    .addStatement("destCursor -= gallopLength1")
                    .addStatement("ii -= gallopLength1")
                    .beginControlFlow("if (destCursor < mergeStartPosition)")
                    .addStatement("break no_data_left")
                    .endControlFlow()
                    .addStatement("val1 = destinationValues.getUnsafe(destCursor)")
                    .addStatement("minGallop--")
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
                    .addStatement("copyChunkToDest(keysChunk, valuesChunk, destinationKeys, destinationValues, 0, "
                            + "ii - chunkCursor, chunkCursor + 1)")
                    .endControlFlow()
                    .build();
        }

        private MethodSpec emitCopyChunkToDest() {
            return MethodSpec.methodBuilder("copyChunkToDest")
                    .addAnnotation(AnnotationSpec.builder(SuppressWarnings.class)
                            .addMember("value", "$S", "rawtypes")
                            .build())
                    .addModifiers(Modifier.PRIVATE, Modifier.STATIC)
                    .addTypeVariable(attr)
                    .addTypeVariable(keyIndices)
                    .addParameter(keysChunk(), "keysChunk")
                    .addParameter(valuesChunk(), "valuesChunk")
                    .addParameter(LONG_ARRAY_SOURCE, "destinationKeys")
                    .addParameter(valueSource(), "destinationValues")
                    .addParameter(int.class, "sourceStart")
                    .addParameter(long.class, "destStart")
                    .addParameter(int.class, "length")
                    // the values chunk's attribute is not Values, which copyFromChunk requires
                    .addStatement("destinationValues.copyFromChunk(destStart, length, ($T) valuesChunk, sourceStart)",
                            columnType.chunkName)
                    .addStatement("destinationKeys.copyFromChunk(destStart, length, keysChunk, sourceStart)")
                    .build();
        }

        private MethodSpec emitMoveInDest() {
            return MethodSpec.methodBuilder("moveInDest")
                    .addModifiers(Modifier.PRIVATE, Modifier.STATIC)
                    .addParameter(LONG_ARRAY_SOURCE, "destinationKeys")
                    .addParameter(valueSource(), "destinationValues")
                    .addParameter(long.class, "sourceStart")
                    .addParameter(long.class, "destStart")
                    .addParameter(long.class, "length")
                    .addStatement("destinationKeys.move(sourceStart, destStart, length)")
                    .addStatement("destinationValues.move(sourceStart, destStart, length)")
                    .build();
        }

        private MethodSpec emitDoComparison() {
            final MethodSpec.Builder builder = MethodSpec.methodBuilder("doComparison")
                    .addModifiers(Modifier.PRIVATE, Modifier.STATIC)
                    .returns(int.class)
                    .addParameter(valueType(), "lhs")
                    .addParameter(valueType(), "rhs");
            if (order == SortingOrder.Descending) {
                builder.addComment("note that this is a descending kernel, thus the comparisons here are backwards");
            }
            return builder
                    .addStatement("return $L", columnType.comparisonExpression(order))
                    .build();
        }

        private MethodSpec emitGeq() {
            return MethodSpec.methodBuilder("geq")
                    .addModifiers(Modifier.PRIVATE, Modifier.STATIC)
                    .returns(boolean.class)
                    .addParameter(valueType(), "lhs")
                    .addParameter(valueType(), "rhs")
                    .addStatement("return doComparison(lhs, rhs) >= 0")
                    .build();
        }

        private ParameterSpec lowerParam() {
            return ParameterSpec.builder(boolean.class, "lower", Modifier.FINAL)
                    .addAnnotation(SAME_PARAMETER_VALUE)
                    .build();
        }

        private MethodSpec emitUpperBound() {
            return MethodSpec.methodBuilder("upperBound")
                    .addJavadoc("$L", javadocWrapper.wrap("When we binary search in run 1, we must identify a "
                            + "position for the search value that is <em>after</em> our test values, because the "
                            + "values from run 2 may never be inserted before an equal value from run 1.\n"
                            + "\n@param lo the inclusive lower bound of the search"
                            + "\n@param hi the exclusive upper bound of the search"
                            + "\n@return the position of the first element that is > searchValue, or hi if there is "
                            + "no such element\n", MEMBER_INDENT))
                    .addModifiers(Modifier.PRIVATE, Modifier.STATIC)
                    .returns(long.class)
                    .addParameter(valueSource(), "values")
                    .addParameter(long.class, "lo")
                    .addParameter(long.class, "hi")
                    .addParameter(valueType(), "searchValue")
                    .addStatement("return bound(values, lo, hi, searchValue, false)")
                    .build();
        }

        private MethodSpec emitSourceBound() {
            return emitBound(valueSource(), long.class, "getUnsafe");
        }

        private MethodSpec emitChunkBound() {
            return emitBound(columnType.chunkOfWildcard(), int.class, "get");
        }

        private MethodSpec emitBound(final TypeName valuesType, final Class<?> positionType, final String getter) {
            return MethodSpec.methodBuilder("bound")
                    .addModifiers(Modifier.PRIVATE, Modifier.STATIC)
                    .returns(positionType)
                    .addParameter(valuesType, "valuesToSort")
                    .addParameter(positionType, "lo")
                    .addParameter(positionType, "hi")
                    .addParameter(valueType(), "searchValue")
                    .addParameter(lowerParam())
                    .addComment("lt or leq")
                    .addStatement("final int compareLimit = lower ? -1 : 0")
                    .beginControlFlow("while (lo < hi)")
                    .addStatement("final $T mid = (lo + hi) >>> 1", positionType)
                    .addStatement("final $T testValue = valuesToSort.$L(mid)", valueType(), getter)
                    .addStatement("final boolean moveLo = doComparison(testValue, searchValue) <= compareLimit")
                    .beginControlFlow("if (moveLo)")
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
            return emitGallopBackward(valueSource(), long.class, "getUnsafe", false,
                    "The search in run 1 passes lower = false, as values from run 2 may never be inserted before an "
                            + "equal value from run 1.\n");
        }

        private MethodSpec emitChunkGallopBackward() {
            return emitGallopBackward(columnType.chunkOfWildcard(), int.class, "get", true,
                    "The search in run 2 passes lower = true, as values from run 1 may never be inserted after an "
                            + "equal value from run 2.\n");
        }

        private MethodSpec emitGallopBackward(final TypeName valuesType, final Class<?> positionType,
                final String getter, final boolean loSameValue, final String javadocTail) {
            final ParameterSpec.Builder lo = ParameterSpec.builder(positionType, "lo");
            if (loSameValue) {
                lo.addAnnotation(SAME_PARAMETER_VALUE);
            }
            return MethodSpec.methodBuilder("gallopBackward")
                    .addJavadoc("$L", javadocWrapper.wrap(GALLOP_BACKWARD_JAVADOC + javadocTail, MEMBER_INDENT))
                    .addModifiers(Modifier.PRIVATE, Modifier.STATIC)
                    .returns(positionType)
                    .addParameter(valuesType, "valuesToSort")
                    .addParameter(lo.build())
                    .addParameter(positionType, "hi")
                    .addParameter(valueType(), "searchValue")
                    .addParameter(lowerParam())
                    .addComment("lt or leq")
                    .addStatement("final int compareLimit = lower ? -1 : 0")
                    .addStatement("final $T maxDistance = hi - lo", positionType)
                    .addComment("every element at or after searchHi is after the result")
                    .addStatement("$T searchHi = hi", positionType)
                    .addStatement("$T distance = 0", positionType)
                    .beginControlFlow("while (distance < maxDistance && doComparison(valuesToSort.$L(hi - 1 - "
                            + "distance), searchValue) > compareLimit)", getter)
                    .addStatement("searchHi = hi - 1 - distance")
                    .addStatement("distance = distance < (maxDistance >> 1) ? (distance << 1) + 1 : maxDistance")
                    .endControlFlow()
                    .addStatement("return bound(valuesToSort, hi - distance, searchHi, searchValue, lower)")
                    .build();
        }
    }
}
