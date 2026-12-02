//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.replicators;

import com.palantir.javapoet.JavaFile;
import com.palantir.javapoet.TypeSpec;
import io.deephaven.chunk.ChunkType;
import io.deephaven.engine.table.impl.SortingOrder;
import io.deephaven.engine.table.impl.sort.megamerge.MegaMergeKernelFactory;
import io.deephaven.replication.ReplicationUtils;

import java.io.File;
import java.io.IOException;
import java.util.List;

import static io.deephaven.replication.ReplicationUtils.replicatedDir;

/**
 * Generates the single-column MegaMerge kernels, which merge a sorted chunk into a sorted array source with a parallel
 * array of row keys, for each value type and sort direction and for a comparator, delegating to the
 * MegaMergeKernelFactory emitter that also compiles the multi-column kernels on demand at runtime.
 *
 * <p>
 * The value types and their comparisons are those of the timsort kernels, so a MegaMerge kernel orders values exactly
 * as the timsort kernel that sorted the chunks being merged.
 */
public class GenerateMegaMergeKernels {
    private static final String TASK = "generateMegaMergeKernels";

    private static final String PACKAGE = "io.deephaven.engine.table.impl.sort.megamerge";
    private static final File SOURCE_ROOT = new File(replicatedDir("engine/table", TASK));

    /** The engine column chunk types that have merge kernels; boolean columns are reinterpreted to bytes upstream. */
    private static final List<ChunkType> CHUNK_TYPES = List.of(ChunkType.Char, ChunkType.Byte, ChunkType.Short,
            ChunkType.Int, ChunkType.Long, ChunkType.Float, ChunkType.Double, ChunkType.Object);

    public static void main(String[] args) throws IOException {
        for (final ChunkType chunkType : CHUNK_TYPES) {
            for (final SortingOrder order : SortingOrder.values()) {
                final ChunkType[] chunkTypes = {chunkType};
                final SortingOrder[] orders = {order};
                writeFile(MegaMergeKernelFactory.generateKernelType(chunkTypes, orders, new boolean[1], PACKAGE,
                        ReplicationUtils::wrapJavadoc),
                        MegaMergeKernelFactory.kernelName(chunkTypes, orders, new boolean[1]));
            }
        }
        // the comparator kernel always compares in the ascending sense; a descending merge reverses the comparator when
        // the context is created, so only one kernel is needed
        final ChunkType[] objectChunkTypes = {ChunkType.Object};
        final SortingOrder[] ascending = {SortingOrder.Ascending};
        final boolean[] hasComparator = {true};
        writeFile(MegaMergeKernelFactory.generateKernelType(objectChunkTypes, ascending, hasComparator, PACKAGE,
                ReplicationUtils::wrapJavadoc),
                MegaMergeKernelFactory.kernelName(objectChunkTypes, ascending, hasComparator));

        // an exemplar of the multi-column kernels that MegaMergeKernelFactory compiles on demand, for comparison with
        // the single-column kernels; the engine compiles its own kernel for this shape rather than using this one
        final ChunkType[] exemplarChunkTypes = {ChunkType.Int, ChunkType.Object};
        final SortingOrder[] exemplarOrder = {SortingOrder.Ascending, SortingOrder.Descending};
        final boolean[] exemplarHasComparator = new boolean[2];
        writeFile(MegaMergeKernelFactory.generateKernelType(exemplarChunkTypes, exemplarOrder, exemplarHasComparator,
                PACKAGE, ReplicationUtils::wrapJavadoc),
                MegaMergeKernelFactory.kernelName(exemplarChunkTypes, exemplarOrder, exemplarHasComparator));
    }

    private static void writeFile(final TypeSpec type, final String className) throws IOException {
        final JavaFile.Builder fileBuilder = JavaFile.builder(PACKAGE, type).indent("    ");
        fileBuilder.addFileComment("\n");
        fileBuilder.addFileComment("Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending\n");
        fileBuilder.addFileComment("\n");
        fileBuilder.addFileComment("****** AUTO-GENERATED CLASS - DO NOT EDIT MANUALLY\n");
        fileBuilder.addFileComment("****** Run GenerateMegaMergeKernels or ./gradlew " + TASK + " to regenerate\n");
        fileBuilder.addFileComment("\n");
        fileBuilder.addFileComment("@formatter:off");
        System.out.println("Generating " + className + " to " + SOURCE_ROOT);
        fileBuilder.build().writeTo(SOURCE_ROOT);
    }
}
