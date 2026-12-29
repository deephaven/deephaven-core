//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.server.hierarchicaltable;

import io.deephaven.api.ColumnName;
import io.deephaven.api.agg.Aggregation;
import io.deephaven.engine.rowset.RowSet;
import io.deephaven.engine.rowset.RowSetFactory;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.hierarchical.HierarchicalTable;
import io.deephaven.engine.table.hierarchical.RollupTable;
import io.deephaven.engine.table.hierarchical.TreeTable;
import io.deephaven.engine.testutil.junit4.EngineCleanup;
import io.deephaven.extensions.barrage.BarrageMessageWriter;
import io.deephaven.extensions.barrage.BarrageMessageWriterImpl;
import io.deephaven.extensions.barrage.BarrageSubscriptionOptions;
import io.deephaven.server.util.TestControlledScheduler;
import io.grpc.Status;
import io.grpc.stub.StreamObserver;
import org.junit.Rule;
import org.junit.Test;

import java.io.IOException;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.BitSet;
import java.util.List;

import static io.deephaven.engine.util.TableTools.byteCol;
import static io.deephaven.engine.util.TableTools.charCol;
import static io.deephaven.engine.util.TableTools.floatCol;
import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.engine.util.TableTools.newTable;
import static io.deephaven.engine.util.TableTools.stringCol;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static org.assertj.core.api.Assertions.assertThat;

/**
 * A {@link HierarchicalTableViewSubscription} takes its snapshots on a scheduler thread, which constructs the node
 * sorts. A sort by two or more columns compiles its kernel the first time the JVM sees the sort's shape, so the
 * snapshot must be able to compile. Each test sorts by a shape that no other test uses, so that the snapshot is the
 * first to need its kernel.
 */
public class HierarchicalTableViewSubscriptionTest {

    @Rule
    public final EngineCleanup framework = new EngineCleanup();

    private static Table source() {
        return newTable(
                intCol("ID", 1, 2, 3, 4),
                intCol("Parent", NULL_INT, 1, 1, 2),
                stringCol("Side", "L", "L", "L", "S"),
                stringCol("Bucket", "EUR", "EUR", "USD", "EUR"),
                charCol("Ch", 'a', 'b', 'c', 'd'),
                floatCol("Notional", 10.0f, 30.0f, 5.0f, 7.0f));
    }

    @Test
    public void testRollupMultiColumnNodeSort() {
        final RollupTable rollup = source().rollup(
                List.of(Aggregation.AggFirst("Ch"), Aggregation.AggSum("Notional")), "Side", "Bucket");
        final RollupTable sorted = rollup.withNodeOperations(
                rollup.makeNodeOperationsRecorder(RollupTable.NodeType.Aggregated)
                        .sortDescending("Ch")
                        .sort("Notional")
                        .sortDescending("Bucket"));
        final String[] nullString = new String[1];
        final Table expandAll = newTable(
                intCol(rollup.getRowDepthColumn().name(), 0),
                stringCol("Side", nullString),
                stringCol("Bucket", nullString),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        assertSnapshots(HierarchicalTableView.makeFromHierarchicalTable(sorted, expandAll, ColumnName.of("Action")));
    }

    @Test
    public void testTreeMultiColumnNodeSort() {
        final TreeTable tree = source().tree("ID", "Parent");
        final TreeTable sorted = tree.withNodeOperations(
                tree.makeNodeOperationsRecorder()
                        .sort("Ch")
                        .sortDescending("Notional")
                        .sort("Side"));
        final Table expandAll = newTable(
                intCol(tree.getRowDepthColumn().name(), 0),
                intCol("ID", NULL_INT),
                byteCol("Action", HierarchicalTable.KEY_TABLE_ACTION_EXPAND_ALL));

        assertSnapshots(HierarchicalTableView.makeFromHierarchicalTable(sorted, expandAll, ColumnName.of("Action")));
    }

    /**
     * Subscribe to {@code view}, run the snapshot, and check that it succeeded.
     */
    private static void assertSnapshots(final HierarchicalTableView view) {
        final TestControlledScheduler scheduler = new TestControlledScheduler();
        final RecordingObserver listener = new RecordingObserver();
        final HierarchicalTableViewSubscription subscription = new HierarchicalTableViewSubscription(
                scheduler,
                error -> Status.INTERNAL.withDescription(error.toString()).withCause(error).asRuntimeException(),
                new BarrageMessageWriterImpl.Factory(),
                view,
                listener,
                BarrageSubscriptionOptions.builder().build(),
                0);
        try {
            final BitSet columns = new BitSet();
            columns.set(0, view.getHierarchicalTable().getAvailableColumnDefinitions().size());
            try (final RowSet rows = RowSetFactory.flat(10)) {
                subscription.setViewport(columns, rows, false);
            }
            scheduler.runUntilQueueEmpty();

            assertThat(listener.errors).isEmpty();
            // the schema, then the snapshot
            assertThat(listener.messages).isEqualTo(2);
        } finally {
            subscription.completed();
        }
    }

    /**
     * Records the messages and errors sent to the listener. Each message is drained and closed as it arrives, which
     * releases the row sets that its view holds.
     */
    private static class RecordingObserver implements StreamObserver<BarrageMessageWriter.MessageView> {
        private int messages;
        private final List<Throwable> errors = new ArrayList<>();

        @Override
        public void onNext(final BarrageMessageWriter.MessageView value) {
            ++messages;
            try {
                value.forEachStream(stream -> {
                    try (stream) {
                        stream.drainTo(OutputStream.nullOutputStream());
                    } catch (final IOException e) {
                        throw new UncheckedIOException(e);
                    }
                });
            } catch (final IOException e) {
                throw new UncheckedIOException(e);
            }
        }

        @Override
        public void onError(final Throwable t) {
            errors.add(t);
        }

        @Override
        public void onCompleted() {}
    }
}
