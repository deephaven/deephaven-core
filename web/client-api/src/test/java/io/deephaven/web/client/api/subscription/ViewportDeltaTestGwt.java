//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.web.client.api.subscription;

import elemental2.core.JsArray;
import elemental2.promise.Promise;
import io.deephaven.web.client.api.AbstractAsyncGwtTestCase;
import io.deephaven.web.client.api.Column;
import io.deephaven.web.client.api.ConnectOptions;
import io.deephaven.web.client.api.CoreClient;
import io.deephaven.web.client.api.CuttingTransportFactory;
import io.deephaven.web.client.api.JsRangeSet;
import io.deephaven.web.client.api.JsTable;
import io.deephaven.web.client.api.Sort;
import io.deephaven.web.client.api.TableData;
import io.deephaven.web.client.api.event.Event;
import io.deephaven.web.client.api.event.HasEventHandling;
import io.deephaven.web.client.ide.IdeConnection;
import io.deephaven.web.client.ide.IdeSession;
import io.deephaven.web.shared.data.Range;
import io.deephaven.web.shared.data.RangeSet;
import jsinterop.base.Any;
import jsinterop.base.Js;
import jsinterop.base.JsPropertyMap;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Predicate;

/**
 * Verifies that viewport {@code updated} events describe the change from the previous event, by replaying every event
 * on a copy of the previous rows and comparing the result with the new rows.
 */
public class ViewportDeltaTestGwt extends AbstractAsyncGwtTestCase {

    /**
     * {@code delta} is sorted by K, so adding a key inserts a row where it sorts; its rows start with K = 0, 10, ...
     * 190 at positions 0 to 19. W comes from a separate table, so setting it modifies only that column.
     */
    private final TableSourceBuilder tables = new TableSourceBuilder()
            .script("from deephaven import input_table, new_table, dtypes as dht")
            .script("from deephaven.column import int_col")
            .script("rows_in = input_table({'K': dht.int32, 'V': dht.int32}, key_cols='K')")
            .script("vals_in = input_table({'K': dht.int32, 'W': dht.int32}, key_cols='K')")
            .script("rows_in.add(new_table([int_col('K', [k * 10 for k in range(20)]), int_col('V', list(range(20)))]))")
            .script("vals_in.add(new_table([int_col('K', [k * 10 for k in range(20)]), int_col('W', [0] * 20)]))")
            .script("def put(k, v): rows_in.add(new_table([int_col('K', [k]), int_col('V', [v])]))")
            .script("def drop(k): rows_in.delete(new_table([int_col('K', [k])]))")
            .script("def set_w(k, w): vals_in.add(new_table([int_col('K', [k]), int_col('W', [w])]))")
            .script("delta", "rows_in.sort('K').natural_join(vals_in, 'K', 'W')");

    public void testSingleCellModification() {
        connect(tables)
                .then(session -> {
                    delayTestFinish(20_000);
                    return session.getTable("delta", null).asPromise().then(table -> {
                        // Not at the start of the table, so offsets within the viewport differ from table positions
                        TableViewportSubscription sub = subscribe(table, 2, 11, false, table.getColumns());
                        DeltaTracker tracker = track(sub);
                        return firstUpdate(tracker, 2, 11)
                                .then(ignore -> change(session, tracker, "set_w(30, 7)"))
                                .then(update -> {
                                    assertTrue(update.added.isEmpty());
                                    assertTrue(update.removed.isEmpty());
                                    assertEquals(RangeSet.ofItems(3), update.modified);
                                    assertEquals(List.of("W"), update.modifiedColumns);
                                    assertEquals(RangeSet.ofItems(3), update.modifiedRows.get("W"));
                                    assertTrue(update.modifiedRows.get("K").isEmpty());
                                    assertTrue(update.modifiedRows.get("V").isEmpty());
                                    assertEquals("7", update.rows.get(1)[2]);
                                    sub.close();
                                    return Promise.resolve(table);
                                });
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testAppend() {
        connect(tables)
                .then(session -> {
                    delayTestFinish(20_000);
                    return session.getTable("delta", null).asPromise().then(table -> {
                        // One viewport holds the end of the table and extends past it, the other the start
                        TableViewportSubscription end = subscribe(table, 15, 24, false, table.getColumns());
                        TableViewportSubscription start = subscribe(table, 0, 9, false, table.getColumns());
                        DeltaTracker endTracker = track(end);
                        DeltaTracker startTracker = track(start);
                        return firstUpdate(endTracker, 15, 19)
                                .then(ignore -> firstUpdate(startTracker, 0, 9))
                                .then(ignore -> {
                                    int startMark = startTracker.updates.size();
                                    return change(session, endTracker, "put(1000, 1)").then(update -> {
                                        assertEquals(RangeSet.ofItems(20), update.added);
                                        assertTrue(update.removed.isEmpty());
                                        assertTrue(update.modified.isEmpty());
                                        assertEquals(RangeSet.ofRange(15, 20), update.fullIndex);
                                        assertEquals("1000", update.rows.get(5)[0]);
                                        // The start of the table learns the new size, but none of its rows changed
                                        return waitFor(() -> start.size() == 21, 50, 5_000, startTracker);
                                    }).then(sized -> {
                                        startTracker.assertOk();
                                        for (Update update : startTracker.updatesSince(startMark)) {
                                            assertTrue(update.toString(), update.isEmpty());
                                        }
                                        end.close();
                                        start.close();
                                        return Promise.resolve(table);
                                    });
                                });
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testInsertAndRemoveMidViewport() {
        connect(tables)
                .then(session -> {
                    delayTestFinish(30_000);
                    return session.getTable("delta", null).asPromise().then(table -> {
                        // The table's own viewport, so the table's events and the legacy row events are checked too
                        table.setViewport(0, 9, null);
                        DeltaTracker tracker = track(table);
                        List<String> rowEvents = recordRowEvents(table);
                        return firstUpdate(tracker, 0, 9)
                                .then(ignore -> {
                                    rowEvents.clear();
                                    return change(session, tracker, "put(25, 99)");
                                })
                                .then(update -> {
                                    // K=25 sorts at position 3 and pushes K=90 out of the viewport; a removed row
                                    // event reads what is now at its position
                                    assertEquals(RangeSet.ofItems(3), update.added);
                                    assertEquals(RangeSet.ofItems(9), update.removed);
                                    assertTrue(update.modified.isEmpty());
                                    assertEquals(Arrays.asList("rowremoved 9 K=80", "rowadded 3 K=25"), rowEvents);
                                    rowEvents.clear();
                                    return change(session, tracker, "drop(50)");
                                })
                                .then(update -> {
                                    // K=50 leaves position 6, and K=90 slides back in at position 9
                                    assertEquals(RangeSet.ofItems(6), update.removed);
                                    assertEquals(RangeSet.ofItems(9), update.added);
                                    assertTrue(update.modified.isEmpty());
                                    assertEquals(Arrays.asList("rowremoved 6 K=60", "rowadded 9 K=90"), rowEvents);
                                    rowEvents.clear();
                                    return change(session, tracker, "put(30, 123)");
                                })
                                .then(update -> {
                                    // A new value for a key already present modifies the row in place
                                    assertTrue(update.added.isEmpty());
                                    assertTrue(update.removed.isEmpty());
                                    assertEquals(RangeSet.ofItems(4), update.modified);
                                    assertTrue(update.modifiedColumns.toString(), update.modifiedColumns.contains("V"));
                                    assertEquals(RangeSet.ofItems(4), update.modifiedRows.get("V"));
                                    assertEquals(Arrays.asList("rowupdated 4 K=30"), rowEvents);
                                    int mark = tracker.updates.size();
                                    // Replace the row at position 3 with a different one
                                    return runCode(session, "drop(25); put(26, 7)")
                                            .then(ignore -> waitFor(
                                                    () -> tracker.updatesSince(mark).stream()
                                                            .anyMatch(u -> u.added.contains(3)
                                                                    && "26".equals(u.rows.get(3)[0])),
                                                    50, 5_000, tracker))
                                            .then(ignore -> {
                                                tracker.assertOk();
                                                for (Update u : tracker.updatesSince(mark)) {
                                                    // a different row at a position is not a modification of it
                                                    assertTrue(u.toString(), u.modified.isEmpty());
                                                }
                                                table.close();
                                                return Promise.resolve(table);
                                            });
                                });
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testTableReplacesRowsAcrossSubscriptions() {
        connect(tables)
                .then(session -> {
                    delayTestFinish(20_000);
                    return session.getTable("delta", null).asPromise().then(table -> {
                        table.setViewport(0, 9, null);
                        DeltaTracker tracker = track(table);
                        return firstUpdate(tracker, 0, 9)
                                .then(ignore -> {
                                    // A sorted table gets a new viewport subscription, whose first update would add
                                    // its rows to the ones the table's listeners already hold
                                    int mark = tracker.updates.size();
                                    table.applySort(new Sort[] {table.findColumn("K").sort().desc()});
                                    table.setViewport(0, 9, null);
                                    return nextUpdate(tracker, mark, u -> "190".equals(u.rows.get(0)[0]));
                                })
                                .then(update -> {
                                    assertEquals(RangeSet.ofRange(0, 9), update.removed);
                                    assertEquals(RangeSet.ofRange(0, 9), update.added);
                                    assertTrue(update.modified.isEmpty());
                                    return change(session, tracker, "set_w(180, 2)");
                                })
                                .then(update -> {
                                    assertEquals(RangeSet.ofItems(1), update.modified);
                                    assertEquals(List.of("W"), update.modifiedColumns);
                                    table.close();
                                    return Promise.resolve(table);
                                });
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testScrollWithPartialOverlap() {
        connect(tables)
                .then(session -> {
                    delayTestFinish(20_000);
                    return session.getTable("delta", null).asPromise().then(table -> {
                        TableViewportSubscription sub = subscribe(table, 0, 9, false, table.getColumns());
                        DeltaTracker tracker = track(sub);
                        return firstUpdate(tracker, 0, 9)
                                .then(ignore -> {
                                    int mark = tracker.updates.size();
                                    sub.update(options(5, 14, false, table.getColumns()));
                                    return nextUpdate(tracker, mark, u -> u.fullIndex.equals(RangeSet.ofRange(5, 14)));
                                })
                                .then(update -> {
                                    // The rows the viewport still covers are kept, and slide to the front
                                    assertEquals(RangeSet.ofRange(0, 4), update.removed);
                                    assertEquals(RangeSet.ofRange(10, 14), update.added);
                                    assertTrue(update.modified.isEmpty());
                                    assertTrue(update.modifiedColumns.isEmpty());
                                    return change(session, tracker, "set_w(140, 3)");
                                })
                                .then(update -> {
                                    // Then deltas resume
                                    assertEquals(RangeSet.ofItems(14), update.modified);
                                    assertEquals(List.of("W"), update.modifiedColumns);
                                    sub.close();
                                    return Promise.resolve(table);
                                });
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testReverseViewport() {
        connect(tables)
                .then(session -> {
                    delayTestFinish(20_000);
                    return session.getTable("delta", null).asPromise().then(table -> {
                        // The last five rows of the table
                        TableViewportSubscription sub = subscribe(table, 0, 4, true, table.getColumns());
                        DeltaTracker tracker = track(sub);
                        return firstUpdate(tracker, 15, 19)
                                .then(ignore -> change(session, tracker, "put(185, 99)"))
                                .then(update -> {
                                    // K=185 sorts at position 19, so the viewport moves on to positions 16 to 20,
                                    // dropping K=150 at position 15
                                    assertEquals(RangeSet.ofRange(16, 20), update.fullIndex);
                                    assertEquals(RangeSet.ofItems(15), update.removed);
                                    assertEquals(RangeSet.ofItems(19), update.added);
                                    assertTrue(update.modified.isEmpty());
                                    assertEquals("185", update.rows.get(3)[0]);
                                    return change(session, tracker, "set_w(170, 5)");
                                })
                                .then(update -> {
                                    // K=170 is at position 17
                                    assertTrue(update.added.isEmpty());
                                    assertTrue(update.removed.isEmpty());
                                    assertEquals(RangeSet.ofItems(17), update.modified);
                                    assertEquals(List.of("W"), update.modifiedColumns);
                                    sub.close();
                                    return Promise.resolve(table);
                                });
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testColumnSubscriptionChange() {
        connect(tables)
                .then(session -> {
                    delayTestFinish(30_000);
                    return session.getTable("delta", null).asPromise().then(table -> {
                        Column k = table.findColumn("K");
                        Column v = table.findColumn("V");
                        Column w = table.findColumn("W");
                        TableViewportSubscription sub = subscribe(table, 0, 9, false, JsArray.of(k));
                        DeltaTracker tracker = track(sub);
                        return firstUpdate(tracker, 0, 9)
                                .then(update -> {
                                    assertEquals(List.of("K"), update.modifiedColumns);
                                    // Adding a column resends every row
                                    int mark = tracker.updates.size();
                                    sub.update(options(0, 9, false, JsArray.of(k, w)));
                                    return nextUpdate(tracker, mark, u -> u.columns.size() == 2);
                                })
                                .then(update -> {
                                    assertEquals(RangeSet.ofRange(0, 9), update.removed);
                                    assertEquals(RangeSet.ofRange(0, 9), update.added);
                                    assertTrue(update.modified.isEmpty());
                                    assertEquals(List.of("K", "W"), update.modifiedColumns);
                                    return change(session, tracker, "set_w(30, 4)");
                                })
                                .then(update -> {
                                    assertEquals(RangeSet.ofItems(3), update.modified);
                                    assertEquals(List.of("W"), update.modifiedColumns);
                                    // Removing a column resends every row too
                                    int mark = tracker.updates.size();
                                    sub.update(options(0, 9, false, JsArray.of(v, w)));
                                    return nextUpdate(tracker, mark,
                                            u -> u.columns.equals(List.of("V", "W")));
                                })
                                .then(update -> {
                                    assertEquals(RangeSet.ofRange(0, 9), update.removed);
                                    assertEquals(RangeSet.ofRange(0, 9), update.added);
                                    assertEquals(List.of("V", "W"), update.modifiedColumns);
                                    // Turning the viewport around resends every row
                                    int mark = tracker.updates.size();
                                    sub.update(options(0, 9, true, JsArray.of(v, w)));
                                    return nextUpdate(tracker, mark, u -> u.fullIndex.equals(RangeSet.ofRange(10, 19)));
                                })
                                .then(update -> {
                                    assertEquals(RangeSet.ofRange(0, 9), update.removed);
                                    assertEquals(RangeSet.ofRange(10, 19), update.added);
                                    sub.close();
                                    return Promise.resolve(table);
                                });
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testReconnectReplacesRowsHeld() {
        CuttingTransportFactory transport = new CuttingTransportFactory();
        ConnectOptions options = new ConnectOptions();
        options.transportFactory = transport;
        connect(tables, options)
                .then(session -> {
                    delayTestFinish(30_000);
                    return session.getTable("delta", null).asPromise().then(table -> {
                        TableViewportSubscription sub = subscribe(table, 5, 9, false, table.getColumns());
                        DeltaTracker tracker = track(sub);
                        IdeConnection ide = lastIdeConnection;
                        // An unhandled disconnect event is logged as an error, which the harness treats as a failure
                        ide.addEventListener(CoreClient.EVENT_DISCONNECT, e -> {
                        });
                        return firstUpdate(tracker, 5, 9)
                                .then(ignore -> {
                                    int mark = tracker.updates.size();
                                    transport.cutAll();
                                    return waitForEvent(ide, CoreClient.EVENT_RECONNECT, 8_000).onInvoke(ide)
                                            .then(ignored -> nextUpdate(tracker, mark, u -> !u.isEmpty()));
                                })
                                .then(update -> {
                                    // The subscription starts again, but replaces the rows it held, not adds to them
                                    assertEquals(RangeSet.ofRange(5, 9), update.removed);
                                    assertEquals(RangeSet.ofRange(5, 9), update.added);
                                    assertEquals(List.of("K", "V", "W"), update.modifiedColumns);
                                    return change(session, tracker, "set_w(60, 1)");
                                })
                                .then(update -> {
                                    assertEquals(RangeSet.ofItems(6), update.modified);
                                    sub.close();
                                    return Promise.resolve(table);
                                });
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    private static DataOptions.ViewportSubscriptionOptions options(int first, int last, boolean reversed,
            JsArray<Column> columns) {
        DataOptions.ViewportSubscriptionOptions options = new DataOptions.ViewportSubscriptionOptions();
        options.rows = Js.uncheckedCast(JsRangeSet.ofRange(first, last));
        options.columns = Js.uncheckedCast(columns);
        options.isReverseViewport = reversed;
        return options;
    }

    private static TableViewportSubscription subscribe(JsTable table, int first, int last, boolean reversed,
            JsArray<Column> columns) {
        return table.createViewportSubscription(options(first, last, reversed, columns));
    }

    private DeltaTracker track(HasEventHandling target) {
        DeltaTracker tracker = new DeltaTracker();
        target.addEventListener(JsTable.EVENT_UPDATED, (Event<ViewportData> e) -> tracker.onUpdate(e.getDetail()));
        return tracker;
    }

    /** Records the legacy row events, each as its name, index, and the K value its row reads. */
    private static List<String> recordRowEvents(JsTable table) {
        List<String> events = new ArrayList<>();
        for (String name : new String[] {JsTable.EVENT_ROWREMOVED, JsTable.EVENT_ROWADDED,
                JsTable.EVENT_ROWUPDATED}) {
            table.addEventListener(name, (Event<JsPropertyMap<Object>> e) -> {
                TableData.Row row = Js.uncheckedCast(e.getDetail().get("row"));
                double index = Js.asDouble(e.getDetail().get("index"));
                events.add(name + " " + (long) index + " K=" + row.get(table.findColumn("K")));
            });
        }
        return events;
    }

    /**
     * Waits for the first update, and checks that it adds every row from position {@code first} to {@code last}.
     */
    private Promise<Update> firstUpdate(DeltaTracker tracker, int first, int last) {
        return nextUpdate(tracker, 0, u -> !u.isEmpty()).then(update -> {
            assertEquals(1, tracker.updates.size());
            assertTrue(update.removed.isEmpty());
            assertEquals(RangeSet.ofRange(first, last), update.fullIndex);
            assertEquals(update.fullIndex, update.added);
            assertTrue(update.modified.isEmpty());
            assertEquals(update.columns, update.modifiedColumns);
            return Promise.resolve(update);
        });
    }

    /** Runs the code, then waits for the first update after it that changes any row. */
    private Promise<Update> change(IdeSession session, DeltaTracker tracker, String code) {
        int mark = tracker.updates.size();
        return runCode(session, code).then(ignore -> nextUpdate(tracker, mark, u -> !u.isEmpty()));
    }

    private static Promise<Object> runCode(IdeSession session, String code) {
        return session.runCode(code).then(result -> {
            if (result.getError() != null) {
                return Promise.reject(result.getError());
            }
            return Promise.resolve((Object) null);
        });
    }

    /** Waits for the first update after the first {@code mark} that matches, then checks every update so far. */
    private Promise<Update> nextUpdate(DeltaTracker tracker, int mark, Predicate<Update> match) {
        return Promise.resolve(waitFor(() -> tracker.failure != null
                || tracker.updatesSince(mark).stream().anyMatch(match), 50, 8_000, tracker))
                .then(ignore -> {
                    tracker.assertOk();
                    return Promise.resolve(tracker.updatesSince(mark).stream().filter(match).findFirst().get());
                });
    }

    /** What an update reported, read when it was received. */
    private static class Update {
        RangeSet added;
        RangeSet removed;
        RangeSet modified;
        RangeSet fullIndex;
        List<String> columns = new ArrayList<>();
        List<String> modifiedColumns = new ArrayList<>();
        Map<String, RangeSet> modifiedRows = new LinkedHashMap<>();
        /** The values of each row, in the order of {@link #columns}. */
        List<String[]> rows = new ArrayList<>();

        boolean isEmpty() {
            return added.isEmpty() && removed.isEmpty() && modified.isEmpty();
        }

        @Override
        public String toString() {
            return "added=" + added + " removed=" + removed + " modified=" + modified + " fullIndex=" + fullIndex
                    + " modifiedColumns=" + modifiedColumns;
        }
    }

    /**
     * Replays each update on a copy of the rows the previous update held, as {@link ViewportData} describes, and
     * records a failure if the result differs from the rows the update holds.
     */
    private static class DeltaTracker {
        final List<Update> updates = new ArrayList<>();
        String failure;

        /** The table positions of {@link #rows}. */
        private List<Long> positions = new ArrayList<>();
        private final List<String[]> rows = new ArrayList<>();

        List<Update> updatesSince(int mark) {
            return updates.subList(mark, updates.size());
        }

        void assertOk() {
            assertNull(failure, failure);
        }

        void onUpdate(ViewportData data) {
            Update update = read(data);
            updates.add(update);
            if (failure != null) {
                return;
            }
            try {
                replay(data, update);
            } catch (Throwable t) {
                failure = "update " + updates.size() + " (" + update + "): " + t.getMessage();
            }
        }

        private static Update read(ViewportData data) {
            Update update = new Update();
            update.added = data.getAdded().getRange();
            update.removed = data.getRemoved().getRange();
            update.modified = data.getModified().getRange();
            update.fullIndex = data.getFullIndex().getRange();
            JsArray<Column> columns = data.getColumns();
            for (int i = 0; i < columns.length; i++) {
                Column column = columns.getAt(i);
                update.columns.add(column.getName());
                update.modifiedRows.put(column.getName(), data.getModifiedRows(column).getRange());
            }
            JsArray<Column> modifiedColumns = data.getModifiedColumns();
            for (int i = 0; i < modifiedColumns.length; i++) {
                update.modifiedColumns.add(modifiedColumns.getAt(i).getName());
            }
            for (int i = 0; i < data.getRows().length; i++) {
                update.rows.add(values(data.getRows().getAt(i), columns));
            }
            return update;
        }

        private static String[] values(TableData.Row row, JsArray<Column> columns) {
            String[] values = new String[columns.length];
            for (int i = 0; i < columns.length; i++) {
                Any value = row.get(columns.getAt(i));
                values[i] = String.valueOf(value);
            }
            return values;
        }

        private void replay(ViewportData data, Update update) {
            JsArray<Column> columns = data.getColumns();

            // Remove, from the highest position down, at positions in the previous full index
            for (Iterator<Range> it = update.removed.reverseRangeIterator(); it.hasNext();) {
                Range range = it.next();
                for (long position = range.getLast(); position >= range.getFirst(); position--) {
                    int index = positions.indexOf(position);
                    assertTrue("removed position " + position + " was not held", index >= 0);
                    positions.remove(index);
                    rows.remove(index);
                }
            }

            // Insert, from the lowest position up, at positions in the new full index
            List<Long> newPositions = new ArrayList<>();
            update.fullIndex.indexIterator().forEachRemaining((long position) -> newPositions.add(position));
            assertEquals("rows kept and added", newPositions.size(), positions.size() + update.added.size());
            update.added.indexIterator().forEachRemaining((long position) -> {
                int index = newPositions.indexOf(position);
                assertTrue("added position " + position + " not in the viewport", index >= 0);
                rows.add(index, values(data.get(position), columns));
            });
            positions = newPositions;

            // Then update the modified cells, which are never also added
            update.modified.rangeIterator().forEachRemaining(
                    range -> assertFalse("added and modified overlap", update.added.includesAnyOf(range)));
            RangeSet allModified = new RangeSet();
            for (int i = 0; i < columns.length; i++) {
                Column column = columns.getAt(i);
                RangeSet modified = update.modifiedRows.get(column.getName());
                allModified.addRangeSet(modified);
                boolean listed = update.modifiedColumns.contains(column.getName());
                // every column is listed when the update replaces every row
                assertTrue(column.getName() + " modified but not listed", modified.isEmpty() || listed);
                assertTrue(column.getName() + " listed but not modified",
                        !modified.isEmpty() || !listed || update.added.equals(update.fullIndex));
                int columnIndex = i;
                modified.indexIterator().forEachRemaining((long position) -> {
                    int index = positions.indexOf(position);
                    assertTrue("modified position " + position + " not in the viewport", index >= 0);
                    rows.get(index)[columnIndex] = String.valueOf(data.get(position).get(column));
                });
            }
            assertEquals("modified is the union of the columns' modified rows", update.modified, allModified);

            assertEquals("rows", update.rows.size(), rows.size());
            for (int i = 0; i < rows.size(); i++) {
                assertEquals("row " + i, Arrays.toString(update.rows.get(i)), Arrays.toString(rows.get(i)));
            }
        }
    }

    @Override
    public String getModuleName() {
        return "io.deephaven.web.DeephavenIntegrationTest";
    }
}
