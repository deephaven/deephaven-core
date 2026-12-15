//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.web.client.api.subscription;

import elemental2.core.JsArray;
import elemental2.dom.DomGlobal;
import elemental2.promise.IThenable;
import elemental2.promise.Promise;
import io.deephaven.web.client.api.AbstractAsyncGwtTestCase;
import io.deephaven.web.client.api.Column;
import io.deephaven.web.client.api.ConnectOptions;
import io.deephaven.web.client.api.CoreClient;
import io.deephaven.web.client.api.CustomColumn;
import io.deephaven.web.client.api.CustomColumnOptions;
import io.deephaven.web.client.api.CuttingTransportFactory;
import io.deephaven.web.client.api.DateWrapper;
import io.deephaven.web.client.api.Format;
import io.deephaven.web.client.api.JsRangeSet;
import io.deephaven.web.client.api.JsTable;
import io.deephaven.web.client.api.Sort;
import io.deephaven.web.client.api.TableData;
import io.deephaven.web.client.api.event.Event;
import io.deephaven.web.client.api.event.HasEventHandling;
import io.deephaven.web.client.api.filter.FilterCondition;
import io.deephaven.web.client.api.filter.FilterValue;
import io.deephaven.web.client.ide.IdeConnection;
import io.deephaven.web.shared.fu.JsConsumer;
import io.deephaven.web.shared.fu.RemoverFn;
import jsinterop.base.Any;
import jsinterop.base.Js;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Objects;
import java.util.function.Supplier;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

import static elemental2.dom.DomGlobal.console;

/**
 * Verifies behavior of viewport subscriptions.
 */
public class ViewportTestGwt extends AbstractAsyncGwtTestCase {

    private final TableSourceBuilder tables = new TableSourceBuilder()
            .script("from deephaven import empty_table, time_table")
            .script("staticTable", "empty_table(100).update(\"I=i\")")
            .script("from datetime import datetime, timedelta")
            .script("growingForward",
                    "time_table(period=\"PT00:00:01\", start_time=datetime.now() - timedelta(minutes=1))" +
                            ".update([\"I=i\", \"J=i*i\", \"K=0\"])")
            .script("growingBackward",
                    "growingForward.sort_descending(\"Timestamp\")" +
                            ".format_columns(['I=I>2 ? GREEN : RED', 'I = Decimal(`0.00%`)', 'Timestamp = Date(`yyyy_MM_dd`)'])")
            .script("blinkOne",
                    "time_table(\"PT00:00:01\").update([\"I=i\", \"J=1\"]).last_by(by=\"J\").where(\"I%2 != 0\")")
            // Many rows each cycle, so a viewport past the first row has data
            .script("blinkTable", "time_table(\"PT0.01S\", blink_table=True)")
            .script("big", "empty_table(1_000_000).update_view(['I=i', 'Str=``+I']).where('I % 2 == 0')")
            .script("small", "big.head(100)")
            .script("arrays", "small.update('A = I % 4').group_by('A').update('J = I.toArray()')")
            .script("more_arrays",
                    "empty_table(1).update([\"doublevector_int=i\", \"doublevector_string=``\"]).group_by()" +
                            ".update([\"vector_int=i\", \"vector_string=``\"]).group_by()" +
                            ".update([\"array_int=new int[]{i}\", \"doublearray_int=new int[][] {{i}}\",\"array_string=new String[]{``}\",\"doublearray_string=new String[][]{{``}}\"])")
            // One row from the start, replaced twice a second, so updates carry data continuously
            .script("ticking", "time_table(\"PT0.5S\", start_time=datetime.now() - timedelta(seconds=10))"
                    + ".update([\"X = i\", \"Y = 0\"]).last_by(by=\"Y\")");

    public void testViewportResumesAfterTransportCut() {
        CuttingTransportFactory transport = new CuttingTransportFactory();
        ConnectOptions options = new ConnectOptions();
        options.transportFactory = transport;
        connect(tables, options)
                .then(session -> {
                    delayTestFinish(20_001);
                    return Promise.resolve(session);
                })
                .then(table("ticking"))
                .then(table -> {
                    table.setViewport(0, 0, null);
                    IdeConnection ide = lastIdeConnection;
                    // An unhandled disconnect event is logged as an error, which the harness treats as a failure
                    ide.addEventListener(CoreClient.EVENT_DISCONNECT, e -> {
                    });
                    return assertUpdateReceived(table, 1, 5002)
                            .then(ignore -> {
                                // Every open stream dies, the viewport's Barrage stream included; the connection
                                // sees a transport error and reconnects within the same session
                                transport.cutAll();
                                return waitForEvent(ide, CoreClient.EVENT_RECONNECT, 5003).onInvoke(ide);
                            })
                            .then(ignore -> Promise.race(
                                    assertUpdateReceived(table, 1, 8004),
                                    delay(8000).then(late -> Promise.reject(
                                            "viewport did not resume after the transport was cut"))))
                            .then(ignore -> {
                                table.close();
                                return Promise.resolve(table);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testViewportSubscriptionResumesAfterTransportCut() {
        CuttingTransportFactory transport = new CuttingTransportFactory();
        ConnectOptions options = new ConnectOptions();
        options.transportFactory = transport;
        connect(tables, options)
                .then(session -> {
                    delayTestFinish(20_005);
                    return Promise.resolve(session);
                })
                .then(table("ticking"))
                .then(table -> {
                    // A standalone viewport subscription, as opposed to the table's own viewport
                    DataOptions.ViewportSubscriptionOptions subOptions = new DataOptions.ViewportSubscriptionOptions();
                    subOptions.columns = Js.cast(table.getColumns());
                    subOptions.rows = Js.uncheckedCast(JsRangeSet.ofRange(0, 0));
                    TableViewportSubscription sub = table.createViewportSubscription(subOptions);
                    IdeConnection ide = lastIdeConnection;
                    ide.addEventListener(CoreClient.EVENT_DISCONNECT, e -> {
                    });
                    return assertUpdateReceived(sub, viewport -> assertEquals(1, viewport.getRows().length), 5006)
                            .then(ignore -> {
                                transport.cutAll();
                                return waitForEvent(ide, CoreClient.EVENT_RECONNECT, 5007).onInvoke(ide);
                            })
                            .then(ignore -> Promise.race(
                                    assertUpdateReceived(sub,
                                            viewport -> assertEquals(1, viewport.getRows().length), 8008),
                                    delay(8000).then(late -> Promise.reject(
                                            "viewport subscription did not resume after the transport was cut"))))
                            .then(ignore -> {
                                sub.close();
                                table.close();
                                return Promise.resolve(table);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    /**
     * A table, its own viewport subscription and a standalone full subscription each report the transport loss and the
     * recovery, in that order, before data resumes.
     */
    public void testLifecycleEventsAcrossTransportCut() {
        CuttingTransportFactory transport = new CuttingTransportFactory();
        ConnectOptions options = new ConnectOptions();
        options.transportFactory = transport;
        connect(tables, options)
                .then(session -> {
                    delayTestFinish(20_033);
                    return Promise.resolve(session);
                })
                .then(table("ticking"))
                .then(table -> {
                    IdeConnection ide = lastIdeConnection;
                    // The connection itself reports the loss once, however many streams it had open
                    int[] connectionDisconnects = {0};
                    ide.addEventListener(CoreClient.EVENT_DISCONNECT, e -> connectionDisconnects[0]++);
                    TableViewportSubscription viewport = table.setViewport(0, 0, null);
                    DataOptions.SubscriptionOptions subOptions = new DataOptions.SubscriptionOptions();
                    subOptions.columns = Js.cast(table.getColumns());
                    TableSubscription full = table.createSubscription(subOptions);

                    List<String> lifecycle = new ArrayList<>();
                    recordLifecycle(table, "table", lifecycle);
                    recordLifecycle(viewport, "viewport", lifecycle);
                    recordLifecycle(full, "full", lifecycle);

                    return assertUpdateReceived(table, 1, 5034)
                            .then(ignore -> assertUpdateReceived(full, data -> assertEquals(1, data.getRows().length),
                                    5035))
                            .then(ignore -> {
                                transport.cutAll();
                                return waitForEvent(ide, CoreClient.EVENT_RECONNECT, 5036).onInvoke(ide);
                            })
                            .then(ignore -> Promise.race(
                                    assertUpdateReceived(table, 1, 8037)
                                            .then(t -> assertUpdateReceived(full,
                                                    data -> assertEquals(1, data.getRows().length), 8038)),
                                    delay(8000).then(late -> Promise.reject(
                                            "data did not resume after the transport was cut"))))
                            .then(ignore -> {
                                for (String name : Arrays.asList("table", "viewport", "full")) {
                                    assertEquals(name + " lifecycle, all events: " + lifecycle,
                                            Arrays.asList(name + ":disconnect", name + ":reconnect"),
                                            lifecycle.stream().filter(e -> e.startsWith(name + ":"))
                                                    .collect(Collectors.toList()));
                                }
                                assertEquals("connection reports one disconnect per cut", 1, connectionDisconnects[0]);
                                full.close();
                                table.close();
                                return Promise.resolve(table);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    /**
     * When a state cannot be re-established on reconnect, the table and the subscription over it report reconnectfailed
     * instead of reconnect, and the subscription is closed.
     */
    public void testReconnectFailedWhenRevivalFails() {
        CuttingTransportFactory transport = new CuttingTransportFactory();
        ConnectOptions options = new ConnectOptions();
        options.transportFactory = transport;
        connect(tables, options)
                .then(session -> {
                    delayTestFinish(20_039);
                    return Promise.resolve(session);
                })
                .then(table("ticking"))
                .then(table -> {
                    IdeConnection ide = lastIdeConnection;
                    ide.addEventListener(CoreClient.EVENT_DISCONNECT, e -> {
                    });
                    TableViewportSubscription viewport = table.setViewport(0, 0, null);
                    List<String> lifecycle = new ArrayList<>();
                    recordLifecycle(table, "table", lifecycle);
                    recordLifecycle(viewport, "viewport", lifecycle);
                    // A failed state also reports requestfailed to its tables, which is logged if unhandled
                    table.addEventListener(JsTable.EVENT_REQUEST_FAILED, e -> lifecycle.add("table:requestfailed"));
                    viewport.addEventListener(JsTable.EVENT_REQUEST_FAILED,
                            e -> lifecycle.add("viewport:requestfailed"));

                    return assertUpdateReceived(table, 1, 5040)
                            .then(ignore -> {
                                // Within one session a running state is not re-fetched on reconnect; mark both states
                                // as needing one, as a new session would. The re-fetch then fails, because the server
                                // refuses a second export to the same id.
                                table.state().getHandle().setConnected(false);
                                viewport.state().getHandle().setConnected(false);
                                transport.cutAll();
                                return waitForEvent(ide, CoreClient.EVENT_RECONNECT, 5041).onInvoke(ide);
                            })
                            .then(ignore -> Promise.race(
                                    waitFor(() -> lifecycle.contains("table:reconnectfailed")
                                            && lifecycle.contains("viewport:reconnectfailed"), 100, 8042, table),
                                    delay(8000).then(late -> Promise.reject(
                                            "reconnectfailed did not fire on both, events: " + lifecycle))))
                            .then(ignore -> {
                                assertFalse("no reconnect after a failed revival: " + lifecycle,
                                        lifecycle.contains("table:reconnect")
                                                || lifecycle.contains("viewport:reconnect"));
                                assertTrue("subscription is closed after reconnectfailed", viewport.isClosed());
                                viewport.close();
                                assertFalse("closing a failed subscription releases its state",
                                        viewport.state().hasRetainer(viewport));
                                table.close();
                                return Promise.resolve(table);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    /**
     * A viewport created with an update interval and later moved without repeating it keeps that interval when it is
     * re-sent after a reconnect.
     */
    public void testMovedViewportKeepsItsUpdateInterval() {
        CuttingTransportFactory transport = new CuttingTransportFactory();
        ConnectOptions options = new ConnectOptions();
        options.transportFactory = transport;
        connect(tables, options)
                .then(session -> {
                    delayTestFinish(20_076);
                    return Promise.resolve(session);
                })
                .then(table("growingForward"))
                .then(table -> {
                    IdeConnection ide = lastIdeConnection;
                    ide.addEventListener(CoreClient.EVENT_DISCONNECT, e -> {
                    });
                    TableViewportSubscription viewport = table.setViewport(0, 4, null, 2500.0, null);
                    return assertUpdateReceived(table, 5, 5077)
                            .then(t -> {
                                assertEquals(2500, viewport.sentOptions().minUpdateIntervalMs());
                                // Move without repeating the interval, which the docs allow
                                table.setViewport(10, 14, null);
                                return this.<JsTable, ViewportData>waitForEventWhere(table, JsTable.EVENT_UPDATED,
                                        e -> e.getDetail().getOffset() == 10, 5078);
                            })
                            .then(t -> {
                                transport.cutAll();
                                return waitForEvent(ide, CoreClient.EVENT_RECONNECT, 5079).onInvoke(ide);
                            })
                            .then(ignore -> Promise.race(
                                    assertUpdateReceived(table, 5, 8080),
                                    delay(8000).then(late -> Promise.reject(
                                            "viewport did not resume after the transport was cut"))))
                            .then(ignore -> {
                                assertEquals("interval re-sent after the reconnect", 2500,
                                        viewport.sentOptions().minUpdateIntervalMs());
                                table.close();
                                return Promise.resolve(table);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    /**
     * A viewport moved while the connection is down, without repeating its update interval, comes back at the new rows
     * with the interval it was created with.
     */
    public void testViewportMovedWhileDisconnectedKeepsItsUpdateInterval() {
        CuttingTransportFactory transport = new CuttingTransportFactory();
        ConnectOptions options = new ConnectOptions();
        options.transportFactory = transport;
        connect(tables, options)
                .then(session -> {
                    delayTestFinish(20_081);
                    return Promise.resolve(session);
                })
                .then(table("growingForward"))
                .then(table -> {
                    IdeConnection ide = lastIdeConnection;
                    ide.addEventListener(CoreClient.EVENT_DISCONNECT, e -> {
                    });
                    TableViewportSubscription viewport = table.setViewport(0, 4, null, 2500.0, null);
                    return assertUpdateReceived(table, 5, 5082)
                            .then(t -> {
                                // The viewport reports the lost stream; from then until the reconnect it is waiting
                                Promise<TableViewportSubscription> down =
                                        this.<TableViewportSubscription, Object>waitForEvent(
                                                viewport, TableViewportSubscription.EVENT_DISCONNECT, e -> {
                                                }, 5083);
                                transport.cutAll();
                                return down;
                            })
                            .then(t -> {
                                // Move while down, without repeating the interval
                                table.setViewport(10, 14, null);
                                return waitForEvent(ide, CoreClient.EVENT_RECONNECT, 5084).onInvoke(ide);
                            })
                            .then(ignore -> Promise.race(
                                    this.<JsTable, ViewportData>waitForEventWhere(table, JsTable.EVENT_UPDATED,
                                            e -> e.getDetail().getOffset() == 10, 8085),
                                    delay(8000).then(late -> Promise.reject(
                                            "viewport did not resume at the moved rows after the transport was cut"))))
                            .then(ignore -> {
                                assertEquals("interval re-sent after the reconnect", 2500,
                                        viewport.sentOptions().minUpdateIntervalMs());
                                table.close();
                                return Promise.resolve(table);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    /**
     * A viewport moved after it was created comes back at the rows it had when the connection was lost.
     */
    public void testMovedViewportResumesWhereItWas() {
        CuttingTransportFactory transport = new CuttingTransportFactory();
        ConnectOptions options = new ConnectOptions();
        options.transportFactory = transport;
        connect(tables, options)
                .then(session -> {
                    delayTestFinish(20_049);
                    return Promise.resolve(session);
                })
                .then(table("growingForward"))
                .then(table -> {
                    IdeConnection ide = lastIdeConnection;
                    ide.addEventListener(CoreClient.EVENT_DISCONNECT, e -> {
                    });
                    table.setViewport(0, 4, null);
                    return assertUpdateReceived(table, 5, 5050)
                            .then(t -> {
                                table.setViewport(10, 14, null);
                                return this.<JsTable, ViewportData>waitForEventWhere(table, JsTable.EVENT_UPDATED,
                                        e -> e.getDetail().getOffset() == 10, 5051);
                            })
                            .then(t -> {
                                transport.cutAll();
                                return waitForEvent(ide, CoreClient.EVENT_RECONNECT, 5052).onInvoke(ide);
                            })
                            .then(ignore -> Promise.race(
                                    this.<JsTable, ViewportData>waitForEvent(table, JsTable.EVENT_UPDATED,
                                            e -> assertEquals("viewport resumed at a different offset", 10d,
                                                    e.getDetail().getOffset()),
                                            8053),
                                    delay(8000).then(late -> Promise.reject(
                                            "viewport did not resume after the transport was cut"))))
                            .then(ignore -> {
                                table.close();
                                return Promise.resolve(table);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    /**
     * A subscription whose own stream ends with a transport status while the connection is otherwise fine must be
     * re-established, not left waiting for a reconnect that never comes.
     */
    public void testViewportResumesAfterItsStreamEndsUnavailable() {
        CuttingTransportFactory transport = new CuttingTransportFactory();
        ConnectOptions options = new ConnectOptions();
        options.transportFactory = transport;
        connect(tables, options)
                .then(session -> {
                    delayTestFinish(20_054);
                    return Promise.resolve(session);
                })
                .then(table("ticking"))
                .then(table -> {
                    IdeConnection ide = lastIdeConnection;
                    ide.addEventListener(CoreClient.EVENT_DISCONNECT, e -> {
                    });
                    table.setViewport(0, 0, null);
                    int[] streamsBefore = {0};
                    return assertUpdateReceived(table, 1, 5055)
                            .then(t -> {
                                streamsBefore[0] = transport.openStreams();
                                // Only the viewport's stream ends, with UNAVAILABLE; every other stream stays up.
                                // The connection treats it as a lost connection and reconnects within the session
                                transport.failStreams("DoExchange", 14, "stream lost by test");
                                return Promise.race(
                                        waitForEvent(ide, CoreClient.EVENT_RECONNECT, 8056).onInvoke(ide)
                                                .then(reconnected -> assertUpdateReceived(table, 1, 8057)),
                                        delay(8000).then(late -> Promise.reject(
                                                "viewport did not resume after its stream ended with UNAVAILABLE")));
                            })
                            // Every long-lived stream was replaced, none added: the count settles back to what it was
                            .then(t -> Promise.race(
                                    waitFor(() -> transport.openStreams() == streamsBefore[0], 50, 3058, table),
                                    delay(3000).then(late -> Promise.reject(
                                            "streams leaked across an isolated reconnect: " + streamsBefore[0]
                                                    + " before, " + transport.openStreams() + " after"))))
                            .then(ignore -> {
                                table.close();
                                return Promise.resolve(table);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    private static void recordLifecycle(HasEventHandling target, String name, List<String> into) {
        target.addEventListener(JsTable.EVENT_DISCONNECT, e -> into.add(name + ":disconnect"));
        target.addEventListener(JsTable.EVENT_RECONNECT, e -> into.add(name + ":reconnect"));
        target.addEventListener(JsTable.EVENT_RECONNECTFAILED, e -> into.add(name + ":reconnectfailed"));
    }

    public void testViewportOnStaticTable() {
        connect(tables)
                .then(table("staticTable"))
                .then(table -> {
                    delayTestFinish(5000);

                    int size = (int) table.getSize();
                    int lastRow = size - 1;
                    table.setViewport(0, lastRow, null);
                    return assertUpdateReceived(table, size, 2500);
                })
                .then(table -> {
                    // table has 100 rows, go through each page of 25, make sure the offset and length is sane
                    table.setViewport(0, 24, null);
                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(0d, viewport.getOffset());
                        assertEquals(25, viewport.getRows().length);
                    }, 2100);
                })
                .then(table -> {
                    table.setViewport(25, 49, null);
                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(25d, viewport.getOffset());
                        assertEquals(25, viewport.getRows().length);
                    }, 2101);
                })
                .then(table -> {
                    table.setViewport(50, 74, null);
                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(50d, viewport.getOffset());
                        assertEquals(25, viewport.getRows().length);
                    }, 2102);
                })
                .then(table -> {
                    table.setViewport(75, 99, null);
                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(75d, viewport.getOffset());
                        assertEquals(25, viewport.getRows().length);
                    }, 2103);
                })
                .then(this::finish).catch_(this::report);
    }

    public void testChangePendingViewport() {
        connect(tables)
                .then(table("staticTable"))
                .then(table -> {
                    delayTestFinish(5001);

                    table.setViewport(0, 25, null);
                    assertEquals(100.0, table.getSize());
                    return Promise.resolve(table);
                })
                .then(table -> {
                    assertEquals(100.0, table.getSize());
                    table.setViewport(5, 30, null);
                    assertEquals(100.0, table.getSize());
                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(100.0, table.getSize());

                        assertEquals(5d, viewport.getOffset());
                        assertEquals(26, viewport.getRows().length);
                    }, 2500);
                })
                .then(table -> {
                    assertEquals(100.0, table.getSize());
                    table.close();
                    return null;
                })
                .then(this::finish).catch_(this::report);
    }

    // TODO: https://deephaven.atlassian.net/browse/DH-11196
    public void ignore_testViewportOnGrowingTable() {
        connect(tables)
                .then(table("growingForward"))
                .then(waitForTick(2200))
                .then(delayFinish(25_000))
                .then(table -> {
                    // set viewport to actual table size, check that all items are present
                    int size = (int) table.getSize();
                    int lastRow = size - 1;
                    table.setViewport(0, lastRow, null);
                    return assertUpdateReceived(table, size, 1500);
                })
                .then(waitForTick(2201))
                .then(table -> {
                    // set viewport size to be larger than range of items, check only size items are present
                    int size = (int) table.getSize();
                    table.setViewport(0, size, null);
                    return assertUpdateReceived(table, size, 1501);
                })
                .then(waitForTick(2202))
                .then(table -> {
                    table.setViewport(1, 2, null);
                    // start with the last visible item, showing more than one item, should only see one item at first,
                    // but we'll tick forward to see more
                    int size = (int) table.getSize();
                    int lastRow = size - 1;
                    table.setViewport(lastRow, lastRow + 99, null);
                    return assertUpdateReceived(table, 1, 1502);
                })
                .then(waitForTick(2203))
                .then(table -> {
                    // wait for the size to tick once, verify that the current viewport size reflects that
                    double size = table.getSize();
                    double lastRow = size - 1;
                    table.setViewport(size, lastRow + 9, null);
                    return waitFor(() -> table.getSize() == size + 1, 100, 3000, table)
                            .then(waitForEvent(table, JsTable.EVENT_SIZECHANGED, 2510))
                            .then(JsTable::getViewportData)
                            .then(viewportData -> {
                                assertEquals(2, viewportData.getRows().length);
                                // switch back to table for next promise
                                return Promise.resolve(table);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testViewportOnUpdatingTable() {
        connect(tables)
                .then(table("growingBackward"))
                .then(table -> {
                    delayTestFinish(4000);
                    // set up a viewport, and watch it show up, and tick once
                    table.setViewport(0, 9, null);
                    return assertUpdateReceived(table, viewportData -> {
                    }, 1004);
                })
                .then(table -> {
                    return assertUpdateReceived(table, viewportData -> {
                    }, 2000);
                })
                .then(this::finish).catch_(this::report);
    }

    public void testReverseViewportOnStaticTable() {
        connect(tables)
                .then(table("staticTable"))
                .then(table -> {
                    delayTestFinish(5000);
                    // the last ten rows
                    table.setViewport(0, 9, null, null, true);
                    return assertUpdateReceived(table, viewport -> assertViewportRows(viewport, table, 90, 10),
                            2104);
                })
                .then(table -> {
                    // extends past the first row, so only five rows remain
                    table.setViewport(95, 104, null, null, true);
                    return assertUpdateReceived(table, viewport -> assertViewportRows(viewport, table, 0, 5), 2105);
                })
                .then(table -> {
                    // and back to a forward viewport
                    table.setViewport(10, 19, null, null, false);
                    return assertUpdateReceived(table, viewport -> assertViewportRows(viewport, table, 10, 10),
                            2106);
                })
                .then(this::finish).catch_(this::report);
    }

    public void testReverseViewportOnUpdatingTable() {
        connect(tables)
                .then(table("growingForward"))
                .then(table -> {
                    delayTestFinish(6000);
                    table.setViewport(0, 4, null, null, true);
                    return assertUpdateReceived(table, viewport -> assertLastRows(viewport, table, 5), 2107);
                })
                .then(table -> {
                    // the table grows by a row each second, and the viewport follows its end
                    return assertUpdateReceived(table, viewport -> assertLastRows(viewport, table, 5), 2500);
                })
                .then(this::finish).catch_(this::report);
    }

    public void testReverseSnapshot() {
        connect(tables)
                .then(table("staticTable"))
                .then(table -> {
                    delayTestFinish(5000);
                    DataOptions.SnapshotOptions opts = new DataOptions.SnapshotOptions();
                    opts.columns = Js.cast(table.getColumns());
                    opts.rows = Js.uncheckedCast(JsRangeSet.ofRange(0, 9));
                    opts.isReverseViewport = true;
                    return table.createSnapshot(opts).then(data -> {
                        assertColumnValues(data, table.findColumn("I"), 90, 10);
                        return Promise.resolve(table);
                    });
                })
                .then(table -> {
                    DataOptions.SnapshotOptions opts = new DataOptions.SnapshotOptions();
                    opts.columns = Js.cast(table.getColumns());
                    opts.rows = Js.uncheckedCast(JsRangeSet.ofRange(95, 104));
                    opts.isReverseViewport = true;
                    return table.createSnapshot(opts).then(data -> {
                        assertColumnValues(data, table.findColumn("I"), 0, 5);
                        return Promise.resolve(table);
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testReverseViewportWithRangesOutsideTable() {
        connect(tables)
                .then(table("staticTable"))
                .then(table -> {
                    delayTestFinish(5000);
                    DataOptions.ViewportSubscriptionOptions opts = new DataOptions.ViewportSubscriptionOptions();
                    // the second range is entirely before the first row, so only the last five rows are shown
                    opts.rows = Js.uncheckedCast(JsRangeSet.ofRanges(new JsRangeSet[] {
                            JsRangeSet.ofRange(0, 4), JsRangeSet.ofRange(200, 204)}));
                    opts.columns = Js.cast(table.getColumns());
                    opts.isReverseViewport = true;
                    TableViewportSubscription subscription = table.createViewportSubscription(opts);
                    return assertUpdateReceived(subscription,
                            viewport -> assertViewportRows(viewport, table, 95, 5), 2108)
                            .then(sub -> {
                                sub.close();
                                return Promise.resolve(table);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testEmptySnapshotOfRefreshingTable() {
        connect(tables)
                .then(table("growingForward"))
                .then(table -> {
                    delayTestFinish(5000);
                    // no rows within the table, so nothing is sent
                    DataOptions.SnapshotOptions opts = new DataOptions.SnapshotOptions();
                    opts.columns = Js.cast(table.getColumns());
                    opts.rows = Js.uncheckedCast(JsRangeSet.ofRange(1_000_000, 1_000_009));
                    return table.createSnapshot(opts).then(data -> {
                        assertEquals(0, data.getRows().length);
                        return Promise.resolve(table);
                    });
                })
                .then(table -> {
                    DataOptions.SnapshotOptions opts = new DataOptions.SnapshotOptions();
                    opts.columns = Js.cast(table.getColumns());
                    opts.rows = Js.uncheckedCast(JsRangeSet.ofRange(1_000_000, 1_000_009));
                    opts.isReverseViewport = true;
                    return table.createSnapshot(opts).then(data -> {
                        assertEquals(0, data.getRows().length);
                        return Promise.resolve(table);
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testBlinkViewportPastFirstRow() {
        connect(tables)
                .then(table("blinkTable"))
                .then(table -> {
                    delayTestFinish(10_000);
                    Column timestamp = table.findColumn("Timestamp");
                    table.setViewport(10, 19, null);
                    // the first update after the subscription is empty; wait for one with a full viewport
                    return waitForEventWhere(table, JsTable.EVENT_UPDATED, (Event<ViewportData> e) -> {
                        ViewportData viewport = e.getDetail();
                        if (viewport.getRows().length == 0) {
                            return false;
                        }
                        assertEquals(10, viewport.getRows().length);
                        assertEquals(10d, viewport.getOffset());
                        for (int ii = 0; ii < 10; ii++) {
                            TableData.Row row = viewport.getRows().getAt(ii);
                            assertEquals(10L + ii, row.getIndex().getWrapped());
                            Any value = row.get(timestamp);
                            assertNotNull("row " + ii, value);
                            assertEquals(value, viewport.get(10L + ii).get(timestamp));
                            assertEquals(value, viewport.getData(ii, timestamp));
                        }
                        return true;
                    }, 8000);
                })
                .then(this::finish).catch_(this::report);
    }

    /**
     * Asserts that the viewport holds {@code count} rows from table position {@code first}, in a table whose column I
     * holds each row's position.
     */
    private static void assertViewportRows(ViewportData viewport, JsTable table, int first, int count) {
        Column column = table.findColumn("I");
        assertEquals((double) first, viewport.getOffset());
        assertColumnValues(viewport, column, first, count);
        for (int ii = 0; ii < count; ii++) {
            TableData.Row row = viewport.getRows().getAt(ii);
            assertEquals((long) first + ii, row.getIndex().getWrapped());
            assertEquals((double) first + ii, viewport.get((long) first + ii).get(column).asDouble());
            assertEquals((double) first + ii, viewport.getData(ii, column).asDouble());
        }
    }

    /**
     * Asserts that a reversed viewport holds the table's last {@code count} rows, where column I holds each row's
     * position.
     */
    private static void assertLastRows(ViewportData viewport, JsTable table, int count) {
        assertEquals(count, viewport.getRows().length);
        int first = (int) viewport.getOffset();
        assertEquals((double) table.getSize() - count, viewport.getOffset());
        assertViewportRows(viewport, table, first, count);
    }

    private static void assertColumnValues(TableData data, Column column, int first, int count) {
        assertEquals(count, data.getRows().length);
        for (int ii = 0; ii < count; ii++) {
            assertEquals((double) first + ii, data.getRows().getAt(ii).get(column).asDouble());
        }
    }

    private static <T> int indexOf(JsArray<T> array, T object) {
        return indexOf(array.asList().toArray(), object);
    }

    private static <T> int indexOf(Object[] array, T object) {
        for (int i = 0; i < array.length; i++) {
            Object t = array[i];
            if (Objects.equals(t, object)) {
                return i;
            }
        }

        return -1;
    }

    public void testViewportSubsetOfColumns() {
        connect(tables)
                .then(table("growingBackward"))
                .then(table -> {
                    delayTestFinish(8000);
                    table.setViewport(0, 0, Js.uncheckedCast(table.findColumns(new String[] {"I", "Timestamp"})));

                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(2, viewport.getColumns().length);
                        assertEquals(1, indexOf(viewport.getColumns(), table.findColumn("I")));
                        assertEquals(0, indexOf(viewport.getColumns(), table.findColumn("Timestamp")));

                        assertEquals(1, viewport.getRows().length);
                        TableData.Row row1 = viewport.getRows().getAt(0);
                        {
                            Any d1 = viewport.getData(0, table.findColumn("I"));
                            Any d2 = row1.get(table.findColumn("I"));
                            Any d3 = table.findColumn("I").get(row1);
                            assertNotNull(d1);
                            assertEquals("number", Js.typeof(d1));
                            assertEquals(d1, d2);
                            assertEquals(d2, d3);
                            Format f1 = row1.getFormat(table.findColumn("I"));
                            Format f2 = table.findColumn("I").getFormat(row1);
                            Format f3 = viewport.getFormat(0, table.findColumn("I"));
                            assertNotNull(f1);
                            assertEquals(f1, f2);
                            assertEquals(f2, f3);

                            assertNotNull(f1.getBackgroundColor());
                            assertNotNull(f1.getColor());
                            assertEquals("0.00%", f1.getFormatString());
                        }

                        {
                            Any d1 = viewport.getData(0, table.findColumn("Timestamp"));
                            Any d2 = row1.get(table.findColumn("Timestamp"));
                            Any d3 = table.findColumn("Timestamp").get(row1);
                            assertNotNull(d1);
                            assertTrue(d1 instanceof DateWrapper);
                            assertEquals(d1, d2);
                            assertEquals(d2, d3);
                            Format f1 = row1.getFormat(table.findColumn("Timestamp"));
                            Format f2 = table.findColumn("Timestamp").getFormat(row1);
                            Format f3 = viewport.getFormat(0, table.findColumn("Timestamp"));
                            assertNotNull(f1);
                            assertEquals(f1, f2);
                            assertEquals(f2, f3);

                            assertNull(f1.getBackgroundColor());
                            assertNull(f1.getColor());
                            assertEquals("yyyy_MM_dd", f1.getFormatString());
                        }


                        assertThrowsException(() -> row1.get(table.findColumn("J")));
                        assertThrowsException(() -> row1.get(table.findColumn("K")));
                    }, 2501);
                })
                .then(table -> {
                    // don't change viewport, test the same thing again, make sure deltas behave too
                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(2, viewport.getColumns().length);
                        assertEquals(1, indexOf(viewport.getColumns(), table.findColumn("I")));
                        assertEquals(0, indexOf(viewport.getColumns(), table.findColumn("Timestamp")));

                        assertEquals(1, viewport.getRows().length);
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("I")));
                        assertThrowsException(() -> viewport.getRows().getAt(0).get(table.findColumn("J")));
                        assertThrowsException(() -> viewport.getRows().getAt(0).get(table.findColumn("K")));

                    }, 2000);
                })
                .then(table -> {
                    table.setViewport(0, 0, Js.uncheckedCast(new Column[] {table.findColumn("J")}));

                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(1, viewport.getColumns().length);
                        assertEquals(0, indexOf(viewport.getColumns(), table.findColumn("J")));

                        assertEquals(1, viewport.getRows().length);
                        assertThrowsException(() -> viewport.getRows().getAt(0).get(table.findColumn("I")));
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("J")));
                        assertThrowsException(() -> viewport.getRows().getAt(0).get(table.findColumn("K")));

                    }, 2502);
                })
                .then(table -> {
                    table.setViewport(0, 0, Js.uncheckedCast(new Column[] {table.findColumn("K")}));

                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(1, viewport.getColumns().length);
                        assertEquals(0, indexOf(viewport.getColumns(), table.findColumn("K")));

                        assertEquals(1, viewport.getRows().length);
                        assertThrowsException(() -> viewport.getRows().getAt(0).get(table.findColumn("I")));
                        assertThrowsException(() -> viewport.getRows().getAt(0).get(table.findColumn("J")));
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("K")));

                    }, 2503);
                })
                .then(table -> {
                    table.setViewport(0, 0, Js.uncheckedCast(new Column[] {
                            table.findColumn("J"),
                            table.findColumn("K")
                    }));

                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(2, viewport.getColumns().length);
                        assertEquals(0, indexOf(viewport.getColumns(), table.findColumn("J")));
                        assertEquals(1, indexOf(viewport.getColumns(), table.findColumn("K")));

                        assertEquals(1, viewport.getRows().length);
                        assertThrowsException(() -> viewport.getRows().getAt(0).get(table.findColumn("I")));
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("J")));
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("K")));

                    }, 2504);
                })
                .then(table -> {
                    table.setViewport(0, 0, Js.uncheckedCast(new Column[] {
                            table.findColumn("J"),
                            table.findColumn("Timestamp"),
                            table.findColumn("I"),
                            table.findColumn("K")
                    }));

                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(4, viewport.getColumns().length);
                        assertEquals(0, indexOf(viewport.getColumns(), table.findColumn("Timestamp")));
                        assertEquals(1, indexOf(viewport.getColumns(), table.findColumn("I")));
                        assertEquals(2, indexOf(viewport.getColumns(), table.findColumn("J")));
                        assertEquals(3, indexOf(viewport.getColumns(), table.findColumn("K")));

                        assertEquals(1, viewport.getRows().length);
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("Timestamp")));
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("I")));
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("J")));
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("K")));

                    }, 2505);
                })
                .then(table -> {
                    table.setViewport(0, 0, null);

                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(4, viewport.getColumns().length);
                        assertEquals(0, indexOf(viewport.getColumns(), table.findColumn("Timestamp")));
                        assertEquals(1, indexOf(viewport.getColumns(), table.findColumn("I")));
                        assertEquals(2, indexOf(viewport.getColumns(), table.findColumn("J")));
                        assertEquals(3, indexOf(viewport.getColumns(), table.findColumn("K")));

                        assertEquals(1, viewport.getRows().length);
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("Timestamp")));
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("I")));
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("J")));
                        assertNotNull(viewport.getRows().getAt(0).get(table.findColumn("K")));

                    }, 2506);
                })
                .then(this::finish).catch_(this::report);
    }

    // TODO: https://deephaven.atlassian.net/browse/DH-11196
    public void ignore_testEmptyTableWithViewport() {
        // confirm that when the viewport is set on an empty table that we get exactly one update event
        connect(tables)
                .then(table("staticTable"))
                .then(table -> {
                    delayTestFinish(10000);
                    console.log("size", table.getSize());
                    // change the filter, set a viewport, assert that sizechanged and update both happen once
                    table.applyFilter(new FilterCondition[] {
                            FilterValue.ofBoolean(false).isTrue()
                    });
                    table.setViewport(0, 100, null);
                    return Promise.all(new IThenable<?>[] {
                            // when IDS-2113 is fixed, restore this stronger assertion
                            // assertEventFiresOnce(table, JsTable.EVENT_UPDATED, 1000)
                            waitForEvent(table, JsTable.EVENT_UPDATED, ignore -> {
                            }, 2011),
                            assertEventFiresOnce(table, JsTable.EVENT_SIZECHANGED, 2005, 1005)
                    }).then(ignore -> Promise.resolve(table));
                })
                .then(table -> {
                    // reset the filter, wait for back to normal
                    table.applyFilter(new FilterCondition[0]);
                    table.setViewport(0, 100, null);
                    return assertUpdateReceived(table, ignore -> {
                    }, 1006);
                })
                .then(table -> {
                    // change the filter, don't set a viewport, assert only size changes
                    table.applyFilter(new FilterCondition[] {
                            FilterValue.ofBoolean(false).isTrue()
                    });
                    return assertEventFiresOnce(table, JsTable.EVENT_SIZECHANGED, 2007, 1007);
                })
                .then(table -> {
                    // set a viewport, assert that update fires and no size change
                    table.setViewport(0, 100, null);
                    // when IDS-2113 is fixed, restore this stronger assertion
                    // return assertEventFiresOnce(table, JsTable.EVENT_UPDATED, 1000);
                    return waitForEvent(table, JsTable.EVENT_UPDATED, ignore -> {
                    }, 2012);
                })
                .then(this::finish).catch_(this::report);
    }

    public void testViewportOutOfRangeOfTable() {
        // confirm that when the viewport is set beyond the range of the table that we get exactly one update event
        connect(tables)
                .then(table("staticTable"))
                .then(table -> {
                    table.setViewport(100, 104, null);

                    return Promise.all(new IThenable<?>[] {
                            // when IDS-2113 is fixed, restore this stronger assertion
                            // assertEventFiresOnce(table, JsTable.EVENT_UPDATED, 1000)
                            waitForEvent(table, JsTable.EVENT_UPDATED, ignore -> {
                            }, 2013)
                    }).then(ignore -> Promise.resolve(table));
                })
                .then(this::finish).catch_(this::report);

    }

    public void testRapidChangingViewport() {
        connect(tables)
                .then(table("staticTable"))
                .then(table -> {
                    delayTestFinish(5000);
                    // test running both synchronously
                    table.setViewport(0, 10, null);
                    table.setViewport(5, 14, null);
                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(5d, viewport.getOffset());
                        assertEquals(10, (int) viewport.getRows().length);
                    }, 1008);
                })
                .then(table -> {
                    // test changing the viewport over a microtask (anyone in the web api getting clever with batching?)
                    table.setViewport(0, 10, null);
                    return Promise.resolve((Object) null).then(ignore -> Promise.resolve(table));
                })
                .then(table -> {
                    table.setViewport(6, 14, null);
                    return assertUpdateReceived(table, viewport -> {
                        assertEquals(6d, viewport.getOffset());
                        assertEquals(9, viewport.getRows().length);
                    }, 1009);
                })
                .then(table -> {
                    table.setViewport(0, 10, null);
                    return Promise.resolve(table);
                })
                // test again over a 4ms delay, minimum task delay
                .then(waitFor(4))
                .then(table -> {
                    table.setViewport(7, 17, null);
                    return assertUpdateReceived(table, ignored -> {
                    }, 1010)
                            .then(t -> {
                                t.getViewportData().then(vp -> {
                                    assertEquals(7d, vp.getOffset());
                                    assertEquals(11, (int) vp.getRows().length);
                                    return Promise.resolve(vp);
                                });
                                return Promise.resolve(t);
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testViewportWithNoInitialItems() {
        // The bug exposed by this case is that a snapshot might start initially empty, but then get
        // a delta to make it non-empty. This test goes further, and waits until it is empty again,
        // and then cycles back to non-empty once more to make sure all the transitions are tested
        connect(tables)
                .then(table("blinkOne"))
                .then(table -> {
                    delayTestFinish(20_000);

                    // first run, assume all columns
                    return helperForViewportWithNoInitialItems(table, null, table.getColumns());
                }).then(table -> {
                    // second, specify only one column to ensure that it is respected
                    Column i = table.findColumn("I");
                    return helperForViewportWithNoInitialItems(table, new Column[] {i}, new JsArray<>(i));
                })
                .then(this::finish).catch_(this::report);
    }

    public void testSnapshotFromViewport() {
        connect(tables)
                .then(table("big"))
                .<Object>then(table -> {
                    delayTestFinish(20_001);

                    Column[] all = Js.uncheckedCast(table.getColumns());
                    // This table is static and non-flat, to make sure our calls will make sense to get data.
                    // Subscribe to a viewport, and grab some rows in a snapshot
                    TableViewportSubscription tableViewportSubscription = table.setViewport(100, 109);

                    List<Supplier<Promise<Object>>> tests = new ArrayList<>();
                    // Data within the viewport
                    JsRangeSet r = JsRangeSet.ofRange(101, 108);
                    tests.add(() -> tableViewportSubscription.snapshot(r, all)
                            .then(snapshot -> checkSnapshot(snapshot, r.getRange().size())));

                    // Each row within the viewport
                    tests.addAll(
                            IntStream.range(100, 110)
                                    .<Supplier<Promise<Object>>>mapToObj(row -> () -> tableViewportSubscription
                                            .snapshot(JsRangeSet.ofRange(row, row), all)
                                            .then(data -> checkSnapshot(data, 1)))
                                    .collect(Collectors.toList()));

                    // Data overlapping the viewport
                    JsRangeSet r1 = JsRangeSet.ofRange(0, 120);
                    tests.add(() -> tableViewportSubscription.snapshot(r1, all)
                            .then(snapshot -> checkSnapshot(snapshot, r1.getRange().size())));

                    // Empty snapshot
                    tests.add(() -> tableViewportSubscription.snapshot(JsRangeSet.ofItems(new double[0]), all)
                            .then(snapshot -> checkSnapshot(snapshot, 0)));


                    // Run the tests serially
                    return tests.stream().reduce((p1, p2) -> () -> p1.get().then(result -> p2.get())).get().get();
                })
                .then(this::finish).catch_(this::report);
    }

    private Promise<Object> checkSnapshot(TableData data, long expectedSize) {
        Column intCol = data.getColumns().at(0);
        Column strCol = data.getColumns().at(1);
        assertEquals(expectedSize, data.getRows().length);
        for (int i = 0; i < data.getRows().length; i++) {
            Any intVal = data.getData(i, intCol);
            assertNotNull(intVal);
            Any strVal = data.getData(i, strCol);
            assertNotNull(strVal);
            assertEquals(intVal.toString(), strVal.asString());
        }
        return Promise.resolve(data);
    }

    private IThenable<JsTable> helperForViewportWithNoInitialItems(JsTable t, Column[] requestColumns,
            JsArray<Column> expectedColumns) {
        // wait until zero rows are present, so we can set the viewport and get a zero-row "snapshot"
        return waitFor(() -> t.getSize() == 0, 100, 2000, t)
                .then(table -> {
                    // set up the viewport to only watch for the first row, then wait until zero rows
                    table.setViewport(0, 0, Js.uncheckedCast(requestColumns));

                    // viewport should come back quickly showing no data, and all columns
                    return assertUpdateReceived(table, emptyViewport -> {
                        assertEquals(0, emptyViewport.getRows().length);
                        assertEquals(expectedColumns.length, emptyViewport.getColumns().length);
                    }, 1501);
                })
                .then(table -> {
                    // wait for the next tick, where we get the "first" row added, confirm that the viewport
                    // data is sane
                    return waitForEventWhere(table, "updated", (Event<ViewportData> e) -> {
                        ViewportData viewport = e.getDetail();
                        if (viewport.getRows().length != 1) {
                            return false; // wrong data, wait for another event
                        }
                        assertEquals(expectedColumns.length, viewport.getColumns().length);
                        for (int i = 0; i < viewport.getColumns().length; i++) {
                            final Column c = viewport.getColumns().getAt(i);
                            assertNotNull(viewport.getRows().getAt(0).get(c));
                        }
                        return true;
                    }, 2508);
                })
                .then(table -> {
                    // again wait for the table to go back to zero items, make sure it makes sense
                    return waitForEventWhere(table, "updated", (Event<ViewportData> e) -> {
                        ViewportData emptyViewport = e.getDetail();
                        if (emptyViewport.getRows().length != 0) {
                            return false; // wrong data, wait for another event
                        }
                        assertEquals(expectedColumns.length, emptyViewport.getColumns().length);
                        return true;
                    }, 2503);
                })
                .then(table -> {
                    // one more tick later, we'll see the item back again
                    return waitForEventWhere(table, "updated", (Event<ViewportData> e) -> {
                        ViewportData viewport = e.getDetail();
                        if (viewport.getRows().length != 1) {
                            return false; // wrong data, wait for another event
                        }
                        assertEquals(expectedColumns.length, viewport.getColumns().length);
                        for (int i = 0; i < viewport.getColumns().length; i++) {
                            final Column c = viewport.getColumns().getAt(i);
                            assertNotNull(viewport.getRows().getAt(0).get(c));
                        }
                        return true;
                    }, 2511);
                });
    }

    /**
     * Waits up to {@code firstEventTimeoutInMilliseconds} for the event to fire, then resolves if it does not fire
     * again within the following {@code quietPeriodInMilliseconds}.
     */
    private <T extends HasEventHandling> Promise<T> assertEventFiresOnce(T eventSource, String eventName,
            int firstEventTimeoutInMilliseconds, int quietPeriodInMilliseconds) {
        return new Promise<>((resolve, reject) -> {
            int[] runCount = {0};
            RemoverFn[] unsub = new RemoverFn[1];
            console.log("adding " + eventName + " listener " + eventSource);
            // apparent compiler bug, review in gwt 2.9
            unsub[0] = Js.<HasEventHandling>uncheckedCast(eventSource)
                    .addEventListener(eventName, e -> {
                        runCount[0]++;
                        console.log(eventName + " event observed " + eventSource + ", #" + runCount[0]);
                        if (runCount[0] == 1) {
                            DomGlobal.setTimeout(p0 -> {
                                unsub[0].remove();
                                if (runCount[0] == 1) {
                                    resolve.onInvoke(eventSource);
                                } else {
                                    reject.onInvoke("Event " + eventName + " fired " + runCount[0] + " times");
                                }
                            }, quietPeriodInMilliseconds);
                        } else {
                            reject.onInvoke("Event " + eventName + " fired " + runCount[0] + " times");
                        }
                    });
            DomGlobal.setTimeout(p0 -> {
                if (runCount[0] == 0) {
                    unsub[0].remove();
                    reject.onInvoke("Event " + eventName + " did not fire within "
                            + firstEventTimeoutInMilliseconds + "ms");
                }
            }, firstEventTimeoutInMilliseconds * TIMEOUT_SCALE);
        });
    }

    private void assertThrowsException(Runnable r) {
        try {
            r.run();
            fail("Expected exception");
        } catch (Exception ignore) {
            // expected
        }
    }

    public void testSnapshotWithFormatting() {
        connect(tables)
                .then(table("small"))
                .then(t -> {
                    delayTestFinish(20_876 * TIMEOUT_SCALE);
                    // Add a timestamp column, and format the number/timestamp, style the row and cells
                    t.applyCustomColumns(JsArray.of(
                            JsTable.CustomColumnArgUnionType
                                    .of("Timestamp=epochNanosToInstant((i + 1740000000) * 1_000_000_000)"),
                            JsTable.CustomColumnArgUnionType
                                    .of(new CustomColumn("I", CustomColumn.TYPE_FORMAT_COLOR, "background(GREEN)",
                                            new CustomColumnOptions())),
                            JsTable.CustomColumnArgUnionType
                                    .of(new CustomColumn("Str", CustomColumn.TYPE_FORMAT_NUMBER, "`$###,##0.00`",
                                            null)),
                            JsTable.CustomColumnArgUnionType.of(new CustomColumn("Timestamp",
                                    CustomColumn.TYPE_FORMAT_DATE, "`HH-mm-ss-SSSSSSSSS`",
                                    null))));
                    // Wait for this to resolve, part of DH-18634 is that already running tables behave differently
                    return assertEventFiresOnce(t, JsTable.EVENT_CUSTOMCOLUMNSCHANGED, 10_025, 2025).then(table -> {
                        Column iColumn = table.findColumn("I");
                        Column strColumn = table.findColumn("Str");
                        Column timestampColumn = table.findColumn("Timestamp");

                        JsConsumer<TableData> check = data -> {
                            assertEquals(10, data.getRows().length);
                            TableData.Row row = data.getRows().getAt(0);

                            Format iFormat = row.getFormat(iColumn);
                            assertNotNull(iFormat);
                            assertEquals("#008000", iFormat.getBackgroundColor());
                            assertEquals(iFormat, iColumn.getFormat(row));
                            assertEquals(iFormat, data.getFormat(0, iColumn));

                            Format strFormat = row.getFormat(strColumn);
                            assertNotNull(strFormat);
                            assertEquals("$###,##0.00", strFormat.getFormatString());
                            assertNull(strFormat.getBackgroundColor());
                            assertEquals(strFormat, strColumn.getFormat(row));
                            assertEquals(strFormat, data.getFormat(0, strColumn));

                            Format timestampFormat = row.getFormat(timestampColumn);
                            assertNotNull(timestampFormat);
                            assertEquals("HH-mm-ss-SSSSSSSSS", timestampFormat.getFormatString());
                            assertNull(timestampFormat.getBackgroundColor());
                            assertEquals(timestampFormat, timestampColumn.getFormat(row));
                            assertEquals(timestampFormat, data.getFormat(0, timestampColumn));
                        };

                        return Promise.resolve((Object) null).then(ignore -> {
                            TableViewportSubscription subscription = table.setViewport(0, 9, null);

                            Promise<JsTable> viewportCheck = assertUpdateReceived(table, check::apply, 2507);
                            Promise<Void> snapshotCheck =
                                    subscription.snapshot(JsRangeSet.ofRange(0, 9), Js.cast(table.getColumns()))
                                            .then(data -> {
                                                check.apply(data);
                                                return null;
                                            });
                            return Promise.all(viewportCheck, snapshotCheck);
                        }).then(ignore -> {
                            table.applySort(new Sort[] {iColumn.sort().asc()});
                            TableViewportSubscription subscription = table.setViewport(0, 9, null);

                            Promise<JsTable> viewportCheck = assertUpdateReceived(table, check::apply, 2509);
                            Promise<Void> snapshotCheck =
                                    subscription.snapshot(JsRangeSet.ofRange(0, 9), Js.cast(table.getColumns()))
                                            .then(data -> {
                                                check.apply(data);
                                                return null;
                                            });
                            return Promise.all(viewportCheck, snapshotCheck);
                        }).then(ignore -> Promise.resolve(table));
                    });
                })
                .then(t -> {
                    delayTestFinish(20_877 * TIMEOUT_SCALE);
                    // Repeat, this time also with a row style
                    t.applyCustomColumns(JsArray.of(
                            JsTable.CustomColumnArgUnionType
                                    .of("Timestamp=epochNanosToInstant((i + 1740000000) * 1_000_000_000)"),
                            JsTable.CustomColumnArgUnionType
                                    .of(new CustomColumn("I", CustomColumn.TYPE_FORMAT_COLOR, "background(GREEN)",
                                            new CustomColumnOptions())),
                            JsTable.CustomColumnArgUnionType
                                    .of(new CustomColumn("Str", CustomColumn.TYPE_FORMAT_NUMBER, "`$###,##0.00`",
                                            new CustomColumnOptions())),
                            JsTable.CustomColumnArgUnionType.of(new CustomColumn("Timestamp",
                                    CustomColumn.TYPE_FORMAT_DATE, "`HH-mm-ss-SSSSSSSSS`",
                                    new CustomColumnOptions())),
                            JsTable.CustomColumnArgUnionType.of(
                                    Column.formatRowColor("background(RED)", new CustomColumnOptions()))));
                    // Wait for this to resolve, part of DH-18634 is that already running tables behave differently
                    return assertEventFiresOnce(t, JsTable.EVENT_CUSTOMCOLUMNSCHANGED, 10_027, 2027).then(table -> {
                        Column iColumn = table.findColumn("I");
                        Column strColumn = table.findColumn("Str");
                        Column timestampColumn = table.findColumn("Timestamp");

                        JsConsumer<TableData> check = data -> {
                            assertEquals(10, data.getRows().length);
                            TableData.Row row = data.getRows().getAt(0);

                            Format iFormat = row.getFormat(iColumn);
                            assertNotNull(iFormat);
                            assertEquals("#008000", iFormat.getBackgroundColor());
                            assertEquals(iFormat, iColumn.getFormat(row));
                            assertEquals(iFormat, data.getFormat(0, iColumn));

                            Format strFormat = row.getFormat(strColumn);
                            assertNotNull(strFormat);
                            assertEquals("$###,##0.00", strFormat.getFormatString());
                            assertEquals("#ff0000", strFormat.getBackgroundColor());
                            assertEquals(strFormat, strColumn.getFormat(row));
                            assertEquals(strFormat, data.getFormat(0, strColumn));

                            Format timestampFormat = row.getFormat(timestampColumn);
                            assertNotNull(timestampFormat);
                            assertEquals("HH-mm-ss-SSSSSSSSS", timestampFormat.getFormatString());
                            assertEquals("#ff0000", timestampFormat.getBackgroundColor());
                            assertEquals(timestampFormat, timestampColumn.getFormat(row));
                            assertEquals(timestampFormat, data.getFormat(0, timestampColumn));
                        };

                        return Promise.resolve((Object) null).then(ignore -> {
                            TableViewportSubscription subscription = table.setViewport(0, 9, null);

                            Promise<JsTable> viewportCheck = assertUpdateReceived(table, check::apply, 2512);
                            Promise<Void> snapshotCheck =
                                    subscription.snapshot(JsRangeSet.ofRange(0, 9), Js.cast(table.getColumns()))
                                            .then(data -> {
                                                check.apply(data);
                                                return null;
                                            });
                            return Promise.all(viewportCheck, snapshotCheck);
                        }).then(ignore -> {
                            table.applySort(new Sort[] {iColumn.sort().asc()});
                            TableViewportSubscription subscription = table.setViewport(0, 9, null);

                            Promise<JsTable> viewportCheck = assertUpdateReceived(table, check::apply, 2513);
                            Promise<Void> snapshotCheck =
                                    subscription.snapshot(JsRangeSet.ofRange(0, 9), Js.cast(table.getColumns()))
                                            .then(data -> {
                                                check.apply(data);
                                                return null;
                                            });
                            return Promise.all(viewportCheck, snapshotCheck);
                        }).then(ignore -> Promise.resolve(table));
                    });
                })
                .then(t -> {
                    delayTestFinish(20_878 * TIMEOUT_SCALE);
                    // Repeat, once more with a row style but no column style
                    t.applyCustomColumns(JsArray.of(
                            JsTable.CustomColumnArgUnionType
                                    .of("Timestamp=epochNanosToInstant((i + 1740000000) * 1_000_000_000)"),
                            JsTable.CustomColumnArgUnionType
                                    .of(new CustomColumn("Str", CustomColumn.TYPE_FORMAT_NUMBER, "`$###,##0.00`",
                                            new CustomColumnOptions())),
                            JsTable.CustomColumnArgUnionType.of(new CustomColumn("Timestamp",
                                    CustomColumn.TYPE_FORMAT_DATE, "`HH-mm-ss-SSSSSSSSS`",
                                    new CustomColumnOptions())),
                            JsTable.CustomColumnArgUnionType.of(
                                    Column.formatRowColor("background(RED)", new CustomColumnOptions()))));
                    // Wait for this to resolve, part of DH-18634 is that already running tables behave differently
                    return assertEventFiresOnce(t, JsTable.EVENT_CUSTOMCOLUMNSCHANGED, 10_028, 2028).then(table -> {
                        Column iColumn = table.findColumn("I");
                        Column strColumn = table.findColumn("Str");
                        Column timestampColumn = table.findColumn("Timestamp");

                        JsConsumer<TableData> check = data -> {
                            assertEquals(10, data.getRows().length);
                            TableData.Row row = data.getRows().getAt(0);

                            Format iFormat = row.getFormat(iColumn);
                            assertNotNull(iFormat);
                            assertEquals("#ff0000", iFormat.getBackgroundColor());
                            assertEquals(iFormat, iColumn.getFormat(row));
                            assertEquals(iFormat, data.getFormat(0, iColumn));

                            Format strFormat = row.getFormat(strColumn);
                            assertNotNull(strFormat);
                            assertEquals("$###,##0.00", strFormat.getFormatString());
                            assertEquals("#ff0000", strFormat.getBackgroundColor());
                            assertEquals(strFormat, strColumn.getFormat(row));
                            assertEquals(strFormat, data.getFormat(0, strColumn));

                            Format timestampFormat = row.getFormat(timestampColumn);
                            assertNotNull(timestampFormat);
                            assertEquals("HH-mm-ss-SSSSSSSSS", timestampFormat.getFormatString());
                            assertEquals("#ff0000", timestampFormat.getBackgroundColor());
                            assertEquals(timestampFormat, timestampColumn.getFormat(row));
                            assertEquals(timestampFormat, data.getFormat(0, timestampColumn));
                        };

                        return Promise.resolve((Object) null).then(ignore -> {
                            TableViewportSubscription subscription = table.setViewport(0, 9, null);

                            Promise<JsTable> viewportCheck = assertUpdateReceived(table, check::apply, 2514);
                            Promise<Void> snapshotCheck =
                                    subscription.snapshot(JsRangeSet.ofRange(0, 9), Js.cast(table.getColumns()))
                                            .then(data -> {
                                                check.apply(data);
                                                return null;
                                            });
                            return Promise.all(viewportCheck, snapshotCheck);
                        }).then(ignore -> {
                            table.applySort(new Sort[] {iColumn.sort().asc()});
                            TableViewportSubscription subscription = table.setViewport(0, 9, null);

                            Promise<JsTable> viewportCheck = assertUpdateReceived(table, check::apply, 2515);
                            Promise<Void> snapshotCheck =
                                    subscription.snapshot(JsRangeSet.ofRange(0, 9), Js.cast(table.getColumns()))
                                            .then(data -> {
                                                check.apply(data);
                                                return null;
                                            });
                            return Promise.all(viewportCheck, snapshotCheck);
                        }).then(ignore -> Promise.resolve(table));
                    });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testArrayPreviewLength() {
        connect(tables)
                .then(table("arrays"))
                .then(t -> {
                    delayTestFinish(8412);

                    Column iColumn = t.findColumn("I");
                    Column strColumn = t.findColumn("Str");
                    Column jColumn = t.findColumn("J");

                    DataOptions.SnapshotOptions snapshotOptions = new DataOptions.SnapshotOptions();
                    snapshotOptions.columns = Js.cast(t.getColumns());
                    snapshotOptions.rows = Js.uncheckedCast(JsRangeSet.ofRange(0, 1));
                    snapshotOptions.previewOptions = new DataOptions.PreviewOptions();
                    snapshotOptions.previewOptions.array = 3.;
                    Promise<?> snapshotTest = t.createSnapshot(snapshotOptions).then(snapshot -> {
                        assertEquals(2, snapshot.getRows().length);
                        assertTrue(JsArray.isArray(snapshot.get(0).get(iColumn)));
                        assertTrue(JsArray.isArray(snapshot.get(0).get(strColumn)));
                        assertTrue(JsArray.isArray(snapshot.get(0).get(jColumn)));

                        assertEquals(4, snapshot.get(0).get(iColumn).asArrayLike().getLength());
                        assertEquals(4, snapshot.get(0).get(strColumn).asArrayLike().getLength());
                        assertEquals(4, snapshot.get(0).get(jColumn).asArrayLike().getLength());

                        assertEquals(Arrays.asList("0", "4", "8", "12"),
                                snapshot.get(0).get(strColumn).asArrayLike().asList());
                        assertEquals(Arrays.asList(0.0, 4.0, 8.0, 12.0),
                                snapshot.get(0).get(iColumn).asArrayLike().asList());
                        assertEquals(Arrays.asList(0.0, 4.0, 8.0, 12.0),
                                snapshot.get(0).get(jColumn).asArrayLike().asList());
                        return null;
                    }).then(ignore -> {
                        snapshotOptions.previewOptions.array = 300.;
                        return t.createSnapshot(snapshotOptions);
                    }).then(snapshot -> {
                        assertEquals(2, snapshot.getRows().length);
                        assertTrue(JsArray.isArray(snapshot.get(0).get(iColumn)));
                        assertTrue(JsArray.isArray(snapshot.get(0).get(strColumn)));
                        assertTrue(JsArray.isArray(snapshot.get(0).get(jColumn)));

                        assertEquals(50, snapshot.get(0).get(iColumn).asArrayLike().getLength());
                        assertEquals(50, snapshot.get(0).get(strColumn).asArrayLike().getLength());
                        assertEquals(50, snapshot.get(0).get(jColumn).asArrayLike().getLength());
                        return null;
                    });
                    DataOptions.SubscriptionOptions subscriptionOptions = new DataOptions.SubscriptionOptions();
                    subscriptionOptions.columns = Js.cast(t.getColumns());
                    subscriptionOptions.previewOptions = new DataOptions.PreviewOptions();
                    subscriptionOptions.previewOptions.array = 3.;
                    TableSubscription subscription1 = t.createSubscription(subscriptionOptions);
                    Promise<?> subPromise = assertUpdateReceived(subscription1, data -> {
                        assertEquals(2, data.getRows().length);
                        assertTrue(JsArray.isArray(data.get(0).get(iColumn)));
                        assertTrue(JsArray.isArray(data.get(0).get(strColumn)));
                        assertTrue(JsArray.isArray(data.get(0).get(jColumn)));

                        assertEquals(4, data.get(0).get(iColumn).asArrayLike().getLength());
                        assertEquals(4, data.get(0).get(strColumn).asArrayLike().getLength());
                        assertEquals(4, data.get(0).get(jColumn).asArrayLike().getLength());

                        assertEquals(Arrays.asList("0", "4", "8", "12"),
                                data.get(0).get(strColumn).asArrayLike().asList());
                        assertEquals(Arrays.asList(0.0, 4.0, 8.0, 12.0),
                                data.get(0).get(iColumn).asArrayLike().asList());
                        assertEquals(Arrays.asList(0.0, 4.0, 8.0, 12.0),
                                data.get(0).get(jColumn).asArrayLike().asList());
                    }, 1234).then(ignore -> {
                        subscriptionOptions.previewOptions.array = 300.;
                        TableSubscription subscription2 = t.createSubscription(subscriptionOptions);
                        return assertUpdateReceived(subscription2, data -> {
                            assertEquals(2, data.getRows().length);
                            assertTrue(JsArray.isArray(data.get(0).get(iColumn)));
                            assertTrue(JsArray.isArray(data.get(0).get(strColumn)));
                            assertTrue(JsArray.isArray(data.get(0).get(jColumn)));

                            assertEquals(50, data.get(0).get(iColumn).asArrayLike().getLength());
                            assertEquals(50, data.get(0).get(strColumn).asArrayLike().getLength());
                            assertEquals(50, data.get(0).get(jColumn).asArrayLike().getLength());
                        }, 1235);
                    });

                    DataOptions.ViewportSubscriptionOptions viewportSubOptions =
                            new DataOptions.ViewportSubscriptionOptions();
                    viewportSubOptions.columns = Js.cast(t.getColumns());
                    viewportSubOptions.rows = Js.uncheckedCast(JsRangeSet.ofRange(0, 1));
                    viewportSubOptions.previewOptions = new DataOptions.PreviewOptions();
                    viewportSubOptions.previewOptions.array = 3.;
                    TableViewportSubscription subscription3 = t.createViewportSubscription(viewportSubOptions);
                    Promise<?> viewportSubPromise = assertUpdateReceived(subscription3, data -> {
                        assertEquals(2, data.getRows().length);
                        assertTrue(JsArray.isArray(data.get(0).get(iColumn)));
                        assertTrue(JsArray.isArray(data.get(0).get(strColumn)));
                        assertTrue(JsArray.isArray(data.get(0).get(jColumn)));

                        assertEquals(4, data.get(0).get(iColumn).asArrayLike().getLength());
                        assertEquals(4, data.get(0).get(strColumn).asArrayLike().getLength());
                        assertEquals(4, data.get(0).get(jColumn).asArrayLike().getLength());

                        assertEquals(Arrays.asList("0", "4", "8", "12"),
                                data.get(0).get(strColumn).asArrayLike().asList());
                        assertEquals(Arrays.asList(0.0, 4.0, 8.0, 12.0),
                                data.get(0).get(iColumn).asArrayLike().asList());
                        assertEquals(Arrays.asList(0.0, 4.0, 8.0, 12.0),
                                data.get(0).get(jColumn).asArrayLike().asList());
                    }, 1234).then(ignore -> {
                        viewportSubOptions.previewOptions.array = 300.;
                        TableViewportSubscription subscription4 = t.createViewportSubscription(viewportSubOptions);
                        return assertUpdateReceived(subscription4, data -> {
                            assertEquals(2, data.getRows().length);
                            assertTrue(JsArray.isArray(data.get(0).get(iColumn)));
                            assertTrue(JsArray.isArray(data.get(0).get(strColumn)));
                            assertTrue(JsArray.isArray(data.get(0).get(jColumn)));

                            assertEquals(50, data.get(0).get(iColumn).asArrayLike().getLength());
                            assertEquals(50, data.get(0).get(strColumn).asArrayLike().getLength());
                            assertEquals(50, data.get(0).get(jColumn).asArrayLike().getLength());
                        }, 1235);
                    });

                    return Promise.all(
                            snapshotTest,
                            subPromise,
                            viewportSubPromise);
                })
                .then(this::finish).catch_(this::report);
    }

    public void testNestedArrays() {
        connect(tables)
                .then(table("more_arrays"))
                .then(t -> {
                    delayTestFinish(8413);

                    DataOptions.SnapshotOptions snapshotOptions = new DataOptions.SnapshotOptions();
                    snapshotOptions.columns = Js.cast(t.getColumns());
                    snapshotOptions.rows = Js.uncheckedCast(JsRangeSet.ofRange(0, 1));
                    return t.createSnapshot(snapshotOptions).then(snapshot -> {
                        for (int i = 0; i < t.getColumns().length; i++) {
                            Column c = t.getColumns().getAt(i);
                            Any data = snapshot.getData(0, c);
                            assertNotNull(data);
                            // single array/vector
                            assertTrue(JsArray.isArray(data));
                            assertEquals(1, data.asArrayLike().getLength());
                            if (c.getName().startsWith("double") || c.getName().startsWith("triple")) {
                                // double array/vector
                                assertTrue(JsArray.isArray(data.asArray()[0]));
                                if (c.getName().startsWith("triple")) {
                                    // triple array/vector
                                    assertTrue(JsArray.isArray(data.asArray()[0].asArray()[0]));
                                }
                            }
                        }
                        return Promise.resolve(snapshot);
                    });
                })
                .then(this::finish).catch_(this::report);
    }



    public void testSubscriptionsOutlivingTables() {
        // DH-20800 resulted in a logged error, but no exception. This test instruments the browser's log functionality
        // so we can detect that an error was written out, and confirm through its absence that the bug was fixed.
        errorLogsDontFail();

        connect(tables)
                .then(table("growingForward"))
                .then(t -> {
                    delayTestFinish(9001);

                    DataOptions.ViewportSubscriptionOptions options = new DataOptions.ViewportSubscriptionOptions();
                    options.columns = Js.cast(t.getColumns());
                    options.rows = Js.uncheckedCast(JsRangeSet.ofRange(0, 1));
                    TableViewportSubscription sub = t.createViewportSubscription(options);
                    return waitForEvent(sub, TableSubscription.EVENT_UPDATED, 2000).onInvoke(sub)
                            .then(s -> {
                                t.close();
                                // even though the table is closed, we should still get updates without errors
                                return waitForEvent(s, TableSubscription.EVENT_UPDATED, 2000).onInvoke(sub);
                            }).then(s -> {
                                // The next event isn't quite sufficient, because handlers could go off out of order,
                                // wait one more.
                                return waitForEvent(s, TableSubscription.EVENT_UPDATED, 2000).onInvoke(sub);
                            }).then(s -> {
                                // close the subscription and end the test, confirming explicitly that we did not see
                                // an error message
                                s.close();
                                assertTrue(errorLogsSeen.toString(), errorLogsSeen.isEmpty());
                                return null;
                            });
                })
                .then(this::finish).catch_(this::report);
    }

    public void testClosingSubscriptionTwice() {
        connect(tables)
                .then(table("staticTable"))
                .then(t -> {
                    delayTestFinish(5002);

                    TableSubscription sub = t.subscribe(t.getColumns());
                    return waitForEvent(sub, TableSubscription.EVENT_UPDATED, 2000).onInvoke(sub);
                })
                .then(sub -> {
                    sub.close();
                    try {
                        sub.close();
                    } catch (RuntimeException e) {
                        fail("second close() of an already closed subscription threw: " + e);
                    }
                    return null;
                })
                .then(this::finish).catch_(this::report);
    }

    @Override
    public String getModuleName() {
        return "io.deephaven.web.DeephavenIntegrationTest";
    }
}

