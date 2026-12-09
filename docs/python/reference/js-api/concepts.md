---
title: JavaScript API concepts
---

Ticking tables are the core feature of Deephaven. A [ticking table](../../conceptual/table-types.md#standard-streaming-tables) is a table whose rows are added, modified, or removed in real time as its data changes. The [Deephaven JS API](/core/client-api/javascript/modules/dh.html) lets JavaScript clients create or discover tables. Calls that need the server are asynchronous: they return promises or deliver results through events. This page explains how JS API tables, [viewport subscriptions](#viewport-subscriptions), [full-table subscriptions](#full-table-subscriptions), and [snapshots](#snapshots) relate.

## Tables

The configuration of a Deephaven table is immutable, but the client can derive new tables from it. To sort, filter, or change the columns of a table, the client sends the original table and those operations to the server. The server then sends back a new table, and the client can request data from it.

The JS API provides [`Table`](/core/client-api/javascript/classes/dh.Table.html) objects that behave as if they were mutable. A UI component can keep a single [`Table`](/core/client-api/javascript/classes/dh.Table.html) instance while these methods change it:

- [`applySort`](/core/client-api/javascript/classes/dh.Table.html#applysort) changes the sort.
- [`applyFilter`](/core/client-api/javascript/classes/dh.Table.html#applyfilter) changes the filters.
- [`applyCustomColumns`](/core/client-api/javascript/classes/dh.Table.html#applycustomcolumns) changes the columns.

If one of these changes fails on the server, the table reverts to its previous working configuration and emits a `"requestfailed"` event.

## Reading table data

A viewport is a chosen set of rows and a chosen set of columns in a table, such as the rows a UI grid currently displays. A client can read data from a table in three ways: a [viewport subscription](#viewport-subscriptions), a [full-table subscription](#full-table-subscriptions), or a one-time [snapshot](#snapshots). Each mode takes an options object whose `columns` property picks the columns. The viewport subscription and the snapshot also take a `rows` property that picks the row positions to include. For the optional properties, such as `updateIntervalMs`, see [`ViewportSubscriptionOptions`](/core/client-api/javascript/interfaces/dh.ViewportSubscriptionOptions.html), [`SubscriptionOptions`](/core/client-api/javascript/interfaces/dh.SubscriptionOptions.html), and [`SnapshotOptions`](/core/client-api/javascript/interfaces/dh.SnapshotOptions.html).

| Mode                                                 | Method                                                                                                             | Returns                                                                                                                                                                                             | Selects rows | Receives updates | Use it to                                        |
| ---------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------ | ---------------- | ------------------------------------------------ |
| [Viewport subscription](#viewport-subscriptions)     | [`Table.createViewportSubscription`](/core/client-api/javascript/classes/dh.Table.html#createviewportsubscription) | [`TableViewportSubscription`](/core/client-api/javascript/classes/dh.TableViewportSubscription.html); event data is [`ViewportData`](/core/client-api/javascript/interfaces/dh.ViewportData.html)   | Yes          | Yes              | Display the part of a table a user is looking at |
| [Full-table subscription](#full-table-subscriptions) | [`Table.createSubscription`](/core/client-api/javascript/classes/dh.Table.html#createsubscription)                 | [`TableSubscription`](/core/client-api/javascript/classes/dh.TableSubscription.html); event data is [`SubscriptionTableData`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html) | No           | Yes              | Work with every row, for example in a chart      |
| [Snapshot](#snapshots)                               | [`Table.createSnapshot`](/core/client-api/javascript/classes/dh.Table.html#createsnapshot)                         | Promise of [`TableData`](/core/client-api/javascript/interfaces/dh.TableData.html)                                                                                                                  | Yes          | No               | Read data once without receiving updates         |

Both kinds of subscription fire an `"updated"` event each time their data changes. The event data:

- Implements the [`TableData`](/core/client-api/javascript/interfaces/dh.TableData.html) interface, which provides access to all data currently in the subscription.
- For a full-table subscription, also reports which rows were added, removed, and modified since the previous update, as described in [Full-table subscriptions](#full-table-subscriptions).

Both kinds of subscription also fire these events:

- `"requestfailed"`: a request failed. Usually the server has ended the subscription with an error: the subscription is closed and receives no more data, so create a new one. The exception is a [viewport subscription](#viewport-subscriptions) whose request names a column the table does not have. That subscription stays open, and a later [`update`](/core/client-api/javascript/classes/dh.TableViewportSubscription.html#update) with columns that exist resumes it.
- `"disconnect"`: the connection to the server was lost. No `"updated"` events fire until the connection is back, and the subscription is re-sent automatically.
- `"reconnect"`: the connection is back and the subscription has been re-sent. Data follows in `"updated"` events.
- `"reconnectfailed"`: the subscription could not be re-established after a reconnect. The subscription is closed, so create a new one from a live table.

A subscription reads the table as it was when the subscription was created. When the [table's sort, filter, or columns change](#tables), neither a [viewport subscription](#viewport-subscriptions) nor a [full-table subscription](#full-table-subscriptions) closes or changes automatically. To view the table's new configuration, close the old subscription and create a new one.

### Viewport subscriptions

The usual mode of operation is to subscribe to a viewport and display it in a UI. To create a viewport subscription, call [`Table.createViewportSubscription`](/core/client-api/javascript/classes/dh.Table.html#createviewportsubscription) with an options object:

- The `rows` property sets the rows to include. It is either a [`RangeSet`](/core/client-api/javascript/classes/dh.RangeSet.html) of row positions or an object with `first` and `last` properties. Positions count from 0 at the first row of the table. The options object also accepts an `isReverseViewport` property, but the JavaScript API does not support reverse viewports yet, so leave it unset.
- The `columns` property sets the columns to include.

Both properties are required. Each call returns a new, independent [`TableViewportSubscription`](/core/client-api/javascript/classes/dh.TableViewportSubscription.html), so a [`Table`](/core/client-api/javascript/classes/dh.Table.html) can have several open at once. This object is the source of the viewport's data:

- It fires the `"updated"` event whenever data from the server arrives. The [`Table`](/core/client-api/javascript/classes/dh.Table.html) instance does not fire this subscription's `"updated"` event.
- Its `"updated"` event data is a [`ViewportData`](/core/client-api/javascript/interfaces/dh.ViewportData.html) instance, whose [`offset`](/core/client-api/javascript/interfaces/dh.ViewportData.html#offset) property is the position of its first row within the table.
- Its [`getViewportData`](/core/client-api/javascript/classes/dh.TableViewportSubscription.html#getviewportdata) method returns a promise of the most recent [`ViewportData`](/core/client-api/javascript/interfaces/dh.ViewportData.html).
- Its [`update`](/core/client-api/javascript/classes/dh.TableViewportSubscription.html#update) method changes the rows and columns of the viewport. It takes the same `rows` and `columns` properties as [`createViewportSubscription`](/core/client-api/javascript/classes/dh.Table.html#createviewportsubscription). It cannot change the update interval or the preview options.
- Its [`close`](/core/client-api/javascript/classes/dh.TableViewportSubscription.html#close) method stops the subscription and releases its resources. Call it on every viewport subscription when it is no longer needed.

The examples on this page assume `table` is a [`Table`](/core/client-api/javascript/classes/dh.Table.html) that the client has already fetched, as shown in [Use the JS API](../../how-to-guides/use-jsapi.md). The following example subscribes to the first 10 rows of every column. Each time the data changes, it logs the offset and the number of rows received:

```javascript
const subscription = table.createViewportSubscription({
  rows: { first: 0, last: 9 },
  columns: table.columns,
});

subscription.addEventListener("updated", (event) => {
  const data = event.detail;
  console.log(`offset ${data.offset}, ${data.rows.length} rows`);
});
```

When the viewport is no longer needed, close it:

```javascript
subscription.close();
```

### Full-table subscriptions

Some features, such as charts, need every row of the table rather than a limited range of rows.

To create a full-table subscription, call [`Table.createSubscription`](/core/client-api/javascript/classes/dh.Table.html#createsubscription) with an options object. Its `columns` property is required and sets the columns to include. The method returns a [`TableSubscription`](/core/client-api/javascript/classes/dh.TableSubscription.html), which has:

- An `"updated"` event that fires when data is available. As with viewport subscriptions, the subscription instance fires its `"updated"` event, not the [`Table`](/core/client-api/javascript/classes/dh.Table.html) instance.
- A [`close`](/core/client-api/javascript/classes/dh.TableSubscription.html#close) method that stops the subscription. Call it on every full-table subscription when it is no longer needed.

Full-table subscriptions tend to be larger than viewports, so their event data implements [`SubscriptionTableData`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html), which tells the client what changed and not only what is there. Its [`RangeSet`](/core/client-api/javascript/classes/dh.RangeSet.html) properties hold [row keys](../../conceptual/table-update-model.md#describing-table-updates). A row key identifies a row independently of its position in the table.

- [`added`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html#added), [`removed`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html#removed), and [`modified`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html#modified) hold the rows that changed since the last update.
- [`fullIndex`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html#fullindex) holds every row in the subscription.

These [`RangeSet`](/core/client-api/javascript/classes/dh.RangeSet.html) objects and the row keys in them are valid only for the update that delivered them, because the API can rearrange them between updates. Read them inside the `"updated"` listener, and do not keep them or their row keys for a later update.

JavaScript is single-threaded, so reading a large table can pause the page, and each extra column adds to the pause. To keep the page responsive:

- Subscribe only to the columns the application needs.
- For a very large table with only a few changes, read [`added`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html#added), [`removed`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html#removed), and [`modified`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html#modified) instead of every row.

The following example logs how many rows changed in each update:

```javascript
const subscription = table.createSubscription({ columns: table.columns });

subscription.addEventListener("updated", (event) => {
  const data = event.detail;
  console.log(
    `${data.added.size} added, ${data.removed.size} removed, ${data.modified.size} modified`,
  );
});
```

When the subscription is no longer needed, close it:

```javascript
subscription.close();
```

### Snapshots

A snapshot reads the table's data once, without a subscription. To request one, call [`Table.createSnapshot`](/core/client-api/javascript/classes/dh.Table.html#createsnapshot) with an options object. The options object takes the same required `rows` and `columns` properties as [`createViewportSubscription`](/core/client-api/javascript/classes/dh.Table.html#createviewportsubscription). A snapshot ignores the `isReverseViewport` property. The method returns a promise that resolves to a [`TableData`](/core/client-api/javascript/interfaces/dh.TableData.html) instance.

The following example reads the first 10 rows of every column once. Run it inside an `async` function or an ES module:

```javascript
const data = await table.createSnapshot({
  rows: { first: 0, last: 9 },
  columns: table.columns,
});
console.log(`${data.rows.length} rows`);
```

### Reading values from table data

Like the server, the client stores data by column, so iterating over one column at a time is more efficient than reading row by row. A UI that renders rows can still read by row. A [`TableData`](/core/client-api/javascript/interfaces/dh.TableData.html) instance offers several ways to read values:

- The [`rows`](/core/client-api/javascript/interfaces/dh.TableData.html#rows) property exposes [`Row`](/core/client-api/javascript/interfaces/dh.Row.html) instances. Read a value from a row with either [`row.get(column)`](/core/client-api/javascript/interfaces/dh.Row.html#get) or [`column.get(row)`](/core/client-api/javascript/classes/dh.Column.html#get), where `column` is one of the [`Table`](/core/client-api/javascript/classes/dh.Table.html)'s columns.
- The [`get(index)`](/core/client-api/javascript/interfaces/dh.TableData.html#get) method reads one [`Row`](/core/client-api/javascript/interfaces/dh.Row.html).
- The [`getData(index, column)`](/core/client-api/javascript/interfaces/dh.TableData.html#getdata) method reads a single value.

What `index` means depends on the kind of data. These rules apply to tables other than [blink tables](../../conceptual/table-types.md#specialized-semantics-for-blink-tables). For a viewport subscription to a blink table, `get` and `getData` return the viewport's data only when the viewport starts at the table's first row.

- For viewport subscriptions, [`get(index)`](/core/client-api/javascript/interfaces/dh.TableData.html#get) takes the row's position in the table, counting from 0 at the table's first row. A row's [`index`](/core/client-api/javascript/interfaces/dh.Row.html#index) property holds the same position.
- For viewport subscriptions, [`getData(index, column)`](/core/client-api/javascript/interfaces/dh.TableData.html#getdata) takes the row's position within the viewport, counting from 0 at the viewport's first row. For a viewport whose [`offset`](/core/client-api/javascript/interfaces/dh.ViewportData.html#offset) is 100, `get(100)` and `getData(0, column)` read the same row.
- For full-table subscriptions, `index` is a row key, as described in [Full-table subscriptions](#full-table-subscriptions). Row keys come from a row's [`index`](/core/client-api/javascript/interfaces/dh.Row.html#index) property or from the [`added`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html#added), [`modified`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html#modified), and [`fullIndex`](/core/client-api/javascript/interfaces/dh.SubscriptionTableData.html#fullindex) [`RangeSet`](/core/client-api/javascript/classes/dh.RangeSet.html) properties.
- For snapshots, `index` counts from 0 at the first row the snapshot returned. A row's [`index`](/core/client-api/javascript/interfaces/dh.Row.html#index) property holds the same value.

### Deprecated methods

These methods are deprecated. Use the alternative listed for each:

- [`Table.setViewport`](/core/client-api/javascript/classes/dh.Table.html#setviewport): use [`Table.createViewportSubscription`](/core/client-api/javascript/classes/dh.Table.html#createviewportsubscription).
- [`Table.getViewportData`](/core/client-api/javascript/classes/dh.Table.html#getviewportdata): use [`TableViewportSubscription.getViewportData`](/core/client-api/javascript/classes/dh.TableViewportSubscription.html#getviewportdata).
- [`TableViewportSubscription.setViewport`](/core/client-api/javascript/classes/dh.TableViewportSubscription.html#setviewport): use [`TableViewportSubscription.update`](/core/client-api/javascript/classes/dh.TableViewportSubscription.html#update).
- [`Table.subscribe`](/core/client-api/javascript/classes/dh.Table.html#subscribe): use [`Table.createSubscription`](/core/client-api/javascript/classes/dh.Table.html#createsubscription).
- [`TableViewportSubscription.snapshot`](/core/client-api/javascript/classes/dh.TableViewportSubscription.html#snapshot): use [`Table.createSnapshot`](/core/client-api/javascript/classes/dh.Table.html#createsnapshot).
- [`TableSubscription.update`](/core/client-api/javascript/classes/dh.TableSubscription.html#update): always throws, because a full-table subscription cannot change. Close the subscription and call [`Table.createSubscription`](/core/client-api/javascript/classes/dh.Table.html#createsubscription) again.
- [`TableSubscription.changeSubscription`](/core/client-api/javascript/classes/dh.TableSubscription.html#changesubscription): always throws, for the same reason. Close the subscription and call [`Table.createSubscription`](/core/client-api/javascript/classes/dh.Table.html#createsubscription) again.

## Related documentation

- [Incremental update model](../../conceptual/table-update-model.md)
- [Table types](../../conceptual/table-types.md)
- [What is Barrage?](../../conceptual/what-is-barrage.md)
- [Use the JS API](../../how-to-guides/use-jsapi.md)
- [JS API reference (TypeDoc)](/core/client-api/javascript/modules/dh.html)
