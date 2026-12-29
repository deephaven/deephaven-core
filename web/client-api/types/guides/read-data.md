---
title: Reading data
---

# Reading data

{@link dh.Table}, {@link dh.TotalsTable}, and {@link dh.ResolvedTable} have the same methods for reading data. Each
offers three ways to read:

- [a one-off snapshot](#one-off-reads), with {@link dh.ResolvedTable.createSnapshot | createSnapshot}
- [a subscription to a window of rows](#viewport-subscriptions), with
  {@link dh.ResolvedTable.createViewportSubscription | createViewportSubscription}
- [a subscription to the whole table](#full-table-subscriptions), with
  {@link dh.ResolvedTable.createSubscription | createSubscription}

## One-off reads

{@link dh.ResolvedTable.createSnapshot | createSnapshot} takes {@link dh.SnapshotOptions} specifying the rows and
columns, and resolves to a {@link dh.TableData} of their current values.

This example reads five rows of one column from a snapshot, first row by row, then by index within the snapshot:

{@includeCode ../examples/use-cases.ts#readSnapshot}

## Viewport subscriptions

{@link dh.ResolvedTable.createViewportSubscription | createViewportSubscription} takes
{@link dh.ViewportSubscriptionOptions} and returns a {@link dh.TableViewportSubscription}, which fires an `"updated"`
event with a {@link dh.ViewportData} for the rows in view when they first arrive and each time they change. The visible
window can be moved with {@link dh.TableViewportSubscription.update | update}.

This example subscribes to the first ten rows of a ticking table, prints them when they arrive, then moves the window to
the next ten rows:

{@includeCode ../examples/use-cases.ts#readViewport}

## Full-table subscriptions

{@link dh.ResolvedTable.createSubscription | createSubscription} takes {@link dh.SubscriptionOptions} and returns a
{@link dh.TableSubscription}, which fires an `"updated"` event with a {@link dh.SubscriptionTableData} listing the rows
added, removed, and modified. Neither subscription type has a constant for the event's name yet, so listen for the
string `"updated"`.

This example subscribes to a ticking table and prints the rows added by each of its first three updates, reading each
row by its row key:

{@includeCode ../examples/use-cases.ts#readFullTable}

## Reading table data

A {@link dh.TableData} gives rows, and cells by row and column, along with any formatting. How rows are indexed depends
on where the data came from. A snapshot or a viewport is indexed from 0 within the rows returned, so a viewport's row
`i` is at table position {@link dh.ViewportData.offset | offset} + `i`. A full subscription is indexed by row key, as
listed in {@link dh.SubscriptionTableData.fullIndex | fullIndex} and the {@link dh.SubscriptionTableData.added | added}
and {@link dh.SubscriptionTableData.modified | modified} sets. Deephaven tables are columnar on the server, over the
wire, and on the client, so reading large tables by column is often more efficient than reading by row.

This example reads a server table named `formatted` column by column, collecting each column's values and formats, and
passes them to a stand-in for a grid library:

{@includeCode ../examples/use-cases.ts#readTableData}

## Ticking tables

A ticking table's size changes as rows arrive; a {@link dh.Table} fires {@link dh.Table.EVENT_SIZECHANGED} when it does.

## Closing subscriptions

Subscriptions hold server resources: close each one when done, separately from the table it came from.

## Column statistics and seeking

{@link dh.ResolvedTable.getColumnStatistics | getColumnStatistics} gives a {@link dh.ColumnStatistics} for one column,
and {@link dh.ResolvedTable.seekRow | seekRow} finds the next row matching a value. `seekRow` takes a
{@link dh.SeekRowOptions} on a {@link dh.ResolvedTable}, but separate arguments on a
{@link dh.Table.seekRow | dh.Table}; a {@link dh.TotalsTable} has none.
