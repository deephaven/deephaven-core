//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.web.client.api.subscription;

import com.vertispan.tsdefs.annotations.TsTypeRef;
import elemental2.core.JsArray;
import io.deephaven.web.client.api.Column;
import io.deephaven.web.client.api.JsRangeSet;
import io.deephaven.web.client.api.TableData;
import jsinterop.annotations.JsMethod;
import jsinterop.annotations.JsProperty;
import jsinterop.annotations.JsType;

/**
 * Extends {@link TableData}, but only contains data in the current viewport. ViewportData also contains the offset to
 * this data, so that the actual row number may be determined, and describes how the viewport changed in an update.
 * <p>
 * For viewport subscriptions, it is not necessary to read with the key, only with the position.
 * <p>
 * Do not assume that the first row in {@link #getRows()} is the first visible row, because extra rows may be provided
 * for easier scrolling without going to the server.
 * <p>
 * Each {@code updated} event also describes how the viewport changed since the previous {@code updated} event, so that
 * a consumer holding the previous rows can update only what changed. {@link #getFullIndex() fullIndex},
 * {@link #getAdded() added}, {@link #getRemoved() removed} and {@link #getModified() modified} are all table positions,
 * as accepted by {@link #get(RowPositionUnion)}. The row at position {@code p} has the same index in {@link #getRows()}
 * as {@code p} has in {@code fullIndex}, which is {@code p - offset} when the viewport is a single range. To bring a
 * copy of the previous event's rows up to date, in order:
 * <ol>
 * <li>Remove the row at each position in {@code removed}. These are positions in the previous event's
 * {@code fullIndex}.</li>
 * <li>Insert a new row at each position in {@code added}. These are positions in this event's {@code fullIndex}. The
 * rows kept keep their relative order and fill the positions not added, so they may move to a different position.</li>
 * <li>Update the row at each position in {@code modified}, a position in this event's {@code fullIndex}. Only rows kept
 * are modified; an added row is never also modified.</li>
 * </ol>
 * To do this in place on an array, remove from the highest position down, then insert from the lowest position up. For
 * example, when a row is inserted at position 2 of a five row viewport at the start of a table, the row at position 4
 * is pushed out: {@code removed} is {4} and {@code added} is {2}, and {@code [A, B, C, D, E]} becomes
 * {@code [A, B, X, C, D]}. A position in both {@code removed} and {@code added} holds a different row than before,
 * which is not a modification.
 * <p>
 * When the change cannot be described from the previous rows, the event replaces them all: every previous position is
 * in {@code removed}, every position in {@code fullIndex} is in {@code added}, {@code modified} is empty, and
 * {@link #getModifiedColumns() modifiedColumns} lists every column. This happens on the first event, which has no
 * previous rows, after the viewport's columns or direction change, after a reconnect, and on every update of a blink
 * table. When the viewport moves to other rows, the rows it still covers are kept: the rows it no longer covers are
 * removed, and the rows it now covers are added.
 * <p>
 * The ViewportData that {@code getViewportData()} resolves to is that of the most recent {@code updated} event, so it
 * describes the change that event reported.
 */
@JsType(namespace = "dh")
public interface ViewportData extends TableData {

    /**
     * The position of the first returned row within the table.
     */
    @JsProperty
    double getOffset();

    @JsProperty
    @Override
    JsArray<@TsTypeRef(ViewportRow.class) ? extends TableData.Row> getRows();

    /**
     * The table positions of the rows in this viewport, in ascending order, the order of {@link #getRows()}.
     */
    @JsProperty
    JsRangeSet getFullIndex();

    /**
     * The table positions of the rows added since the previous update, as positions in this update's
     * {@link #getFullIndex() fullIndex}. Insert these after removing {@link #getRemoved() removed}.
     */
    @JsProperty
    JsRangeSet getAdded();

    /**
     * The table positions of the rows removed since the previous update, as positions in the previous update's
     * {@link #getFullIndex() fullIndex}. Remove these before inserting {@link #getAdded() added}.
     */
    @JsProperty
    JsRangeSet getRemoved();

    /**
     * The table positions of the rows kept since the previous update whose values or formatting changed, in any column,
     * as positions in this update's {@link #getFullIndex() fullIndex}. Never includes an added row.
     */
    @JsProperty
    JsRangeSet getModified();

    /**
     * The columns whose values or formatting changed in a row of {@link #getModified() modified}, in the order of
     * {@link #getColumns() columns}. When the update replaces every row, this lists every column. A change to a
     * column's format, or to the row's format, counts as a change to the column.
     */
    @JsProperty
    JsArray<Column> getModifiedColumns();

    /**
     * The table positions of the rows in {@link #getModified() modified} whose value or formatting changed in the given
     * column. Empty for a column that did not change, or is not in this viewport.
     *
     * @param column the column to check
     * @return the positions modified in that column
     */
    @JsMethod
    JsRangeSet getModifiedRows(Column column);

    /**
     * Reads a row object from the viewport, based on its position in the table.
     */
    @Override
    @TsTypeRef(ViewportRow.class)
    default TableData.Row get(RowPositionUnion index) {
        return TableData.super.get(index);
    }

    /**
     * This object may be pooled internally or discarded and not updated. Do not retain references to it. Instead,
     * request the viewport again.
     */
    @JsType(namespace = "dh")
    interface ViewportRow extends TableData.Row {
    }
}
