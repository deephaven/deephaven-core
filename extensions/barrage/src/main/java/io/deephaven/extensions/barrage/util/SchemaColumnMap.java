//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.extensions.barrage.util;

import io.deephaven.base.verify.Assert;
import io.deephaven.chunk.Chunk;
import io.deephaven.chunk.attributes.Values;
import io.deephaven.chunk.util.pools.PoolableChunk;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.impl.NoSuchColumnException;
import io.deephaven.engine.table.impl.util.BarrageMessage;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Arrays;
import java.util.BitSet;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Pairs the columns an export sends with the columns of the exported table. The export sends the fields of the schema
 * {@link BarrageUtil#schemaFromTable(Table)} returns, in schema order: the table's columns for a table without a
 * {@link Table#BARRAGE_SCHEMA_ATTRIBUTE}, or the attribute's columns, in the attribute's order, which may leave out
 * table columns. A Barrage request counts columns in schema order, in the column set of a subscription or a snapshot,
 * while the engine counts columns in table order, in a snapshot's column data and in a modified column set; this map
 * translates between the two.
 * <p>
 * When the schema holds every table column in table order, the map is the identity and each translation returns its
 * input.
 */
public final class SchemaColumnMap {

    /** The table position of each schema position. */
    private final int[] tablePositions;
    /** The schema position of each table position, or -1 for a column the schema leaves out. */
    private final int[] schemaPositions;
    private final boolean identity;

    private SchemaColumnMap(@NotNull final int[] tablePositions, final int numTableColumns) {
        this.tablePositions = tablePositions;
        schemaPositions = new int[numTableColumns];
        Arrays.fill(schemaPositions, -1);
        boolean inOrder = tablePositions.length == numTableColumns;
        for (int sp = 0; sp < tablePositions.length; ++sp) {
            schemaPositions[tablePositions[sp]] = sp;
            inOrder &= tablePositions[sp] == sp;
        }
        identity = inOrder;
    }

    /**
     * Returns the map between {@code schema}, the schema an export sends, and {@code definition}, the exported table's.
     *
     * @param definition the exported table's definition
     * @param schema the schema the export sends
     * @return the map
     * @throws NoSuchColumnException if a field of {@code schema} names no column of {@code definition}
     */
    public static SchemaColumnMap of(@NotNull final TableDefinition definition, @NotNull final Schema schema) {
        final List<String> columnNames = definition.getColumnNames();
        final Map<String, Integer> tablePositionByName = new HashMap<>(columnNames.size() * 2);
        for (int tp = 0; tp < columnNames.size(); ++tp) {
            tablePositionByName.put(columnNames.get(tp), tp);
        }
        final List<Field> fields = schema.getFields();
        final int[] tablePositions = new int[fields.size()];
        for (int sp = 0; sp < tablePositions.length; ++sp) {
            final String name = fields.get(sp).getName();
            final Integer tablePosition = tablePositionByName.get(name);
            if (tablePosition == null) {
                throw new NoSuchColumnException(columnNames, name);
            }
            tablePositions[sp] = tablePosition;
        }
        return new SchemaColumnMap(tablePositions, definition.numColumns());
    }

    /**
     * @return whether the schema holds every table column in table order, so no translation is needed
     */
    public boolean isIdentity() {
        return identity;
    }

    /**
     * @return the number of columns the export sends
     */
    public int size() {
        return tablePositions.length;
    }

    /**
     * @param schemaPosition a column's position in the schema
     * @return the column's position in the table
     */
    public int tablePosition(final int schemaPosition) {
        return tablePositions[schemaPosition];
    }

    /**
     * Returns the sent columns' definitions, in schema order.
     *
     * @param definition the exported table's definition
     * @return the definitions of the sent columns
     */
    public ColumnDefinition<?>[] columnDefinitions(@NotNull final TableDefinition definition) {
        final List<ColumnDefinition<?>> columns = definition.getColumns();
        final ColumnDefinition<?>[] result = new ColumnDefinition<?>[tablePositions.length];
        for (int sp = 0; sp < result.length; ++sp) {
            result[sp] = columns.get(tablePositions[sp]);
        }
        return result;
    }

    /**
     * Returns the sent columns' sources, in schema order.
     *
     * @param table the exported table
     * @return the sources of the sent columns
     */
    public ColumnSource<?>[] columnSources(@NotNull final Table table) {
        final ColumnSource<?>[] all = table.getColumnSources().toArray(ColumnSource.ZERO_LENGTH_COLUMN_SOURCE_ARRAY);
        if (identity) {
            return all;
        }
        final ColumnSource<?>[] result = new ColumnSource<?>[tablePositions.length];
        for (int sp = 0; sp < result.length; ++sp) {
            result[sp] = all[tablePositions[sp]];
        }
        return result;
    }

    /**
     * Translates a column set in schema positions, such as a request's, to table positions, for a snapshot of the
     * table.
     *
     * @param schemaColumns columns in schema positions, or {@code null} for every sent column
     * @return the same columns in table positions; {@code null} for every table column when the map is the identity
     */
    @Nullable
    public BitSet toTableColumns(@Nullable final BitSet schemaColumns) {
        if (identity) {
            return schemaColumns;
        }
        final BitSet result = new BitSet(schemaPositions.length);
        if (schemaColumns == null) {
            for (final int tablePosition : tablePositions) {
                result.set(tablePosition);
            }
        } else {
            for (int sp = schemaColumns.nextSetBit(0); sp >= 0 && sp < tablePositions.length; sp =
                    schemaColumns.nextSetBit(sp + 1)) {
                result.set(tablePositions[sp]);
            }
        }
        return result;
    }

    /**
     * Translates a column set in table positions, such as an update's modified columns, to schema positions, leaving
     * out the columns the schema does not send.
     *
     * @param tableColumns columns in table positions
     * @return the same columns in schema positions
     */
    public BitSet toSchemaColumns(@NotNull final BitSet tableColumns) {
        if (identity) {
            return tableColumns;
        }
        final BitSet result = new BitSet(tablePositions.length);
        for (int tp = tableColumns.nextSetBit(0); tp >= 0 && tp < schemaPositions.length; tp =
                tableColumns.nextSetBit(tp + 1)) {
            if (schemaPositions[tp] >= 0) {
                result.set(schemaPositions[tp]);
            }
        }
        return result;
    }

    /**
     * Rearranges the column data of {@code message}, a snapshot of the table, from table order to schema order, and
     * releases the data of the columns the schema leaves out. The snapshot must hold one column data entry per table
     * column, as {@code ConstructSnapshot} builds a snapshot, and should hold data only for sent columns, as a snapshot
     * taken with {@link #toTableColumns(BitSet)} does.
     *
     * @param message a snapshot of the table, whose column data is in table order
     * @throws io.deephaven.base.verify.AssertionFailure if the message's column data does not hold one entry per table
     *         column
     */
    public void toSchemaOrder(@NotNull final BarrageMessage message) {
        if (identity) {
            return;
        }
        if (message.addColumnData != null) {
            Assert.eq(message.addColumnData.length, "message.addColumnData.length",
                    schemaPositions.length, "number of table columns");
            final BarrageMessage.AddColumnData[] adds = new BarrageMessage.AddColumnData[tablePositions.length];
            for (int sp = 0; sp < adds.length; ++sp) {
                adds[sp] = message.addColumnData[tablePositions[sp]];
            }
            for (int tp = 0; tp < schemaPositions.length; ++tp) {
                if (schemaPositions[tp] < 0 && message.addColumnData[tp] != null) {
                    closeChunks(message.addColumnData[tp].data);
                }
            }
            message.addColumnData = adds;
        }
        if (message.modColumnData != null) {
            Assert.eq(message.modColumnData.length, "message.modColumnData.length",
                    schemaPositions.length, "number of table columns");
            final BarrageMessage.ModColumnData[] mods = new BarrageMessage.ModColumnData[tablePositions.length];
            for (int sp = 0; sp < mods.length; ++sp) {
                mods[sp] = message.modColumnData[tablePositions[sp]];
            }
            for (int tp = 0; tp < schemaPositions.length; ++tp) {
                final BarrageMessage.ModColumnData dropped = message.modColumnData[tp];
                if (schemaPositions[tp] < 0 && dropped != null) {
                    if (dropped.rowsModified != null) {
                        dropped.rowsModified.close();
                    }
                    closeChunks(dropped.data);
                }
            }
            message.modColumnData = mods;
        }
    }

    private static void closeChunks(@Nullable final List<Chunk<Values>> data) {
        if (data == null) {
            return;
        }
        for (final Chunk<Values> chunk : data) {
            if (chunk instanceof PoolableChunk) {
                ((PoolableChunk<?>) chunk).close();
            }
        }
    }
}
