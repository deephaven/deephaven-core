//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.engine.table.ColumnSource;
import io.deephaven.engine.table.Table;
import io.deephaven.engine.util.TableTools;
import io.deephaven.util.type.TypeUtils;
import org.junit.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static io.deephaven.engine.util.TableTools.intCol;
import static io.deephaven.util.QueryConstants.NULL_INT;
import static org.junit.Assert.assertEquals;

/**
 * Pins the getters of a formula column read lazily ({@code updateView}): for each result type, the matching typed
 * getter and its prev give the value or the type's null sentinel, and {@code get}/{@code getPrev} give the box or
 * {@code null}. Getters of another type are the {@code ColumnSource} contract and not pinned here.
 */
public class FormulaTypedGettersTest extends FormulaBackendTestBase {

    // Row 1 is null.
    private static Table source() {
        return TableTools.newTable(intCol("X", 1, NULL_INT));
    }

    private static void assertGetters(final String expr, final Class<?> type, final Object... expected) {
        final Table t = source().updateView("R = " + expr);
        assertEquals("type of " + expr, type, t.getDefinition().getColumn("R").getDataType());
        final ColumnSource<?> cs = t.getColumnSource("R");
        final List<Object> get = new ArrayList<>();
        final List<Object> getPrev = new ArrayList<>();
        final List<Object> typed = new ArrayList<>();
        final List<Object> typedPrev = new ArrayList<>();
        t.getRowSet().forAllRowKeys(k -> {
            get.add(cs.get(k));
            getPrev.add(cs.getPrev(k));
            typed.add(typedGet(cs, type, k, false));
            typedPrev.add(typedGet(cs, type, k, true));
        });
        final List<Object> want = Arrays.asList(expected);
        assertEquals("get " + expr, want, get);
        assertEquals("getPrev " + expr, want, getPrev);
        assertEquals("typed getter " + expr, want, typed);
        assertEquals("typed prev getter " + expr, want, typedPrev);
    }

    /** The type's own getter, boxed so that its null sentinel reads as null. */
    private static Object typedGet(final ColumnSource<?> cs, final Class<?> type, final long k, final boolean prev) {
        if (type == byte.class) {
            return TypeUtils.box(prev ? cs.getPrevByte(k) : cs.getByte(k));
        } else if (type == short.class) {
            return TypeUtils.box(prev ? cs.getPrevShort(k) : cs.getShort(k));
        } else if (type == char.class) {
            return TypeUtils.box(prev ? cs.getPrevChar(k) : cs.getChar(k));
        } else if (type == int.class) {
            return TypeUtils.box(prev ? cs.getPrevInt(k) : cs.getInt(k));
        } else if (type == long.class) {
            return TypeUtils.box(prev ? cs.getPrevLong(k) : cs.getLong(k));
        } else if (type == float.class) {
            return TypeUtils.box(prev ? cs.getPrevFloat(k) : cs.getFloat(k));
        } else if (type == double.class) {
            return TypeUtils.box(prev ? cs.getPrevDouble(k) : cs.getDouble(k));
        } else if (type == Boolean.class) {
            return prev ? cs.getPrevBoolean(k) : cs.getBoolean(k);
        }
        return prev ? cs.getPrev(k) : cs.get(k);
    }

    @Test
    public void primitiveResults() {
        assertGetters("(byte) X", byte.class, (byte) 1, null);
        assertGetters("(short) X", short.class, (short) 1, null);
        assertGetters("(char) (X + 64)", char.class, 'A', null);
        assertGetters("X * 2", int.class, 2, null);
        assertGetters("(long) X", long.class, 1L, null);
        assertGetters("(float) X", float.class, 1.0f, null);
        assertGetters("(double) X", double.class, 1.0, null);
    }

    @Test
    public void booleanResult() {
        assertGetters("isNull(X) ? null : X > 0", Boolean.class, true, null);
    }

    @Test
    public void objectResult() {
        assertGetters("isNull(X) ? null : `v` + X", String.class, "v1", null);
    }

    // A boxed result makes a primitive column, its null box the null sentinel.
    @Test
    public void boxedResult() {
        assertGetters("(Integer) X", int.class, 1, null);
        assertGetters("isNull(X) ? null : Integer.valueOf(X)", int.class, 1, null);
    }
}
