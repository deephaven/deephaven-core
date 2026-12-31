//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import io.deephaven.util.QueryConstants;

import java.util.Objects;

/**
 * Static methods and handmade types for {@link FormulaDifferentialTest}. The static methods return boxes that are null
 * on some inputs, so formulas see typed nulls; query-scope params never do, since a null param is an untyped
 * {@code Object}.
 */
public final class FormulaDifferentialLibrary {

    private FormulaDifferentialLibrary() {}

    /** Null for even inputs. */
    public static Integer dlMaybeInt(final int x) {
        return (x & 1) == 0 ? null : x;
    }

    /** Null for even inputs. */
    public static Long dlMaybeLong(final long x) {
        return (x & 1) == 0 ? null : x;
    }

    /** Null for NaN and negative inputs. */
    public static Double dlMaybeDouble(final double x) {
        return Double.isNaN(x) || x < 0 ? null : x;
    }

    /** Null, true or false by {@code x} mod 3. */
    public static Boolean dlMaybeBool(final int x) {
        switch (Math.floorMod(x, 3)) {
            case 0:
                return null;
            case 1:
                return true;
            default:
                return false;
        }
    }

    /** Null for characters below 'b'. */
    public static Character dlMaybeChar(final char c) {
        return c < 'b' ? null : c;
    }

    /** Null for even inputs. */
    public static String dlMaybeStr(final int x) {
        return (x & 1) == 0 ? null : "s" + x;
    }

    /** Null if either argument is. */
    public static Integer dlBoxedSum(final Integer a, final Integer b) {
        return a == null || b == null ? null : a + b;
    }

    /**
     * True when {@code a} and {@code b} are the same number regardless of box type, or both null; a box holding its
     * type's Deephaven null value counts as null. False when either is a non-null value that is not a number or char.
     */
    public static boolean dlNumEq(final Object a, final Object b) {
        final Object x = dhNullToNull(a);
        final Object y = dhNullToNull(b);
        if (x == null || y == null) {
            return x == null && y == null;
        }
        if (!isNumeric(x) || !isNumeric(y)) {
            return false;
        }
        if (isIntegral(x) && isIntegral(y)) {
            return asLong(x) == asLong(y);
        }
        return Double.compare(asDouble(x), asDouble(y)) == 0;
    }

    private static boolean isNumeric(final Object o) {
        return o instanceof Number || o instanceof Character;
    }

    private static boolean isIntegral(final Object o) {
        return o instanceof Byte || o instanceof Short || o instanceof Integer || o instanceof Long
                || o instanceof Character;
    }

    private static long asLong(final Object o) {
        return o instanceof Character ? (Character) o : ((Number) o).longValue();
    }

    private static double asDouble(final Object o) {
        return o instanceof Character ? (Character) o : ((Number) o).doubleValue();
    }

    private static Object dhNullToNull(final Object o) {
        if (o instanceof Byte && (Byte) o == QueryConstants.NULL_BYTE
                || o instanceof Short && (Short) o == QueryConstants.NULL_SHORT
                || o instanceof Integer && (Integer) o == QueryConstants.NULL_INT
                || o instanceof Long && (Long) o == QueryConstants.NULL_LONG
                || o instanceof Character && (Character) o == QueryConstants.NULL_CHAR
                || o instanceof Float && (Float) o == QueryConstants.NULL_FLOAT
                || o instanceof Double && (Double) o == QueryConstants.NULL_DOUBLE) {
            return null;
        }
        return o;
    }

    /** Overloaded on a primitive and on Object; the result names the overload that ran. */
    public static String dlOv(final boolean x) {
        return "boolean:" + x;
    }

    public static String dlOv(final Object x) {
        return "Object:" + x;
    }

    public static String dlOvI(final int x) {
        return "int:" + x;
    }

    public static String dlOvI(final Object x) {
        return "Object:" + x;
    }

    /** A point with nullable and boxed returns. */
    public static final class Pt {
        private final int x;
        private final double y;

        public Pt(final int x, final double y) {
            this.x = x;
            this.y = y;
        }

        public int x() {
            return x;
        }

        public double y() {
            return y;
        }

        /** Null when x is even. */
        public Integer maybeX() {
            return (x & 1) == 0 ? null : x;
        }

        public String label() {
            return "Pt(" + x + "," + y + ")";
        }

        public Pt shift(final int dx) {
            return new Pt(x + dx, y);
        }

        /** Null when {@code other} is null. */
        public Boolean near(final Pt other) {
            return other == null ? null : Math.abs(x - other.x) <= 1;
        }

        @Override
        public boolean equals(final Object o) {
            return o instanceof Pt && ((Pt) o).x == x && Double.compare(((Pt) o).y, y) == 0;
        }

        @Override
        public int hashCode() {
            return Objects.hash(x, y);
        }

        @Override
        public String toString() {
            return label();
        }
    }

    /** A named tag. */
    public static final class Tag {
        private final String name;

        public Tag(final String name) {
            this.name = name;
        }

        public String name() {
            return name;
        }

        /** Null when the name is empty. */
        public Integer maybeLen() {
            return name.isEmpty() ? null : name.length();
        }

        public Tag concat(final String suffix) {
            return new Tag(name + suffix);
        }

        @Override
        public boolean equals(final Object o) {
            return o instanceof Tag && ((Tag) o).name.equals(name);
        }

        @Override
        public int hashCode() {
            return name.hashCode();
        }

        @Override
        public String toString() {
            return "Tag(" + name + ")";
        }
    }
}
