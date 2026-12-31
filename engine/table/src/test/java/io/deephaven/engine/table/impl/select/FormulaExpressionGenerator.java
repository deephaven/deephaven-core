//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select;

import java.util.List;
import java.util.Random;
import java.util.function.Supplier;

/**
 * Generates random formula expressions over the schema of {@link FormulaDifferentialTest}. Expressions aim to be well
 * typed but need not be: a rejection is an outcome the backends must agree on too. Every compound subexpression is
 * parenthesized, so precedence never depends on the printer.
 */
final class FormulaExpressionGenerator {

    static final List<String> NUMERIC_COLUMNS = List.of("B", "S", "I", "L", "F", "D", "C");
    static final List<String> BOXED_PARAMS = List.of("bi", "bl", "bd", "bc", "bb", "bs", "bf", "bm", "bnc", "bnd");
    /** Boxed method results that can be null. */
    static final List<String> BOXED_RESULTS = List.of("dlMaybeInt(I)", "dlMaybeLong(L)", "dlMaybeDouble(D)",
            "dlMaybeChar(C)", "dlMaybeBool(I)", "P.maybeX()", "Tg.maybeLen()");

    private final Random random;
    private final int maxDepth;

    FormulaExpressionGenerator(final long seed, final int maxDepth) {
        this.random = new Random(seed);
        this.maxDepth = maxDepth;
    }

    /** A new top-level expression of a random category. */
    String next() {
        return pick(this::num, this::num, this::bool, this::str, this::pt).get();
    }

    private String num() {
        return num(maxDepth);
    }

    private String bool() {
        return bool(maxDepth);
    }

    private String str() {
        return str(maxDepth);
    }

    private String pt() {
        return pt(maxDepth);
    }

    private String num(final int depth) {
        if (depth == 0 || random.nextInt(4) == 0) {
            switch (random.nextInt(8)) {
                case 0:
                    return pick(List.of("0", "1", "-3", "7", "2147483647"));
                case 1:
                    return pick(List.of("0L", "5L", "-9L", "9223372036854775807L"));
                case 2:
                    return pick(List.of("0.0", "2.5", "-1.5", "1e300", "-0.0"));
                case 3:
                    return pick(List.of("1.5f", "0.0f", "-2.0f"));
                case 4:
                    return pick(List.of("'a'", "'z'"));
                case 5:
                    return pick(BOXED_PARAMS);
                case 6:
                    return pick(List.of("i", "ii", "I_[i-1]", "D_[ii+1]"));
                default:
                    return pick(NUMERIC_COLUMNS);
            }
        }
        final int d = depth - 1;
        switch (random.nextInt(17)) {
            case 15:
                // a method called on a query-scope variable read as a primitive
                return pick(List.of("bi.intValue()", "bl.longValue()", "bd.doubleValue()", "bc.charValue()",
                        "bi.compareTo(2)", "(bi).hashCode()", "bf.intValue()", "bm.intValue()", "bnc.charValue()",
                        "bb.byteValue()", "bs.shortValue()"));
            case 0:
                return "(- " + num(d) + ")";
            case 1:
            case 2:
            case 3:
                return "(" + num(d) + " " + pick(List.of("+", "-", "*", "/", "%")) + " " + num(d) + ")";
            case 4:
                return "((" + pick(List.of("byte", "short", "int", "long", "float", "double", "char")) + ") "
                        + num(d) + ")";
            case 5:
                return "abs(" + num(d) + ")";
            case 6:
                return "Math." + pick(List.of("max", "min")) + "(" + num(d) + ", " + num(d) + ")";
            case 7:
                return pick(List.of("dlMaybeInt", "dlMaybeLong")) + "((" + pick(List.of("int", "long")) + ") "
                        + num(d) + ")";
            case 8:
                return "dlMaybeDouble(" + num(d) + ")";
            case 9:
                return "dlBoxedSum(" + pick(List.of("bi", "dlMaybeInt((int) " + num(d) + ")")) + ", "
                        + pick(List.of("bi", "dlMaybeInt((int) " + num(d) + ")")) + ")";
            case 10:
                return pt(d) + "." + pick(List.of("x()", "y()", "maybeX()"));
            case 11:
                return pick(List.of("Tg.maybeLen()", "Str.length()", "IA.length", "IV.size()", "BD.signum()"));
            case 12:
                return "(" + bool(d) + " ? " + num(d) + " : " + num(d) + ")";
            case 13:
                return "dlMaybeChar((char) " + num(d) + ")";
            case 14:
                return "IA[" + pick(List.of("0", "1", "(int) i")) + "]";
            default:
                return pick(NUMERIC_COLUMNS);
        }
    }

    private String bool(final int depth) {
        if (depth == 0 || random.nextInt(4) == 0) {
            switch (random.nextInt(5)) {
                case 0:
                    return pick(List.of("true", "false"));
                case 1:
                    return "Z";
                case 2:
                    return "bz";
                case 3:
                    return "isNull(" + pick(List.of("Str", "Z", "P", "T", "BD", "I", "D", "pnull", "bi", "bm", "bnc",
                            "bnd", pick(BOXED_RESULTS))) + ")";
                default:
                    return "dlMaybeBool((int) " + pick(NUMERIC_COLUMNS) + ")";
            }
        }
        final int d = depth - 1;
        switch (random.nextInt(12)) {
            case 10:
                // a null test on a boxed method result, each way it can be written
                final String box = pick(BOXED_RESULTS);
                return pick(List.of("(" + box + " == null)", "(" + box + " != null)", "(null == " + box + ")",
                        "isNull(" + box + ")"));
            case 11:
                return pick(List.of("bd.isNaN()", "bi.equals(3)", "bz.booleanValue()", "(bz).equals(Z)",
                        "Boolean.TRUE.equals(Z)"));
            case 0:
            case 1:
            case 2:
                return "(" + num(d) + " " + pick(List.of("<", "<=", ">", ">=", "==", "!=")) + " " + num(d) + ")";
            case 3:
                return "(!" + bool(d) + ")";
            case 4:
                return "(" + bool(d) + " " + pick(List.of("&&", "||")) + " " + bool(d) + ")";
            case 5:
                return str(d) + ".startsWith(" + str(d) + ")";
            case 6:
                return "(" + str(d) + " " + pick(List.of("==", "!=")) + " " + str(d) + ")";
            case 7:
                return pt(d) + ".near(" + pt(d) + ")";
            case 8:
                return "(" + bool(d) + " ? " + bool(d) + " : " + bool(d) + ")";
            default:
                return "(" + pt(d) + " " + pick(List.of("==", "!=")) + " " + pick(List.of("null", pt(d))) + ")";
        }
    }

    private String str(final int depth) {
        if (depth == 0 || random.nextInt(4) == 0) {
            switch (random.nextInt(5)) {
                case 0:
                    return pick(List.of("`ab`", "``", "`B`", "`a 'PT1s' b`", "`it's`"));
                case 1:
                    return "Str";
                case 2:
                    return "pstr";
                case 3:
                    return "String.valueOf(" + pick(List.of("I", "D", "C", "Z", "T", "BD", "P", "pnull", "bi", "bm",
                            "bnc", "bf", "bz", "T + 'PT1s'", pick(BOXED_RESULTS))) + ")";
                default:
                    return "Tg.name()";
            }
        }
        final int d = depth - 1;
        switch (random.nextInt(9)) {
            case 7:
                // a Boolean column or box passed to a method overloaded on a primitive and on Object
                return pick(List.of("dlOv(Z)", "dlOv(bz)", "dlOv(dlMaybeBool((int) " + num(d) + "))",
                        "dlOvI(dlMaybeInt((int) " + num(d) + "))", "dlOvI(bi)", "dlOvI(I)", "dlOvI(bm)"));
            case 8:
                return pick(List.of("bi.toString()", "(bc).toString()", "bz.toString()", "bd.toString()"));
            case 0:
            case 1:
                return "(" + str(d) + " + " + pick(List.of(num(d), bool(d), str(d), pt(d))) + ")";
            case 2:
                return str(d) + ".toUpperCase()";
            case 3:
                return "dlMaybeStr((int) " + num(d) + ")";
            case 4:
                return pt(d) + ".label()";
            case 5:
                return "Tg.concat(" + str(d) + ").name()";
            default:
                return "(" + bool(d) + " ? " + str(d) + " : " + str(d) + ")";
        }
    }

    private String pt(final int depth) {
        if (depth == 0 || random.nextInt(3) == 0) {
            return pick(List.of("P", "pp"));
        }
        final int d = depth - 1;
        switch (random.nextInt(3)) {
            case 0:
                return pt(d) + ".shift((int) " + num(d) + ")";
            case 1:
                return "(" + bool(d) + " ? " + pt(d) + " : " + pt(d) + ")";
            default:
                return pick(List.of("P", "pp"));
        }
    }

    private <T> T pick(final List<T> options) {
        return options.get(random.nextInt(options.size()));
    }

    @SafeVarargs
    private final Supplier<String> pick(final Supplier<String>... options) {
        return options[random.nextInt(options.length)];
    }
}
