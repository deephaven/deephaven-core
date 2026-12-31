//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import io.deephaven.time.DateTimeUtils;
import io.deephaven.time.TimeLiteralReplacedExpression;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.Period;
import java.time.ZoneId;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.function.Function;
import java.util.function.Predicate;

/**
 * Rewrites formula text into Java that JavaParser accepts, in one pass: a time literal ({@code 'PT1s'}) becomes a
 * generated variable, a backtick string becomes a double-quoted string, and a single {@code =} becomes {@code ==}.
 * String, char and backtick literals and comments are read whole, so nothing inside them is rewritten, and a quote
 * inside a comment does not open a string.
 */
public final class PreparseScanner {

    private PreparseScanner() {}

    /**
     * Preparses {@code formula}: the text JavaParser reads, and the time-literal variables it uses. A variable's name
     * is not one the formula's text uses.
     *
     * @throws IllegalArgumentException if a single-quoted literal is neither a char nor a time literal
     */
    public static TimeLiteralReplacedExpression preparse(final String formula) {
        return preparse(formula, name -> false);
    }

    /**
     * Preparses {@code formula}: the text JavaParser reads, and the time-literal variables it uses. A variable's name
     * is neither one the formula's text uses nor one {@code taken} accepts, such as the name of a column or query-scope
     * variable.
     *
     * @throws IllegalArgumentException if a single-quoted literal is neither a char nor a time literal
     */
    public static TimeLiteralReplacedExpression preparse(final String formula, final Predicate<String> taken) {
        final StringBuilder converted = new StringBuilder(formula.length() + 16);
        final HashMap<String, Class<?>> newVariables = new HashMap<>();
        final Map<String, Object> values = new LinkedHashMap<>();
        final Map<String, String> literals = new LinkedHashMap<>();
        final int[] indices = new int[TimeKind.values().length];
        final Set<String> used = identifiers(formula);

        final int len = formula.length();
        int pos = 0;
        while (pos < len) {
            final char c = formula.charAt(pos);
            if (c == '/' && pos + 1 < len && (formula.charAt(pos + 1) == '*' || formula.charAt(pos + 1) == '/')) {
                final int end = endOfComment(formula, pos);
                converted.append(formula, pos, end);
                pos = end;
            } else if (c == '`') {
                pos = backtickString(formula, pos, converted);
            } else if (c == '"') {
                final int end = endOfLiteral(formula, pos);
                final int stop = end < 0 ? len : end;
                converted.append(formula, pos, stop);
                pos = stop;
            } else if (c == '\'') {
                final int end = endOfLiteral(formula, pos);
                if (end < 0) {
                    converted.append(formula, pos, len);
                    break;
                }
                final String content = formula.substring(pos + 1, end - 1);
                if (content.length() <= 1 || content.charAt(0) == '\\') {
                    // a char, an escaped char, or a bad empty one, left for JavaParser
                    converted.append(formula, pos, end);
                } else {
                    Object value = null;
                    TimeKind kind = null;
                    for (final TimeKind candidate : TimeKind.values()) {
                        if ((value = candidate.parse(content)) != null) {
                            kind = candidate;
                            break;
                        }
                    }
                    if (kind == null) {
                        throw new IllegalArgumentException(
                                "Cannot parse literal as a datetime, date, time, duration, period, or timezone: "
                                        + content);
                    }
                    String name;
                    do {
                        name = kind.prefix + indices[kind.ordinal()]++;
                    } while (used.contains(name) || taken.test(name));
                    converted.append(name);
                    newVariables.put(name, kind.type);
                    values.put(name, value);
                    literals.put(name, formula.substring(pos, end));
                }
                pos = end;
            } else {
                converted.append(c);
                if (c == '=') {
                    final char before = pos == 0 ? 0 : formula.charAt(pos - 1);
                    final char after = pos == len - 1 ? 0 : formula.charAt(pos + 1);
                    if (before != '=' && before != '<' && before != '>' && before != '!' && after != '=') {
                        converted.append('=');
                    }
                }
                pos++;
            }
        }
        return new TimeLiteralReplacedExpression(converted.toString(), newVariables, values, literals);
    }

    // The identifiers outside comments and literals, member names included. A number's letters (1e5, 0x1F) are not one.
    private static Set<String> identifiers(final String formula) {
        final Set<String> identifiers = new HashSet<>();
        final int len = formula.length();
        int pos = 0;
        while (pos < len) {
            final char c = formula.charAt(pos);
            if (c == '/' && pos + 1 < len && (formula.charAt(pos + 1) == '*' || formula.charAt(pos + 1) == '/')) {
                pos = endOfComment(formula, pos);
            } else if (c == '`' || c == '"' || c == '\'') {
                final int end = endOfLiteral(formula, pos);
                pos = end < 0 ? len : end;
            } else if (Character.isJavaIdentifierStart(c) || Character.isDigit(c)) {
                int end = pos + 1;
                while (end < len && Character.isJavaIdentifierPart(formula.charAt(end))) {
                    end++;
                }
                if (!Character.isDigit(c)) {
                    identifiers.add(formula.substring(pos, end));
                }
                pos = end;
            } else {
                pos++;
            }
        }
        return identifiers;
    }

    // Appends the backtick string at start as a double-quoted one, escaping its double quotes, and returns the index
    // past it. An unterminated one runs to the end, without a closing quote.
    private static int backtickString(final String formula, final int start, final StringBuilder converted) {
        final int end = endOfLiteral(formula, start);
        final int contentEnd = end < 0 ? formula.length() : end - 1;
        converted.append('"');
        for (int i = start + 1; i < contentEnd; i++) {
            final char c = formula.charAt(i);
            if (c == '\\') {
                converted.append(c);
                if (i + 1 < contentEnd) {
                    converted.append(formula.charAt(++i));
                }
            } else {
                if (c == '"') {
                    converted.append('\\');
                }
                converted.append(c);
            }
        }
        if (end < 0) {
            return formula.length();
        }
        converted.append('"');
        return end;
    }

    /**
     * The index just past the {@code /*} or {@code //} comment that opens at {@code start}, or the formula's length if
     * it is unterminated. A line comment ends before its line terminator ({@code \n} or {@code \r}).
     */
    private static int endOfComment(final String formula, final int start) {
        if (formula.charAt(start + 1) == '*') {
            final int close = formula.indexOf("*/", start + 2);
            return close < 0 ? formula.length() : close + 2;
        }
        for (int i = start + 2; i < formula.length(); i++) {
            final char c = formula.charAt(i);
            if (c == '\n' || c == '\r') {
                return i;
            }
        }
        return formula.length();
    }

    /**
     * The index just past the backtick, double-quoted or single-quoted literal that opens at {@code start}, or -1 if it
     * is unterminated. A backslash escapes the next character.
     */
    private static int endOfLiteral(final String formula, final int start) {
        final char quote = formula.charAt(start);
        for (int i = start + 1; i < formula.length(); i++) {
            final char c = formula.charAt(i);
            if (c == '\\') {
                i++;
            } else if (c == quote) {
                return i + 1;
            }
        }
        return -1;
    }

    /** The kinds of time literal, in the order a literal is tried, with the names they generate. */
    private enum TimeKind {
        INSTANT("_instant", Instant.class, DateTimeUtils::parseInstantQuiet), PERIOD("_period", Period.class,
                DateTimeUtils::parsePeriodQuiet), DURATION("_duration", Duration.class,
                        DateTimeUtils::parseDurationQuiet), LOCAL_DATE("_localDate", LocalDate.class,
                                DateTimeUtils::parseLocalDateQuiet), LOCAL_TIME("_localTime", LocalTime.class,
                                        DateTimeUtils::parseLocalTimeQuiet), TIME_ZONE("_timeZone", ZoneId.class,
                                                DateTimeUtils::parseTimeZoneQuiet);

        private final String prefix;
        private final Class<?> type;
        private final Function<String, Object> parser;

        TimeKind(final String prefix, final Class<?> type, final Function<String, Object> parser) {
            this.prefix = prefix;
            this.type = type;
            this.parser = parser;
        }

        /** The literal's value as this kind, or null when it is not one. */
        private Object parse(final String content) {
            return parser.apply(content);
        }
    }
}
