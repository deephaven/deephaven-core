//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.time;

import java.time.*;
import java.util.HashMap;

// TODO: Move?

/**
 * TimeLiteralReplacedExpression is a query expression with time, period, and datetime literals replaced by instance
 * variables. This contains the converted formula, instance variable declarations, and a map of types of the instance
 * variables.
 */
public class TimeLiteralReplacedExpression {
    private final String convertedFormula;
    private final String instanceVariablesString;
    private final HashMap<String, Class<?>> newVariables;

    private TimeLiteralReplacedExpression(
            String convertedFormula, String instanceVariablesString, HashMap<String, Class<?>> newVariables) {
        this.convertedFormula = convertedFormula;
        this.instanceVariablesString = instanceVariablesString;
        this.newVariables = newVariables;
    }

    /**
     * Gets the formula after replacing time, period, and datetime literals with variables.
     *
     * @return formula after replacing time, period, and datetime literals with variables.
     */
    public String getConvertedFormula() {
        return convertedFormula;
    }

    /**
     * An expression that declares new instance variables.
     *
     * @return expression that declares new instance variables.
     */
    public String getInstanceVariablesString() {
        return instanceVariablesString;
    }

    /**
     * Gets a map of names and types of new instance variables.
     *
     * @return a map of names and types of new instance variables.
     */
    public HashMap<String, Class<?>> getNewVariables() {
        return newVariables;
    }

    /**
     * Converts a query expression to a {@link TimeLiteralReplacedExpression}, where the time, period, and datetime
     * literals are replaced by instance variables. Single-quoted text inside a backtick or double-quoted string
     * literal, or inside a comment, is left unchanged.
     *
     * @param expression query expression to convert.
     * @return a {@link TimeLiteralReplacedExpression} where time, period, and datetime literals have been replaced by
     *         instance variables.
     * @throws Exception If any error occurs or a literal value cannot be parsed.
     */
    // TODO: This should probably be handled in LanguageParser.accept(CharLiteralExpr, StringBuilder).
    public static TimeLiteralReplacedExpression convertExpression(String expression) throws Exception {
        final StringBuilder instanceVariablesString = new StringBuilder();
        final HashMap<String, Class<?>> newVariables = new HashMap<>();

        final StringBuilder convertedFormula = new StringBuilder();

        int localDateIndex = 0;
        int dateTimeIndex = 0;
        int nanosIndex = 0;
        int periodIndex = 0;
        int durationIndex = 0;
        int tzIndex = 0;

        final int len = expression.length();
        int pos = 0;
        while (pos < len) {
            final char c = expression.charAt(pos);
            if (c == '/' && pos + 1 < len && (expression.charAt(pos + 1) == '*' || expression.charAt(pos + 1) == '/')) {
                final int commentEnd = endOfComment(expression, pos);
                convertedFormula.append(expression, pos, commentEnd);
                pos = commentEnd;
                continue;
            }
            if (c != '`' && c != '"' && c != '\'') {
                convertedFormula.append(c);
                pos++;
                continue;
            }
            final int end = endOfLiteral(expression, pos);
            if (end < 0) {
                convertedFormula.append(expression, pos, len);
                break;
            }
            if (c != '\'') {
                convertedFormula.append(expression, pos, end);
                pos = end;
                continue;
            }

            final String s = expression.substring(pos + 1, end - 1);
            pos = end;

            if (s.length() <= 1 || s.charAt(0) == '\\') {
                // leave chars, escaped chars, and also bad empty ones alone
                convertedFormula.append('\'').append(s).append('\'');
            } else if (DateTimeUtils.parseInstantQuiet(s) != null) {
                convertedFormula.append("_instant").append(dateTimeIndex);
                instanceVariablesString.append("        private Instant _instant").append(dateTimeIndex)
                        .append("=DateTimeUtils.parseInstant(\"").append(s).append("\");\n");
                newVariables.put("_instant" + dateTimeIndex, Instant.class);

                dateTimeIndex++;
            } else if (DateTimeUtils.parsePeriodQuiet(s) != null) {
                convertedFormula.append("_period").append(periodIndex);
                instanceVariablesString.append("        private java.time.Period _period").append(periodIndex)
                        .append("=DateTimeUtils.parsePeriod(\"").append(s).append("\");\n");
                newVariables.put("_period" + periodIndex, Period.class);

                periodIndex++;
            } else if (DateTimeUtils.parseDurationQuiet(s) != null) {
                convertedFormula.append("_duration").append(durationIndex);
                instanceVariablesString.append("        private java.time.Duration _duration").append(durationIndex)
                        .append("=DateTimeUtils.parseDuration(\"").append(s).append("\");\n");
                newVariables.put("_duration" + durationIndex, Duration.class);

                durationIndex++;
            } else if (DateTimeUtils.parseLocalDateQuiet(s) != null) {
                convertedFormula.append("_localDate").append(localDateIndex);
                instanceVariablesString.append("        private java.time.LocalDate _localDate").append(localDateIndex)
                        .append("=DateTimeUtils.parseLocalDate(\"").append(s).append("\");\n");
                newVariables.put("_localDate" + localDateIndex, LocalDate.class);
                localDateIndex++;
            } else if (DateTimeUtils.parseLocalTimeQuiet(s) != null) {
                convertedFormula.append("_localTime").append(nanosIndex);
                instanceVariablesString.append("        private java.time.LocalTime _localTime").append(nanosIndex)
                        .append("=DateTimeUtils.parseLocalTime(\"").append(s).append("\");\n");
                newVariables.put("_localTime" + nanosIndex, LocalTime.class);
                nanosIndex++;
            } else if (DateTimeUtils.parseTimeZoneQuiet(s) != null) {
                convertedFormula.append("_timeZone").append(tzIndex);
                instanceVariablesString.append("        private java.time.ZoneId _timeZone").append(tzIndex)
                        .append("=DateTimeUtils.parseTimeZone(\"").append(s).append("\");\n");
                newVariables.put("_timeZone" + tzIndex, ZoneId.class);
                tzIndex++;
            } else {
                throw new Exception(
                        "Cannot parse literal as a datetime, date, time, duration, period, or timezone: " + s);
            }
        }

        return new TimeLiteralReplacedExpression(
                convertedFormula.toString(), instanceVariablesString.toString(), newVariables);
    }

    /**
     * Returns the index just past the {@code /*} or {@code //} comment that opens at {@code start}, or the expression's
     * length if it is unterminated. A line comment ends before its line terminator ({@code \n} or {@code \r}).
     */
    private static int endOfComment(final String expression, final int start) {
        if (expression.charAt(start + 1) == '*') {
            final int close = expression.indexOf("*/", start + 2);
            return close < 0 ? expression.length() : close + 2;
        }
        for (int i = start + 2; i < expression.length(); i++) {
            final char c = expression.charAt(i);
            if (c == '\n' || c == '\r') {
                return i;
            }
        }
        return expression.length();
    }

    /**
     * Returns the index just past the backtick, double-quoted, or single-quoted literal that opens at {@code start}, or
     * -1 if it is unterminated. A backslash escapes the next character, as in
     * {@code QueryLanguageParser.convertBackticks}.
     */
    private static int endOfLiteral(final String expression, final int start) {
        final char quote = expression.charAt(start);
        for (int i = start + 1; i < expression.length(); i++) {
            final char c = expression.charAt(i);
            if (c == '\\') {
                i++;
            } else if (c == quote) {
                return i + 1;
            }
        }
        return -1;
    }

}
