//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.time;

import org.junit.Test;

import java.time.*;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;

import static org.junit.Assert.*;

public class TestTimeLiteralReplacedExpression {

    @Test
    public void testConvertExpressionDateTime() throws Exception {
        final TimeLiteralReplacedExpression tlre =
                TimeLiteralReplacedExpression.convertExpression("'2010-01-01T12:34:56.891 NY'");
        assertEquals("_instant0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_instant0", Instant.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(
                "        private Instant _instant0=DateTimeUtils.parseInstant(\"2010-01-01T12:34:56.891 NY\");\n",
                tlre.getInstanceVariablesString());
    }

    @Test
    public void testConvertExpressionLocalDate() throws Exception {
        final TimeLiteralReplacedExpression tlre = TimeLiteralReplacedExpression.convertExpression("'2010-01-01'");
        assertEquals("_localDate0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_localDate0", LocalDate.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(
                "        private java.time.LocalDate _localDate0=DateTimeUtils.parseLocalDate(\"2010-01-01\");\n",
                tlre.getInstanceVariablesString());
    }

    @Test
    public void testConvertExpressionTime() throws Exception {
        final TimeLiteralReplacedExpression tlre = TimeLiteralReplacedExpression.convertExpression("'PT12:00'");
        assertEquals("_duration0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_duration0", Duration.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(
                "        private java.time.Duration _duration0=DateTimeUtils.parseDuration(\"PT12:00\");\n",
                tlre.getInstanceVariablesString());
    }

    @Test
    public void testConvertExpressionPeriod() throws Exception {
        final TimeLiteralReplacedExpression tlre = TimeLiteralReplacedExpression.convertExpression("'P1Y'");
        assertEquals("_period0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_period0", Period.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals("        private java.time.Period _period0=DateTimeUtils.parsePeriod(\"P1Y\");\n",
                tlre.getInstanceVariablesString());
    }

    @Test
    public void testConvertExpressionDuration() throws Exception {
        final TimeLiteralReplacedExpression tlre = TimeLiteralReplacedExpression.convertExpression("'PT1H'");
        assertEquals("_duration0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_duration0", Duration.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals("        private java.time.Duration _duration0=DateTimeUtils.parseDuration(\"PT1H\");\n",
                tlre.getInstanceVariablesString());
    }

    @Test
    public void testConvertExpressionLocalTime() throws Exception {
        final TimeLiteralReplacedExpression tlre = TimeLiteralReplacedExpression.convertExpression("'12:00'");
        assertEquals("_localTime0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_localTime0", LocalTime.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(
                "        private java.time.LocalTime _localTime0=DateTimeUtils.parseLocalTime(\"12:00\");\n",
                tlre.getInstanceVariablesString());
    }

    @Test
    public void testConvertExpressionTimeZone() throws Exception {
        final TimeLiteralReplacedExpression tlre = TimeLiteralReplacedExpression.convertExpression("'America/Denver'");
        assertEquals("_timeZone0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_timeZone0", ZoneId.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(
                "        private java.time.ZoneId _timeZone0=DateTimeUtils.parseTimeZone(\"America/Denver\");\n",
                tlre.getInstanceVariablesString());
    }

    @Test
    public void testConvertExpressionTimeZone2() throws Exception {
        final TimeLiteralReplacedExpression tlre = TimeLiteralReplacedExpression.convertExpression("'NY'");
        assertEquals("_timeZone0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_timeZone0", ZoneId.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(
                "        private java.time.ZoneId _timeZone0=DateTimeUtils.parseTimeZone(\"NY\");\n",
                tlre.getInstanceVariablesString());
    }

    @Test
    public void testConvertExpressionCharLiteral() throws Exception {
        final TimeLiteralReplacedExpression tlre = TimeLiteralReplacedExpression.convertExpression("'g'");
        assertEquals("'g'", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals("", tlre.getInstanceVariablesString());
    }

    @Test
    public void testConvertExpressionUnknownThrows() {
        final Exception e =
                assertThrows(Exception.class, () -> TimeLiteralReplacedExpression.convertExpression("'gg'"));
        assertEquals("Cannot parse literal as a datetime, date, time, duration, period, or timezone: gg",
                e.getMessage());
    }

    @Test
    public void testConvertExpressionTimeAddition() throws Exception {
        final TimeLiteralReplacedExpression tlre =
                TimeLiteralReplacedExpression.convertExpression("'PT12:00' + 'PT04:21'");
        assertEquals("_duration0 + _duration1", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_duration0", Duration.class);
        newVars.put("_duration1", Duration.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(
                "        private java.time.Duration _duration0=DateTimeUtils.parseDuration(\"PT12:00\");\n" +
                        "        private java.time.Duration _duration1=DateTimeUtils.parseDuration(\"PT04:21\");\n",
                tlre.getInstanceVariablesString());
    }

    @Test
    public void testConvertExpressionTimeAddition2() throws Exception {
        final TimeLiteralReplacedExpression tlre =
                TimeLiteralReplacedExpression.convertExpression("'PT12:00' + 'PT4H'");
        assertEquals("_duration0 + _duration1", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_duration0", Duration.class);
        newVars.put("_duration1", Duration.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(
                "        private java.time.Duration _duration0=DateTimeUtils.parseDuration(\"PT12:00\");\n" +
                        "        private java.time.Duration _duration1=DateTimeUtils.parseDuration(\"PT4H\");\n",
                tlre.getInstanceVariablesString());
    }

    @Test
    public void testQuotedTimeLiteralsInsideStringLiteralUnchanged() throws Exception {
        final List<String> changed = new ArrayList<>();
        for (final String expression : new String[] {
                "`wait 'PT1s' please`",
                "`on '2024-01-02' ok`",
                "`at '12:00' or 'NY'`",
                "\"wait 'PT1s' please\"",
                "\"say \\\"'PT1s'\\\" now\"",
        }) {
            final TimeLiteralReplacedExpression tlre = TimeLiteralReplacedExpression.convertExpression(expression);
            if (!expression.equals(tlre.getConvertedFormula()) || !tlre.getNewVariables().isEmpty()) {
                changed.add(expression + " -> " + tlre.getConvertedFormula());
            }
        }
        assertEquals("string literals changed by conversion", Collections.emptyList(), changed);
    }

    @Test
    public void testNonTimeQuotesInsideStringLiteralDoNotThrow() throws Exception {
        final TimeLiteralReplacedExpression tlre = TimeLiteralReplacedExpression.convertExpression("`it's Bob's`");
        assertEquals("`it's Bob's`", tlre.getConvertedFormula());
        assertEquals(new HashMap<>(), tlre.getNewVariables());
    }

    @Test
    public void testTimeLiteralOutsideStringLiteralStillReplaced() throws Exception {
        final TimeLiteralReplacedExpression tlre =
                TimeLiteralReplacedExpression.convertExpression("S.contains(`'PT1s'`) && T > 'PT1s'");
        assertEquals("S.contains(`'PT1s'`) && T > _duration0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_duration0", Duration.class);
        assertEquals(newVars, tlre.getNewVariables());
    }

    @Test
    public void testOddApostropheInStringLiteralThenTimeLiteral() throws Exception {
        final TimeLiteralReplacedExpression tlre =
                TimeLiteralReplacedExpression.convertExpression("S.startsWith(`it's`) && T > '2024-01-02'");
        assertEquals("S.startsWith(`it's`) && T > _localDate0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_localDate0", LocalDate.class);
        assertEquals(newVars, tlre.getNewVariables());
    }

    @Test
    public void testBacktickInsideOtherLiteralDoesNotOpenString() throws Exception {
        assertEquals("\"a`b\" + _duration0",
                TimeLiteralReplacedExpression.convertExpression("\"a`b\" + 'PT1s'").getConvertedFormula());
        assertEquals("c == '`' && T > _duration0",
                TimeLiteralReplacedExpression.convertExpression("c == '`' && T > 'PT1s'").getConvertedFormula());
    }

    @Test
    public void testEscapedCharLiteralsUnchanged() {
        final List<String> changed = new ArrayList<>();
        for (final String expression : new String[] {
                "c == '\\n'",
                "c == '\\t'",
                "c == '\\\\'",
                "c == '\\''",
                "c == '\\\"'",
                "c == '\\u0041'",
        }) {
            try {
                final TimeLiteralReplacedExpression tlre = TimeLiteralReplacedExpression.convertExpression(expression);
                if (!expression.equals(tlre.getConvertedFormula()) || !tlre.getNewVariables().isEmpty()) {
                    changed.add(expression + " -> " + tlre.getConvertedFormula());
                }
            } catch (Exception e) {
                changed.add(expression + " -> " + e.getMessage());
            }
        }
        assertEquals("char literals changed by conversion", Collections.emptyList(), changed);
    }

    @Test
    public void testEscapedQuoteCharLiteralThenTimeLiteral() throws Exception {
        assertEquals("c == '\\'' && T > _duration0",
                TimeLiteralReplacedExpression.convertExpression("c == '\\'' && T > 'PT1s'").getConvertedFormula());
    }

    @Test
    public void testEscapedQuoteCharLiteralThenStringLiteral() throws Exception {
        assertEquals("c == '\\'' && S == `it's`",
                TimeLiteralReplacedExpression.convertExpression("c == '\\'' && S == `it's`").getConvertedFormula());
    }

    @Test
    public void testQuotesInsideCommentsIgnored() {
        assertConversions("comments not skipped", new String[][] {
                {"/* \" */ 'PT1s'", "/* \" */ _duration0"},
                {"/* ` */ 'PT1s'", "/* ` */ _duration0"},
                {"/* it's */ 'PT1s'", "/* it's */ _duration0"},
                {"/* 'PT1s' */ 1", "/* 'PT1s' */ 1"},
                {"1 // Bob's 'x'", "1 // Bob's 'x'"},
                {"1 // 'PT1s'", "1 // 'PT1s'"},
                {"'PT1s' // it's", "_duration0 // it's"},
        });
    }

    @Test
    public void testLineCommentEndsAtLineTerminator() {
        assertConversions("line comment not ended at its terminator", new String[][] {
                {"1 // \"\n + 'PT1s'", "1 // \"\n + _duration0"},
                {"1 // it's\n + 'PT1s'", "1 // it's\n + _duration0"},
                {"1 // it's\r + 'PT1s'", "1 // it's\r + _duration0"},
                {"1 // \"\r\n + 'PT1s'", "1 // \"\r\n + _duration0"},
        });
    }

    @Test
    public void testUnterminatedLiteralOrCommentCopiedUnchanged() {
        assertConversions("unterminated text changed", new String[][] {
                {"\"abc 'PT1s'", "\"abc 'PT1s'"},
                {"`abc 'PT1s'", "`abc 'PT1s'"},
                {"'PT1s' + '", "_duration0 + '"},
                {"1 /* it's 'PT1s'", "1 /* it's 'PT1s'"},
        });
    }

    @Test
    public void testCommentMarkersInsideLiteralsAreNotComments() throws Exception {
        assertEquals("`/*` + _duration0 + `*/`",
                TimeLiteralReplacedExpression.convertExpression("`/*` + 'PT1s' + `*/`").getConvertedFormula());
        assertEquals("\"//\" + _duration0",
                TimeLiteralReplacedExpression.convertExpression("\"//\" + 'PT1s'").getConvertedFormula());
        assertEquals("'/' + _duration0",
                TimeLiteralReplacedExpression.convertExpression("'/' + 'PT1s'").getConvertedFormula());
    }

    // Converts each case's input and fails listing every mismatch, with line terminators shown as \r and \n.
    private static void assertConversions(final String message, final String[][] cases) {
        final List<String> wrong = new ArrayList<>();
        for (final String[] c : cases) {
            try {
                final String converted = TimeLiteralReplacedExpression.convertExpression(c[0]).getConvertedFormula();
                if (!c[1].equals(converted)) {
                    wrong.add(visible(c[0]) + " -> " + visible(converted));
                }
            } catch (Exception e) {
                wrong.add(visible(c[0]) + " -> " + visible(e.getMessage()));
            }
        }
        assertEquals(message, Collections.emptyList(), wrong);
    }

    private static String visible(final String s) {
        return s.replace("\r", "\\r").replace("\n", "\\n");
    }

}
