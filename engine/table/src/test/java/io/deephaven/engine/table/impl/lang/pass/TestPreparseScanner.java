//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import io.deephaven.time.DateTimeUtils;
import io.deephaven.time.TimeLiteralReplacedExpression;
import org.junit.Test;

import java.time.*;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.*;

public class TestPreparseScanner {

    @Test
    public void testConvertExpressionDateTime() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("'2010-01-01T12:34:56.891 NY'");
        assertEquals("_instant0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_instant0", Instant.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(Map.of("_instant0", DateTimeUtils.parseInstant("2010-01-01T12:34:56.891 NY")), tlre.getValues());
    }

    @Test
    public void testConvertExpressionLocalDate() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("'2010-01-01'");
        assertEquals("_localDate0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_localDate0", LocalDate.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(Map.of("_localDate0", LocalDate.of(2010, 1, 1)), tlre.getValues());
    }

    @Test
    public void testConvertExpressionTime() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("'PT12:00'");
        assertEquals("_duration0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_duration0", Duration.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(Map.of("_duration0", Duration.ofHours(12)), tlre.getValues());
    }

    @Test
    public void testConvertExpressionPeriod() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("'P1Y'");
        assertEquals("_period0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_period0", Period.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(Map.of("_period0", Period.ofYears(1)), tlre.getValues());
    }

    @Test
    public void testConvertExpressionDuration() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("'PT1H'");
        assertEquals("_duration0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_duration0", Duration.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(Map.of("_duration0", Duration.ofHours(1)), tlre.getValues());
    }

    @Test
    public void testConvertExpressionLocalTime() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("'12:00'");
        assertEquals("_localTime0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_localTime0", LocalTime.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(Map.of("_localTime0", LocalTime.of(12, 0)), tlre.getValues());
    }

    @Test
    public void testConvertExpressionTimeZone() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("'America/Denver'");
        assertEquals("_timeZone0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_timeZone0", ZoneId.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(Map.of("_timeZone0", ZoneId.of("America/Denver")), tlre.getValues());
    }

    @Test
    public void testConvertExpressionTimeZone2() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("'NY'");
        assertEquals("_timeZone0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_timeZone0", ZoneId.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(Map.of("_timeZone0", DateTimeUtils.parseTimeZone("NY")), tlre.getValues());
    }

    @Test
    public void testConvertExpressionCharLiteral() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("'g'");
        assertEquals("'g'", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(Map.of(), tlre.getValues());
    }

    @Test
    public void testConvertExpressionUnknownThrows() {
        final Exception e = assertThrows(IllegalArgumentException.class, () -> PreparseScanner.preparse("'gg'"));
        assertEquals("Cannot parse literal as a datetime, date, time, duration, period, or timezone: gg",
                e.getMessage());
    }

    @Test
    public void testConvertExpressionTimeAddition() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("'PT12:00' + 'PT04:21'");
        assertEquals("_duration0 + _duration1", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_duration0", Duration.class);
        newVars.put("_duration1", Duration.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(Map.of("_duration0", Duration.ofHours(12), "_duration1", Duration.ofMinutes(4 * 60 + 21)),
                tlre.getValues());
    }

    @Test
    public void testConvertExpressionTimeAddition2() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("'PT12:00' + 'PT4H'");
        assertEquals("_duration0 + _duration1", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_duration0", Duration.class);
        newVars.put("_duration1", Duration.class);
        assertEquals(newVars, tlre.getNewVariables());

        assertEquals(Map.of("_duration0", Duration.ofHours(12), "_duration1", Duration.ofHours(4)),
                tlre.getValues());
    }

    // Each time-literal variable's literal, as written, for printing a formula back.
    @Test
    public void testLiteralsByName() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("T + 'PT1s' > '2024-01-02T00:00 NY'");
        assertEquals(Map.of("_duration0", "'PT1s'", "_instant0", "'2024-01-02T00:00 NY'"), tlre.getLiterals());
        assertEquals(Map.of(), PreparseScanner.preparse("'g' + `PT1s`").getLiterals());
    }

    // A backtick string becomes a double-quoted one; time literals inside either string are left alone.
    @Test
    public void testQuotedTimeLiteralsInsideStringLiteralUnchanged() {
        assertConversions("string literals changed by conversion", new String[][] {
                {"`wait 'PT1s' please`", "\"wait 'PT1s' please\""},
                {"`on '2024-01-02' ok`", "\"on '2024-01-02' ok\""},
                {"`at '12:00' or 'NY'`", "\"at '12:00' or 'NY'\""},
                {"\"wait 'PT1s' please\"", "\"wait 'PT1s' please\""},
                {"\"say \\\"'PT1s'\\\" now\"", "\"say \\\"'PT1s'\\\" now\""},
        });
    }

    @Test
    public void testNonTimeQuotesInsideStringLiteralDoNotThrow() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("`it's Bob's`");
        assertEquals("\"it's Bob's\"", tlre.getConvertedFormula());
        assertEquals(new HashMap<>(), tlre.getNewVariables());
    }

    @Test
    public void testTimeLiteralOutsideStringLiteralStillReplaced() {
        final TimeLiteralReplacedExpression tlre = PreparseScanner.preparse("S.contains(`'PT1s'`) && T > 'PT1s'");
        assertEquals("S.contains(\"'PT1s'\") && T > _duration0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_duration0", Duration.class);
        assertEquals(newVars, tlre.getNewVariables());
    }

    @Test
    public void testOddApostropheInStringLiteralThenTimeLiteral() {
        final TimeLiteralReplacedExpression tlre =
                PreparseScanner.preparse("S.startsWith(`it's`) && T > '2024-01-02'");
        assertEquals("S.startsWith(\"it's\") && T > _localDate0", tlre.getConvertedFormula());

        final HashMap<String, Class<?>> newVars = new HashMap<>();
        newVars.put("_localDate0", LocalDate.class);
        assertEquals(newVars, tlre.getNewVariables());
    }

    @Test
    public void testBacktickInsideOtherLiteralDoesNotOpenString() {
        assertConversions("backtick inside a literal opened a string", new String[][] {
                {"\"a`b\" + 'PT1s'", "\"a`b\" + _duration0"},
                {"c == '`' && T > 'PT1s'", "c == '`' && T > _duration0"},
        });
    }

    // A double quote inside a backtick string is escaped, as is any character after a backslash.
    @Test
    public void testBacktickStringEscapes() {
        assertConversions("backtick string escapes", new String[][] {
                {"`say \"hi\"`", "\"say \\\"hi\\\"\""},
                {"`a\\`b`", "\"a\\`b\""},
                {"`a\\\\`", "\"a\\\\\""},
        });
    }

    // A single = in code becomes ==; other operators that contain = and any = in a literal or comment are left alone.
    @Test
    public void testSingleEquals() {
        assertConversions("single equals", new String[][] {
                {"A = 1", "A == 1"},
                {"A=1", "A==1"},
                {"A == 1", "A == 1"},
                {"A != 1 && A <= 2 && A >= 0", "A != 1 && A <= 2 && A >= 0"},
                {"`a=b` + \"c=d\" + '='", "\"a=b\" + \"c=d\" + '='"},
                {"/* a = b */ A = 1", "/* a = b */ A == 1"},
        });
    }

    @Test
    public void testEscapedCharLiteralsUnchanged() {
        assertConversions("char literals changed by conversion", new String[][] {
                {"c == '\\n'", "c == '\\n'"},
                {"c == '\\t'", "c == '\\t'"},
                {"c == '\\\\'", "c == '\\\\'"},
                {"c == '\\''", "c == '\\''"},
                {"c == '\\\"'", "c == '\\\"'"},
                {"c == '\\u0041'", "c == '\\u0041'"},
        });
    }

    @Test
    public void testEscapedQuoteCharLiteralThenTimeLiteral() {
        assertEquals("c == '\\'' && T > _duration0",
                PreparseScanner.preparse("c == '\\'' && T > 'PT1s'").getConvertedFormula());
    }

    @Test
    public void testEscapedQuoteCharLiteralThenStringLiteral() {
        assertEquals("c == '\\'' && S == \"it's\"",
                PreparseScanner.preparse("c == '\\'' && S == `it's`").getConvertedFormula());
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
                {"/* \" */ `abc`", "/* \" */ \"abc\""},
                {"/* \" */ \"a=b\"", "/* \" */ \"a=b\""},
                {"/* ` */ 1 = 1", "/* ` */ 1 == 1"},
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

    // An unterminated literal or comment runs to the end; an unterminated backtick string still opens with ".
    @Test
    public void testUnterminatedLiteralOrCommentCopiedUnchanged() {
        assertConversions("unterminated text changed", new String[][] {
                {"\"abc 'PT1s'", "\"abc 'PT1s'"},
                {"`abc 'PT1s'", "\"abc 'PT1s'"},
                {"'PT1s' + '", "_duration0 + '"},
                {"1 /* it's 'PT1s'", "1 /* it's 'PT1s'"},
        });
    }

    @Test
    public void testCommentMarkersInsideLiteralsAreNotComments() {
        assertConversions("comment marker inside a literal opened a comment", new String[][] {
                {"`/*` + 'PT1s' + `*/`", "\"/*\" + _duration0 + \"*/\""},
                {"\"//\" + 'PT1s'", "\"//\" + _duration0"},
                {"'/' + 'PT1s'", "'/' + _duration0"},
        });
    }

    // Converts each case's input and fails listing every mismatch, with line terminators shown as \r and \n.
    private static void assertConversions(final String message, final String[][] cases) {
        final List<String> wrong = new ArrayList<>();
        for (final String[] c : cases) {
            try {
                final String converted = PreparseScanner.preparse(c[0]).getConvertedFormula();
                if (!c[1].equals(converted)) {
                    wrong.add(visible(c[0]) + " -> " + visible(converted));
                }
            } catch (RuntimeException e) {
                wrong.add(visible(c[0]) + " -> " + visible(e.getMessage()));
            }
        }
        assertEquals(message, Collections.emptyList(), wrong);
    }

    // A time literal's name skips names the text uses outside literals and comments, and names the caller has taken.
    @Test
    public void testTimeLiteralNamesSkipTakenNames() {
        final String t = "'2020-01-01T00:00:00 UTC'";
        final List<String> mismatches = new ArrayList<>();
        for (final String[] c : new String[][] {
                {"_instant0 > " + t, "", "_instant0 > _instant1"},
                {t + " < _instant0 + _instant1.x", "", "_instant2 < _instant0 + _instant1.x"},
                {"T > " + t, "_instant0", "T > _instant1"},
                {"T > " + t + " && D > 'PT1s'", "_duration0,_instant0,_instant1", "T > _instant2 && D > _duration1"},
                {"S == `_instant0` && T > " + t + " /* _instant0 */", "",
                        "S == \"_instant0\" && T > _instant0 /* _instant0 */"},
                {"X > 1e5 && T > " + t, "", "X > 1e5 && T > _instant0"}}) {
            final List<String> taken = c[1].isEmpty() ? List.of() : List.of(c[1].split(","));
            final String got = PreparseScanner.preparse(c[0], taken::contains).getConvertedFormula();
            if (!c[2].equals(got)) {
                mismatches.add(c[0] + " (taken " + taken + "): " + got);
            }
        }
        assertEquals(List.of(), mismatches);
    }

    private static String visible(final String s) {
        return s.replace("\r", "\\r").replace("\n", "\\n");
    }

}
