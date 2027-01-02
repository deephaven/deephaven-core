//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.junit.Assert.assertTrue;

public class TestJavaLiterals {

    /**
     * A backslash starts a unicode escape only after an even number of contiguous backslashes (JLS 3.3). Each source,
     * with its raw backslashes, maps to whether javac would translate an escape in it.
     */
    @Test
    public void testRequireNoUnicodeEscape() {
        final Map<String, Boolean> sources = Map.of(
                "\\u0041", true,
                "\"\\\\u0041\"", false,
                "\"\\\\\\u0041\"", true,
                "\"\\\\\\\\u0041\"", false,
                "a\\uu0041", true,
                "\"\\u\"", true,
                "\"\\n\\\\\"", false,
                // The count restarts after any other character.
                "\"\\t\\u0041\"", true);
        final List<String> mismatches = new ArrayList<>();
        sources.forEach((source, hasEscape) -> {
            boolean threw;
            try {
                JavaLiterals.requireNoUnicodeEscape(source);
                threw = false;
            } catch (IllegalStateException e) {
                threw = true;
            }
            if (threw != hasEscape) {
                mismatches.add(source + ": expected " + (hasEscape ? "rejection" : "acceptance"));
            }
        });
        assertTrue(String.join("\n", mismatches), mismatches.isEmpty());
    }
}
