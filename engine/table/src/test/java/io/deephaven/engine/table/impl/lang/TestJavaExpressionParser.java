//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import org.junit.Assert;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;

public class TestJavaExpressionParser {

    /**
     * The engine prints some nodes without their annotations and reprints others with them, so an annotation's literal
     * could carry text past the validators. Formulas have no use for annotations.
     */
    @Test
    public void testAnnotationsAreRejected() {
        Assert.assertNotNull(JavaExpressionParser.parseExpression("\"\".<String>toString()"));

        final String[] annotated = {
                "\"\".<@Foo String>toString()",
                "\"\".<@Foo(\"x\") String>toString()",
                "new @Foo int[0]",
                "new int @Foo [0]",
                "(@Foo String) S",
                "new @Foo Object()",
                "S instanceof @Foo String",
        };
        final List<String> mismatches = new ArrayList<>();
        for (final String expression : annotated) {
            try {
                JavaExpressionParser.parseExpression(expression);
                mismatches.add(expression + ": accepted");
            } catch (IllegalArgumentException e) {
                if (!e.getMessage().contains("annotation")) {
                    mismatches.add(expression + ": rejected for another reason: " + e.getMessage());
                }
            }
        }
        Assert.assertTrue(String.join("\n", mismatches), mismatches.isEmpty());
    }
}
