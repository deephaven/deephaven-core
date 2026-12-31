//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.NameExpr;
import io.deephaven.engine.table.impl.lang.JavaExpressionParser;
import io.deephaven.util.QueryConstants;
import org.junit.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.stream.Collectors;

import static org.junit.Assert.assertTrue;

public class TestNameResolver {

    public static class Holder {
        public static final long FIELD = 1;

        public static class Inner {
        }
    }

    private static final List<Package> PACKAGES = List.of(Math.class.getPackage());
    private static final List<Class<?>> CLASSES = List.of(Objects.class);
    private static final List<Class<?>> STATICS = List.of(QueryConstants.class, Holder.class);

    // Every name in `expression`, in source order, as name:KIND or name:KIND:type; "none" when nothing was recorded.
    private static String bindings(final String expression, final Map<String, Class<?>> variables) {
        final Expression parsed = JavaExpressionParser.parseExpression(expression);
        new NameResolver(PACKAGES, CLASSES, STATICS, variables).resolve(parsed);
        return parsed.findAll(NameExpr.class).stream().map(n -> {
            if (!n.containsData(NameResolver.BINDING)) {
                return n.getNameAsString() + ":none";
            }
            final NameResolver.Binding b = n.getData(NameResolver.BINDING);
            return n.getNameAsString() + ":" + b.kind() + (b.type() == null ? "" : ":" + b.type().getSimpleName());
        }).collect(Collectors.joining(" "));
    }

    private static void check(final List<String> mismatches, final String expression,
            final Map<String, Class<?>> variables, final String expected) {
        final String actual = bindings(expression, variables);
        if (!actual.equals(expected)) {
            mismatches.add(expression + "\n    expected " + expected + "\n    actual   " + actual);
        }
    }

    private static void assertNone(final List<String> mismatches) {
        assertTrue("bindings differ:\n" + String.join("\n", mismatches), mismatches.isEmpty());
    }

    @Test
    public void eachKind() {
        final Map<String, Class<?>> vars = Map.of("X", int.class, "Y", String.class);
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "X + Y", vars, "X:VARIABLE:int Y:VARIABLE:String");
        check(mismatches, "NULL_INT", vars, "NULL_INT:STATIC_IMPORT:int");
        check(mismatches, "FIELD", vars, "FIELD:STATIC_IMPORT:long");
        check(mismatches, "Inner", vars, "Inner:STATIC_IMPORT:Inner");
        check(mismatches, "Objects.isNull(X)", vars, "Objects:CLASS:Objects X:VARIABLE:int");
        check(mismatches, "Math.abs(X)", vars, "Math:CLASS:Math X:VARIABLE:int");
        check(mismatches, "nope", vars, "nope:UNRESOLVED");
        assertNone(mismatches);
    }

    // Variables shadow static imports, and static imports shadow classes.
    @Test
    public void shadowing() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "NULL_INT", Map.of("NULL_INT", String.class), "NULL_INT:VARIABLE:String");
        check(mismatches, "Math", Map.of("Math", int.class), "Math:VARIABLE:int");
        check(mismatches, "Objects", Map.of("Objects", long.class), "Objects:VARIABLE:long");
        assertNone(mismatches);
    }

    // The leading segments of a qualified name are unresolved, not an error; method names are not names.
    @Test
    public void qualifiedNamesAndMethods() {
        final Map<String, Class<?>> vars = Map.of("X", int.class);
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "java.util.Objects.isNull(X)", vars, "java:UNRESOLVED X:VARIABLE:int");
        check(mismatches, "isNull(X)", vars, "X:VARIABLE:int");
        assertNone(mismatches);
    }

    // A dotted name in one NameExpr, which the parser creates (never the user): a fully qualified class or nothing.
    @Test
    public void dottedName() {
        final List<String> mismatches = new ArrayList<>();
        for (final String[] dotted : new String[][] {
                {"io.deephaven.util.QueryConstants", "CLASS:QueryConstants"},
                {"java.util.Objects", "CLASS:Objects"},
                {"no.such.Clazz", "UNRESOLVED"}}) {
            final NameExpr name = new NameExpr(dotted[0]);
            new NameResolver(PACKAGES, CLASSES, STATICS, Map.of()).resolve(name);
            final String actual = name.containsData(NameResolver.BINDING)
                    ? name.getData(NameResolver.BINDING).kind() + (name.getData(NameResolver.BINDING).type() == null
                            ? ""
                            : ":" + name.getData(NameResolver.BINDING).type().getSimpleName())
                    : "none";
            if (!actual.equals(dotted[1])) {
                mismatches.add(dotted[0] + "\n    expected " + dotted[1] + "\n    actual   " + actual);
            }
        }
        assertNone(mismatches);
    }

    // Names anywhere in the tree: arguments, casts, array indexes, conditionals, unary operators, initializers.
    @Test
    public void nestedPositions() {
        final Map<String, Class<?>> vars = Map.of("X", int.class, "X_", int[].class, "i", int.class,
                "Y", String.class, "Z", String.class);
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "Math.abs((long) -X_[i - 1]) > 0 ? Y : Z", vars,
                "Math:CLASS:Math X_:VARIABLE:int[] i:VARIABLE:int Y:VARIABLE:String Z:VARIABLE:String");
        check(mismatches, "new int[] {X, NULL_INT}", vars, "X:VARIABLE:int NULL_INT:STATIC_IMPORT:int");
        assertNone(mismatches);
    }
}
