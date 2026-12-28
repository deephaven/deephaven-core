//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import com.github.javaparser.JavaToken;
import com.github.javaparser.TokenRange;
import com.github.javaparser.ast.expr.ArrayAccessExpr;
import com.github.javaparser.ast.expr.BinaryExpr;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.IntegerLiteralExpr;
import io.deephaven.base.Pair;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
import io.deephaven.engine.table.impl.select.ShiftedColumnDefinition;

import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.Predicate;

/**
 * Finds each shifted column read ({@code X_[i-1]}, {@code X_[ii+2]}, {@code X_[i]}) anywhere in a parsed formula, and
 * writes the formula with each one replaced by the shifted column's name. A shifted read is a bare name that resolves
 * to a column array ({@code X_} for a column {@code X}), indexed by {@code i} or {@code ii}, alone or plus or minus an
 * integer literal. Any other name ending in {@code _} (a column, a query-scope variable, {@code foo.bar_}) is an
 * ordinary array read. Everything other than the shifted reads keeps the text it was parsed from.
 * <p>
 * Select, update and where compile the rewritten formula a second time, against a table to which they add the shifted
 * columns.
 */
public final class ShiftedColumnRewriter {

    private ShiftedColumnRewriter() {}

    /**
     * The shifts {@code expression} reads, in order of first appearance; empty when it has none.
     *
     * @param isColumnArray whether a name is a column array
     */
    public static Set<ShiftedColumnDefinition> shifts(final Expression expression,
            final Predicate<String> isColumnArray) {
        final Set<ShiftedColumnDefinition> shifts = new LinkedHashSet<>();
        for (final ArrayAccessExpr access : expression.findAll(ArrayAccessExpr.class)) {
            final ShiftedColumnDefinition shift = shiftOf(access, isColumnArray);
            if (shift != null) {
                shifts.add(shift);
            }
        }
        return shifts;
    }

    /**
     * The formula {@code text}, which parsed to {@code parsed}, with each shifted read replaced by its column's name
     * and each time-literal variable by its literal, and the shifts in order of first appearance; null when it has no
     * shifts.
     *
     * @param literals the time-literal variables' literals, by name
     *        ({@link io.deephaven.time.TimeLiteralReplacedExpression#getLiterals()})
     * @param isColumnArray whether a name is a column array
     */
    // TODO: the literals go back as text only because select and where compile the rewritten formula from a string; a
    // single parse against the shifted columns would need neither (DH-24517).
    public static Pair<String, Set<ShiftedColumnDefinition>> rewrite(final String text, final Expression parsed,
            final Map<String, String> literals, final Predicate<String> isColumnArray) {
        final Set<ShiftedColumnDefinition> shifts = new LinkedHashSet<>();
        final Map<JavaToken, Replacement> byFirstToken = new IdentityHashMap<>();
        for (final ArrayAccessExpr access : parsed.findAll(ArrayAccessExpr.class)) {
            final ShiftedColumnDefinition shift = shiftOf(access, isColumnArray);
            if (shift != null) {
                shifts.add(shift);
                final TokenRange tokens = access.getTokenRange().orElseThrow();
                byFirstToken.put(tokens.getBegin(), new Replacement(tokens.getEnd(), shift.getResultColumnName()));
            }
        }
        if (shifts.isEmpty()) {
            return null;
        }
        // the tokens hold every character the parser read, whitespace and comments included; reads never nest
        JavaToken token = parsed.getTokenRange().orElseThrow().getBegin();
        while (token.getPreviousToken().isPresent()) {
            token = token.getPreviousToken().get();
        }
        final StringBuilder read = new StringBuilder();
        final StringBuilder rewritten = new StringBuilder();
        while (token != null) {
            final Replacement replacement = byFirstToken.get(token);
            JavaToken last = token;
            if (replacement != null) {
                rewritten.append(replacement.name);
                while (last != replacement.lastToken) {
                    read.append(last.getText());
                    last = last.getNextToken().orElseThrow();
                }
            } else {
                rewritten.append(literals.getOrDefault(token.getText(), token.getText()));
            }
            read.append(last.getText());
            token = last.getNextToken().orElse(null);
        }
        // the parser stops reading at the expression's end, leaving only whitespace (JavaExpressionParser)
        if (!text.startsWith(read.toString()) || !text.substring(read.length()).isBlank()) {
            throw new IllegalStateException("Formula tokens differ from the formula: " + read + " vs. " + text);
        }
        rewritten.append(text, read.length(), text.length());
        return new Pair<>(rewritten.toString(), shifts);
    }

    private static final class Replacement {
        private final JavaToken lastToken;
        private final String name;

        private Replacement(final JavaToken lastToken, final String name) {
            this.lastToken = lastToken;
            this.name = name;
        }
    }

    /** The shift {@code n} reads, or null when it is not a shifted read. */
    private static ShiftedColumnDefinition shiftOf(final ArrayAccessExpr n, final Predicate<String> isColumnArray) {
        if (!n.getName().isNameExpr()) {
            return null;
        }
        final String arrayName = n.getName().asNameExpr().getNameAsString();
        if (!arrayName.endsWith("_") || !isColumnArray.test(arrayName)) {
            return null;
        }
        final String column = arrayName.substring(0, arrayName.length() - 1);
        final Expression index = n.getIndex();
        if (isRowVariable(index)) {
            return new ShiftedColumnDefinition(column, 0);
        }
        if (!index.isBinaryExpr()) {
            return null;
        }
        final BinaryExpr offset = index.asBinaryExpr();
        final boolean plus = offset.getOperator() == BinaryExpr.Operator.PLUS;
        if (!isRowVariable(offset.getLeft()) || !(plus || offset.getOperator() == BinaryExpr.Operator.MINUS)
                || !(offset.getRight() instanceof IntegerLiteralExpr)) {
            return null;
        }
        final long amount =
                QueryLanguageParser.parseIntegerLiteral(((IntegerLiteralExpr) offset.getRight()).getValue());
        return new ShiftedColumnDefinition(column, plus ? amount : -amount);
    }

    private static boolean isRowVariable(final Expression e) {
        return e.isNameExpr() && (e.asNameExpr().getNameAsString().equals("i")
                || e.asNameExpr().getNameAsString().equals("ii"));
    }
}
