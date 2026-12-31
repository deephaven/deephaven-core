//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.expr.CastExpr;
import com.github.javaparser.ast.expr.EnclosedExpr;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.LiteralExpr;
import com.github.javaparser.ast.expr.MethodCallExpr;
import com.github.javaparser.ast.expr.NameExpr;
import com.github.javaparser.ast.DataKey;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser.PythonCallVectorizationFailure;
import io.deephaven.engine.util.PyCallableWrapper;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;

import java.util.List;
import java.util.Map;

/**
 * Decides, on the expression as written and typed by {@link TypeAttributor}, which implicit Python calls run
 * vectorized. An implicit Python call is {@code f(x)} for a Python callable {@code f} in the query scope. It can run
 * vectorized when its declared return type is supported, it is the whole expression apart from parentheses, its
 * arguments are names or literals the call does not {@link TypeAttributor#CONVERTED convert}, and their number matches
 * the signature.
 * <p>
 * Out: {@link #VECTORIZED} on a call that runs vectorized, and each called function's
 * {@link PyCallableWrapper#setVectorizable(boolean) vectorizable} flag. A function already vectorized in Python (numba,
 * dh_vectorize) that cannot run vectorized fails the parse with a {@link PythonCallVectorizationFailure}.
 */
public final class PythonCallPass {
    private static final Logger log = LoggerFactory.getLogger(PythonCallPass.class);

    /** On an implicit Python call that runs vectorized. */
    public static final DataKey<Boolean> VECTORIZED = new DataKey<>() {};

    private final Map<String, ?> queryScopeValues;

    /**
     * @param queryScopeValues the query-scope values the formula is parsed against, by name; the same snapshot the
     *        parser reads
     */
    public PythonCallPass(final Map<String, ?> queryScopeValues) {
        this.queryScopeValues = queryScopeValues;
    }

    /** Decides every implicit Python call under {@code root}, innermost first. */
    public void apply(final Expression root) {
        for (final MethodCallExpr call : root.findAll(MethodCallExpr.class, Node.TreeTraversal.POSTORDER)) {
            if (isImplicitPythonCall(call)) {
                decide(call);
            }
        }
    }

    private static boolean isImplicitPythonCall(final MethodCallExpr n) {
        if (n.getScope().isPresent() || !n.containsData(TypeAttributor.MEMBER)) {
            return false;
        }
        final Class<?> declaring = n.getData(TypeAttributor.MEMBER).getDeclaringClass();
        return PyCallableWrapper.class.isAssignableFrom(declaring)
                && OverloadResolver.isPotentialImplicitCall(n.getNameAsString(), declaring);
    }

    private void decide(final MethodCallExpr n) {
        final String name = n.getNameAsString();
        if (!queryScopeValues.containsKey(name)) {
            throw new IllegalStateException("Resolved Python function name " + name + " not found");
        }
        final Object value = queryScopeValues.get(name);
        if (!(value instanceof PyCallableWrapper)) {
            throw new IllegalStateException("Resolved Python function name " + name + " not callable");
        }
        final PyCallableWrapper function = (PyCallableWrapper) value;
        try {
            checkVectorizability(n, function);
        } catch (RuntimeException e) {
            if (function.isVectorized()) {
                throw e;
            }
            function.setVectorizable(false);
            if (log.isDebugEnabled()) {
                log.debug().append("Python function call ").append(n.toString()).append(" is not auto-vectorizable:")
                        .append(e.getMessage()).endl();
            }
            return;
        }
        function.setVectorizable(true);
        n.setData(VECTORIZED, true);
        if (!function.isVectorized() && log.isDebugEnabled()) {
            log.debug().append("Python function call ").append(n.toString()).append(" is auto-vectorizable").endl();
        }
    }

    private static void checkVectorizability(final MethodCallExpr n, final PyCallableWrapper function) {
        function.parseSignature();
        if (!function.isVectorizableReturnType()) {
            throw new PythonCallVectorizationFailure(
                    "Python function return type is not supported: " + function.getSignature().getReturnType());
        }

        // Vectorized functions return arrays, where the formula expects one value: the call must stand alone.
        for (Node parent = n.getParentNode().orElse(null); parent instanceof Expression; parent =
                parent.getParentNode().orElse(null)) {
            if (parent instanceof CastExpr) {
                throw new PythonCallVectorizationFailure(
                        "The return values of Python vectorized functions can't be cast: " + parent);
            }
            if (!(parent instanceof EnclosedExpr)) {
                throw new PythonCallVectorizationFailure(
                        "Python vectorized function can't be used in another expression: " + parent);
            }
        }

        final List<Expression> arguments = n.getArguments();
        for (int i = 0; i < arguments.size(); i++) {
            final Expression argument = arguments.get(i);
            // a converted argument is passed as a conversion call, not a column, variable or constant
            if (!(argument instanceof NameExpr) && !(argument instanceof LiteralExpr)
                    || argument.containsData(TypeAttributor.CONVERTED)) {
                throw new PythonCallVectorizationFailure("Invalid argument at index " + i
                        + ": Python vectorized function arguments can only be columns, variables, and constants: "
                        + argument);
            }
        }

        // vectorization doesn't handle Python variadic arguments
        if (function.getSignature().getParameters().size() != arguments.size()) {
            throw new PythonCallVectorizationFailure("Python function argument count mismatch: " + n + " "
                    + function.getSignature().getParameters().size() + " vs. " + arguments.size());
        }
    }
}
