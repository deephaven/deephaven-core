//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import com.github.javaparser.ast.DataKey;
import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.NodeList;
import com.github.javaparser.ast.expr.ArrayAccessExpr;
import com.github.javaparser.ast.expr.BinaryExpr;
import com.github.javaparser.ast.expr.CastExpr;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.MethodCallExpr;
import com.github.javaparser.ast.expr.UnaryExpr;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
import io.deephaven.util.type.TypeUtils;

import java.lang.reflect.Method;

/**
 * Replaces the operators, casts and indexing that {@link TypeAttributor} bound to a function with calls of it:
 * {@code a + b} becomes {@code plus(a, b)}, {@code a != b} becomes {@code !eq(a, b)}, {@code x == null} becomes
 * {@code isNull(x)}, {@code -x} becomes {@code negate(x)} (unboxing a boxed {@code x} with its {@code xValue()}
 * method), {@code (int) x} becomes {@code intCast(x)} (unboxing first when it also widens), and {@code v[i]} on a
 * non-array becomes {@code v.get(i)}. The rest stay as written: string concatenation, {@code &&}, {@code ||}, operators
 * on two booleans, {@code !} and {@code -} on a boolean, {@code -} on a number literal, reference and redundant casts,
 * and array indexing.
 * <p>
 * Out: each call carries the replaced node's {@link TypeAttributor#TYPE TYPE} and {@link TypeAttributor#MEMBER MEMBER},
 * and {@link #LOWERED_FROM} pointing at it. A call created inside one is not typed, but is bound: an unboxing
 * {@code xValue()} to the box's method, and an unboxing cast function to {@link TypeAttributor#UNBOXING_MEMBER}. Every
 * call this pass creates carries {@link #INSERTED}.
 */
public final class OperatorLowering {

    /** On a call this pass created: the operator, cast or indexing it replaced. */
    public static final DataKey<Node> LOWERED_FROM = new DataKey<>() {};

    /** On every call this pass created: the language calls it, the formula does not name it. */
    public static final DataKey<Boolean> INSERTED = new DataKey<>() {};

    /**
     * On a cast function call whose argument must not be converted for its parameter, so that {@code (int) myInteger}
     * stays {@code intCast(myInteger)} instead of {@code intCast(myInteger.intValue())}.
     */
    public static final DataKey<Boolean> NO_ARGUMENT_CONVERSION = new DataKey<>() {};

    /** Lowers every bound operator, cast and indexing under {@code root}, innermost first. */
    public void apply(final Expression root) {
        for (final Expression n : root.findAll(Expression.class, Node.TreeTraversal.POSTORDER)) {
            if (!n.containsData(TypeAttributor.MEMBER) || !n.containsData(TypeAttributor.TYPE)) {
                continue;
            }
            if (n instanceof BinaryExpr) {
                lowerBinary((BinaryExpr) n);
            } else if (n instanceof UnaryExpr) {
                lowerUnary((UnaryExpr) n);
            } else if (n instanceof CastExpr) {
                lowerCast((CastExpr) n);
            } else if (n instanceof ArrayAccessExpr) {
                final ArrayAccessExpr access = (ArrayAccessExpr) n;
                replace(n, call(access,
                        new MethodCallExpr(access.getName(), "get", NodeList.nodeList(access.getIndex()))));
            }
        }
    }

    private static void lowerBinary(final BinaryExpr n) {
        final BinaryExpr.Operator op = n.getOperator();
        final Expression left = n.getLeft();
        final Expression right = n.getRight();
        final MethodCallExpr call;
        if ((op == BinaryExpr.Operator.EQUALS || op == BinaryExpr.Operator.NOT_EQUALS)
                && (left.isNullLiteralExpr() || right.isNullLiteralExpr())) {
            call = new MethodCallExpr("isNull", left.isNullLiteralExpr() ? right : left);
        } else {
            final boolean isArray = isArrayOperand(left) || isArrayOperand(right);
            final BinaryExpr.Operator function = op == BinaryExpr.Operator.NOT_EQUALS ? BinaryExpr.Operator.EQUALS : op;
            call = new MethodCallExpr(QueryLanguageParser.getOperatorName(function) + (isArray ? "Array" : ""),
                    left, right);
        }
        call(n, call);
        if (op != BinaryExpr.Operator.NOT_EQUALS) {
            replace(n, call);
            return;
        }
        final UnaryExpr not = new UnaryExpr(call, UnaryExpr.Operator.LOGICAL_COMPLEMENT);
        not.setData(TypeAttributor.TYPE, boolean.class);
        replace(n, not);
    }

    private static boolean isArrayOperand(final Expression operand) {
        final Class<?> type = operand.getData(TypeAttributor.TYPE);
        return type.isArray() || QueryLanguageParser.isTypedVector(type);
    }

    private static void lowerUnary(final UnaryExpr n) {
        Expression operand = n.getExpression();
        final Class<?> operandType = operand.getData(TypeAttributor.TYPE);
        if (n.getOperator() == UnaryExpr.Operator.MINUS && TypeUtils.isBoxedType(operandType)) {
            // unbox to the operand's own primitive type, the overload TypeAttributor chose
            final Class<?> unboxed = TypeUtils.getUnboxedType(operandType);
            operand = new MethodCallExpr(operand, unboxed.getName() + "Value");
            operand.setData(TypeAttributor.MEMBER,
                    (Method) ArgumentConversion.unboxing(operandType, unboxed));
            operand.setData(INSERTED, true);
        }
        replace(n, call(n, new MethodCallExpr(
                n.getOperator() == UnaryExpr.Operator.MINUS ? "negate" : "not", operand)));
    }

    private static void lowerCast(final CastExpr n) {
        final Class<?> ret = n.getData(TypeAttributor.TYPE);
        final Class<?> exprType = n.getExpression().getData(TypeAttributor.TYPE);
        final Class<?> unboxedExprType = TypeUtils.isBoxedType(exprType) ? TypeUtils.getUnboxedType(exprType) : null;
        Expression operand = n.getExpression();
        if (unboxedExprType != null && ret.isPrimitive()
                && QueryLanguageParser.isWideningPrimitiveConversion(unboxedExprType, ret)) {
            // unbox, then widen: (long) myInteger is longCast(intCast(myInteger))
            final MethodCallExpr unboxing = new MethodCallExpr(unboxedExprType.getSimpleName() + "Cast", operand);
            unboxing.setData(NO_ARGUMENT_CONVERSION, true);
            unboxing.setData(TypeAttributor.MEMBER, n.getData(TypeAttributor.UNBOXING_MEMBER));
            unboxing.setData(INSERTED, true);
            operand = unboxing;
        }
        final MethodCallExpr call = call(n, new MethodCallExpr(n.getData(TypeAttributor.MEMBER).getName(), operand));
        if (ret.equals(unboxedExprType)) {
            call.setData(NO_ARGUMENT_CONVERSION, true);
        }
        replace(n, call);
    }

    // Gives call original's type and member, and marks it as lowered from original.
    private static MethodCallExpr call(final Expression original, final MethodCallExpr call) {
        call.setData(TypeAttributor.TYPE, original.getData(TypeAttributor.TYPE));
        call.setData(TypeAttributor.MEMBER, original.getData(TypeAttributor.MEMBER));
        call.setData(LOWERED_FROM, original);
        call.setData(INSERTED, true);
        return call;
    }

    private static void replace(final Expression original, final Expression replacement) {
        final Node parent = original.getParentNode().orElseThrow();
        if (!parent.replace(original, replacement)) {
            throw new IllegalStateException(
                    "Could not replace expression within parent of type " + parent.getClass().getSimpleName());
        }
    }
}
