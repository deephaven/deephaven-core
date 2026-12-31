//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.javac;

import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.NodeList;
import com.github.javaparser.ast.ArrayCreationLevel;
import com.github.javaparser.ast.expr.ArrayAccessExpr;
import com.github.javaparser.ast.expr.ArrayCreationExpr;
import com.github.javaparser.ast.expr.ArrayInitializerExpr;
import com.github.javaparser.ast.expr.BinaryExpr;
import com.github.javaparser.ast.expr.BooleanLiteralExpr;
import com.github.javaparser.ast.expr.CastExpr;
import com.github.javaparser.ast.expr.CharLiteralExpr;
import com.github.javaparser.ast.expr.ClassExpr;
import com.github.javaparser.ast.expr.ConditionalExpr;
import com.github.javaparser.ast.expr.DoubleLiteralExpr;
import com.github.javaparser.ast.expr.EnclosedExpr;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.FieldAccessExpr;
import com.github.javaparser.ast.expr.IntegerLiteralExpr;
import com.github.javaparser.ast.expr.LongLiteralExpr;
import com.github.javaparser.ast.expr.MethodCallExpr;
import com.github.javaparser.ast.expr.NameExpr;
import com.github.javaparser.ast.expr.NullLiteralExpr;
import com.github.javaparser.ast.expr.ObjectCreationExpr;
import com.github.javaparser.ast.expr.StringLiteralExpr;
import com.github.javaparser.ast.expr.UnaryExpr;
import com.github.javaparser.ast.stmt.ExpressionStmt;
import com.github.javaparser.ast.type.ArrayType;
import com.github.javaparser.ast.type.ClassOrInterfaceType;
import com.github.javaparser.ast.type.PrimitiveType;
import com.github.javaparser.ast.visitor.VoidVisitorWithDefaults;
import io.deephaven.engine.table.impl.lang.pass.TypeAttributor;

/**
 * Prints an expression tree that {@code QueryLanguageParser} has rewritten as the Java source the formula and filter
 * templates embed. Handles only the node types that can remain after the rewrite, and throws on any other.
 */
public final class JavaSourcePrinter extends VoidVisitorWithDefaults<StringBuilder> {

    private static final JavaSourcePrinter INSTANCE = new JavaSourcePrinter();

    /** The Java source for {@code node}. */
    public static String print(final Node node) {
        final StringBuilder out = new StringBuilder();
        node.accept(INSTANCE, out);
        return out.toString();
    }

    private JavaSourcePrinter() {}

    @Override
    public void defaultAction(final Node n, final StringBuilder out) {
        throw new UnsupportedOperationException("Cannot print " + n.getClass().getSimpleName() + ": " + n);
    }

    @Override
    public void defaultAction(final NodeList n, final StringBuilder out) {
        throw new UnsupportedOperationException("Cannot print a node list: " + n);
    }

    private void printArguments(final NodeList<Expression> arguments, final StringBuilder out) {
        out.append('(');
        for (int i = 0; i < arguments.size(); i++) {
            if (i > 0) {
                out.append(", ");
            }
            arguments.get(i).accept(this, out);
        }
        out.append(')');
    }

    // ---------- names, types and literals ----------

    @Override
    public void visit(final NameExpr n, final StringBuilder out) {
        out.append(n.getNameAsString());
    }

    @Override
    public void visit(final PrimitiveType n, final StringBuilder out) {
        out.append(n.asString());
    }

    @Override
    public void visit(final ClassOrInterfaceType n, final StringBuilder out) {
        out.append(n);
    }

    @Override
    public void visit(final ArrayType n, final StringBuilder out) {
        n.getElementType().accept(this, out);
        for (int i = 0; i < n.getArrayLevel(); i++) {
            out.append("[]");
        }
    }

    @Override
    public void visit(final CharLiteralExpr n, final StringBuilder out) {
        out.append('\'').append(n.getValue()).append('\'');
    }

    @Override
    public void visit(final StringLiteralExpr n, final StringBuilder out) {
        out.append('"').append(n.getValue()).append('"');
    }

    @Override
    public void visit(final DoubleLiteralExpr n, final StringBuilder out) {
        out.append(n.getValue());
    }

    @Override
    public void visit(final IntegerLiteralExpr n, final StringBuilder out) {
        out.append(n.getValue());
    }

    @Override
    public void visit(final LongLiteralExpr n, final StringBuilder out) {
        out.append(n.getValue());
    }

    @Override
    public void visit(final BooleanLiteralExpr n, final StringBuilder out) {
        out.append(n.getValue());
    }

    @Override
    public void visit(final NullLiteralExpr n, final StringBuilder out) {
        out.append("null");
    }

    // ---------- operators ----------

    @Override
    public void visit(final BinaryExpr n, final StringBuilder out) {
        n.getLeft().accept(this, out);
        out.append(' ').append(n.getOperator().asString()).append(' ');
        n.getRight().accept(this, out);
    }

    @Override
    public void visit(final UnaryExpr n, final StringBuilder out) {
        if (TypeAttributor.isNegatedNumberLiteral(n)) {
            // the space keeps - -1 from printing as a decrement
            out.append(n.getExpression().isUnaryExpr() ? "- " : "-");
        } else if (n.getOperator() == UnaryExpr.Operator.LOGICAL_COMPLEMENT) {
            out.append('!');
        } else {
            defaultAction(n, out);
        }
        n.getExpression().accept(this, out);
    }

    @Override
    public void visit(final CastExpr n, final StringBuilder out) {
        out.append('(').append(n.getType()).append(") ");
        n.getExpression().accept(this, out);
    }

    @Override
    public void visit(final ConditionalExpr n, final StringBuilder out) {
        n.getCondition().accept(this, out);
        out.append(" ? ");
        n.getThenExpr().accept(this, out);
        out.append(" : ");
        n.getElseExpr().accept(this, out);
    }

    @Override
    public void visit(final EnclosedExpr n, final StringBuilder out) {
        out.append('(');
        n.getInner().accept(this, out);
        out.append(')');
    }

    // ---------- member access, calls and creation ----------

    @Override
    public void visit(final ArrayAccessExpr n, final StringBuilder out) {
        n.getName().accept(this, out);
        out.append('[');
        n.getIndex().accept(this, out);
        out.append(']');
    }

    @Override
    public void visit(final FieldAccessExpr n, final StringBuilder out) {
        n.getScope().accept(this, out);
        out.append('.').append(n.getNameAsString());
    }

    @Override
    public void visit(final MethodCallExpr n, final StringBuilder out) {
        n.getScope().ifPresent(scope -> {
            scope.accept(this, out);
            out.append('.');
        });
        n.getTypeArguments().ifPresent(typeArguments -> {
            out.append('<');
            for (int i = 0; i < typeArguments.size(); i++) {
                if (i > 0) {
                    out.append(", ");
                }
                out.append(typeArguments.get(i).asString());
            }
            out.append('>');
        });
        out.append(n.getNameAsString());
        printArguments(n.getArguments(), out);
    }

    @Override
    public void visit(final ObjectCreationExpr n, final StringBuilder out) {
        if (n.getAnonymousClassBody().isPresent() || n.getScope().isPresent()) {
            defaultAction(n, out);
        }
        out.append("new ");
        n.getType().accept(this, out);
        printArguments(n.getArguments(), out);
    }

    @Override
    public void visit(final ArrayCreationExpr n, final StringBuilder out) {
        out.append("new ");
        n.getElementType().accept(this, out);
        for (final ArrayCreationLevel level : n.getLevels()) {
            level.accept(this, out);
        }
        n.getInitializer().ifPresent(initializer -> {
            out.append(' ');
            initializer.accept(this, out);
        });
    }

    @Override
    public void visit(final ArrayCreationLevel n, final StringBuilder out) {
        out.append('[');
        n.getDimension().ifPresent(dimension -> dimension.accept(this, out));
        out.append(']');
    }

    @Override
    public void visit(final ArrayInitializerExpr n, final StringBuilder out) {
        out.append("{ ");
        final NodeList<Expression> values = n.getValues();
        for (int i = 0; i < values.size(); i++) {
            if (i > 0) {
                out.append(", ");
            }
            values.get(i).accept(this, out);
        }
        out.append(" }");
    }

    @Override
    public void visit(final ClassExpr n, final StringBuilder out) {
        n.getType().accept(this, out);
        out.append(".class");
    }

    @Override
    public void visit(final ExpressionStmt n, final StringBuilder out) {
        n.getExpression().accept(this, out);
        out.append(';');
    }
}
