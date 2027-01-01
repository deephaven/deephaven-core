//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import com.github.javaparser.JavaParser;
import com.github.javaparser.ParseResult;
import com.github.javaparser.ParseStart;
import com.github.javaparser.ParserConfiguration;
import com.github.javaparser.Providers;
import com.github.javaparser.ast.comments.Comment;
import com.github.javaparser.ast.expr.AnnotationExpr;
import com.github.javaparser.ast.expr.AssignExpr;
import com.github.javaparser.ast.expr.BinaryExpr;
import com.github.javaparser.ast.expr.EnclosedExpr;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.LiteralExpr;

import java.io.IOException;
import java.io.StringReader;
import java.util.LinkedList;

/**
 * Helpful class which parses expressions and performs extra "this is exactly one expression" validation
 */
public class JavaExpressionParser {

    /**
     * Parses one expression, translating unicode escapes first (JLS 3.3) as javac does, so the AST holds the tokens
     * javac would read. Literal bodies keep their other escapes; see {@link JavaLiterals}. Comments are removed, and
     * annotations are rejected.
     *
     * @param expression the expression
     * @return the parsed expression
     */
    public static Expression parseExpression(String expression) {
        StringReader sr = new StringReader(expression);
        ParseResult<Expression> result = new JavaParser(new ParserConfiguration().setPreprocessUnicodeEscapes(true))
                .parse(ParseStart.EXPRESSION, Providers.provider(sr));
        if (!result.isSuccessful()) {
            throw new IllegalArgumentException(
                    "Invalid expression " + expression + ": " + result.getProblems().toString());
        }

        Expression expr = result.getResult().orElse(null);

        // let's be certain the string reader was drained; or else we might not have parsed what we thought we did
        try {
            int test;
            while ((test = sr.read()) != -1) {
                if (!Character.isWhitespace(test)) {
                    throw new IllegalArgumentException(
                            "Invalid expression " + expression + " was already terminated after " + expr);
                }
            }
            sr.close();
        } catch (IOException ignored) {
        }
        if (expr != null) {
            // Nothing reads comments, and a printed comment could carry text past the validators: javac translates
            // unicode escapes in comments too, and a reparse may end a comment elsewhere.
            expr.getAllContainedComments().forEach(Comment::remove);
            expr.removeComment();
            // The engine prints some types without their annotations and reprints others with them, so an
            // annotation's literal could carry text past the validators.
            if (expr.findFirst(AnnotationExpr.class).isPresent()) {
                throw new IllegalArgumentException(
                        "Invalid expression " + expression + ": annotations are not supported");
            }
        }
        return expr;
    }

    /**
     * returns true if the expression evaluates to constant value.
     *
     * @param expression the expression to evaluate
     * @return true if the expression evaluates to constant value
     */
    public static boolean isConstantValueExpression(Expression expression) {
        LinkedList<Expression> expressionsQueue = new LinkedList<>();
        expressionsQueue.add(expression);
        while (!expressionsQueue.isEmpty()) {
            Expression currExpr = expressionsQueue.poll();
            if (currExpr instanceof EnclosedExpr) {
                expressionsQueue.add(((EnclosedExpr) currExpr).getInner());
            } else if (currExpr instanceof AssignExpr) {
                expressionsQueue.add(((AssignExpr) currExpr).getValue());
            } else if (currExpr instanceof BinaryExpr) {
                expressionsQueue.add(((BinaryExpr) currExpr).getLeft());
                expressionsQueue.add(((BinaryExpr) currExpr).getRight());
            } else if (!(currExpr instanceof LiteralExpr)) {
                return false;
            }
        }
        return true;
    }
}
