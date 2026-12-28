//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.expr.Expression;
import io.deephaven.base.Pair;
import io.deephaven.engine.table.impl.lang.pass.ClassLookup;
import io.deephaven.engine.table.impl.lang.pass.MethodInvocationCollector;
import io.deephaven.engine.table.impl.lang.pass.NameResolver;
import io.deephaven.engine.table.impl.lang.pass.OverloadResolver;
import io.deephaven.engine.table.impl.select.ShiftedColumnDefinition;
import io.deephaven.time.TimeLiteralReplacedExpression;
import org.jetbrains.annotations.Nullable;

import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * What {@link FormulaFrontEnd} learns about a formula, for a backend to compile: the bound and lowered tree, the names
 * and values it reads, and the methods it calls. Holds no generated source.
 *
 * @param inputExpression the formula as the user wrote it
 * @param convertedExpression the text JavaParser read: time literals replaced by their variables, backticks and single
 *        {@code =} converted
 * @param preparsed the time literals' variables, values and literals
 * @param variables the caller's variables, columns included, with the time literals' added
 * @param variableTypeArguments the caller's variables' type arguments
 * @param queryScopeVariables the caller's query-scope values, with the time literals' added
 * @param columnVariables the names among the variables that are columns
 * @param nameResolver the resolver that bound the tree's names
 * @param classLookup the class lookup for the formula's imports
 * @param overloadResolver the resolver that chose the tree's methods
 * @param rootHolder holds the root, which lowering may replace, as its only child
 * @param type the root's type as TypeAttributor gives it; null when TypeAttributor leaves it untyped, for a construct
 *        it does not cover, which the javac backend rejects
 * @param isConstantValueExpression whether the formula is a constant
 * @param shiftedColumnDefinitions the formula with its shifted reads replaced, and the shifts; null without shifts
 * @param used the methods, constructors, implicit-call flag and variables, in encounter order
 * @param userNodes the nodes as parsed, for the test-mode type check; null outside it
 */
record TypedFormula(
        String inputExpression,
        String convertedExpression,
        TimeLiteralReplacedExpression preparsed,
        Map<String, Class<?>> variables,
        Map<String, Class<?>[]> variableTypeArguments,
        Map<String, Object> queryScopeVariables,
        Set<String> columnVariables,
        NameResolver nameResolver,
        ClassLookup classLookup,
        OverloadResolver overloadResolver,
        Node rootHolder,
        @Nullable Class<?> type,
        boolean isConstantValueExpression,
        @Nullable Pair<String, Set<ShiftedColumnDefinition>> shiftedColumnDefinitions,
        MethodInvocationCollector.Used used,
        @Nullable List<Node> userNodes) {

    /** The root, after lowering. */
    Node root() {
        return rootHolder.getChildNodes().get(0);
    }

    /**
     * This formula with a copy of its tree, for a reader that must not see another's rewrites. The copy shares the
     * nodes' data, including {@link io.deephaven.engine.table.impl.lang.pass.OperatorLowering#LOWERED_FROM}'s
     * pre-lowering nodes, which neither tree holds; it has no user nodes, since only the javac shaping's check reads
     * them.
     */
    TypedFormula copy() {
        final Expression rootCopy = ((Expression) root()).clone();
        final Node holderCopy = new QueryLanguageParser.WrapperNode(rootCopy);
        rootCopy.setParentNode(holderCopy);
        return new TypedFormula(inputExpression, convertedExpression, preparsed, variables, variableTypeArguments,
                queryScopeVariables, columnVariables, nameResolver, classLookup, overloadResolver, holderCopy, type,
                isConstantValueExpression, shiftedColumnDefinitions, used, null);
    }
}
