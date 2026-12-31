//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import com.github.javaparser.Position;
import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.expr.ArrayAccessExpr;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.FieldAccessExpr;
import com.github.javaparser.ast.expr.MethodCallExpr;
import com.github.javaparser.ast.expr.NameExpr;
import com.github.javaparser.ast.expr.ObjectCreationExpr;
import io.deephaven.engine.table.impl.lang.FormulaMethodInvocations;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
import io.deephaven.engine.util.PyCallableWrapper;
import org.jpy.PyObject;

import java.lang.reflect.Constructor;
import java.lang.reflect.Executable;
import java.lang.reflect.Method;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;

/**
 * Lists what a formula uses, for the engine and the gRPC expression validators: the methods and constructors it names,
 * whether it calls a query-scope function implicitly, and the variables it reads. Reads the bound tree after
 * {@link OperatorLowering}; lists the methods and constructors in the order the formula names them
 * ({@code S.trim().length()} lists trim, then length), and the variables in the tree's pre-order. Reads only.
 * <p>
 * Listed: each call and constructor the formula names. A call through a query-scope function lists the method that
 * dispatches it ({@code PyCallableWrapper.call}, {@code Closure.call}), and is flagged as implicit when written without
 * {@code call}: {@code f(x)}, or {@code obj.m(x)} on a Python object, which also reads {@code obj}'s attribute
 * {@code m}. A Python attribute read lists its {@code getAttribute}, which can run Python code. Indexing anything but
 * an array ({@code m[k]}) lists the {@code get} it calls, a method of the indexed object. Not listed: what the language
 * calls in the formula's place, the functions of its operators and casts, and the conversions of arguments.
 */
public final class MethodInvocationCollector {

    /** What a formula uses. */
    public static final class Used {
        public final Set<Method> methods = new LinkedHashSet<>();
        public final Set<Constructor<?>> constructors = new LinkedHashSet<>();
        public boolean implicitCalls;
        public final LinkedHashSet<String> variables = new LinkedHashSet<>();

        /** The methods, constructors and implicit-call flag, as the parser's result reports them. */
        public FormulaMethodInvocations invocations() {
            final FormulaMethodInvocations invocations = new FormulaMethodInvocations();
            methods.forEach(invocations::add);
            constructors.forEach(invocations::add);
            if (implicitCalls) {
                invocations.setUsedImplicitCall();
            }
            return invocations;
        }
    }

    private final OverloadResolver overloadResolver;

    /**
     * @param overloadResolver resolves the {@code getAttribute} a Python attribute read or method call makes
     */
    public MethodInvocationCollector(final OverloadResolver overloadResolver) {
        this.overloadResolver = overloadResolver;
    }

    // A method or constructor and where the formula names it; null for a node with no position, listed last.
    private record Named(Executable executable, Position position) {
    }

    /** What the expression {@code root} uses. */
    public Used collect(final Expression root) {
        final Used used = new Used();
        final List<Named> named = new ArrayList<>();
        // the package and class segments of a class name, which a variable of the same name does not reach
        final Set<Node> inClassName = Collections.newSetFromMap(new IdentityHashMap<>());
        for (final FieldAccessExpr className : root.findAll(FieldAccessExpr.class,
                n -> n.containsData(TypeAttributor.CLASS_NAME))) {
            className.getScope().walk(inClassName::add);
        }
        root.walk(Node.TreeTraversal.PREORDER, n -> {
            if (inClassName.contains(n)) {
                return;
            }
            if (n instanceof MethodCallExpr) {
                call((MethodCallExpr) n, used, named);
            } else if (n instanceof ObjectCreationExpr) {
                if (n.containsData(TypeAttributor.MEMBER)) {
                    named.add(new Named((Constructor<?>) n.getData(TypeAttributor.MEMBER),
                            positionOf(((ObjectCreationExpr) n).getType())));
                }
            } else if (n instanceof FieldAccessExpr) {
                attributeRead((FieldAccessExpr) n, named);
            } else if (n instanceof NameExpr && n.containsData(NameResolver.BINDING)
                    && n.getData(NameResolver.BINDING).kind() == NameResolver.Kind.VARIABLE) {
                used.variables.add(((NameExpr) n).getNameAsString());
            }
        });
        // a stable sort, so names at one position, or with none, keep the walk's order
        named.sort(Comparator.comparing(Named::position, Comparator.nullsLast(Comparator.naturalOrder())));
        for (final Named n : named) {
            if (n.executable() instanceof Method) {
                used.methods.add((Method) n.executable());
            } else {
                used.constructors.add((Constructor<?>) n.executable());
            }
        }
        return used;
    }

    // Where the formula names n: its own position, or for a node a pass created, that of the node it was lowered from.
    private static Position positionOf(final Node n) {
        if (n.getBegin().isPresent()) {
            return n.getBegin().get();
        }
        if (n.containsData(OperatorLowering.LOWERED_FROM)) {
            return positionOf(n.getData(OperatorLowering.LOWERED_FROM));
        }
        return null;
    }

    private void call(final MethodCallExpr n, final Used used, final List<Named> named) {
        // indexing's get is the indexed object's own method, so it is listed as if written
        if (!n.containsData(TypeAttributor.MEMBER) || n.containsData(OperatorLowering.INSERTED)
                && !(n.containsData(OperatorLowering.LOWERED_FROM)
                        && n.getData(OperatorLowering.LOWERED_FROM) instanceof ArrayAccessExpr)) {
            return;
        }
        final Method method = (Method) n.getData(TypeAttributor.MEMBER);
        final String name = n.getNameAsString();
        // the method's name, or for indexing's get, the m[k] it was lowered from
        final Position position = n.getName().getBegin().isPresent() ? n.getName().getBegin().get() : positionOf(n);
        if (n.getScope().isPresent() && PyCallableWrapper.class.isAssignableFrom(method.getDeclaringClass())
                && !name.equals("call")) {
            // obj.m(x) reads obj's attribute m and calls it
            named.add(new Named(getAttribute(n.getScope().get().getData(TypeAttributor.TYPE)), position));
        }
        named.add(new Named(method, position));
        if (OverloadResolver.isPotentialImplicitCall(name, method.getDeclaringClass())
                && !(n.getScope().isPresent() && name.equals("call"))) {
            // TODO: DH-20402: figure out how to handle this better
            used.implicitCalls = true;
            if (n.getScope().isEmpty()) {
                // f(x) is f.call(x): the function is a variable
                used.variables.add(name);
            }
        }
    }

    // A field read on a Python object is its getAttribute call, named where the attribute is.
    private void attributeRead(final FieldAccessExpr n, final List<Named> named) {
        if (n.containsData(TypeAttributor.TYPE) && n.getData(TypeAttributor.TYPE) == PyObject.class
                && n.getScope().containsData(TypeAttributor.TYPE)) {
            named.add(new Named(getAttribute(n.getScope().getData(TypeAttributor.TYPE)),
                    n.getName().getBegin().orElse(positionOf(n))));
        }
    }

    private Method getAttribute(final Class<?> scopeType) {
        return overloadResolver.resolveMethod(scopeType, QueryLanguageParser.GET_ATTRIBUTE_METHOD_NAME,
                new Class<?>[] {String.class}, new Class<?>[1][]);
    }
}
