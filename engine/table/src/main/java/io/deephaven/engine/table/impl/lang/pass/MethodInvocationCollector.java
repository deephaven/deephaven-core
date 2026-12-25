//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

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
import java.lang.reflect.Method;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * Lists what a formula uses, for the engine and the gRPC expression validators: the methods and constructors it names,
 * whether it calls a query-scope function implicitly, and the variables it reads. Reads the bound tree after
 * {@link OperatorLowering}, in source order: a call before the calls in its arguments. Reads only.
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

    /** What the expression {@code root} uses. */
    public Used collect(final Expression root) {
        final Used used = new Used();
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
                call((MethodCallExpr) n, used);
            } else if (n instanceof ObjectCreationExpr) {
                if (n.containsData(TypeAttributor.MEMBER)) {
                    used.constructors.add((Constructor<?>) n.getData(TypeAttributor.MEMBER));
                }
            } else if (n instanceof FieldAccessExpr) {
                attributeRead((FieldAccessExpr) n, used);
            } else if (n instanceof NameExpr && n.containsData(NameResolver.BINDING)
                    && n.getData(NameResolver.BINDING).kind() == NameResolver.Kind.VARIABLE) {
                used.variables.add(((NameExpr) n).getNameAsString());
            }
        });
        return used;
    }

    private void call(final MethodCallExpr n, final Used used) {
        // indexing's get is the indexed object's own method, so it is listed as if written
        if (!n.containsData(TypeAttributor.MEMBER) || n.containsData(OperatorLowering.INSERTED)
                && !(n.containsData(OperatorLowering.LOWERED_FROM)
                        && n.getData(OperatorLowering.LOWERED_FROM) instanceof ArrayAccessExpr)) {
            return;
        }
        final Method method = (Method) n.getData(TypeAttributor.MEMBER);
        final String name = n.getNameAsString();
        if (n.getScope().isPresent() && PyCallableWrapper.class.isAssignableFrom(method.getDeclaringClass())
                && !name.equals("call")) {
            // obj.m(x) reads obj's attribute m and calls it
            used.methods.add(getAttribute(n.getScope().get().getData(TypeAttributor.TYPE)));
        }
        used.methods.add(method);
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

    // A field read on a Python object is its getAttribute call.
    private void attributeRead(final FieldAccessExpr n, final Used used) {
        if (n.containsData(TypeAttributor.TYPE) && n.getData(TypeAttributor.TYPE) == PyObject.class
                && n.getScope().containsData(TypeAttributor.TYPE)) {
            used.methods.add(getAttribute(n.getScope().getData(TypeAttributor.TYPE)));
        }
    }

    private Method getAttribute(final Class<?> scopeType) {
        return overloadResolver.resolveMethod(scopeType, QueryLanguageParser.GET_ATTRIBUTE_METHOD_NAME,
                new Class<?>[] {String.class}, new Class<?>[1][]);
    }
}
