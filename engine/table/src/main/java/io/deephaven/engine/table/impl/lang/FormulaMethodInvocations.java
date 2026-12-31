//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import io.deephaven.util.annotations.InternalUseOnly;

import java.lang.reflect.Constructor;
import java.lang.reflect.Method;
import java.util.LinkedHashSet;
import java.util.Set;

/**
 * The methods and constructors a formula uses, each once, in the order the formula names them. Besides the calls and
 * constructors written in the formula, the methods include those the language calls on its behalf that can run user
 * code: the dispatch of a call through a query-scope function ({@code PyCallableWrapper.call}, {@code Closure.call}), a
 * Python attribute read's {@code getAttribute}, and the {@code get} that indexing anything but an array calls.
 * {@link #hasImplicitCalls()} is set for a call that goes through one of those dispatches without naming {@code call}:
 * a query-scope function called as {@code f(x)}, or a method of a Python object called as {@code obj.m(x)}. The
 * functions of operators and casts, and argument conversions, are not listed.
 *
 * <p>
 * <b>Note: this class is not part of the public Deephaven API, and may change without notice.</b>
 * </p>
 */
public class FormulaMethodInvocations {
    private final Set<Method> usedMethods = new LinkedHashSet<>();
    private final Set<Constructor<?>> usedConstructors = new LinkedHashSet<>();
    private boolean usedImplicitCalls = false;

    public Set<Method> getUsedMethods() {
        return usedMethods;
    }

    public Set<Constructor<?>> getUsedConstructors() {
        return usedConstructors;
    }

    public boolean hasImplicitCalls() {
        return usedImplicitCalls;
    }

    @InternalUseOnly
    public void add(final Method method) {
        usedMethods.add(method);
    }

    @InternalUseOnly
    public void add(final Constructor<?> constructor) {
        usedConstructors.add(constructor);
    }

    @InternalUseOnly
    public void setUsedImplicitCall() {
        this.usedImplicitCalls = true;
    }
}
