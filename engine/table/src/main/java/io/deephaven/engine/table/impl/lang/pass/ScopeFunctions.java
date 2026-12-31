//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import groovy.lang.Closure;
import io.deephaven.engine.util.PyCallableWrapper;

import java.util.Map;
import java.util.Optional;

/**
 * The query-scope values a formula can call by name, as {@code f(x)}: today Python callables and Groovy closures.
 */
public final class ScopeFunctions {

    /** A query-scope value callable by name. */
    public interface ScopeFunction {
        /** The return type the function declares, if any. */
        Optional<Class<?>> declaredReturnType();

        /** Throws when the function cannot take arguments of {@code argumentTypes}. */
        void verifyArguments(Class<?>[] argumentTypes);
    }

    private final Map<String, ?> queryScopeValues;

    /**
     * @param queryScopeValues the query-scope values the formula is parsed against, by name; the same snapshot the
     *        parser reads
     */
    public ScopeFunctions(final Map<String, ?> queryScopeValues) {
        this.queryScopeValues = queryScopeValues;
    }

    /** The function the query-scope value {@code name} is, or empty when it is not one. */
    public Optional<ScopeFunction> lookup(final String name) {
        final Object value = queryScopeValues.get(name);
        if (value instanceof PyCallableWrapper) {
            return Optional.of(new PythonFunction((PyCallableWrapper) value));
        }
        if (value instanceof Closure) {
            return Optional.of(CLOSURE);
        }
        return Optional.empty();
    }

    // A Groovy closure declares no return type and accepts any arguments.
    private static final ScopeFunction CLOSURE = new ScopeFunction() {
        @Override
        public Optional<Class<?>> declaredReturnType() {
            return Optional.empty();
        }

        @Override
        public void verifyArguments(final Class<?>[] argumentTypes) {}
    };

    // A Python callable's signature, parsed once and cached on the wrapper.
    private static final class PythonFunction implements ScopeFunction {
        private final PyCallableWrapper wrapper;

        private PythonFunction(final PyCallableWrapper wrapper) {
            this.wrapper = wrapper;
        }

        @Override
        public Optional<Class<?>> declaredReturnType() {
            wrapper.parseSignature();
            return Optional.ofNullable(wrapper.getSignature().getReturnType());
        }

        @Override
        public void verifyArguments(final Class<?>[] argumentTypes) {
            wrapper.parseSignature();
            wrapper.verifyArguments(argumentTypes);
        }
    }
}
