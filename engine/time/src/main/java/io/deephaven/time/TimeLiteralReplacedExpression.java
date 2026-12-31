//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.time;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * TimeLiteralReplacedExpression is a query expression with time, period, and datetime literals replaced by variables.
 * This contains the converted formula, and the variables' types, values, and the literals they replaced.
 */
public class TimeLiteralReplacedExpression {
    private final String convertedFormula;
    private final HashMap<String, Class<?>> newVariables;
    private final Map<String, Object> values;
    private final Map<String, String> literals;

    /**
     * @param convertedFormula the formula after replacing time, period, and datetime literals with variables
     * @param newVariables the variables' names and types
     * @param values each variable's value, by name
     * @param literals each variable's literal as the formula wrote it, quotes included, by name
     */
    public TimeLiteralReplacedExpression(
            final String convertedFormula,
            final HashMap<String, Class<?>> newVariables,
            final Map<String, Object> values,
            final Map<String, String> literals) {
        this.convertedFormula = convertedFormula;
        this.newVariables = newVariables;
        this.values = Collections.unmodifiableMap(values);
        this.literals = Collections.unmodifiableMap(literals);
    }

    /**
     * Gets the formula after replacing time, period, and datetime literals with variables.
     *
     * @return formula after replacing time, period, and datetime literals with variables.
     */
    public String getConvertedFormula() {
        return convertedFormula;
    }

    /**
     * Gets a map of names and types of new variables.
     *
     * @return a map of names and types of new variables.
     */
    public HashMap<String, Class<?>> getNewVariables() {
        return newVariables;
    }

    /**
     * Gets each new variable's value, by name.
     *
     * @return each new variable's value, by name.
     */
    public Map<String, Object> getValues() {
        return values;
    }

    /**
     * Gets each new variable's literal as the formula wrote it, quotes included, by name.
     *
     * @return each new variable's literal, by name.
     */
    public Map<String, String> getLiterals() {
        return literals;
    }
}
