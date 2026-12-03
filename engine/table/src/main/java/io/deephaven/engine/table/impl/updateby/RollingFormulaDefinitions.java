//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.updateby;

import io.deephaven.api.Selectable;
import io.deephaven.api.updateby.spec.RollingFormulaSpec;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.TableDefinition;
import io.deephaven.engine.table.impl.MatchPair;
import io.deephaven.engine.table.impl.select.FormulaColumn;
import io.deephaven.engine.table.impl.select.FormulaUtil;
import io.deephaven.engine.table.impl.select.SelectColumn;
import io.deephaven.vector.VectorFactory;
import org.jetbrains.annotations.NotNull;

import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

/**
 * The formulas that {@link RollingFormulaSpec rolling formula} operators compile, and the column definitions they
 * compile them against.
 * <p>
 * Callers that validate a rolling formula before passing it to the engine use these methods to inspect exactly the
 * columns that the engine compiles.
 */
public final class RollingFormulaDefinitions {

    /**
     * The name of the single input column of a rolling formula with a {@link RollingFormulaSpec#paramToken() param
     * token}. The param token in the formula is replaced with this name.
     */
    public static final String PARAM_COLUMN_NAME = "__PARAM_COLUMN__";

    private RollingFormulaDefinitions() {}

    /**
     * Select the input columns of a rolling formula with a {@link RollingFormulaSpec#paramToken() param token}. When
     * {@code columns} is empty, every source column that is not a group-by column is an input. The timestamp column of
     * a time-based window is never an input.
     *
     * @param tableDef the definition of the source table
     * @param spec the rolling formula spec
     * @param columns the output/input pairs of the operation, possibly empty
     * @param groupByColumns the group-by columns of the update by
     * @return the output/input pairs for which the engine creates an operator
     */
    @NotNull
    public static MatchPair[] paramFormulaInputs(
            @NotNull final TableDefinition tableDef,
            @NotNull final RollingFormulaSpec spec,
            @NotNull final MatchPair[] columns,
            @NotNull final MatchPair[] groupByColumns) {
        return paramFormulaInputs(
                UpdateByOperatorFactory.createColumnsToAddIfMissing(tableDef, columns, spec, groupByColumns), spec);
    }

    @NotNull
    static MatchPair[] paramFormulaInputs(@NotNull final MatchPair[] pairs, @NotNull final RollingFormulaSpec spec) {
        if (!spec.revWindowScale().isTimeBased()) {
            return pairs;
        }
        final String timestampCol = spec.revWindowScale().timestampCol();
        return Arrays.stream(pairs)
                .filter(p -> !p.rightColumn().equals(timestampCol))
                .toArray(MatchPair[]::new);
    }

    /**
     * Replace each occurrence of {@code paramToken} in {@code formula} with {@link #PARAM_COLUMN_NAME}.
     *
     * @param formula the formula
     * @param paramToken the param token
     * @return the formula that the engine compiles
     */
    @NotNull
    public static String replaceParamToken(@NotNull final String formula, @NotNull final String paramToken) {
        return FormulaUtil.replaceFormulaTokens(formula, paramToken, PARAM_COLUMN_NAME);
    }

    /**
     * Make the formula column for a rolling formula with a {@link RollingFormulaSpec#paramToken() param token}, whose
     * formula is {@link #replaceParamToken(String, String)}. The result is not initialized; the engine initializes it
     * against {@link #paramFormulaInputDefinitions(Class)}.
     *
     * @param outputColumnName the name of the output column
     * @param formula the formula
     * @param paramToken the param token
     * @return an uninitialized formula column
     */
    @NotNull
    public static FormulaColumn makeParamFormulaColumn(
            @NotNull final String outputColumnName,
            @NotNull final String formula,
            @NotNull final String paramToken) {
        return FormulaColumn.createFormulaColumn(outputColumnName, replaceParamToken(formula, paramToken));
    }

    /**
     * The column definitions that a rolling formula with a {@link RollingFormulaSpec#paramToken() param token} is
     * compiled against: only {@link #PARAM_COLUMN_NAME}, as a vector of the input column's type.
     *
     * @param inputColumnType the data type of the input column
     * @return a map from {@link #PARAM_COLUMN_NAME} to its vector column definition
     */
    @NotNull
    public static Map<String, ColumnDefinition<?>> paramFormulaInputDefinitions(
            @NotNull final Class<?> inputColumnType) {
        return Collections.singletonMap(PARAM_COLUMN_NAME, ColumnDefinition.ofVector(PARAM_COLUMN_NAME,
                VectorFactory.forElementType(inputColumnType).vectorType(), inputColumnType));
    }

    /**
     * Make the select column for a rolling formula without a {@link RollingFormulaSpec#paramToken() param token}. The
     * result is not initialized; the engine initializes it against
     * {@link #multiColumnFormulaInputDefinitions(TableDefinition, Set)}.
     *
     * @param formula the formula, an assignment to the output column
     * @return an uninitialized select column
     */
    @NotNull
    public static SelectColumn makeMultiColumnFormulaColumn(@NotNull final String formula) {
        return SelectColumn.of(Selectable.parse(formula));
    }

    /**
     * The column definitions that a rolling formula without a {@link RollingFormulaSpec#paramToken() param token} is
     * compiled against: each group-by column as its own scalar definition, and every other source column as a vector of
     * its type.
     *
     * @param tableDef the definition of the source table
     * @param groupByColumnNames the names of the group-by columns
     * @return a map from column name to definition, in the order of {@code tableDef}
     */
    @NotNull
    public static Map<String, ColumnDefinition<?>> multiColumnFormulaInputDefinitions(
            @NotNull final TableDefinition tableDef,
            @NotNull final Set<String> groupByColumnNames) {
        final Map<String, ColumnDefinition<?>> result = new LinkedHashMap<>();
        for (final ColumnDefinition<?> cd : tableDef.getColumns()) {
            result.put(cd.getName(), groupByColumnNames.contains(cd.getName())
                    ? cd
                    : ColumnDefinition.ofVector(cd.getName(),
                            VectorFactory.forElementType(cd.getDataType()).vectorType(), cd.getDataType()));
        }
        return result;
    }
}
