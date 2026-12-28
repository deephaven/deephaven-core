//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.impl.select.DhFormulaColumn;
import io.deephaven.engine.table.impl.select.QueryScopeParamTypeUtil;
import io.deephaven.vector.ObjectVector;
import org.jetbrains.annotations.NotNull;

import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.util.Arrays;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.function.BiConsumer;

import static io.deephaven.engine.table.impl.select.AbstractFormulaColumn.COLUMN_SUFFIX;

/**
 * The names a formula over a table may read, with their types: the row variables {@code i}, {@code ii} and {@code k},
 * the columns (renamed ones first), the column arrays ({@code X_}), then the query-scope variables; an earlier name
 * hides a later one.
 *
 * @param packageImports wildcard package imports
 * @param classImports individual class imports
 * @param staticImports classes whose static members are imported
 * @param variables each name's type
 * @param variableTypeArguments the type arguments of names whose type is generic
 * @param queryScopeVariables the query-scope variables' values
 * @param columnVariables the names that are row variables, columns or column arrays
 * @param columnArrays the names among {@code columnVariables} that are column arrays: {@code X_} for a column
 *        {@code X}, unless a column is named {@code X_}; only these are read as shifts ({@code X_[i-1]})
 */
public record FormulaEnvironment(
        Collection<Package> packageImports,
        Collection<Class<?>> classImports,
        Collection<Class<?>> staticImports,
        Map<String, Class<?>> variables,
        Map<String, Class<?>[]> variableTypeArguments,
        Map<String, Object> queryScopeVariables,
        Set<String> columnVariables,
        Set<String> columnArrays) {

    /**
     * The environment of a formula over {@code availableColumns}.
     *
     * @param columnRenames outer to inner column names; an outer name is a column too, ahead of the others
     */
    public static FormulaEnvironment of(
            @NotNull final Map<String, ColumnDefinition<?>> availableColumns,
            @NotNull final Map<String, String> columnRenames,
            @NotNull final Collection<Package> packageImports,
            @NotNull final Collection<Class<?>> classImports,
            @NotNull final Collection<Class<?>> staticImports,
            @NotNull final Map<String, Object> queryScopeVariables) {
        final Map<String, Class<?>> possibleVariables = new HashMap<>();
        possibleVariables.put("i", int.class);
        possibleVariables.put("ii", long.class);
        possibleVariables.put("k", long.class);

        final Set<String> columnVariables = new HashSet<>();
        columnVariables.add("i");
        columnVariables.add("ii");
        columnVariables.add("k");

        final Map<String, Class<?>[]> possibleVariableParameterizedTypes = new HashMap<>();

        // Column names get the highest priority.
        final BiConsumer<String, ColumnDefinition<?>> processColumn = (columnName, column) -> {
            if (!columnVariables.add(columnName)) {
                // this column was renamed
                return;
            }

            possibleVariables.put(columnName, column.getDataType());

            final Class<?> compType = column.getComponentType();
            if (compType != null && !compType.isPrimitive()) {
                possibleVariableParameterizedTypes.put(columnName, new Class[] {compType});
            }
        };

        // Renames trump the original columns; so they go first.
        for (Map.Entry<String, String> columnRename : columnRenames.entrySet()) {
            final String columnName = columnRename.getKey();
            final ColumnDefinition<?> column = availableColumns.get(columnRename.getValue());
            processColumn.accept(columnName, column);
        }

        // Now process the original columns.
        for (ColumnDefinition<?> columnDefinition : availableColumns.values()) {
            processColumn.accept(columnDefinition.getName(), columnDefinition);
        }

        // Column arrays come between columns and parameters.
        final Set<String> columnArrays = new HashSet<>();
        final BiConsumer<String, ColumnDefinition<?>> processColumnArray = (columnName, column) -> {
            final String columnArrayName = columnName + COLUMN_SUFFIX;

            if (!columnVariables.add(columnArrayName)) {
                // Either this is a rename or overloads an existing column name.
                return;
            }
            columnArrays.add(columnArrayName);

            final Class<?> vectorType = DhFormulaColumn.getVectorType(column.getDataType());
            possibleVariables.put(columnArrayName, vectorType);

            if (vectorType == ObjectVector.class) {
                possibleVariableParameterizedTypes.put(columnArrayName, new Class[] {column.getDataType()});
            }
        };

        // Renames still trump the original columns; so they go first.
        for (Map.Entry<String, String> columnRename : columnRenames.entrySet()) {
            final String columnName = columnRename.getKey();
            final ColumnDefinition<?> column = availableColumns.get(columnRename.getValue());
            processColumnArray.accept(columnName, column);
        }

        // Now process the original columns.
        for (ColumnDefinition<?> columnDefinition : availableColumns.values()) {
            processColumnArray.accept(columnDefinition.getName(), columnDefinition);
        }

        // Parameters come last.
        for (Map.Entry<String, Object> param : queryScopeVariables.entrySet()) {
            if (possibleVariables.containsKey(param.getKey())) {
                // Columns and column arrays take precedence over parameters.
                continue;
            }

            possibleVariables.put(param.getKey(), QueryScopeParamTypeUtil.getDeclaredClass(param.getValue()));

            Type declaredType = QueryScopeParamTypeUtil.getDeclaredType(param.getValue());
            if (declaredType instanceof ParameterizedType) {
                ParameterizedType pt = (ParameterizedType) declaredType;
                Class<?>[] paramTypes = Arrays.stream(pt.getActualTypeArguments())
                        .map(QueryScopeParamTypeUtil::classFromType)
                        .toArray(Class<?>[]::new);
                possibleVariableParameterizedTypes.put(param.getKey(), paramTypes);
            }
        }

        return new FormulaEnvironment(packageImports, classImports, staticImports, possibleVariables,
                possibleVariableParameterizedTypes, queryScopeVariables, columnVariables, columnArrays);
    }
}
