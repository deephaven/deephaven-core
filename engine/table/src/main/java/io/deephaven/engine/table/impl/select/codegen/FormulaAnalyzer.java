//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.select.codegen;

import io.deephaven.api.util.NameValidator;
import io.deephaven.engine.context.ExecutionContext;
import io.deephaven.engine.context.QueryLibrary;
import io.deephaven.engine.table.ColumnDefinition;
import io.deephaven.engine.table.impl.lang.FormulaEnvironment;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
import io.deephaven.engine.table.impl.select.DhFormulaColumn;
import io.deephaven.engine.table.impl.select.formula.FormulaSourceDescriptor;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import org.jetbrains.annotations.NotNull;

import java.util.*;

public class FormulaAnalyzer {
    private static final Logger log = LoggerFactory.getLogger(FormulaAnalyzer.class);

    /**
     * A container to hold a single copy of imports required to compile formulas for one operation.
     */
    public static final class Imports {
        private final Map<String, Object> queryScopeVariables;
        private final Collection<Package> packageImports;
        private final Collection<Class<?>> classImports;
        private final Collection<Class<?>> staticImports;

        public Imports() {
            final ExecutionContext context = ExecutionContext.getContext();
            queryScopeVariables = Collections.unmodifiableMap(
                    context.getQueryScope().toMap((name, value) -> NameValidator.isValidQueryParameterName(name)));
            final QueryLibrary queryLibrary = context.getQueryLibrary();
            packageImports = Set.copyOf(queryLibrary.getPackageImports());
            classImports = Set.copyOf(queryLibrary.getClassImports());
            staticImports = Set.copyOf(queryLibrary.getStaticImports());
        }

        private Imports(
                final Map<String, Object> queryScopeVariables,
                final Collection<Package> packageImports,
                final Collection<Class<?>> classImports,
                final Collection<Class<?>> staticImports) {
            this.queryScopeVariables = queryScopeVariables;
            this.packageImports = packageImports;
            this.classImports = classImports;
            this.staticImports = staticImports;
        }

        /**
         * @param queryScopeVariables the query-scope variables to offer in place of this snapshot's variables
         * @return a snapshot with this snapshot's package, class and static imports, and {@code queryScopeVariables} as
         *         the query-scope variables
         */
        public Imports withQueryScopeVariables(@NotNull final Map<String, Object> queryScopeVariables) {
            return new Imports(Collections.unmodifiableMap(queryScopeVariables), packageImports, classImports,
                    staticImports);
        }

        public Map<String, Object> getQueryScopeVariables() {
            return queryScopeVariables;
        }

        public Collection<Package> getPackageImports() {
            return packageImports;
        }

        public Collection<Class<?>> getClassImports() {
            return classImports;
        }

        public Collection<Class<?>> getStaticImports() {
            return staticImports;
        }
    }

    public static Result analyze(final String rawFormulaString,
            final Map<String, ColumnDefinition<?>> columnDefinitionMap,
            final QueryLanguageParser.Result queryLanguageResult) {

        log.debug().append("Expression (after language conversion) : ")
                .append(queryLanguageResult.getConvertedExpression())
                .append(" isConstantValueExpression=").append(queryLanguageResult.isConstantValueExpression())
                .endl();

        final FormulaSourceDescriptor descriptor = describe(columnDefinitionMap,
                queryLanguageResult.getVariablesUsed(), queryLanguageResult.getPossibleParams(),
                queryLanguageResult.getType());
        return new Result(descriptor, rawFormulaString, queryLanguageResult.getConvertedExpression(),
                queryLanguageResult.isConstantValueExpression());
    }

    /**
     * What a formula reads, for any backend: of {@code variablesUsed}, the row variables and columns, the column arrays
     * (by column name), and the query-scope variables; and its result type, a {@code boolean} boxed.
     */
    public static FormulaSourceDescriptor describe(final Map<String, ColumnDefinition<?>> columnDefinitionMap,
            final Collection<String> variablesUsed, final Map<String, Object> possibleParams,
            final Class<?> type) {
        final List<String> usedColumns = new ArrayList<>();
        final List<String> userParams = new ArrayList<>();
        final List<String> usedColumnArrays = new ArrayList<>();
        for (String variable : variablesUsed) {
            final String colSuffix = DhFormulaColumn.COLUMN_SUFFIX;
            final String bareName;
            if (variable.equals("i") || variable.equals("ii") || variable.equals("k")) {
                usedColumns.add(variable);
            } else if (columnDefinitionMap.get(variable) != null) {
                usedColumns.add(variable);
            } else if (variable.endsWith(colSuffix) &&
                    null != columnDefinitionMap
                            .get(bareName = variable.substring(0, variable.length() - colSuffix.length()))) {
                usedColumnArrays.add(bareName);
            } else if (possibleParams.containsKey(variable)) {
                userParams.add(variable);
            }
        }
        Class<?> returnedType = type;
        if (returnedType == boolean.class) {
            returnedType = Boolean.class;
        }
        return new FormulaSourceDescriptor(returnedType,
                usedColumns.toArray(String[]::new),
                usedColumnArrays.toArray(String[]::new),
                userParams.toArray(String[]::new));
    }

    /**
     * Get the compiled formula for a given formula string.
     *
     * @param formulaString The raw formula string
     * @param availableColumns The columns available for use in the formula
     * @param columnRenames Outer to inner column name mapping
     * @param imports The query scope variables, package, class, and static imports
     * @return The parsed formula {@link QueryLanguageParser.Result result}
     * @throws Exception If the formula cannot be parsed
     */
    public static QueryLanguageParser.Result parseFormula(
            @NotNull final String formulaString,
            @NotNull final Map<String, ColumnDefinition<?>> availableColumns,
            @NotNull final Map<String, String> columnRenames,
            @NotNull final Imports imports) throws Exception {
        final FormulaEnvironment env = environment(availableColumns, columnRenames, imports);
        // the parser adds the time literals' variables
        return new QueryLanguageParser(formulaString, env.packageImports(), env.classImports(), env.staticImports(),
                env.variables(), env.variableTypeArguments(), env.queryScopeVariables(), env.columnVariables(),
                env.columnArrays())
                .getResult();
    }

    /** The names a formula over {@code availableColumns} may read, for any backend; see {@link FormulaEnvironment}. */
    public static FormulaEnvironment environment(
            @NotNull final Map<String, ColumnDefinition<?>> availableColumns,
            @NotNull final Map<String, String> columnRenames,
            @NotNull final Imports imports) {
        return FormulaEnvironment.of(availableColumns, columnRenames, imports.getPackageImports(),
                imports.getClassImports(), imports.getStaticImports(), imports.getQueryScopeVariables());
    }

    public static class Result {
        public final FormulaSourceDescriptor sourceDescriptor;
        public final String rawFormulaString;
        public final String cookedFormulaString;
        public final boolean isConstantValueFormula;

        public Result(Class<?> returnedType, String[] usedColumns, String[] usedArrays, String[] usedParams,
                String rawFormulaString, String cookedFormulaString, boolean isConstantValueFormula) {
            this(new FormulaSourceDescriptor(returnedType, usedColumns, usedArrays, usedParams), rawFormulaString,
                    cookedFormulaString, isConstantValueFormula);
        }

        /** {@code cookedFormulaString} is the javac source; the rest serves any backend. */
        public Result(FormulaSourceDescriptor sourceDescriptor, String rawFormulaString, String cookedFormulaString,
                boolean isConstantValueFormula) {
            this.sourceDescriptor = sourceDescriptor;
            this.rawFormulaString = rawFormulaString;
            this.cookedFormulaString = cookedFormulaString;
            this.isConstantValueFormula = isConstantValueFormula;
        }
    }
}
