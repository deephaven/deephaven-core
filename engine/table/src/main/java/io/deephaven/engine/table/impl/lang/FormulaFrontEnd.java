//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.expr.Expression;
import io.deephaven.base.Pair;
import io.deephaven.base.verify.Require;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser.ParseFailures;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser.QueryLanguageParseException;
import io.deephaven.engine.table.impl.lang.pass.ArgumentConversion;
import io.deephaven.engine.table.impl.lang.pass.ClassLookup;
import io.deephaven.engine.table.impl.lang.pass.MethodInvocationCollector;
import io.deephaven.engine.table.impl.lang.pass.NameResolver;
import io.deephaven.engine.table.impl.lang.pass.OperatorLowering;
import io.deephaven.engine.table.impl.lang.pass.OverloadResolver;
import io.deephaven.engine.table.impl.lang.pass.PreparseScanner;
import io.deephaven.engine.table.impl.lang.pass.PythonCallPass;
import io.deephaven.engine.table.impl.lang.pass.ScopeFunctions;
import io.deephaven.engine.table.impl.lang.pass.ShiftedColumnRewriter;
import io.deephaven.engine.table.impl.lang.pass.TypeAttributor;
import io.deephaven.engine.table.impl.select.ShiftedColumnDefinition;
import io.deephaven.time.TimeLiteralReplacedExpression;
import org.jetbrains.annotations.Nullable;

import java.util.Collection;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The backend-neutral passes over a formula: {@link PreparseScanner}, JavaParser, {@link ShiftedColumnRewriter},
 * {@link NameResolver}, {@link TypeAttributor}, {@link PythonCallPass}, {@link OperatorLowering},
 * {@link ArgumentConversion} and {@link MethodInvocationCollector}. Every failure is a
 * {@link QueryLanguageParseException}.
 */
final class FormulaFrontEnd {

    private FormulaFrontEnd() {}

    static Builder builder(final String expression) {
        return new Builder(expression);
    }

    /** The front end's inputs. The imports and variables are required; the rest default to empty. */
    static final class Builder {
        private final String expression;
        private Collection<Package> packageImports;
        private Collection<Class<?>> classImports;
        private Collection<Class<?>> staticImports;
        private Map<String, Class<?>> variables;
        private Map<String, Class<?>[]> variableTypeArguments;
        private Map<String, Object> queryScopeVariables;
        private Set<String> columnVariables;
        private Set<String> columnArrays;
        private boolean idempotentReparse;
        private boolean verboseErrors;

        private Builder(final String expression) {
            this.expression = Require.neqNull(expression, "expression");
        }

        Builder imports(final Collection<Package> packageImports, final Collection<Class<?>> classImports,
                final Collection<Class<?>> staticImports) {
            this.packageImports = packageImports;
            this.classImports = classImports;
            this.staticImports = staticImports;
            return this;
        }

        /** The imports, variables, query-scope values and columns of {@code environment}. */
        Builder environment(final FormulaEnvironment environment) {
            return imports(environment.packageImports(), environment.classImports(), environment.staticImports())
                    .variables(environment.variables(), environment.variableTypeArguments())
                    .queryScopeVariables(environment.queryScopeVariables())
                    .columns(environment.columnVariables())
                    .columnArrays(environment.columnArrays());
        }

        /** The names the formula may read, columns included, with their types and type arguments. */
        Builder variables(final Map<String, Class<?>> variables,
                final Map<String, Class<?>[]> variableTypeArguments) {
            this.variables = variables;
            this.variableTypeArguments = variableTypeArguments;
            return this;
        }

        /** The query-scope variables' values, by name; may be null. */
        Builder queryScopeVariables(@Nullable final Map<String, Object> queryScopeVariables) {
            this.queryScopeVariables = queryScopeVariables;
            return this;
        }

        /** The names among the variables that are columns; may be null. */
        Builder columns(@Nullable final Set<String> columnVariables) {
            this.columnVariables = columnVariables;
            return this;
        }

        /** The names among the columns that are column arrays, the only names read as shifts; may be null. */
        Builder columnArrays(@Nullable final Set<String> columnArrays) {
            this.columnArrays = columnArrays;
            return this;
        }

        /**
         * Marks the parse of printed source that checks it reparses unchanged: arguments are not unboxed, since the
         * printed source already says how each is converted, and nothing is recorded.
         */
        Builder idempotentReparse() {
            this.idempotentReparse = true;
            return this;
        }

        /** Puts each failure's stack trace in its message. */
        Builder verboseErrors(final boolean verboseErrors) {
            this.verboseErrors = verboseErrors;
            return this;
        }

        TypedFormula analyze() throws QueryLanguageParseException {
            Require.neqNull(packageImports, "packageImports");
            Require.neqNull(classImports, "classImports");
            Require.neqNull(staticImports, "staticImports");
            Require.neqNull(variables, "variables");
            Require.neqNull(variableTypeArguments, "variableTypeArguments");
            return FormulaFrontEnd.analyze(this);
        }
    }

    private static TypedFormula analyze(final Builder in) throws QueryLanguageParseException {
        String shown = in.expression;
        final Set<String> columnVariables = in.columnVariables == null ? Collections.emptySet() : in.columnVariables;
        final Map<String, Object> scope = in.queryScopeVariables == null ? new HashMap<>() : in.queryScopeVariables;
        Map<String, Class<?>> variables = in.variables;
        Map<String, Object> queryScopeVariables = scope;
        try {
            // time literals, backticks and single equals, before JavaParser; a time literal's name is not a column's
            // or variable's
            final TimeLiteralReplacedExpression preparsed = PreparseScanner.preparse(in.expression,
                    name -> in.variables.containsKey(name) || scope.containsKey(name)
                            || columnVariables.contains(name));
            if (!preparsed.getNewVariables().isEmpty()) {
                // the time literals are query-scope variables of their own, after the caller's
                variables = new HashMap<>(in.variables);
                variables.putAll(preparsed.getNewVariables());
                queryScopeVariables = new HashMap<>(scope);
                queryScopeVariables.putAll(preparsed.getValues());
            }
            // binds names, both those the user wrote and those the parser creates
            final NameResolver nameResolver =
                    new NameResolver(in.packageImports, in.classImports, in.staticImports, variables);
            final ClassLookup classLookup = new ClassLookup(in.packageImports, in.classImports, in.staticImports);
            final OverloadResolver overloadResolver =
                    new OverloadResolver(in.staticImports, variables, in.variableTypeArguments);

            shown = preparsed.getConvertedFormula();
            final Expression expr = JavaExpressionParser.parseExpression(shown);
            final boolean isConstantValueExpression = JavaExpressionParser.isConstantValueExpression(expr);
            final Pair<String, Set<ShiftedColumnDefinition>> shiftedColumnDefinitions =
                    ShiftedColumnRewriter.rewrite(shown, expr, preparsed.getLiterals(),
                            in.columnArrays == null ? name -> false : in.columnArrays::contains);

            final Node rootHolder = new QueryLanguageParser.WrapperNode(expr);
            expr.setParentNode(rootHolder);

            nameResolver.resolve(expr);

            final Set<String> primitiveScopeVariables = new HashSet<>();
            for (final String name : queryScopeVariables.keySet()) {
                final Class<?> declared = variables.get(name);
                if (declared != null && declared.isPrimitive() && !columnVariables.contains(name)) {
                    primitiveScopeVariables.add(name);
                }
            }
            new TypeAttributor(nameResolver, classLookup, overloadResolver, primitiveScopeVariables,
                    new ScopeFunctions(queryScopeVariables)).attribute(expr);
            final List<Node> userNodes = QueryLanguageParser.VERIFY_AST_CHANGES ? expr.findAll(Node.class) : null;

            // an expression the type pass rejects reports every error it found
            final List<Node> failures = TypeAttributor.reportedFailures(expr);
            if (!failures.isEmpty()) {
                throw failures.size() == 1
                        ? failures.get(0).getData(TypeAttributor.FAILURE)
                        : new ParseFailures(failures.stream().map(n -> n.getData(TypeAttributor.FAILURE))
                                .collect(Collectors.toList()));
            }
            // untyped when the formula uses a construct only javac reports, such as instanceof
            final Class<?> type = expr.containsData(TypeAttributor.TYPE) ? expr.getData(TypeAttributor.TYPE) : null;

            new PythonCallPass(queryScopeVariables).apply(expr);
            new OperatorLowering().apply(expr);
            new ArgumentConversion(overloadResolver, primitiveScopeVariables, !in.idempotentReparse)
                    .apply((Expression) rootHolder.getChildNodes().get(0));
            final MethodInvocationCollector.Used used = new MethodInvocationCollector(overloadResolver)
                    .collect((Expression) rootHolder.getChildNodes().get(0));

            return new TypedFormula(in.expression, shown, preparsed, variables, in.variableTypeArguments,
                    queryScopeVariables, columnVariables, nameResolver, classLookup, overloadResolver, rootHolder,
                    type, isConstantValueExpression, shiftedColumnDefinitions, used, userNodes);
        } catch (Throwable e) {
            if (!in.idempotentReparse && ParserOutputManifest.enabled()) { // TODO BEFORE MERGE: remove
                ParserOutputManifest.record(in.expression, in.packageImports, in.classImports, in.staticImports,
                        variables, in.variableTypeArguments, queryScopeVariables, columnVariables,
                        "throws=" + e.getClass().getName() + "\nmessage="
                                + ParserOutputManifest.withoutStackFrames(String.valueOf(e.getMessage())));
            }
            throw QueryLanguageParser.parseException(shown, e, in.verboseErrors);
        }
    }
}
