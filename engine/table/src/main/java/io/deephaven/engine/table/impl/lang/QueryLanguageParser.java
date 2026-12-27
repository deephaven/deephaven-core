//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang;

import com.github.javaparser.ast.*;
import com.github.javaparser.ast.expr.BinaryExpr;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.visitor.GenericVisitor;
import com.github.javaparser.ast.visitor.VoidVisitor;
import com.github.javaparser.printer.lexicalpreservation.LexicalPreservingPrinter;
import io.deephaven.engine.table.impl.lang.javac.JavaSourcePrinter;
import io.deephaven.engine.table.impl.lang.javac.JavacShaping;
import io.deephaven.engine.table.impl.lang.pass.ArgumentConversion;
import io.deephaven.engine.table.impl.lang.pass.ClassLookup;
import io.deephaven.engine.table.impl.lang.pass.NameResolver;
import io.deephaven.engine.table.impl.lang.pass.MethodInvocationCollector;
import io.deephaven.engine.table.impl.lang.pass.OperatorLowering;
import io.deephaven.engine.table.impl.lang.pass.PreparseScanner;
import io.deephaven.engine.table.impl.lang.pass.ShiftedColumnRewriter;
import io.deephaven.engine.table.impl.lang.pass.OverloadResolver;
import io.deephaven.engine.table.impl.lang.pass.PythonCallPass;
import io.deephaven.engine.table.impl.lang.pass.ScopeFunctions;
import io.deephaven.engine.table.impl.lang.pass.TypeAttributor;
import io.deephaven.base.Pair;
import io.deephaven.base.verify.Assert;
import io.deephaven.base.verify.Require;
import io.deephaven.configuration.Configuration;
import io.deephaven.engine.table.impl.select.ShiftedColumnDefinition;
import io.deephaven.engine.util.PyCallableWrapperJpyImpl;
import io.deephaven.internal.log.LoggerFactory;
import io.deephaven.io.logger.Logger;
import io.deephaven.time.TimeLiteralReplacedExpression;
import io.deephaven.util.annotations.InternalUseOnly;
import io.deephaven.util.annotations.TestUseOnly;
import io.deephaven.vector.Vector;
import org.apache.commons.lang3.exception.ExceptionUtils;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;
import org.jetbrains.annotations.VisibleForTesting;

import java.util.*;
import java.util.function.Function;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.Stream;


public final class QueryLanguageParser {
    /**
     * Verify that the source code obtained from printing the AST is the same as the source code produced by the
     * original technique of writing code to a StringBuilder while visiting nodes.
     * <p>
     * The verification uses JavaParser's {@link LexicalPreservingPrinter}, whose cost grows faster than quadratically
     * with the length of long argument lists and deeply nested expressions, so it is disabled unless the
     * {@code QueryLanguageParser.verifyAstChanges} property is set to {@code true}.
     */
    private static final boolean VERIFY_AST_CHANGES =
            Configuration.getInstance().getBooleanWithDefault("QueryLanguageParser.verifyAstChanges", false);

    private static final Logger log = LoggerFactory.getLogger(QueryLanguageParser.class);
    public static final String GET_ATTRIBUTE_METHOD_NAME = "getAttribute";
    private final Collection<Package> packageImports;
    private final Collection<Class<?>> classImports;
    private final Collection<Class<?>> staticImports;

    private final Map<String, Class<?>> variables;
    private final Map<String, Class<?>[]> variableTypeArguments;
    private final Map<String, Object> queryScopeVariables;
    private final Set<String> columnVariables;

    // We need some class to represent null. We know for certain that this one won't be used...
    public static final Class<?> NULL_CLASS = QueryLanguageParser.class;

    /**
     * The result of the QueryLanguageParser for the expression passed given to the constructor.
     */
    private final Result result;

    /**
     * Create a QueryLanguageParser and parse the given {@code expression}. After construction, the
     * {@link QueryLanguageParser.Result result} of parsing the {@code expression} is available with the
     * {@link #getResult()} method.
     * <p>
     * Note that the provided Collections and Maps must not be mutated concurrently with or after construction. The
     * imports, variables and type arguments must not be null; pass empty ones instead.
     *
     * @param expression The query language expression to parse
     * @param packageImports Wildcard package imports
     * @param classImports Individual class imports
     * @param staticImports Wildcard static imports. All static variables and methods for the given classes are
     *        imported.
     * @param variables A map of the names of scope variables to their types
     * @param variableTypeArguments A map of the names of scope variables to their type arguments
     * @param queryScopeVariables A map of the names of query scope variables to their values
     * @param columnVariables A set of column variable names
     * @throws QueryLanguageParseException If any exception or error is encountered
     */
    public QueryLanguageParser(
            String expression,
            @NotNull Collection<Package> packageImports,
            @NotNull Collection<Class<?>> classImports,
            @NotNull Collection<Class<?>> staticImports,
            @NotNull Map<String, Class<?>> variables,
            @NotNull Map<String, Class<?>[]> variableTypeArguments,
            @Nullable Map<String, Object> queryScopeVariables,
            @Nullable Set<String> columnVariables) throws QueryLanguageParseException {
        this(
                expression,
                packageImports,
                classImports,
                staticImports,
                variables,
                variableTypeArguments,
                queryScopeVariables,
                columnVariables,
                false,
                PyCallableWrapperJpyImpl.class.getName());
    }

    /**
     * Create a QueryLanguageParser and parse the given {@code expression}. After construction, the
     * {@link QueryLanguageParser.Result result} of parsing the {@code expression} is available with the
     * {@link #getResult()}} method.
     * <p>
     * Note that the provided Collections and Maps must not be mutated concurrently with or after construction.
     *
     * @param expression The query language expression to parse
     * @param packageImports Wildcard package imports
     * @param classImports Individual class imports
     * @param staticImports Wildcard static imports. All static variables and methods for the given classes are
     *        imported.
     * @param variables A map of the names of scope variables to their types
     * @param variableTypeArguments A map of the names of scope variables to their type arguments
     * @throws QueryLanguageParseException If any exception or error is encountered
     */
    @TestUseOnly
    QueryLanguageParser(
            String expression,
            Collection<Package> packageImports,
            Collection<Class<?>> classImports,
            Collection<Class<?>> staticImports,
            Map<String, Class<?>> variables,
            Map<String, Class<?>[]> variableTypeArguments) throws QueryLanguageParseException {
        this(expression, packageImports, classImports, staticImports, variables,
                variableTypeArguments, null, null);
    }

    /**
     * Create a QueryLanguageParser and parse the given {@code expression}. After construction, the
     * {@link QueryLanguageParser.Result result} of parsing the {@code expression} is available with the
     * {@link #getResult()}} method.
     * <p>
     * Note that the provided Collections and Maps must not be mutated concurrently with or after construction.
     *
     * @param expression The query language expression to parse
     * @param packageImports Wildcard package imports
     * @param classImports Individual class imports
     * @param staticImports Wildcard static imports. All static variables and methods for the given classes are
     *        imported.
     * @param variables A map of the names of scope variables to their types
     * @param variableTypeArguments A map of the names of scope variables to their type arguments
     * @param queryScopeVariables A map of the names of query scope variables to their values
     * @param columnVariables A set of column variable names
     * @param verifyIdempotence If true, the parser will verify that the result expression will not mutate when parsed
     * @param pyCallableWrapperImplName The name of the PyCallableWrapper implementation to use
     * @throws QueryLanguageParseException If any exception or error is encountered
     */
    @VisibleForTesting
    QueryLanguageParser(
            String expression,
            final Collection<Package> packageImports,
            final Collection<Class<?>> classImports,
            final Collection<Class<?>> staticImports,
            final Map<String, Class<?>> variables,
            final Map<String, Class<?>[]> variableTypeArguments,
            @Nullable final Map<String, Object> queryScopeVariables,
            @Nullable final Set<String> columnVariables,
            final boolean verifyIdempotence,
            @NotNull final String pyCallableWrapperImplName) throws QueryLanguageParseException {
        this(expression, packageImports, classImports, staticImports, variables, variableTypeArguments,
                queryScopeVariables, columnVariables, verifyIdempotence, true, pyCallableWrapperImplName);
    }

    /**
     * As above. {@code unboxArguments} is false only for the idempotence reparse: a cast prints as, for example,
     * {@code byteCast(myByteObj)} so that javac binds the null-safe {@code byteCast(Object)}, and unboxing that
     * argument on reparse would change it.
     */
    private QueryLanguageParser(
            String expression,
            final Collection<Package> packageImports,
            final Collection<Class<?>> classImports,
            final Collection<Class<?>> staticImports,
            final Map<String, Class<?>> variables,
            final Map<String, Class<?>[]> variableTypeArguments,
            @Nullable final Map<String, Object> queryScopeVariables,
            @Nullable final Set<String> columnVariables,
            final boolean verifyIdempotence,
            final boolean unboxArguments,
            @NotNull final String pyCallableWrapperImplName) throws QueryLanguageParseException {
        this.packageImports = Set.copyOf(Require.neqNull(packageImports, "packageImports"));
        this.classImports = Set.copyOf(Require.neqNull(classImports, "classImports"));
        this.staticImports = Set.copyOf(Require.neqNull(staticImports, "staticImports"));
        Require.neqNull(variables, "variables");
        Require.neqNull(variableTypeArguments, "variableTypeArguments");
        Assert.nonempty(pyCallableWrapperImplName, "pyCallableWrapperImplName");

        final String inputExpression = expression;
        boolean manifestRecorded = false;

        try {
            // time literals, backticks and single equals, before JavaParser; a time literal's name is not a column's
            // or variable's
            final TimeLiteralReplacedExpression preparsed = PreparseScanner.preparse(expression,
                    name -> variables.containsKey(name)
                            || queryScopeVariables != null && queryScopeVariables.containsKey(name)
                            || columnVariables != null && columnVariables.contains(name));
            final Map<String, Object> scope = queryScopeVariables == null ? new HashMap<>() : queryScopeVariables;
            if (preparsed.getNewVariables().isEmpty()) {
                this.variables = variables;
                this.queryScopeVariables = scope;
            } else {
                // the time literals are query-scope variables of their own, after the caller's
                this.variables = new HashMap<>(variables);
                this.variables.putAll(preparsed.getNewVariables());
                this.queryScopeVariables = new HashMap<>(scope);
                this.queryScopeVariables.putAll(preparsed.getValues());
            }
            this.variableTypeArguments = variableTypeArguments;
            this.columnVariables = columnVariables == null ? Collections.emptySet() : columnVariables;
            // binds names, both those the user wrote and those the parser creates
            final NameResolver nameResolver =
                    new NameResolver(this.packageImports, this.classImports, this.staticImports, this.variables);
            final ClassLookup classLookup =
                    new ClassLookup(this.packageImports, this.classImports, this.staticImports);
            final OverloadResolver overloadResolver =
                    new OverloadResolver(this.staticImports, this.variables, this.variableTypeArguments);

            expression = preparsed.getConvertedFormula();

            final Expression expr = JavaExpressionParser.parseExpression(expression);
            final boolean isConstantValueExpression = JavaExpressionParser.isConstantValueExpression(expr);
            final Pair<String, Set<ShiftedColumnDefinition>> shiftedColumnDefinitions =
                    ShiftedColumnRewriter.rewrite(expression, expr, preparsed.getLiterals());

            WrapperNode wrapperNode = new WrapperNode(expr);
            expr.setParentNode(wrapperNode);

            nameResolver.resolve(expr);

            // TypeAttributor types the expression as written; the visit reads those types instead of type-only visits
            final Set<String> primitiveScopeVariables = new HashSet<>();
            for (final String name : this.queryScopeVariables.keySet()) {
                final Class<?> declared = this.variables.get(name);
                if (declared != null && declared.isPrimitive() && !this.columnVariables.contains(name)) {
                    primitiveScopeVariables.add(name);
                }
            }
            new TypeAttributor(nameResolver, classLookup, overloadResolver, primitiveScopeVariables,
                    new ScopeFunctions(this.queryScopeVariables)).attribute(expr);
            final List<Node> userNodes = VERIFY_AST_CHANGES ? expr.findAll(Node.class) : null;

            // an expression the type pass rejects reports every error it found
            final List<Node> failures = TypeAttributor.reportedFailures(expr);
            if (!failures.isEmpty()) {
                throw failures.size() == 1
                        ? failures.get(0).getData(TypeAttributor.FAILURE)
                        : new ParseFailures(failures.stream().map(n -> n.getData(TypeAttributor.FAILURE))
                                .collect(Collectors.toList()));
            }

            new PythonCallPass(this.queryScopeVariables).apply(expr);
            new OperatorLowering().apply(expr);
            new ArgumentConversion(overloadResolver, primitiveScopeVariables, unboxArguments)
                    .apply((Expression) wrapperNode.getChildNodes().get(0));
            // before JavacShaping, which rewrites the tree into javac's source
            final MethodInvocationCollector.Used used = new MethodInvocationCollector(overloadResolver)
                    .collect((Expression) wrapperNode.getChildNodes().get(0));
            // PARITY(DH-24517): hash order, as before; the kernel formula orders its column parameters by a HashMap of
            // the same names and its adapter passes chunks in this set's order. Grown by add, as that map is:
            // HashSet(Collection) sizes differently on JDK 17.
            // Note that the current kernel impl can use this set in an unsafe way anyway, and we aren't fixing that,
            // this only ensures parity long enough to deprecate and remove the generated source impl.
            final HashSet<String> variablesUsed = new HashSet<>();
            variablesUsed.addAll(used.variables);
            final FormulaMethodInvocations formulaMethodInvocations = used.invocations();

            final JavacShaping javacShaping = new JavacShaping(this.queryScopeVariables, this.columnVariables,
                    nameResolver, overloadResolver, classLookup, pyCallableWrapperImplName);
            // lowering may have replaced the root
            Class<?> type = javacShaping.apply(wrapperNode.getChildNodes().get(0));

            if (type == null) {
                throw new IllegalStateException("Parser returned null type!");
            }

            if (VERIFY_AST_CHANGES) {
                javacShaping.checkTypes(userNodes);
            }

            if (type == NULL_CLASS) {
                type = Object.class;
            }

            final Node parsedNode = wrapperNode.getChildNodes().get(0);
            final String printedSource = JavaSourcePrinter.print(parsedNode);

            if (unboxArguments && ParserOutputManifest.enabled()) {
                recordManifest(inputExpression, "type=" + type.getName() + "\nsource=" + printedSource
                        + "\nvariablesUsed=" + new TreeSet<>(variablesUsed)
                        + "\nmethods=" + formulaMethodInvocations.getUsedMethods()
                        + "\nconstructors=" + formulaMethodInvocations.getUsedConstructors()
                        + "\nimplicitCalls=" + formulaMethodInvocations.hasImplicitCalls());
                manifestRecorded = true;
            }
            if (unboxArguments && ParserJavacBindings.enabled()) { // TODO BEFORE MERGE: remove with ParserJavacBindings
                ParserJavacBindings.record(inputExpression, expression, printedSource, this.packageImports,
                        this.classImports,
                        this.staticImports, this.variables, this.variableTypeArguments, variablesUsed,
                        formulaMethodInvocations);
            }

            if (VERIFY_AST_CHANGES) {
                parsedNode.setParentNode(null); // LexicalPreservingPrinter crashes on WrapperNode.
                final String parserExpressionDumped = LexicalPreservingPrinter.print(parsedNode);

                // Compare the output from the LexicalPreservingPrinter (after modifying the AST) with the
                // output from the printer to ensure behavior is the same:
                if (!parserExpressionDumped.equals(printedSource)) {
                    throw new ParserVerificationFailure("Expression changed!\n" +
                            "    Original printer result : " + printedSource + ".\n" +
                            "    Printed AST expression  : " + parserExpressionDumped);
                }
            }

            if (verifyIdempotence) {
                try {
                    // make sure the parser has no problem reparsing its own output and makes no changes to it.
                    final QueryLanguageParser validationQueryLanguageParser = new QueryLanguageParser(
                            printedSource, packageImports, classImports, staticImports, this.variables,
                            variableTypeArguments, this.queryScopeVariables, columnVariables, false, false,
                            pyCallableWrapperImplName);

                    final String reparsedSource = validationQueryLanguageParser.result.source;
                    Assert.equals(
                            printedSource, "printedSource",
                            reparsedSource, "reparsedSource");
                    Assert.equals(
                            type,
                            "type",
                            validationQueryLanguageParser.result.type,
                            "validationQueryLanguageParser.result.type");
                } catch (Exception ex) {
                    throw new ParserVerificationFailure(
                            "Failed idempotence check: expression result modified on reparse", ex);
                }
            }

            result = new Result(type, printedSource, variablesUsed, this.queryScopeVariables,
                    isConstantValueExpression, shiftedColumnDefinitions, preparsed,
                    formulaMethodInvocations);
        } catch (Throwable e) {
            if (unboxArguments && !manifestRecorded && ParserOutputManifest.enabled()) {
                recordManifest(inputExpression, "throws=" + e.getClass().getName() + "\nmessage="
                        + ParserOutputManifest.withoutStackFrames(String.valueOf(e.getMessage())));
            }
            // need to catch it and make a new one because it contains unserializable variables...
            final StringBuilder exceptionMessageBuilder = new StringBuilder(1024)
                    .append("\n\nHaving trouble with the following expression:\n")
                    .append("Full expression           : ")
                    .append(expression)
                    .append('\n');

            final boolean VERBOSE_EXCEPTION_MESSAGES = verifyIdempotence || Configuration
                    .getInstance()
                    .getBooleanWithDefault("QueryLanguageParser.verboseExceptionMessages", false);

            if (VERBOSE_EXCEPTION_MESSAGES) { // include stack trace
                exceptionMessageBuilder
                        .append("Exception full stack trace: ")
                        .append(ExceptionUtils.getStackTrace(e))
                        .append('\n');
            } else {
                exceptionMessageBuilder
                        .append("Exception type            : ")
                        .append(e.getClass().getName())
                        .append('\n')
                        .append("Exception message         : ")
                        .append(e.getMessage())
                        .append('\n');
            }

            QueryLanguageParseException newException =
                    new QueryLanguageParseException(exceptionMessageBuilder.toString());
            newException.setStackTrace(e.getStackTrace());

            throw newException;
        }
    }

    // TODO BEFORE MERGE: remove with ParserOutputManifest.
    private void recordManifest(final String inputExpression, final String output) {
        ParserOutputManifest.record(inputExpression, packageImports, classImports, staticImports, variables,
                variableTypeArguments, queryScopeVariables, columnVariables, output);
    }

    public static final class QueryLanguageParseException extends Exception {
        private QueryLanguageParseException(String message) {
            super(message);
        }
    }

    /**
     * Retrieves the result of the parser, which includes the translated expression, its return type, and the variables
     * it uses.
     */
    public Result getResult() {
        return result;
    }

    @InternalUseOnly
    public static Class<?> binaryNumericPromotionType(Class<?> type1, Class<?> type2) {
        if (type1 == double.class || type2 == double.class) {
            return double.class;
        }

        if (type1 == Double.class || type2 == Double.class) {
            return double.class;
        }

        if (type1 == float.class || type2 == float.class) {
            return float.class;
        }

        if (type1 == Float.class || type2 == Float.class) {
            return float.class;
        }

        if (type1 == long.class || type2 == long.class) {
            return long.class;
        }

        if (type1 == Long.class || type2 == Long.class) {
            return long.class;
        }

        return int.class;
    }

    /**
     * This checks whether {@code classA} is assignable from {@code classB} <b>for operations in the query engine</b>.
     * <p>
     * In particular, it is distinct from {@link Class#isAssignableFrom} in its handling of numeric types — if
     * {@code classA} is a primitive or boxed type (except boolean/Boolean), the result is true if {@code classA} is the
     * {@link #binaryNumericPromotionType binary numeric promotion type} of {@code classB}. For example,
     * {@code Double.TYPE.isAssignableFrom(Integer.TYPE)} and {@code Double.TYPE.isAssignableFrom(Integer.class)} are
     * both {@code false}, but {@code QueryLanguageParser.dhqlIsAssignableFrom(Double.TYPE, Integer.TYPE)} and
     * {@code QueryLanguageParser.dhqlIsAssignableFrom(Double.TYPE, Integer.class)} are both {@code true}.
     * <p>
     *
     * @param classA The potential target type for a reference/primitive value of {@code classB}
     * @param classB The class whose assignability to {@code classA} should be checked
     * @return {@code true} if it's acceptable to cast {@code classB} to {@code classA}
     */
    public static boolean dhqlIsAssignableFrom(Class<?> classA, Class<?> classB) {
        if (classA == classB) {
            return true;
        }

        if ((classA.isPrimitive() && classA != boolean.class) && classB.isPrimitive() && classB != boolean.class) {
            return classA == binaryNumericPromotionType(classA, classB);
        } else if (!classA.isPrimitive() && classB == NULL_CLASS) {
            return true;
        } else {
            classA = io.deephaven.util.type.TypeUtils.getBoxedType(classA);
            classB = io.deephaven.util.type.TypeUtils.getBoxedType(classB);

            return classA.isAssignableFrom(classB);
        }
    }

    public static String getOperatorSymbol(BinaryExpr.Operator op) {
        return op.asString();
    }

    @InternalUseOnly
    public static String getOperatorName(BinaryExpr.Operator op) {
        switch (op) {
            case OR:
                return "or";
            case AND:
                return "and";
            case BINARY_OR:
                return "binaryOr";
            case BINARY_AND:
                return "binaryAnd";
            case XOR:
                return "xor";
            case EQUALS:
                return "eq";
            case NOT_EQUALS:
                throw new IllegalStateException(
                        "NOT_EQUALS must be converted to '!eq(a, b)'or kept as the operator 'a != b'");
            case LESS:
                return "less";
            case GREATER:
                return "greater";
            case LESS_EQUALS:
                return "lessEquals";
            case GREATER_EQUALS:
                return "greaterEquals";
            case LEFT_SHIFT:
                throw new UnsupportedOperationException("leftShift (<<) is not supported.");
            case SIGNED_RIGHT_SHIFT:
                throw new UnsupportedOperationException("signedRightShift (>>) is not supported.");
            case UNSIGNED_RIGHT_SHIFT:
                throw new UnsupportedOperationException("unsignedRightShift (>>>) is not supported.");
            case PLUS:
                return "plus";
            case MINUS:
                return "minus";
            case MULTIPLY:
                return "multiply";
            case DIVIDE:
                return "divide";
            case REMAINDER:
                return "remainder";
            default:
                throw new IllegalArgumentException("Could not find operator name for op " + op.name());
        }
    }

    public static boolean isTypedVector(Class<?> type) {
        return Vector.class.isAssignableFrom(type) && Vector.class != type;
    }

    /**
     * Checks whether the conversion from {@code original} to {@code target} is a widening primitive conversion. The
     * arguments must be primitive types (not boxed types).
     * <p>
     * This method return false if {@code original} and {@code target} represent the same type, as such a conversion is
     * the identity conversion, not a widening conversion.
     * <p>
     * See <a href="https://docs.oracle.com/javase/specs/jls/se8/html/jls-5.html#jls-5.1.2">the JLS</a> for more info.
     *
     * @param original The type to convert <b>from</b>.
     * @param target The type to convert <b>to</b>.
     * @return {@code true} if a conversion from {@code original} to {@code target} is a widening conversion; otherwise,
     *         {@code false}.
     */
    public static boolean isWideningPrimitiveConversion(Class<?> original, Class<?> target) {
        if (original == null || !original.isPrimitive() || target == null || !target.isPrimitive()
                || original.equals(void.class) || target.equals(void.class)) {
            throw new IllegalArgumentException("Arguments must be a primitive type (excluding void)!");
        }

        LanguageParserPrimitiveType originalEnum = LanguageParserPrimitiveType.getPrimitiveType(original);

        switch (originalEnum) {
            case BytePrimitive:
                if (target == short.class)
                    return true;
            case ShortPrimitive:
            case CharPrimitive:
                if (target == int.class)
                    return true;
            case IntPrimitive:
                if (target == long.class)
                    return true;
            case LongPrimitive:
                if (target == float.class)
                    return true;
            case FloatPrimitive:
                if (target == double.class)
                    return true;
        }
        return false;
    }

    private enum LanguageParserPrimitiveType {
        // Including "Enum" (or really, any differentiating string) in these names is important. They're used
        // in a switch() statement, which apparently does not support qualified names. And we can't use
        // names that conflict with java.lang's boxed types.

        BytePrimitive(byte.class), ShortPrimitive(short.class), CharPrimitive(char.class), IntPrimitive(
                int.class), LongPrimitive(long.class), FloatPrimitive(
                        float.class), DoublePrimitive(double.class), BooleanPrimitive(boolean.class);

        private final Class<?> primitiveClass;

        LanguageParserPrimitiveType(Class<?> clazz) {
            primitiveClass = clazz;
        }

        private Class<?> getPrimitiveClass() {
            return primitiveClass;
        }

        private static final Map<Class<?>, LanguageParserPrimitiveType> primitiveClassToEnumMap = Stream
                .of(LanguageParserPrimitiveType.values())
                .collect(Collectors.toMap(LanguageParserPrimitiveType::getPrimitiveClass, Function.identity()));

        private static LanguageParserPrimitiveType getPrimitiveType(Class<?> original) {
            if (!original.isPrimitive()) {
                throw new IllegalArgumentException("Class " + original.getName() + " is not a primitive type");
            } else if (original.equals(void.class)) {
                throw new IllegalArgumentException("Void is not supported!");
            }

            LanguageParserPrimitiveType primitiveType = primitiveClassToEnumMap.get(original);
            Assert.neqNull(primitiveType, "primitiveType");
            return primitiveType;
        }
    }

    /**
     * Parses an integer literal, without an {@code L} or {@code l} suffix, as the query language reads it. A literal
     * with a {@code 0x} or {@code 0b} prefix, in either case, is hexadecimal or binary; any other literal is decimal.
     * Underscores between digits are ignored. A hexadecimal or binary literal is read as unsigned, so
     * {@code 0xFFFFFFFF} is 4294967295 rather than Java's {@code int} -1.
     *
     * @param literal the literal as written
     * @return the value of the literal
     * @throws UnsupportedOperationException if the literal has a leading zero, which Java reads as octal
     * @throws NumberFormatException if the literal is malformed or its value does not fit in a {@code long}
     */
    public static long parseIntegerLiteral(final String literal) {
        final int radix = integerLiteralRadix(literal);
        final String digits = radix == 10 ? literal : literal.substring(2);
        return Long.parseLong(digits.replace("_", ""), radix);
    }

    /** Decimal, hexadecimal and binary digits, each underscore between two digits. */
    private static final Pattern DECIMAL_DIGITS = Pattern.compile("[0-9]+(?:_+[0-9]+)*");
    private static final Pattern HEXADECIMAL_DIGITS = Pattern.compile("[0-9a-fA-F]+(?:_+[0-9a-fA-F]+)*");
    private static final Pattern BINARY_DIGITS = Pattern.compile("[01]+(?:_+[01]+)*");

    /**
     * Determines the radix of an integer literal, without an {@code L} or {@code l} suffix, and checks its form: the
     * prefix, if any, is exactly {@code 0x} or {@code 0b} in either case, and each underscore lies between two digits.
     *
     * @param literal the literal as written
     * @return 16 for a hexadecimal literal, 2 for a binary literal, or 10
     * @throws UnsupportedOperationException if the literal has a leading zero, which Java reads as octal
     * @throws NumberFormatException if the literal is malformed
     */
    public static int integerLiteralRadix(final String literal) {
        final int radix;
        final String digits;
        final Pattern digitsPattern;
        if (literal.length() > 2 && literal.charAt(0) == '0'
                && (literal.charAt(1) == 'x' || literal.charAt(1) == 'X')) {
            radix = 16;
            digits = literal.substring(2);
            digitsPattern = HEXADECIMAL_DIGITS;
        } else if (literal.length() > 2 && literal.charAt(0) == '0'
                && (literal.charAt(1) == 'b' || literal.charAt(1) == 'B')) {
            radix = 2;
            digits = literal.substring(2);
            digitsPattern = BINARY_DIGITS;
        } else {
            radix = 10;
            digits = literal;
            digitsPattern = DECIMAL_DIGITS;
        }
        if (!digitsPattern.matcher(digits).matches()) {
            throw new NumberFormatException("Invalid integer literal " + literal);
        }
        if (radix == 10 && digits.length() > 1 && digits.charAt(0) == '0') {
            throw new UnsupportedOperationException("Integer literal " + literal
                    + " has a leading zero, so it would be interpreted as octal, which the query language does not"
                    + " support; remove the leading zero for a decimal value");
        }
        return radix;
    }

    // ------------------------------------------------------------------------------------------------------------------------------------------------------------------

    public static class Result {

        private final Class<?> type;
        private final String source;
        private final HashSet<String> variablesUsed;
        private final Map<String, Object> possibleParams;
        private final boolean isConstantValueExpression;
        private final Pair<String, Set<ShiftedColumnDefinition>> shiftedColumnDefinitions;
        private final TimeLiteralReplacedExpression timeConversionResult;
        private final FormulaMethodInvocations formulaMethodInvocations;

        Result(
                final Class<?> type,
                final String source,
                final HashSet<String> variablesUsed,
                final Map<String, Object> possibleParams,
                final boolean isConstantValueExpression,
                final Pair<String, Set<ShiftedColumnDefinition>> shiftedColumnDefinitions,
                final TimeLiteralReplacedExpression timeConversionResult,
                final FormulaMethodInvocations formulaMethodInvocations) {
            this.type = Objects.requireNonNull(type, "type");
            this.source = source;
            this.variablesUsed = variablesUsed;
            this.possibleParams = possibleParams;
            this.isConstantValueExpression = isConstantValueExpression;
            this.shiftedColumnDefinitions = shiftedColumnDefinitions;
            this.timeConversionResult = timeConversionResult;
            this.formulaMethodInvocations = formulaMethodInvocations;
        }

        public Class<?> getType() {
            return type;
        }

        public String getConvertedExpression() {
            return source;
        }

        public boolean isConstantValueExpression() {
            return isConstantValueExpression;
        }

        public HashSet<String> getVariablesUsed() {
            return variablesUsed;
        }

        public Map<String, Object> getPossibleParams() {
            return possibleParams;
        }

        public Pair<String, Set<ShiftedColumnDefinition>> getShiftedColumnDefinitions() {
            return shiftedColumnDefinitions;
        }

        /** The formula's preparse: its time-literal variables and their declarations. */
        public TimeLiteralReplacedExpression getTimeConversionResult() {
            return timeConversionResult;
        }

        public FormulaMethodInvocations formulaMethodInvocations() {
            return formulaMethodInvocations;
        }
    }

    private static class WrapperNode extends Node {

        Node wrappedNode;

        protected WrapperNode(Expression origExpr) {
            super(origExpr.getTokenRange().orElse(null));
            wrappedNode = origExpr;
        }

        @Override
        public <R, A> R accept(GenericVisitor<R, A> v, A arg) {
            throw new UnsupportedOperationException();
        }

        @Override
        public <A> void accept(VoidVisitor<A> v, A arg) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean replace(Node node, Node replacementNode) {
            if (wrappedNode != node) {
                return false;
            }

            wrappedNode.setParentNode(null);
            wrappedNode = replacementNode;
            replacementNode.setParentNode(this);

            setTokenRange(replacementNode.getTokenRange().orElse(null));

            return true;
        }
    }

    /** A test-mode check of the parser's own output failed. */
    public static class ParserVerificationFailure extends RuntimeException {
        public ParserVerificationFailure(String message) {
            super(message);
        }

        public ParserVerificationFailure(String message, Throwable cause) {
            super(message, cause);
        }
    }

    public static class ParserResolutionFailure extends RuntimeException {
        public ParserResolutionFailure(String message) {
            super(message);
        }

        public ParserResolutionFailure(String message, Throwable cause) {
            super(message, cause);
        }
    }

    /** Several independent errors in one expression, in source order; each is also a suppressed exception. */
    public static class ParseFailures extends RuntimeException {
        ParseFailures(final List<RuntimeException> failures) {
            super(message(failures));
            failures.forEach(this::addSuppressed);
        }

        private static String message(final List<RuntimeException> failures) {
            final StringBuilder message = new StringBuilder().append(failures.size()).append(" errors:");
            for (int i = 0; i < failures.size(); i++) {
                final RuntimeException failure = failures.get(i);
                message.append('\n').append(i + 1).append(". ").append(failure.getClass().getName()).append(": ")
                        .append(String.valueOf(failure.getMessage()).replace("\n", "\n   "));
            }
            return message.toString();
        }
    }

    public static class IncompatibleTypesException extends RuntimeException {
        public IncompatibleTypesException(String message) {
            super(message);
        }
    }

    /** A call to a Python function already vectorized in Python cannot run vectorized where the formula calls it. */
    public static class PythonCallVectorizationFailure extends RuntimeException {
        public PythonCallVectorizationFailure(String message) {
            super(message);
        }
    }
}
