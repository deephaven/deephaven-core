//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import com.github.javaparser.ast.ArrayCreationLevel;
import com.github.javaparser.ast.DataKey;
import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.expr.ArrayAccessExpr;
import com.github.javaparser.ast.expr.ArrayCreationExpr;
import com.github.javaparser.ast.expr.ArrayInitializerExpr;
import com.github.javaparser.ast.expr.BinaryExpr;
import com.github.javaparser.ast.expr.CastExpr;
import com.github.javaparser.ast.expr.ClassExpr;
import com.github.javaparser.ast.expr.ConditionalExpr;
import com.github.javaparser.ast.expr.FieldAccessExpr;
import com.github.javaparser.ast.expr.UnaryExpr;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.IntegerLiteralExpr;
import com.github.javaparser.ast.expr.MethodCallExpr;
import com.github.javaparser.ast.expr.NameExpr;
import com.github.javaparser.ast.expr.ObjectCreationExpr;
import com.github.javaparser.ast.type.ClassOrInterfaceType;
import com.github.javaparser.ast.type.PrimitiveType;
import com.github.javaparser.ast.type.Type;
import io.deephaven.base.verify.Assert;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
import io.deephaven.engine.util.PyCallableWrapper;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.type.TypeUtils;
import io.deephaven.vector.ObjectVector;
import org.jpy.PyObject;

import java.lang.reflect.Array;
import java.math.BigInteger;
import java.lang.reflect.Executable;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Gives expressions their static types, bottom-up over the tree as the user wrote it, without rewriting anything. Names
 * must already carry a {@link NameResolver#BINDING}. A node this pass does not cover yet, or whose children are not all
 * typed, gets no type; a node it covers but cannot type gets a {@link #FAILURE} instead, and the pass carries on. The
 * null literal's type is {@code QueryLanguageParser.NULL_CLASS}.
 */
public final class TypeAttributor {

    /** A node's static type. */
    public static final DataKey<Class<?>> TYPE = new DataKey<>() {};

    /**
     * Why a covered node could not be typed: the exception the parser throws for it, with the same class and message. A
     * node that fails because a child did carries the child's exception, or the parser's wrapper of it.
     */
    public static final DataKey<RuntimeException> FAILURE = new DataKey<>() {};

    /**
     * The method or constructor a call binds to, or the function an operator or cast becomes; for a cast that unboxes
     * and widens, the outer cast function. A box a cast function takes as it is binds the function's {@code Object}
     * overload, as javac does with no unboxing, which treats a null box as the null value.
     */
    public static final DataKey<Executable> MEMBER = new DataKey<>() {};

    /** On a cast that unboxes and widens: the inner cast function that unboxes, as {@link #MEMBER} binds a box. */
    public static final DataKey<Executable> UNBOXING_MEMBER = new DataKey<>() {};

    /** On a method call argument the parser converts before the call: a vector passed as its array, or as Object. */
    public static final DataKey<Boolean> CONVERTED = new DataKey<>() {};

    /**
     * On a field access whose whole text is a class name, such as {@code java.lang.Math}. Its scope names a package or
     * class, even where a variable has the name of its first segment; the scope's own types and bindings are not used.
     */
    public static final DataKey<Boolean> CLASS_NAME = new DataKey<>() {};

    private final NameResolver nameResolver;
    private final ClassLookup classLookup;
    private final OverloadResolver overloadResolver;
    private final Set<String> primitiveScopeVariables;
    private final ScopeFunctions scopeFunctions;

    /**
     * @param nameResolver binds the Python callable an implicit call {@code f(x)} invokes as {@code f.call(x)}
     * @param classLookup finds classes named in types
     * @param overloadResolver chooses methods, constructors and the functions the language's casts and operators
     *        become; give it a callback that does nothing, since the parser records the variables it uses
     * @param primitiveScopeVariables query-scope variables read as primitives (not columns); as a method's receiver,
     *        one is its box
     * @param scopeFunctions the query-scope values called by name, for their declared return types and argument checks
     */
    public TypeAttributor(final NameResolver nameResolver, final ClassLookup classLookup,
            final OverloadResolver overloadResolver, final Set<String> primitiveScopeVariables,
            final ScopeFunctions scopeFunctions) {
        this.nameResolver = nameResolver;
        this.classLookup = classLookup;
        this.overloadResolver = overloadResolver;
        this.primitiveScopeVariables = primitiveScopeVariables;
        this.scopeFunctions = scopeFunctions;
    }

    /**
     * The failures that make {@code root} invalid, in source order: each the top of a chain of failures (its parent did
     * not fail), under no typed node. A failure under a typed node, such as the leading segments of a qualified class
     * name, is not an error.
     */
    public static List<Node> reportedFailures(final Node root) {
        final List<Node> reported = new ArrayList<>();
        collectFailures(root, reported);
        return reported;
    }

    // Pre-order, so source order; a typed node's subtree holds no errors, and a failure's own subtree only its causes.
    private static void collectFailures(final Node n, final List<Node> reported) {
        if (n.containsData(TYPE)) {
            return;
        }
        if (n.containsData(FAILURE)) {
            reported.add(n);
            return;
        }
        for (final Node child : n.getChildNodes()) {
            collectFailures(child, reported);
        }
    }

    /** Records a {@link #TYPE} or {@link #FAILURE} on every node under {@code root} this pass covers. */
    public void attribute(final Node root) {
        for (final Node child : root.getChildNodes()) {
            attribute(child);
        }
        if (root instanceof Expression) {
            type((Expression) root);
        } else if (root instanceof Type) {
            typeTypeName((Type) root);
        } else if (root instanceof ArrayCreationLevel) {
            // as the parser's default visit: the dimension's type, none without one
            ((ArrayCreationLevel) root).getDimension().filter(d -> d.containsData(TYPE))
                    .ifPresent(d -> root.setData(TYPE, d.getData(TYPE)));
        }
    }

    // The class a type names. Type arguments are not resolved; the parser does not use them.
    private void typeTypeName(final Type n) {
        if (n.isPrimitiveType()) {
            n.setData(TYPE, primitiveClass(n.asPrimitiveType()));
        } else if (n.isArrayType()) {
            final Type element = n.asArrayType().getElementType();
            if (element.containsData(TYPE)) {
                Class<?> type = element.getData(TYPE);
                for (int i = 0; i < n.asArrayType().getArrayLevel(); i++) {
                    type = Array.newInstance(type, 0).getClass();
                }
                n.setData(TYPE, type);
            } else if (element.containsData(FAILURE)) {
                n.setData(FAILURE, element.getData(FAILURE));
            }
        } else if (n.isClassOrInterfaceType()) {
            typeClassName(n.asClassOrInterfaceType());
        } else if (n.isIntersectionType()) {
            // the first bound's type, as the parser; unlike it (which left the rest to javac) every bound must resolve
            for (final Type bound : n.asIntersectionType().getElements()) {
                if (bound.containsData(FAILURE)) {
                    n.setData(FAILURE, bound.getData(FAILURE));
                    return;
                }
                if (!bound.containsData(TYPE)) {
                    return;
                }
            }
            n.setData(TYPE, n.asIntersectionType().getElements().get(0).getData(TYPE));
        }
    }

    // As the parser: the whole name as a class, else the last segment as a class nested in the scope.
    private void typeClassName(final ClassOrInterfaceType n) {
        final ClassOrInterfaceType scope = n.getScope().orElse(null);
        final String className = n.getNameAsString();
        try {
            final Class<?> found = classLookup.findClass((scope != null ? scope + "." : "") + className);
            if (found != null) {
                n.setData(TYPE, found);
                return;
            }
        } catch (RuntimeException e) {
            n.setData(FAILURE, e);
            return;
        }
        if (scope != null) {
            if (scope.containsData(FAILURE)) {
                n.setData(FAILURE, scope.getData(FAILURE));
                return;
            }
            if (scope.containsData(TYPE)) {
                final Class<?> nested = classLookup.findNestedClass(scope.getData(TYPE), className);
                if (nested != null) {
                    n.setData(TYPE, nested);
                    return;
                }
            }
        }
        n.setData(FAILURE, new QueryLanguageParser.ParserResolutionFailure("Cannot find class : " + className));
    }

    private static Class<?> primitiveClass(final PrimitiveType n) {
        switch (n.getType()) {
            case BOOLEAN:
                return boolean.class;
            case BYTE:
                return byte.class;
            case CHAR:
                return char.class;
            case DOUBLE:
                return double.class;
            case FLOAT:
                return float.class;
            case INT:
                return int.class;
            case LONG:
                return long.class;
            case SHORT:
                return short.class;
        }
        throw new IllegalStateException("Unknown primitive type : " + n.getType());
    }

    /**
     * A cast has its target type. As the parser, it fails a JLS cast check (JLS 5.5, table 5.5-A), or when the cast
     * function the parser calls for it (intCast, intPyCast, doStringPyCast, and an unboxing cast before a widening one)
     * does not resolve for the operand or does not return the target type.
     */
    private void typeCast(final CastExpr n) {
        final Type targetType = n.getType();
        final Expression operand = n.getExpression();
        if (targetType.containsData(FAILURE)) {
            n.setData(FAILURE, targetType.getData(FAILURE));
            return;
        }
        if (!targetType.containsData(TYPE) || !operand.containsData(TYPE)) {
            return;
        }
        final Class<?> ret = targetType.getData(TYPE);
        RuntimeException failure = castFailure(n, ret, operand.getData(TYPE));
        if (failure == null && ret.isPrimitive()) {
            failure = constantCastOntoNull(n, ret);
        }
        if (failure != null) {
            n.setData(FAILURE, failure);
        } else {
            n.setData(TYPE, ret);
        }
    }

    // The parser's exception for a cast of exprType to ret, or null when it is allowed; its cast function is recorded
    // on owner unless owner is null.
    private RuntimeException castFailure(final Expression owner, final Class<?> ret, final Class<?> exprType) {
        final boolean fromPrimitive = exprType.isPrimitive();
        final boolean fromBoxedType = TypeUtils.isBoxedType(exprType);
        final Class<?> unboxedExprType = !fromBoxedType ? null : TypeUtils.getUnboxedType(exprType);
        final boolean toPrimitive = ret.isPrimitive();
        final RuntimeException incompatible = new QueryLanguageParser.IncompatibleTypesException(
                "Incompatible types; " + exprType.getName() + " cannot be converted to " + ret.getName());
        boolean isUnboxingAndWidening = false;
        if (toPrimitive) {
            if (fromPrimitive && (ret.equals(boolean.class) ^ exprType.equals(boolean.class))) {
                return incompatible;
            }
            if (fromBoxedType) {
                isUnboxingAndWidening = QueryLanguageParser.isWideningPrimitiveConversion(unboxedExprType, ret);
                if (!ret.equals(unboxedExprType)
                        && (boolean.class.equals(ret) ^ Boolean.class.equals(exprType)
                                || char.class.equals(ret) && !Character.class.equals(exprType)
                                || !isUnboxingAndWidening)) {
                    return incompatible;
                }
            }
        } else if (TypeUtils.isBoxedType(ret) && (fromPrimitive || fromBoxedType)
                && !ret.equals(TypeUtils.getBoxedType(exprType))) {
            return incompatible;
        }

        final boolean isPyUpgrade = (ret.equals(boolean.class) || ret.equals(Boolean.class) || ret.equals(String.class))
                && exprType.equals(PyObject.class);
        final boolean isPyCast = exprType != QueryLanguageParser.NULL_CLASS
                && QueryLanguageParser.dhqlIsAssignableFrom(PyObject.class, exprType);
        final boolean isRedundantCast = ret.isAssignableFrom(exprType);
        final boolean useCastFunction =
                (toPrimitive && !isRedundantCast && !ret.equals(boolean.class) && !ret.equals(exprType)) || isPyUpgrade;
        if (useCastFunction) {
            final String simpleName = ret.getSimpleName();
            final String castMethodName = isPyCast
                    ? (toPrimitive ? simpleName + "PyCast" : "do" + simpleName + "PyCast")
                    : simpleName + "Cast";
            try {
                // a cast function takes a box as it is, which binds its Object overload
                Class<?> argType = fromBoxedType ? Object.class : exprType;
                if (isUnboxingAndWidening) {
                    final Method unboxing = overloadResolver.resolveMethod(null,
                            unboxedExprType.getSimpleName() + "Cast", new Class<?>[] {Object.class}, new Class<?>[1][]);
                    if (owner != null) {
                        owner.setData(UNBOXING_MEMBER, unboxing);
                    }
                    argType = unboxing.getReturnType();
                    Assert.equals(argType, "unboxingMethodCallReturnType", unboxedExprType, "unboxedExprType");
                }
                final Class<?> castType = castReturnType(owner, castMethodName, argType);
                Assert.equals(castType, "primitiveCastMethodCallReturnType", ret, "ret");
            } catch (RuntimeException e) {
                return e;
            }
        }
        return null;
    }

    /**
     * As the parser: string concatenation, {@code &&}, {@code ||}, and {@code ==}, {@code !=}, {@code |}, {@code &},
     * {@code ^} on two booleans stay operators; {@code x == null} becomes {@code isNull(x)}; {@code a != b} is
     * {@code !(a == b)}; anything else becomes the operator's function (plus, eq, ..., with an Array suffix for arrays
     * and vectors) and has its return type.
     */
    private void typeBinary(final BinaryExpr n) {
        final Expression left = n.getLeft();
        final Expression right = n.getRight();
        if (!left.containsData(TYPE) || !right.containsData(TYPE)) {
            return;
        }
        final Class<?> lhType = left.getData(TYPE);
        final Class<?> rhType = right.getData(TYPE);
        final BinaryExpr.Operator op = n.getOperator();
        if ((lhType == String.class || rhType == String.class) && op == BinaryExpr.Operator.PLUS) {
            n.setData(TYPE, String.class);
            return;
        }
        final boolean isPrimitiveBooleanOperation =
                boolean.class.equals(lhType) && boolean.class.equals(rhType) && (op == BinaryExpr.Operator.EQUALS
                        || op == BinaryExpr.Operator.NOT_EQUALS
                        || op == BinaryExpr.Operator.BINARY_OR
                        || op == BinaryExpr.Operator.BINARY_AND
                        || op == BinaryExpr.Operator.XOR);
        if (op == BinaryExpr.Operator.OR || op == BinaryExpr.Operator.AND || isPrimitiveBooleanOperation) {
            n.setData(TYPE, boolean.class);
            return;
        }
        try {
            final Class<?> type = op == BinaryExpr.Operator.EQUALS || op == BinaryExpr.Operator.NOT_EQUALS
                    ? equalsType(n, left, right, lhType, rhType)
                    : operatorFunctionType(n, op, left, right, lhType, rhType);
            if (op == BinaryExpr.Operator.NOT_EQUALS) {
                // as the parser's check of the == inside the !(a == b) it writes; an assertion, though input reaches it
                Assert.equals(type, "ret", boolean.class, "boolean.class");
            }
            n.setData(TYPE, type);
        } catch (RuntimeException e) {
            n.setData(FAILURE, e);
        }
    }

    private Class<?> equalsType(final Expression owner, final Expression left, final Expression right,
            final Class<?> lhType, final Class<?> rhType) {
        if (left.isNullLiteralExpr()) {
            return isNullType(owner, right, rhType);
        }
        if (right.isNullLiteralExpr()) {
            return isNullType(owner, left, lhType);
        }
        return operatorFunctionType(owner, BinaryExpr.Operator.EQUALS, left, right, lhType, rhType);
    }

    // isNull(x); as the parser, a numeric or Character box is cast to Object first, so it has no type arguments.
    private Class<?> isNullType(final Expression owner, final Expression arg, final Class<?> argType) {
        final boolean castToObject = TypeUtils.isBoxedType(argType) && argType != Boolean.class;
        return callType(owner, "isNull", new Class<?>[] {castToObject ? Object.class : argType},
                castToObject ? new Class<?>[1][] : overloadResolver.typeArguments(arg));
    }

    private Class<?> operatorFunctionType(final Expression owner, final BinaryExpr.Operator op, final Expression left,
            final Expression right, final Class<?> lhType, final Class<?> rhType) {
        final boolean isArray = lhType.isArray() || rhType.isArray()
                || QueryLanguageParser.isTypedVector(lhType) || QueryLanguageParser.isTypedVector(rhType);
        return callType(owner, QueryLanguageParser.getOperatorName(op) + (isArray ? "Array" : ""),
                new Class<?>[] {lhType, rhType}, overloadResolver.typeArguments(left, right));
    }

    /**
     * As the parser: only {@code !} and unary minus are supported. {@code !} on a boolean keeps the operand's type, and
     * so does minus on a number literal, which stays a constant as in Java; otherwise {@code !} becomes not, and minus
     * becomes negate, unboxing a boxed operand first. No negate takes a boolean, so minus on one fails, as does minus
     * on a constant equal to MAX_VALUE of float or double, which gives the type's null value.
     */
    private void typeUnary(final UnaryExpr n) {
        final UnaryExpr.Operator op = n.getOperator();
        if (op != UnaryExpr.Operator.LOGICAL_COMPLEMENT && op != UnaryExpr.Operator.MINUS) {
            n.setData(FAILURE, new UnsupportedOperationException("Unary operation (" + op.name() + ") not supported"));
            return;
        }
        final Expression operand = n.getExpression();
        if (!operand.containsData(TYPE)) {
            return;
        }
        final Class<?> operandType = operand.getData(TYPE);
        if (op == UnaryExpr.Operator.MINUS) {
            final RuntimeException ontoNull = negatedConstantOntoNull(n);
            if (ontoNull != null) {
                n.setData(FAILURE, ontoNull);
                return;
            }
        }
        if (boolean.class.equals(operandType) && op == UnaryExpr.Operator.LOGICAL_COMPLEMENT
                || isNegatedNumberLiteral(n)) {
            n.setData(TYPE, operandType);
            return;
        }
        final boolean unbox = op == UnaryExpr.Operator.MINUS && TypeUtils.isBoxedType(operandType);
        try {
            n.setData(TYPE, callType(n, op == UnaryExpr.Operator.MINUS ? "negate" : "not",
                    new Class<?>[] {unbox ? TypeUtils.getUnboxedType(operandType) : operandType},
                    unbox ? new Class<?>[1][] : overloadResolver.typeArguments(operand)));
        } catch (RuntimeException e) {
            n.setData(FAILURE, e);
        }
    }

    /**
     * As the parser: a null branch beside a type with a primitive form is that primitive's NULL_ constant; a boolean
     * beside a Boolean is boxed; then each branch is checked for assignability from the other, preferring the primitive
     * when both are, and failing when neither is.
     */
    private void typeConditional(final ConditionalExpr n) {
        final Expression condition = n.getCondition();
        final Expression thenExpr = n.getThenExpr();
        final Expression elseExpr = n.getElseExpr();
        if (!condition.containsData(TYPE) || !thenExpr.containsData(TYPE) || !elseExpr.containsData(TYPE)) {
            return;
        }
        Class<?> classA = thenExpr.getData(TYPE);
        Class<?> classB = elseExpr.getData(TYPE);
        try {
            if (classA == QueryLanguageParser.NULL_CLASS && TypeUtils.getUnboxedType(classB) != null) {
                classA = nullConstantType(classB);
            } else if (classB == QueryLanguageParser.NULL_CLASS && TypeUtils.getUnboxedType(classA) != null) {
                classB = nullConstantType(classA);
            }
        } catch (RuntimeException e) {
            n.setData(FAILURE, e);
            return;
        }
        if (classA == boolean.class && classB == Boolean.class) {
            classA = Boolean.class;
        }
        if (classA == Boolean.class && classB == boolean.class) {
            classB = Boolean.class;
        }
        final Class<?> narrowed = narrowedConditionalType(thenExpr, classA, elseExpr, classB);
        if (narrowed != null) {
            final RuntimeException ontoNull = constantNarrowedOntoNull(thenExpr, elseExpr, narrowed);
            if (ontoNull != null) {
                n.setData(FAILURE, ontoNull);
            } else {
                n.setData(TYPE, narrowed);
            }
            return;
        }
        final boolean isAssignableFromA = QueryLanguageParser.dhqlIsAssignableFrom(classA, classB);
        final boolean isAssignableFromB = QueryLanguageParser.dhqlIsAssignableFrom(classB, classA);
        if (isAssignableFromA && isAssignableFromB) {
            n.setData(TYPE, classA.isPrimitive() ? classA : classB);
        } else if (isAssignableFromA) {
            n.setData(TYPE, classA);
        } else if (isAssignableFromB) {
            n.setData(TYPE, classB);
        } else {
            n.setData(FAILURE, new QueryLanguageParser.IncompatibleTypesException(
                    "Incompatible types in condition operation not supported : " + classA + ' ' + classB));
        }
    }

    /**
     * Whether {@code n} is unary minus on an integer, long or floating point literal, possibly in parentheses or itself
     * negated, such as {@code -1} or {@code - -1.5}. It is not bound to negate: a literal is never null, and Java
     * counts it as a constant (JLS 15.29). A char literal is excluded, since negate gives null for {@code NULL_CHAR}.
     */
    public static boolean isNegatedNumberLiteral(final UnaryExpr n) {
        if (n.getOperator() != UnaryExpr.Operator.MINUS) {
            return false;
        }
        Expression operand = n.getExpression();
        while (operand.isEnclosedExpr()) {
            operand = operand.asEnclosedExpr().getInner();
        }
        return operand.isIntegerLiteralExpr() || operand.isLongLiteralExpr() || operand.isDoubleLiteralExpr()
                || operand.isUnaryExpr() && isNegatedNumberLiteral(operand.asUnaryExpr());
    }

    /**
     * The type Java gives a conditional (JLS 15.25) whose one branch is a {@code byte}, {@code short} or {@code char},
     * or a box of one, and whose other is an {@code int} constant that fits in it: that narrower primitive type. Null
     * when the branches are not such a pair. A constant here is an integer literal, possibly negated, in parentheses or
     * under a cast to int that stays a Java cast; a branch {@link OperatorLowering} rewrote is read as written.
     */
    public static Class<?> narrowedConditionalType(final Expression thenExpr, final Class<?> thenType,
            final Expression elseExpr, final Class<?> elseType) {
        final Class<?> narrowed = narrowedTo(thenType, elseExpr, elseType);
        return narrowed != null ? narrowed : narrowedTo(elseType, thenExpr, thenType);
    }

    // type's primitive form when it is byte, short or char and constant is an int constant that fits in it.
    private static Class<?> narrowedTo(final Class<?> type, final Expression constant, final Class<?> constantType) {
        final Class<?> primitive = TypeUtils.isBoxedType(type) ? TypeUtils.getUnboxedType(type) : type;
        if (constantType != int.class
                || (primitive != byte.class && primitive != short.class && primitive != char.class)) {
            return null;
        }
        final Long value = intConstant(constant);
        if (value == null) {
            return null;
        }
        final boolean fits = primitive == byte.class ? value >= Byte.MIN_VALUE && value <= Byte.MAX_VALUE
                : primitive == short.class ? value >= Short.MIN_VALUE && value <= Short.MAX_VALUE
                        : value >= Character.MIN_VALUE && value <= Character.MAX_VALUE;
        return fits ? primitive : null;
    }

    // The failure for an int constant branch that narrowed onto narrowed's null value (-128 beside a byte), which would
    // read as null; null when neither branch is one.
    private static RuntimeException constantNarrowedOntoNull(final Expression thenExpr, final Expression elseExpr,
            final Class<?> narrowed) {
        final long nullValue = narrowed == byte.class ? QueryConstants.NULL_BYTE
                : narrowed == short.class ? QueryConstants.NULL_SHORT : QueryConstants.NULL_CHAR;
        for (final Expression branch : List.of(thenExpr, elseExpr)) {
            final Long value = intConstant(branch);
            if (value != null && value == nullValue) {
                final String name = "NULL_" + narrowed.getSimpleName().toUpperCase();
                return new IllegalArgumentException("Int constant " + value + " beside a " + narrowed.getSimpleName()
                        + " is " + name + ", which reads as null; use " + name + " or null");
            }
        }
        return null;
    }

    // The value of an integer literal, possibly negated, in parentheses or under a cast to int that stays a Java cast,
    // as written or after lowering; null for anything else. A minus or cast that binds a function (negate, intCast)
    // becomes a call, which javac does not count as a constant, so neither does this.
    private static Long intConstant(final Expression e) {
        if (e.containsData(OperatorLowering.LOWERED_FROM)) {
            final Node original = e.getData(OperatorLowering.LOWERED_FROM);
            return original instanceof Expression ? intConstant((Expression) original) : null;
        }
        if (e.isEnclosedExpr()) {
            return intConstant(e.asEnclosedExpr().getInner());
        }
        if (e.isUnaryExpr() && e.asUnaryExpr().getOperator() == UnaryExpr.Operator.MINUS
                && !e.containsData(MEMBER)) {
            final Long inner = intConstant(e.asUnaryExpr().getExpression());
            return inner == null ? null : -inner;
        }
        if (e.isIntegerLiteralExpr()) {
            try {
                return QueryLanguageParser.parseIntegerLiteral(e.asIntegerLiteralExpr().getValue());
            } catch (RuntimeException ignored) {
                return null;
            }
        }
        if (e.isCastExpr() && !e.containsData(MEMBER)) {
            return intConstant(e.asCastExpr().getExpression());
        }
        return null;
    }

    // The type of QueryConstants' null value for other's primitive form; a column or variable of its name does not
    // shadow it.
    private static Class<?> nullConstantType(final Class<?> other) {
        return ((Field) ArgumentConversion.nullConstant(TypeUtils.getUnboxedType(other))).getType();
    }

    /**
     * As the parser: a primitive query-scope variable as receiver is its box; isNull of a numeric or Character box
     * takes it as Object; a vector argument for an array parameter, or alone for a varargs array, is converted to its
     * array before the return type is inferred, and every vector argument of a Python call is. An implicit call
     * {@code f(x)} has the type of {@code f.call(x)}, cast to the return type a Python callable declares when the
     * parser can cast to it; a method {@code obj.m(x)} of a Python object is a call of {@code obj}'s attribute m.
     */
    private void typeMethodCall(final MethodCallExpr n) {
        typeCall(n, n.getScope().orElse(null), n.getNameAsString(), n.getArguments().toArray(new Expression[0]));
    }

    // Types n as a call of name on scopeExpr (null for an unqualified call) with args.
    private void typeCall(final Expression n, final Expression scopeExpr, final String name, final Expression[] args) {
        Class<?> scopeType = null;
        Expression inferenceScope = scopeExpr;
        if (scopeExpr != null) {
            if (!scopeExpr.containsData(TYPE)) {
                return;
            }
            scopeType = scopeExpr.getData(TYPE);
            Expression inner = scopeExpr;
            while (inner.isEnclosedExpr()) {
                inner = inner.asEnclosedExpr().getInner();
            }
            if (inner.isNameExpr() && primitiveScopeVariables.contains(inner.asNameExpr().getNameAsString())) {
                scopeType = TypeUtils.getBoxedType(scopeType);
                inferenceScope = null;
            }
        }
        final Class<?>[] argTypes = argumentTypes(args);
        if (argTypes == null) {
            return;
        }
        final Class<?>[][] typeArgs = overloadResolver.typeArguments(args);
        if (scopeExpr == null && "isNull".equals(name) && args.length == 1
                && TypeUtils.isBoxedType(argTypes[0]) && argTypes[0] != Boolean.class) {
            argTypes[0] = Object.class;
            typeArgs[0] = null;
        }
        final Method method;
        try {
            method = overloadResolver.resolveMethod(scopeType, name, argTypes, typeArgs);
        } catch (RuntimeException e) {
            n.setData(FAILURE, e);
            return;
        }
        n.setData(MEMBER, method);
        final Class<?>[] written = argTypes.clone();
        convertArguments(method, argTypes, typeArgs);
        for (int i = 0; i < argTypes.length; i++) {
            if (argTypes[i] != written[i]) {
                args[i].setData(CONVERTED, true);
            }
        }
        try {
            if (!OverloadResolver.isPotentialImplicitCall(name, method.getDeclaringClass())
                    || scopeType != null && (name.equals("call") || PyObject.class.isAssignableFrom(scopeType)
                            && name.equals(QueryLanguageParser.GET_ATTRIBUTE_METHOD_NAME))) {
                n.setData(TYPE,
                        overloadResolver.inferReturnType(scopeType, inferenceScope, method, argTypes, typeArgs));
                return;
            }
            // the parser calls the function with the converted arguments, which carry no type arguments
            final Class<?>[][] callTypeArgs = typeArgs.clone();
            for (int i = 0; i < argTypes.length; i++) {
                if (argTypes[i] != written[i]) {
                    callTypeArgs[i] = null;
                }
            }
            n.setData(TYPE, scopeType == null
                    ? implicitCallType(name, method, argTypes, callTypeArgs)
                    // obj.m(x) is (new <wrapper>(obj.getAttribute("m"))).call(x); every wrapper's call returns Object
                    : functionCallType(null, PyCallableWrapper.class, name, argTypes, callTypeArgs));
        } catch (RuntimeException e) {
            n.setData(FAILURE, e);
        }
    }

    // f(x) is f.call(x), for a Python callable cast to the return type it declares when that cast is allowed.
    private Class<?> implicitCallType(final String name, final Method method, final Class<?>[] argTypes,
            final Class<?>[][] typeArgs) {
        final NameExpr callee = new NameExpr(name);
        nameResolver.resolve(callee);
        final Class<?> callType = functionCallType(callee, callee.getData(NameResolver.BINDING).type(), name,
                argTypes, typeArgs);
        if (!PyCallableWrapper.class.isAssignableFrom(method.getDeclaringClass())) {
            return callType;
        }
        final Optional<Class<?>> declared =
                scopeFunctions.lookup(name).flatMap(ScopeFunctions.ScopeFunction::declaredReturnType);
        if (declared.isEmpty()) {
            return callType;
        }
        final Class<?> target = declaredReturnCast(declared.get());
        return target != null && castFailure(null, target, callType) == null ? target : callType;
    }

    /**
     * The type the parser casts a call to for a declared return type: a primitive; an array of primitives (of Boolean
     * for boolean); an array of String, Boolean or Instant, named by its simple name; Boolean, String or Instant. Null
     * when it adds no cast or the cast's type name does not resolve.
     */
    private Class<?> declaredReturnCast(final Class<?> declared) {
        if (declared == void.class) {
            // as the parser, which names the primitive type of the cast it writes
            PrimitiveType.Primitive.valueOf("VOID");
        }
        if (declared.isPrimitive()) {
            return declared;
        }
        final Class<?> component = declared.getComponentType();
        if (component != null) {
            if (component == boolean.class) {
                return Boolean[].class;
            }
            if (component.isPrimitive()) {
                return declared;
            }
            if (component == String.class || component == Boolean.class || component == Instant.class) {
                final Class<?> named = classLookup.findClass(component.getSimpleName());
                return named == null ? null : Array.newInstance(named, 0).getClass();
            }
            return null;
        }
        return declared == Boolean.class || declared == String.class || declared == Instant.class ? declared : null;
    }

    /**
     * The type of a call of {@code call} on a function of scopeType, as the parser types the call it writes for one; a
     * Python callable's arguments are checked against the query-scope function named functionName.
     */
    private Class<?> functionCallType(final Expression scopeExpr, final Class<?> scopeType, final String functionName,
            final Class<?>[] argTypes, final Class<?>[][] typeArgs) {
        final Method call = overloadResolver.resolveMethod(scopeType, "call", argTypes, typeArgs);
        final Class<?>[] callArgTypes = argTypes.clone();
        convertArguments(call, callArgTypes, typeArgs);
        if (PyCallableWrapper.class.isAssignableFrom(scopeType)) {
            // kept quirk: for obj.m(x) this checks the top-level function named m, if there is one
            scopeFunctions.lookup(functionName).ifPresent(f -> f.verifyArguments(callArgTypes));
        }
        return overloadResolver.inferReturnType(scopeType, scopeExpr, call, callArgTypes, typeArgs);
    }

    /**
     * As the parser: the whole dotted name as a class first; else, by the scope's type, an array's length, a nested
     * class, or a public field. A field of a Python object is a PyObject. A failure names the expression, the scope,
     * the scope's type when known, and the field: an unclear scope type has made these errors hard to support.
     */
    private void typeFieldAccess(final FieldAccessExpr n) {
        try {
            final Class<?> wholeName = classLookup.findClass(n.toString());
            if (wholeName != null) {
                n.setData(TYPE, wholeName);
                n.setData(CLASS_NAME, true);
                return;
            }
        } catch (RuntimeException e) {
            n.setData(FAILURE, e);
            return;
        }
        final Expression scope = n.getScope();
        if (scope.containsData(FAILURE)) {
            n.setData(FAILURE, new QueryLanguageParser.ParserResolutionFailure("Cannot resolve scope." +
                    "\n    Expression : " + n +
                    "\n    Scope      : " + scope +
                    "\n    Field Name : " + n.getNameAsString(), scope.getData(FAILURE)));
            return;
        }
        if (!scope.containsData(TYPE)) {
            return;
        }
        final Class<?> scopeType = scope.getData(TYPE);
        final String fieldName = n.getNameAsString();
        if (scopeType.isArray() && fieldName.equals("length")) {
            n.setData(TYPE, int.class);
            return;
        }
        final Class<?> nested = classLookup.findNestedClass(scopeType, fieldName);
        if (nested != null) {
            n.setData(TYPE, nested);
            return;
        }
        if (scopeType == PyObject.class || PyCallableWrapper.class.isAssignableFrom(scopeType)) {
            // read through getAttribute
            n.setData(TYPE, PyObject.class);
            return;
        }
        try {
            n.setData(TYPE, scopeType.getField(fieldName).getType());
        } catch (NoSuchFieldException e) {
            n.setData(FAILURE, new QueryLanguageParser.ParserResolutionFailure("Cannot resolve field name." +
                    "\n    Expression : " + n +
                    "\n    Scope      : " + scope +
                    "\n    Scope Type : " + scopeType.getCanonicalName() +
                    "\n    Field Name : " + fieldName, e));
        }
    }

    // As the parser: indexing an array gives its component type; indexing anything else is a call of get.
    private void typeArrayAccess(final ArrayAccessExpr n) {
        final Expression array = n.getName();
        if (array.isLiteralExpr()) {
            n.setData(FAILURE, new IllegalStateException("Invalid expression: indexing into literal value"));
            return;
        }
        if (!array.containsData(TYPE)) {
            return;
        }
        final Class<?> arrayType = array.getData(TYPE);
        if (arrayType.isArray()) {
            // the parser visits the index too, so a failed index fails the access
            if (n.getIndex().containsData(TYPE)) {
                n.setData(TYPE, arrayType.getComponentType());
            }
        } else {
            typeCall(n, array, "get", new Expression[] {n.getIndex()});
        }
    }

    // The element type with a dimension per level; the initializer is typed by this creation, not alone. As the
    // parser visits the dimensions and the initializer's values too, an untyped one leaves the creation untyped.
    private static void typeArrayCreation(final ArrayCreationExpr n) {
        final Type element = n.getElementType();
        if (element.containsData(FAILURE)) {
            n.setData(FAILURE, element.getData(FAILURE));
            return;
        }
        if (!element.containsData(TYPE)) {
            return;
        }
        for (final ArrayCreationLevel level : n.getLevels()) {
            if (level.getDimension().filter(d -> !d.containsData(TYPE)).isPresent()) {
                return;
            }
        }
        if (n.getInitializer().filter(init -> !initializerTyped(init)).isPresent()) {
            return;
        }
        Class<?> type = element.getData(TYPE);
        for (int i = 0; i < n.getLevels().size(); i++) {
            type = Array.newInstance(type, 0).getClass();
        }
        n.setData(TYPE, type);
    }

    // Whether every value of an array initializer, nested initializers included, is typed.
    private static boolean initializerTyped(final ArrayInitializerExpr init) {
        for (final Expression value : init.getValues()) {
            if (value.isArrayInitializerExpr()
                    ? !initializerTyped(value.asArrayInitializerExpr())
                    : !value.containsData(TYPE)) {
                return false;
            }
        }
        return true;
    }

    // As the parser, a class literal is typed as the raw Class.
    private static void typeClassLiteral(final ClassExpr n) {
        final Type type = n.getType();
        if (type.containsData(FAILURE)) {
            n.setData(FAILURE, type.getData(FAILURE));
        } else if (type.containsData(TYPE)) {
            n.setData(TYPE, Class.class);
        }
    }

    // A constructor call has its class. As the parser, an anonymous class body or an outer instance fails.
    private void typeObjectCreation(final ObjectCreationExpr n) {
        if (n.getAnonymousClassBody().isPresent()) {
            n.setData(FAILURE, new UnsupportedOperationException("Anonymous classes are not supported: " + n));
            return;
        }
        if (n.getScope().isPresent()) {
            n.setData(FAILURE, new UnsupportedOperationException(
                    "Creating an inner class instance from an outer instance is not supported: " + n));
            return;
        }
        final Type type = n.getType();
        if (type.containsData(FAILURE)) {
            n.setData(FAILURE, type.getData(FAILURE));
            return;
        }
        final Expression[] args = n.getArguments().toArray(new Expression[0]);
        final Class<?>[] argTypes = argumentTypes(args);
        if (!type.containsData(TYPE) || argTypes == null) {
            return;
        }
        try {
            n.setData(MEMBER, overloadResolver.resolveConstructor(type.getData(TYPE), argTypes,
                    overloadResolver.typeArguments(args)));
        } catch (RuntimeException e) {
            n.setData(FAILURE, e);
            return;
        }
        n.setData(TYPE, type.getData(TYPE));
    }

    // The arguments' types, or null when one is untyped.
    private static Class<?>[] argumentTypes(final Expression[] args) {
        final Class<?>[] types = new Class<?>[args.length];
        for (int i = 0; i < args.length; i++) {
            if (!args[i].containsData(TYPE)) {
                return null;
            }
            types[i] = args[i].getData(TYPE);
        }
        return types;
    }

    /**
     * As the parser's parameter conversion, which the return type is inferred from: every vector passed to a Python
     * callable becomes its array, an object vector passed as Object; elsewhere vectors passed for arrays.
     */
    private static void convertArguments(final Method method, final Class<?>[] argTypes,
            final Class<?>[][] typeArgs) {
        if (PyCallableWrapper.class.isAssignableFrom(method.getDeclaringClass())) {
            for (int i = 0; i < argTypes.length; i++) {
                if (QueryLanguageParser.isTypedVector(argTypes[i])) {
                    argTypes[i] = ObjectVector.class.isAssignableFrom(argTypes[i])
                            ? Object.class
                            : OverloadResolver.convertVector(argTypes[i], typeArgs[i] == null ? null : typeArgs[i][0]);
                }
            }
        }
        final Class<?>[] parameterTypes = method.getParameterTypes();
        final int nParams = parameterTypes.length;
        for (int i = 0; i < (method.isVarArgs() ? nParams - 1 : nParams); i++) {
            if (parameterTypes[i].isArray() && QueryLanguageParser.isTypedVector(argTypes[i])) {
                argTypes[i] = OverloadResolver.convertVector(argTypes[i], typeArgs[i] == null ? null : typeArgs[i][0]);
            }
        }
        if (method.isVarArgs() && argTypes.length == nParams) {
            final int last = nParams - 1;
            if (parameterTypes[last].getComponentType() != argTypes[last]
                    && QueryLanguageParser.isTypedVector(argTypes[last])) {
                argTypes[last] = OverloadResolver.convertVector(argTypes[last],
                        typeArgs[last] == null ? null : typeArgs[last][0]);
            }
        }
    }

    // The type an unqualified call to a static-imported function returns; the function is recorded on owner.
    private Class<?> callType(final Expression owner, final String name, final Class<?>[] argTypes,
            final Class<?>[][] typeArgs) {
        final Method method = overloadResolver.resolveMethod(null, name, argTypes, typeArgs);
        owner.setData(MEMBER, method);
        return overloadResolver.inferReturnType(null, null, method, argTypes, typeArgs);
    }

    // The cast function's return type; recorded on owner unless it is null.
    private Class<?> castReturnType(final Expression owner, final String castMethodName, final Class<?> argType) {
        final Method method =
                overloadResolver.resolveMethod(null, castMethodName, new Class<?>[] {argType}, new Class<?>[1][]);
        if (owner != null) {
            owner.setData(MEMBER, method);
        }
        return method.getReturnType();
    }

    // Children are already typed.
    private void type(final Expression n) {
        if (n.isNameExpr()) {
            typeName(n.asNameExpr());
        } else if (n.isIntegerLiteralExpr()) {
            typeIntegerLiteral(n.asIntegerLiteralExpr());
        } else if (n.isLongLiteralExpr()) {
            final String value = n.asLongLiteralExpr().getValue();
            final String literal = value.substring(0, value.length() - 1);
            try {
                if (isLongMinValue(literal, QueryLanguageParser.integerLiteralRadix(literal))) {
                    n.setData(FAILURE, new IllegalArgumentException("Long literal " + value
                            + ": Long.MIN_VALUE is NULL_LONG, which reads as null; use NULL_LONG or null"));
                } else {
                    n.setData(TYPE, long.class);
                }
            } catch (RuntimeException e) {
                n.setData(FAILURE, e);
            }
        } else if (n.isDoubleLiteralExpr()) {
            final String value = n.asDoubleLiteralExpr().getValue();
            n.setData(TYPE,
                    Character.toLowerCase(value.charAt(value.length() - 1)) == 'f' ? float.class : double.class);
        } else if (n.isCharLiteralExpr()) {
            if (n.asCharLiteralExpr().asChar() == Character.MAX_VALUE) {
                // named by its escape: the literal may be the invisible character itself
                n.setData(FAILURE, new IllegalArgumentException("Char literal '\\uffff': Character.MAX_VALUE is"
                        + " NULL_CHAR, which reads as null; use NULL_CHAR or null"));
            } else {
                n.setData(TYPE, char.class);
            }
        } else if (n.isStringLiteralExpr()) {
            n.setData(TYPE, String.class);
        } else if (n.isBooleanLiteralExpr()) {
            n.setData(TYPE, boolean.class);
        } else if (n.isNullLiteralExpr()) {
            n.setData(TYPE, QueryLanguageParser.NULL_CLASS);
        } else if (n.isCastExpr()) {
            typeCast(n.asCastExpr());
        } else if (n.isBinaryExpr()) {
            typeBinary(n.asBinaryExpr());
        } else if (n.isUnaryExpr()) {
            typeUnary(n.asUnaryExpr());
        } else if (n.isConditionalExpr()) {
            typeConditional(n.asConditionalExpr());
        } else if (n.isMethodCallExpr()) {
            typeMethodCall(n.asMethodCallExpr());
        } else if (n.isObjectCreationExpr()) {
            typeObjectCreation(n.asObjectCreationExpr());
        } else if (n.isFieldAccessExpr()) {
            typeFieldAccess(n.asFieldAccessExpr());
        } else if (n.isArrayAccessExpr()) {
            typeArrayAccess(n.asArrayAccessExpr());
        } else if (n.isArrayCreationExpr()) {
            typeArrayCreation(n.asArrayCreationExpr());
        } else if (n.isClassExpr()) {
            typeClassLiteral(n.asClassExpr());
        } else if (n.isEnclosedExpr()) {
            final Expression inner = n.asEnclosedExpr().getInner();
            if (inner.containsData(TYPE)) {
                n.setData(TYPE, inner.getData(TYPE));
            }
        }
    }

    private static void typeName(final NameExpr n) {
        if (!n.containsData(NameResolver.BINDING)) {
            return;
        }
        final NameResolver.Binding binding = n.getData(NameResolver.BINDING);
        if (binding.kind() == NameResolver.Kind.UNRESOLVED) {
            n.setData(FAILURE,
                    new QueryLanguageParser.ParserResolutionFailure(
                            "Cannot find variable or class " + n.getNameAsString()));
        } else {
            n.setData(TYPE, binding.type());
        }
    }

    // Whether a long literal's digits are 2^63: Long.MIN_VALUE in hexadecimal or binary, and in decimal, where only
    // negation makes it legal.
    private static boolean isLongMinValue(final String literal, final int radix) {
        final String digits = (radix == 10 ? literal : literal.substring(2)).replace("_", "");
        return new BigInteger(digits, radix).equals(BigInteger.ONE.shiftLeft(63));
    }

    // The failure for minus on a constant that gives its type's null value (-1.7976931348623157e308,
    // -(float) 3.4028235e38), which would read as null; null when the operand is not a constant or the value is not
    // null. Only float and double get there: an int or long constant negates to null only from MIN, itself rejected.
    private static RuntimeException negatedConstantOntoNull(final UnaryExpr n) {
        final Object value = constantValue(n);
        if (value == null) {
            return null;
        }
        final Class<?> type = TypeUtils.getUnboxedType(value.getClass());
        if (!value.equals(NULL_VALUES.get(type))) {
            return null;
        }
        final String name = "NULL_" + type.getSimpleName().toUpperCase();
        return new IllegalArgumentException(
                n + " is " + name + ", which reads as null; use " + name + " or null");
    }

    // The failure for a primitive cast of a constant that gives ret's null value ((byte) -128), which would read as
    // null; null when the operand is not a constant or the value is not null. A cast of anything else is computed per
    // row.
    private static RuntimeException constantCastOntoNull(final CastExpr n, final Class<?> ret) {
        final Object value = castConstant(ret, constantValue(n.getExpression()));
        if (value == null || !value.equals(NULL_VALUES.get(ret))) {
            return null;
        }
        final String name = "NULL_" + ret.getSimpleName().toUpperCase();
        final Object shown = value instanceof Character ? (int) (Character) value : value;
        return new IllegalArgumentException("Cast " + n + ": " + shown + " is " + name
                + ", which reads as null; use " + name + " or null");
    }

    /**
     * The value of a constant as Java computes it: a number or char literal under any unary minus, primitive casts and
     * parentheses, boxed as its type (an int literal too large for an int is a long, as the parser types it); null for
     * anything else.
     */
    private static Object constantValue(final Expression e) {
        if (e.isEnclosedExpr()) {
            return constantValue(e.asEnclosedExpr().getInner());
        }
        if (e.isUnaryExpr() && e.asUnaryExpr().getOperator() == UnaryExpr.Operator.MINUS) {
            final Object inner = constantValue(e.asUnaryExpr().getExpression());
            if (inner instanceof Long) {
                return -(Long) inner;
            } else if (inner instanceof Float) {
                return -(Float) inner;
            } else if (inner instanceof Double) {
                return -(Double) inner;
            } else if (inner instanceof Character) {
                return -(int) (Character) inner;
            } else if (inner instanceof Number) {
                // byte, short and int promote to int
                return -((Number) inner).intValue();
            }
            return null;
        }
        if (e.isCastExpr() && e.asCastExpr().getType().containsData(TYPE)) {
            final Class<?> target = e.asCastExpr().getType().getData(TYPE);
            return target.isPrimitive() ? castConstant(target, constantValue(e.asCastExpr().getExpression())) : null;
        }
        try {
            if (e.isIntegerLiteralExpr()) {
                final long value = QueryLanguageParser.parseIntegerLiteral(e.asIntegerLiteralExpr().getValue());
                return value < Integer.MIN_VALUE || value > Integer.MAX_VALUE ? (Object) value : (Object) (int) value;
            }
            if (e.isLongLiteralExpr()) {
                final String value = e.asLongLiteralExpr().getValue();
                final String literal = value.substring(0, value.length() - 1);
                final int radix = QueryLanguageParser.integerLiteralRadix(literal);
                final String digits = (radix == 10 ? literal : literal.substring(2)).replace("_", "");
                final BigInteger parsed = new BigInteger(digits, radix);
                // too large for a long: javac rejects it, so it is not folded
                return parsed.bitLength() > (radix == 10 ? 63 : 64) ? null : (Object) parsed.longValue();
            }
            if (e.isDoubleLiteralExpr()) {
                final String value = e.asDoubleLiteralExpr().getValue();
                final String digits = value.replace("_", "");
                final boolean isFloat = Character.toLowerCase(value.charAt(value.length() - 1)) == 'f';
                final Object parsed = isFloat ? (Object) Float.parseFloat(digits) : (Object) Double.parseDouble(digits);
                // too large for its type: javac rejects it, so it is not folded
                return Double.isInfinite(((Number) parsed).doubleValue()) ? null : parsed;
            }
        } catch (RuntimeException ex) {
            // a malformed literal, or an int literal too large even for a long, fails where it is typed
            return null;
        }
        if (e.isCharLiteralExpr()) {
            return e.asCharLiteralExpr().asChar();
        }
        return null;
    }

    // value converted to the primitive type as a Java cast converts it, boxed; null when value is null or the type is
    // boolean.
    private static Object castConstant(final Class<?> type, final Object value) {
        if (value == null || type == null || type == boolean.class) {
            return null;
        }
        final boolean floating = value instanceof Float || value instanceof Double;
        final long l = value instanceof Character ? (Character) value
                : floating ? 0 : ((Number) value).longValue();
        final double d = value instanceof Character ? (Character) value : ((Number) value).doubleValue();
        if (type == byte.class) {
            return floating ? (byte) (int) d : (byte) l;
        } else if (type == short.class) {
            return floating ? (short) (int) d : (short) l;
        } else if (type == char.class) {
            return floating ? (char) (int) d : (char) l;
        } else if (type == int.class) {
            return floating ? (int) d : (int) l;
        } else if (type == long.class) {
            return floating ? (long) d : l;
        } else if (type == float.class) {
            return floating ? (float) d : (float) l;
        } else if (type == double.class) {
            return floating ? d : (double) l;
        }
        return null;
    }

    private static final Map<Class<?>, Object> NULL_VALUES = Map.of(byte.class, QueryConstants.NULL_BYTE,
            short.class, QueryConstants.NULL_SHORT, char.class, QueryConstants.NULL_CHAR, int.class,
            QueryConstants.NULL_INT, long.class, QueryConstants.NULL_LONG, float.class, QueryConstants.NULL_FLOAT,
            double.class, QueryConstants.NULL_DOUBLE);

    // An int literal too large for an int is a long.
    private static void typeIntegerLiteral(final IntegerLiteralExpr n) {
        final long value;
        try {
            value = QueryLanguageParser.parseIntegerLiteral(n.getValue());
        } catch (RuntimeException e) {
            n.setData(FAILURE, e);
            return;
        }
        n.setData(TYPE, value < Integer.MIN_VALUE || value > Integer.MAX_VALUE ? long.class : int.class);
    }
}
