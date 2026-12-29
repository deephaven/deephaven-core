//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.NameExpr;
import groovy.lang.Closure;
import io.deephaven.base.verify.Assert;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
import io.deephaven.engine.util.PyCallableWrapper;
import io.deephaven.util.type.TypeUtils;
import io.deephaven.vector.ByteVector;
import io.deephaven.vector.CharVector;
import io.deephaven.vector.DoubleVector;
import io.deephaven.vector.FloatVector;
import io.deephaven.vector.IntVector;
import io.deephaven.vector.LongVector;
import io.deephaven.vector.ObjectVector;
import io.deephaven.vector.ShortVector;
import org.apache.commons.lang3.ClassUtils;

import java.lang.reflect.Array;
import java.lang.reflect.Constructor;
import java.lang.reflect.Executable;
import java.lang.reflect.GenericArrayType;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.lang.reflect.ParameterizedType;
import java.lang.reflect.Type;
import java.lang.reflect.TypeVariable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;

/**
 * Chooses the method or constructor a call binds to, given its argument types, and the type the call returns.
 * Unqualified calls search the static imports, then a query-scope variable that can be called implicitly (a Python
 * callable or a Groovy closure).
 */
public final class OverloadResolver {

    private static final Method PY_CALLABLE_WRAPPER_CALL_METHOD;

    static {
        try {
            PY_CALLABLE_WRAPPER_CALL_METHOD = PyCallableWrapper.class.getMethod("call", Object[].class);
        } catch (NoSuchMethodException e) {
            throw new RuntimeException("Could not locate PyCallableWrapper.call() method", e);
        }
    }

    private final Collection<Class<?>> staticImports;
    private final Map<String, Class<?>> variables;
    private final Map<String, Class<?>[]> variableTypeArguments;

    /**
     * @param staticImports classes whose static methods unqualified calls search, in this collection's order
     * @param variables variable names and their declared types
     * @param variableTypeArguments variable names and their declared type arguments
     */
    public OverloadResolver(
            final Collection<Class<?>> staticImports,
            final Map<String, Class<?>> variables,
            final Map<String, Class<?>[]> variableTypeArguments) {
        this.staticImports = staticImports;
        this.variables = variables;
        this.variableTypeArguments = variableTypeArguments;
    }

    /**
     * The most specific method named {@code methodName} on {@code scope}, or among the static imports when
     * {@code scope} is null, that accepts {@code paramTypes}.
     */
    public Method resolveMethod(final Class<?> scope, final String methodName, final Class<?>[] paramTypes,
            final Class<?>[][] typeArguments) {
        final ArrayList<Method> acceptableMethods = new ArrayList<>();

        if (scope == null) {
            for (final Class<?> classImport : staticImports) {
                for (Method method : classImport.getDeclaredMethods()) {
                    if (Modifier.isStatic(method.getModifiers())) {
                        possiblyAddExecutable(acceptableMethods, method, methodName, paramTypes, typeArguments);
                    }
                }
            }
            // for Python function/Groovy closure call syntax without the explicit 'call' keyword, check if it is
            // defined in Query scope
            if (acceptableMethods.isEmpty()) {
                // if the method name corresponds to an object in the query scope, and the type of that object
                // is something that could be potentially implicitly call()ed (e.g. PyCallableWrapper/Closure),
                // then try to add its call() method to the acceptableMethods list.
                final Class<?> methodClass = variables.get(methodName);
                if (methodClass != null && isPotentialImplicitCall(methodName, methodClass)) {
                    for (Method method : methodClass.getMethods()) {
                        possiblyAddExecutable(acceptableMethods, method, "call", paramTypes, typeArguments);
                    }
                }
            }
        } else {
            // Add the actual methods for the object (including PyObject's methods)
            for (final Method method : scope.getMethods()) {
                possiblyAddExecutable(acceptableMethods, method, methodName, paramTypes, typeArguments);
            }

            if (acceptableMethods.isEmpty()
                    && (scope.equals(org.jpy.PyObject.class) || PyCallableWrapper.class.isAssignableFrom(scope))) {
                // This is a Python method call; just assume it exists and wrap in a PyCallableWrapper
                possiblyAddExecutable(acceptableMethods, PY_CALLABLE_WRAPPER_CALL_METHOD, "call", paramTypes,
                        typeArguments);
            } else {
                // If 'scope' is an interface, we must explicitly consider the methods in Object
                if (scope.isInterface()) {
                    for (final Method method : Object.class.getMethods()) {
                        possiblyAddExecutable(acceptableMethods, method, methodName, paramTypes, typeArguments);
                    }
                }
            }
        }

        if (acceptableMethods.isEmpty()) {
            throw new QueryLanguageParser.ParserResolutionFailure("Cannot find method " + methodName + '('
                    + paramsTypesToString(paramTypes) + ')' + (scope != null ? " in " + scope : ""));
        }

        Method bestMethod = null;
        for (final Method method : acceptableMethods) {
            if (bestMethod == null || isMoreSpecificMethod(bestMethod, method, paramTypes)) {
                bestMethod = method;
            }
        }

        // as javac, a call none of whose candidates is more specific than every other is ambiguous
        for (final Method other : acceptableMethods) {
            if (other != bestMethod && !isMoreSpecificMethod(other, bestMethod, paramTypes)) {
                throw ambiguous(methodName, paramTypes, bestMethod, other);
            }
        }

        return bestMethod;
    }

    private static QueryLanguageParser.ParserResolutionFailure ambiguous(final String name,
            final Class<?>[] paramTypes, final Executable first, final Executable second) {
        return new QueryLanguageParser.ParserResolutionFailure("Reference to " + name + '('
                + paramsTypesToString(paramTypes) + ") is ambiguous: both " + first + " and " + second + " match");
    }

    /**
     * Gets the type arguments corresponding to the {@code expressions}, if there are any declared.
     *
     * @param expressions The expressions to check type arguments for.
     * @return An array with the same length as {@code expressions},
     */
    public Class<?>[][] typeArguments(final Expression... expressions) {
        final Class<?>[][] typeArgs = new Class[expressions.length][];

        for (int i = 0; i < expressions.length; i++) {
            if ((expressions[i] instanceof NameExpr)) {
                typeArgs[i] = variableTypeArguments.get(((NameExpr) expressions[i]).getNameAsString());
            }
        }

        return typeArgs;
    }

    /** Whether a call to {@code methodName} on {@code methodClass} is an implicit {@code call()}. */
    public static boolean isPotentialImplicitCall(final String methodName, final Class<?> methodClass) {
        final boolean isPotentialPythonImplicitCall =
                PyCallableWrapper.class.isAssignableFrom(methodClass)
                        && !QueryLanguageParser.GET_ATTRIBUTE_METHOD_NAME.equals(methodName);
        final boolean isPotentialGroovyImplicitCall = methodClass == Closure.class && !"call".equals(methodName);
        return isPotentialPythonImplicitCall || isPotentialGroovyImplicitCall;
    }

    /**
     * Creates an array type from {@code type}, if necessary.
     *
     * @param type The initial type.
     * @param arrayDimensions The number of array dimensions to add.
     * @return Either an array type for {@code type} (if {@code arrayDimensions != 0}), or {@code type} itself.
     */
    private static Class<?> createArrayType(Class<?> type, int arrayDimensions) {
        for (; arrayDimensions > 0; arrayDimensions--) {
            type = Array.newInstance(type, 0).getClass();
        }
        return type;
    }

    /**
     * The type a call to {@code method} returns, inferring a generic return type from the scope variable's type
     * arguments, the arguments, or the scope's declared supertypes.
     */
    public Class<?> inferReturnType(
            final Class<?> scope,
            final Expression scopeExpr,
            final Method method,
            final Class<?>[] argumentTypes,
            final Class<?>[][] typeArgumentsForMethodArguments) {
        final Type methodReturnTypePossibleArray = method.getGenericReturnType();

        // Compute the base method return type (after stripping off array dimensions)
        final int arrayDimensions;
        Type methodReturnType = methodReturnTypePossibleArray;
        {
            int arrayDimensionsTmp = 0;
            while (methodReturnType instanceof GenericArrayType) {
                methodReturnType = ((GenericArrayType) methodReturnType).getGenericComponentType();
                arrayDimensionsTmp++;
            }
            arrayDimensions = arrayDimensionsTmp;
        }

        if (!(methodReturnType instanceof TypeVariable)) {
            return method.getReturnType();
        }

        final TypeVariable<?> genericReturnType = (TypeVariable<?>) methodReturnType;

        // if the method is being invoked on a variable (i.e. NameExpr) of a parameterized type, and we have
        // type arguments for that variable, then check whether the return type is one of the scope's type parameters.
        if (scopeExpr instanceof NameExpr) {
            Class<?>[] typeArguments = variableTypeArguments.get(((NameExpr) scopeExpr).getNameAsString());
            if (typeArguments != null) {
                final TypeVariable<? extends Class<?>>[] scopeTypeParameters = scope.getTypeParameters();
                for (int i = 0; i < scopeTypeParameters.length; i++) {
                    if (scopeTypeParameters[i].equals(genericReturnType)) {
                        final Class<?> typeArgument = typeArguments[i];
                        // use the type from the type arg if available; otherwise return first generic bound
                        if (typeArgument != null) {
                            return createArrayType(typeArgument, arrayDimensions);
                        }
                        final Type[] typeParamBounds = scopeTypeParameters[i].getBounds();
                        Assert.neqNull(typeParamBounds, "typeParamBounds");
                        Assert.gtZero(typeParamBounds.length, "typeParamBounds.length");
                        final Type genericTypeBound = typeParamBounds[0];
                        if (!(genericTypeBound instanceof Class<?>)) {
                            throw new IllegalStateException("Unexpected type: " + genericTypeBound);
                        }

                        return createArrayType((Class<?>) genericTypeBound, arrayDimensions);
                    }
                }
            }
        }


        // check for the generic type in a param

        final Type[] genericParameterTypes = method.getGenericParameterTypes();

        for (int i = 0; i < genericParameterTypes.length; i++) {
            Type genericParamType = genericParameterTypes[i];
            Class<?> argType = argumentTypes[i];

            while (genericParamType instanceof GenericArrayType) {
                genericParamType = ((GenericArrayType) genericParamType).getGenericComponentType();
            }

            while (argType.isArray()) {
                argType = argType.getComponentType();
            }

            // Check whether the return type can be captured from a method argument.
            // e.g. calling `T someMethod(T myArg)` with `someMethod("my string")` should return String.class.
            if (genericReturnType.equals(genericParamType)) {
                return createArrayType(argType, arrayDimensions);
            }

            // Check whether the return type can be inferred from a type argument of a method argument.
            // e.g. calling `<T> T getSomeItem(Set<T> arg)` with `getSomeItem(Collections.singleton("my string"))`
            // should return String.class.
            if ((genericParamType instanceof ParameterizedType) && (typeArgumentsForMethodArguments[i] != null)) {
                Type[] methodParameterizedTypes = ((ParameterizedType) genericParamType).getActualTypeArguments();

                for (int j = 0; j < methodParameterizedTypes.length; j++) {
                    if (genericReturnType.equals(methodParameterizedTypes[j])) {
                        Class<?> returnType = typeArgumentsForMethodArguments[i][j];
                        return createArrayType(returnType, arrayDimensions);
                    }
                }
            }
        }

        // check if inheritance fixes the generic type
        final Class<?> fixedGenericType = extractGenericType(scope, method, genericReturnType);
        return fixedGenericType != null ? fixedGenericType : method.getReturnType();
    }

    private Class<?> extractGenericType(final Type type, final Method method, final TypeVariable<?> genericReturnType) {
        final Class<?> clazz;
        if (type instanceof ParameterizedType) {
            final ParameterizedType parameterizedType = (ParameterizedType) type;
            final Type rawType = parameterizedType.getRawType();
            if (!(rawType instanceof Class<?>)) {
                return null;
            }
            clazz = (Class<?>) rawType;

            // check if this parameterized type matches the method's declaring class, then return the fixed type
            if (method.getDeclaringClass().equals(rawType)) {
                final Type[] typeArguments = parameterizedType.getActualTypeArguments();
                final TypeVariable<?>[] typeParameters = clazz.getTypeParameters();
                for (int ii = 0; ii < typeParameters.length; ++ii) {
                    if (typeParameters[ii].getName().equals(genericReturnType.getName())
                            && typeArguments[ii] instanceof Class<?>) {
                        return (Class<?>) typeArguments[ii];
                    }
                }
            }
        } else if (type instanceof Class<?>) {
            clazz = (Class<?>) type;
        } else {
            return null;
        }

        // check for generic interfaces
        for (final Type superInterfaceType : clazz.getGenericInterfaces()) {
            final Class<?> returnType = extractGenericType(superInterfaceType, method, genericReturnType);
            if (returnType != null) {
                return returnType;
            }
        }

        // check super type
        final Type superType = clazz.getGenericSuperclass();
        return (superType != null) ? extractGenericType(superType, method, genericReturnType) : null;
    }

    /** The most specific public constructor of {@code scope} that accepts {@code paramTypes}. */
    @SuppressWarnings({"ConstantConditions"})
    public Constructor<?> resolveConstructor(final Class<?> scope, final Class<?>[] paramTypes,
            final Class<?>[][] parameterizedTypes) {
        final ArrayList<Constructor<?>> acceptableConstructors = new ArrayList<>();

        for (final Constructor<?> constructor : scope.getConstructors()) {
            possiblyAddExecutable(acceptableConstructors, constructor, scope.getName(), paramTypes, parameterizedTypes);
        }

        if (acceptableConstructors.isEmpty()) {
            throw new QueryLanguageParser.ParserResolutionFailure("Cannot find constructor for " + scope.getName()
                    + '(' + paramsTypesToString(paramTypes) + ')' + (scope != null ? " in " + scope : ""));
        }

        Constructor<?> bestConstructor = null;

        for (final Constructor<?> constructor : acceptableConstructors) {
            if (bestConstructor == null || isMoreSpecificConstructor(bestConstructor, constructor, paramTypes)) {
                bestConstructor = constructor;
            }
        }

        for (final Constructor<?> other : acceptableConstructors) {
            if (other != bestConstructor && !isMoreSpecificConstructor(other, bestConstructor, paramTypes)) {
                throw ambiguous(scope.getName(), paramTypes, bestConstructor, other);
            }
        }

        return bestConstructor;
    }

    private static String paramsTypesToString(Class<?>[] paramTypes) {
        StringBuilder buf = new StringBuilder();

        for (int i = 0; i < paramTypes.length; i++) {
            buf.append(paramTypes[i].getName());

            if (i != paramTypes.length - 1) {
                buf.append(", ");
            }
        }

        return buf.toString();
    }

    private static <EXECUTABLE_TYPE extends Executable> void possiblyAddExecutable(
            final List<EXECUTABLE_TYPE> accepted,
            final EXECUTABLE_TYPE candidate,
            final String name, final Class<?>[] paramTypes,
            final Class<?>[][] typeArguments) {
        if (!candidate.getName().equals(name)) {
            return;
        }

        final Class<?>[] candidateParamTypes = candidate.getParameterTypes();

        if (candidate.isVarArgs() ? candidateParamTypes.length > paramTypes.length + 1
                : candidateParamTypes.length != paramTypes.length) {
            return;
        }

        int lengthWithoutVarArg = candidate.isVarArgs() ? candidateParamTypes.length - 1 : candidateParamTypes.length;
        for (int i = 0; i < lengthWithoutVarArg; i++) {
            Class<?> paramType = paramTypes[i];

            if (QueryLanguageParser.isTypedVector(paramType) && candidateParamTypes[i].isArray()) {
                paramType = convertVector(paramType, typeArguments[i] == null ? null : typeArguments[i][0]);
            }

            if (!canAssignType(candidateParamTypes[i], paramType)) {
                return;
            }
        }

        // If the paramTypes includes 1+ varArgs check the classes match -- no need to check if there are 0 varArgs
        if (candidate.isVarArgs() && paramTypes.length >= candidateParamTypes.length) {
            Class<?> paramType = paramTypes[candidateParamTypes.length - 1];
            Class<?> candidateParamType = candidateParamTypes[candidateParamTypes.length - 1];

            Assert.eqTrue(candidateParamType.isArray(), "candidateParamType.isArray()");

            if (QueryLanguageParser.isTypedVector(paramType)) {
                paramType = convertVector(paramType, typeArguments[candidateParamTypes.length - 1] == null ? null
                        : typeArguments[candidateParamTypes.length - 1][0]);
            }

            boolean canAssignVarArgs = candidateParamTypes.length == paramTypes.length && paramType.isArray()
                    && canAssignType(candidateParamType, paramType);

            boolean canAssignParamsToVarArgs = true;
            final Class<?> lastClass = candidateParamType.getComponentType();

            for (int i = candidateParamTypes.length - 1; i < paramTypes.length; i++) {
                paramType = paramTypes[i];

                if (QueryLanguageParser.isTypedVector(paramType) && lastClass.isArray()) {
                    paramType = convertVector(paramType,
                            typeArguments[i] == null ? null : typeArguments[i][0]);
                }

                if (!canAssignType(lastClass, paramType)) {
                    canAssignParamsToVarArgs = false;
                    break;
                }
            }

            if (!canAssignVarArgs && !canAssignParamsToVarArgs) {
                return;
            }
        }

        accepted.add(candidate);
    }

    /**
     * Checks whether {@code candidateParamType} is assignable from {@code paramType}.
     *
     * @see QueryLanguageParser#dhqlIsAssignableFrom
     */
    private static boolean canAssignType(final Class<?> candidateParamType, final Class<?> paramType) {
        if (QueryLanguageParser.dhqlIsAssignableFrom(candidateParamType, paramType)) {
            return true;
        }

        // dhqlIsAssignableFrom goes by binary numeric promotion, which takes byte and short to int, so it rejects byte
        // to short
        if (paramType.isPrimitive() && candidateParamType.isPrimitive()
                && QueryLanguageParser.isWideningPrimitiveConversion(paramType, candidateParamType)) {
            return true;
        }

        final Class<?> maybePrimitive = ClassUtils.wrapperToPrimitive(paramType);
        if (maybePrimitive != null && QueryLanguageParser.dhqlIsAssignableFrom(candidateParamType, maybePrimitive)) {
            return true;
        }

        return maybePrimitive != null && candidateParamType.isPrimitive()
                && QueryLanguageParser.isWideningPrimitiveConversion(maybePrimitive, candidateParamType);
    }

    private static boolean isMoreSpecificConstructor(final Constructor<?> c1, final Constructor<?> c2,
            Class<?>[] argExprTypes) {
        final Boolean executableResult = isMoreSpecificExecutable(c1, c2, argExprTypes);
        if (executableResult == null) {
            throw new IllegalStateException("Ambiguous comparison between constructors " + c1 + " and " + c2);
        }
        return executableResult;
    }

    /**
     * Is m2 more specific than m1?
     *
     * @param m1 the current best method
     * @param m2 the method that might be better
     *
     * @return true if m2 is more specific than m1
     */
    private static boolean isMoreSpecificMethod(final Method m1, final Method m2, Class<?>[] argExprTypes) {
        final Boolean executableResult = isMoreSpecificExecutable(m1, m2, argExprTypes);
        // NB: executableResult can be null in cases where an override narrows its return type
        return executableResult == null
                ? QueryLanguageParser.dhqlIsAssignableFrom(m1.getReturnType(), m2.getReturnType())
                : executableResult;
    }

    /**
     * Whether binding {@code argExprTypes} to {@code paramTypes} boxes a primitive argument. For a variable arity
     * executable, the last of {@code paramTypes} is the vararg's component type.
     */
    private static boolean boxesPrimitiveArgument(final Class<?>[] paramTypes, final Class<?>[] argExprTypes) {
        for (int i = 0; i < argExprTypes.length; i++) {
            if (argExprTypes[i].isPrimitive() && !paramTypes[Math.min(i, paramTypes.length - 1)].isPrimitive()) {
                return true;
            }
        }
        return false;
    }

    // Whether variable arity executable takes argExprTypes with its last, an array or null, as the variable arity array
    // itself, as Java does in its first phase: f(null) passes a null array.
    private static boolean takesArrayAsItsArray(final Executable executable, final Class<?>[] argExprTypes) {
        final Class<?>[] paramTypes = executable.getParameterTypes();
        if (argExprTypes.length != paramTypes.length) {
            return false;
        }
        final Class<?> last = argExprTypes[argExprTypes.length - 1];
        return last == QueryLanguageParser.NULL_CLASS
                || last.isArray() && canAssignType(paramTypes[paramTypes.length - 1], last);
    }

    /**
     * Check whether {@code e2} is more specific than {@code e1}.
     *
     * @param e1 The current best-choice executable.
     * @param e2 A possible better-matching execuable.
     * @param argExprTypes The argument types. (Used as a tiebreaker between primitive and boxed parameters.)
     * @param <EXECUTABLE_TYPE> The kind of executable ({@link Method} vs {@link Constructor}).
     * @return {@code true} if {@code e2} is more specific than {@code e1}, {@code false} if {@code e1} is more specific
     *         than {@code e2}, and {@code null} if no determination could be made.
     */
    private static <EXECUTABLE_TYPE extends Executable> Boolean isMoreSpecificExecutable(
            final EXECUTABLE_TYPE e1, final EXECUTABLE_TYPE e2, Class<?>[] argExprTypes) {

        // var args (variable arity) methods always go after fixed arity methods when determining the proper overload
        // https://docs.oracle.com/javase/specs/jls/se7/html/jls-15.html#jls-15.12.2; one given an array as its array
        // applies as fixed arity, as in Java
        final boolean e1VariableArity = e1.isVarArgs() && !takesArrayAsItsArray(e1, argExprTypes);
        final boolean e2VariableArity = e2.isVarArgs() && !takesArrayAsItsArray(e2, argExprTypes);
        if (e1VariableArity && !e2VariableArity) {
            return true;
        }
        if (e2VariableArity && !e1VariableArity) {
            return false;
        }

        Class<?>[] e1ParamTypes = e1.getParameterTypes();
        Class<?>[] e2ParamTypes = e2.getParameterTypes();

        // note that at this point, both are compared with fixed arity or both with variable arity
        final boolean bothExecutablesAreVarargs = e1VariableArity;
        if (bothExecutablesAreVarargs) {
            // as Java (JLS 15.12.2.5), compare the two expanded to one length, the variable arity component type
            // filling each position past the fixed parameters: va(String...) against va(Object, Object...) compares
            // [String, String] with [Object, Object]
            final int length = Math.max(argExprTypes.length, Math.max(e1ParamTypes.length, e2ParamTypes.length));
            e1ParamTypes = expandVariableArity(e1ParamTypes, length);
            e2ParamTypes = expandVariableArity(e2ParamTypes, length);
        }

        // As in Java, an executable that boxes a primitive argument goes after one that reaches it by widening
        final boolean e1Boxes = boxesPrimitiveArgument(e1ParamTypes, argExprTypes);
        final boolean e2Boxes = boxesPrimitiveArgument(e2ParamTypes, argExprTypes);
        if (e1Boxes != e2Boxes) {
            return e1Boxes;
        }

        for (int i = 0; i < e1ParamTypes.length; i++) {
            final Class<?> e1ParamType = e1ParamTypes[i];
            final Class<?> e2ParamType = e2ParamTypes[i];

            // if the e1 param type is not a superclass of the e2 param type, then the e2 param is not more specific
            // to the provided args. (Note that the executables passed here are only ones that match the provided
            // arguments.)
            // For example, let's say we have myMethod(Collection), myMethod(List), and myMethod(ArrayList), and
            // the actual method call is myMethod(someLinkedList). Both myMethod(Collection) and myMethod(List) will
            // match. Since Collection is assignable from List, we know that Collection is a superclass if List, and
            // therefore is a less-specific match than List.
            if (!canAssignType(e1ParamType, e2ParamType) && !QueryLanguageParser.isTypedVector(e2ParamType)) {
                return false;
            }

            // If there are overloads for both primitive and boxed parameters, the one that matches the provided
            // arguments should be considered more specific. An expanded position past the arguments has none.
            if (i >= argExprTypes.length) {
                continue;
            }
            final Class<?> argExprType = argExprTypes[i];
            if (argExprType.isPrimitive() && e1ParamType.isPrimitive() && !e2ParamType.isPrimitive()) {
                return false;
            }
            if (TypeUtils.isBoxedType(argExprType) && TypeUtils.isBoxedType(e1ParamType)
                    && !TypeUtils.isBoxedType(e2ParamType)) {
                return false;
            }
        }

        if (!Arrays.equals(e1ParamTypes, e2ParamTypes)) {
            // this means that e2 params are more specific
            return true;
        }

        return null;
    }

    // A variable arity executable's parameter types with its last, an array, replaced by the component type repeated
    // out
    // to length.
    private static Class<?>[] expandVariableArity(final Class<?>[] paramTypes, final int length) {
        final Class<?>[] expanded = Arrays.copyOf(paramTypes, length);
        Arrays.fill(expanded, paramTypes.length - 1, length, paramTypes[paramTypes.length - 1].getComponentType());
        return expanded;
    }

    /**
     * Returns the array type corresponding to a vector.
     *
     * @param type The original vector type.
     * @param typeArgument The type argument (for ObjectVectors, when applicable), otherwise {code null}
     * @return An appropriate array type corresponding to the vector type.
     */
    public static Class<?> convertVector(Class<?> type, Class<?> typeArgument) {
        if (ObjectVector.class.isAssignableFrom(type)) {
            return Array.newInstance(typeArgument == null ? Object.class : typeArgument, 0).getClass();
        }
        if (IntVector.class.isAssignableFrom(type)) {
            return int[].class;
        }
        if (DoubleVector.class.isAssignableFrom(type)) {
            return double[].class;
        }
        if (CharVector.class.isAssignableFrom(type)) {
            return char[].class;
        }
        if (ByteVector.class.isAssignableFrom(type)) {
            return byte[].class;
        }
        if (ShortVector.class.isAssignableFrom(type)) {
            return short[].class;
        }
        if (LongVector.class.isAssignableFrom(type)) {
            return long[].class;
        }
        if (FloatVector.class.isAssignableFrom(type)) {
            return float[].class;
        }
        throw new IllegalStateException("Unknown Vector type : " + type);
    }
}
