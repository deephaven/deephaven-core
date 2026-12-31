//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import com.github.javaparser.ast.DataKey;
import com.github.javaparser.ast.expr.ConditionalExpr;
import com.github.javaparser.ast.expr.Expression;
import com.github.javaparser.ast.expr.MethodCallExpr;
import com.github.javaparser.ast.expr.ObjectCreationExpr;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
import io.deephaven.engine.util.PyCallableWrapper;
import io.deephaven.util.QueryConstants;
import io.deephaven.util.type.TypeUtils;
import io.deephaven.vector.ObjectVector;
import io.deephaven.vector.VectorConversions;

import java.lang.reflect.Executable;
import java.lang.reflect.Member;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

/**
 * Records how each value reaches where it is used, where the two types differ, as a chain of members applied in order:
 * a null-safe cast function to widen a primitive argument ({@code doubleCast(int)}), {@code xValue()} to unbox a box
 * into a primitive parameter, {@code nullSafeVectorToArray} for a vector passed as an array, {@code valueOf} to box a
 * primitive query-scope variable used as a receiver or a {@code boolean} branch beside a {@code Boolean}, and a
 * {@code QueryConstants.NULL_X} field for a {@code null} branch beside a number. It also records where a variable arity
 * call starts collecting its arguments into the array.
 * <p>
 * The decisions are those {@code JavacShaping} makes while printing; a backend renders the same data its own way. Calls
 * are the user's and those {@link OperatorLowering} created, bound by {@link TypeAttributor#MEMBER}; a cast function
 * lowered with {@link OperatorLowering#NO_ARGUMENT_CONVERSION} gets no conversions.
 */
public final class ArgumentConversion {

    /** On a bound call: the conversion chain of each argument, by position; an empty chain is none. */
    public static final DataKey<List<List<Member>>> CONVERSIONS = new DataKey<>() {};

    /**
     * On a bound variable arity call: the position of the first argument collected into the variable arity array.
     * Absent when the last argument is itself passed as that array.
     */
    public static final DataKey<Integer> COLLECTED_FROM = new DataKey<>() {};

    /** On a call whose receiver is a primitive query-scope variable: the chain that boxes it. */
    public static final DataKey<List<Member>> RECEIVER_CONVERSION = new DataKey<>() {};

    /** On a conditional that converts a branch: the conversion chains of its then and else branches. */
    public static final DataKey<List<List<Member>>> BRANCH_CONVERSIONS = new DataKey<>() {};

    private final OverloadResolver overloadResolver;
    private final Set<String> primitiveScopeVariables;
    private final boolean unboxArguments;

    /**
     * @param overloadResolver resolves the cast functions and vector conversions a conversion calls
     * @param primitiveScopeVariables query-scope variables read as primitives (not columns)
     * @param unboxArguments whether a box passed to a primitive parameter is unboxed
     */
    public ArgumentConversion(final OverloadResolver overloadResolver, final Set<String> primitiveScopeVariables,
            final boolean unboxArguments) {
        this.overloadResolver = overloadResolver;
        this.primitiveScopeVariables = primitiveScopeVariables;
        this.unboxArguments = unboxArguments;
    }

    /** Records the conversions under {@code root}. */
    public void apply(final Expression root) {
        for (final Expression n : root.findAll(Expression.class)) {
            if (n instanceof MethodCallExpr) {
                final MethodCallExpr call = (MethodCallExpr) n;
                receiver(call);
                arguments(n, call.getArguments().toArray(new Expression[0]));
            } else if (n instanceof ObjectCreationExpr) {
                arguments(n, ((ObjectCreationExpr) n).getArguments().toArray(new Expression[0]));
            } else if (n instanceof ConditionalExpr) {
                branches((ConditionalExpr) n);
            }
        }
    }

    private void receiver(final MethodCallExpr call) {
        if (call.getScope().isEmpty()) {
            return;
        }
        Expression inner = call.getScope().get();
        while (inner.isEnclosedExpr()) {
            inner = inner.asEnclosedExpr().getInner();
        }
        if (inner.isNameExpr() && primitiveScopeVariables.contains(inner.asNameExpr().getNameAsString())
                && inner.containsData(TypeAttributor.TYPE)) {
            final Class<?> type = inner.getData(TypeAttributor.TYPE);
            call.setData(RECEIVER_CONVERSION, List.of(boxing(type)));
        }
    }

    private void arguments(final Expression call, final Expression[] args) {
        if (!call.containsData(TypeAttributor.MEMBER)) {
            return;
        }
        final Class<?>[] types = new Class<?>[args.length];
        for (int i = 0; i < args.length; i++) {
            if (!args[i].containsData(TypeAttributor.TYPE)) {
                return;
            }
            types[i] = args[i].getData(TypeAttributor.TYPE);
        }
        final List<List<Member>> chains = new ArrayList<>();
        for (int i = 0; i < args.length; i++) {
            chains.add(new ArrayList<>());
        }
        if (!call.containsData(OperatorLowering.NO_ARGUMENT_CONVERSION)) {
            final Integer collectedFrom = decide(call.getData(TypeAttributor.MEMBER), types,
                    overloadResolver.typeArguments(args), chains);
            if (collectedFrom != null) {
                call.setData(COLLECTED_FROM, collectedFrom);
            }
        }
        call.setData(CONVERSIONS, chains);
    }

    // As JavacShaping's convertParameters; fills chains and returns the first collected position, if any.
    private Integer decide(final Executable executable, final Class<?>[] argTypes, final Class<?>[][] typeArguments,
            final List<List<Member>> chains) {
        final Class<?>[] types = argTypes.clone();
        // for Python callables, every vector argument becomes an array
        if (PyCallableWrapper.class.isAssignableFrom(executable.getDeclaringClass())) {
            for (int i = 0; i < types.length; i++) {
                if (QueryLanguageParser.isTypedVector(types[i])) {
                    chains.get(i).add(vectorToArray(types[i], typeArguments[i]));
                    // an object array goes to Python as one Object, so jpy does not unpack it
                    types[i] = ObjectVector.class.isAssignableFrom(types[i])
                            ? Object.class
                            : OverloadResolver.convertVector(types[i],
                                    typeArguments[i] == null ? null : typeArguments[i][0]);
                }
            }
        }
        final Class<?>[] params = executable.getParameterTypes();
        final int nParams = params.length;
        for (int i = 0; i < (executable.isVarArgs() ? nParams - 1 : nParams); i++) {
            convert(i, params[i], types, typeArguments, chains, true);
        }
        if (!executable.isVarArgs()) {
            return null;
        }
        final Class<?> component = params[nParams - 1].getComponentType();
        final int last = types.length - 1;
        if (types.length == nParams && component != types[last] && QueryLanguageParser.isTypedVector(types[last])) {
            // a lone vector is passed as the array
            chains.get(last).add(vectorToArray(types[last], typeArguments[last]));
            return null;
        }
        if (types.length == nParams && QueryLanguageParser.dhqlIsAssignableFrom(params[last], types[last])) {
            return null;
        }
        for (int i = nParams - 1; i < types.length; i++) {
            if (component != types[i]) {
                convert(i, component, types, typeArguments, chains, false);
            }
        }
        return nParams - 1;
    }

    // One argument to a parameter of type param: widen a primitive, unbox a box, or, for a fixed arity parameter, turn
    // a vector into an array.
    private void convert(final int i, final Class<?> param, final Class<?>[] types, final Class<?>[][] typeArguments,
            final List<List<Member>> chains, final boolean fixedArity) {
        final Class<?> type = types[i];
        if (param != type && param.isPrimitive() && type.isPrimitive()) {
            chains.get(i).add(castFunction(param, type));
        } else if (unboxArguments && param.isPrimitive() && !type.isPrimitive()) {
            if (fixedArity && type == QueryLanguageParser.NULL_CLASS) {
                chains.get(i).add(nullConstant(param));
            } else if (TypeUtils.getUnboxedType(type) != null) {
                final Class<?> unboxed = TypeUtils.getUnboxedType(type);
                chains.get(i).add(unboxing(type, unboxed));
                if (unboxed != param) {
                    chains.get(i).add(castFunction(param, unboxed));
                }
            }
        } else if (fixedArity && param.isArray() && QueryLanguageParser.isTypedVector(type)) {
            chains.get(i).add(vectorToArray(type, typeArguments[i]));
        }
    }

    private void branches(final ConditionalExpr n) {
        final Expression thenExpr = n.getThenExpr();
        final Expression elseExpr = n.getElseExpr();
        if (!n.containsData(TypeAttributor.TYPE) || !thenExpr.containsData(TypeAttributor.TYPE)
                || !elseExpr.containsData(TypeAttributor.TYPE)) {
            return;
        }
        Class<?> classA = thenExpr.getData(TypeAttributor.TYPE);
        Class<?> classB = elseExpr.getData(TypeAttributor.TYPE);
        final List<Member> thenChain = new ArrayList<>();
        final List<Member> elseChain = new ArrayList<>();
        if (classA == QueryLanguageParser.NULL_CLASS && TypeUtils.getUnboxedType(classB) != null) {
            thenChain.add(nullConstant(TypeUtils.getUnboxedType(classB)));
            classA = ((java.lang.reflect.Field) thenChain.get(0)).getType();
        } else if (classB == QueryLanguageParser.NULL_CLASS && TypeUtils.getUnboxedType(classA) != null) {
            elseChain.add(nullConstant(TypeUtils.getUnboxedType(classA)));
            classB = ((java.lang.reflect.Field) elseChain.get(0)).getType();
        }
        if (classA == boolean.class && classB == Boolean.class) {
            thenChain.add(boxing(boolean.class));
        }
        if (classA == Boolean.class && classB == boolean.class) {
            elseChain.add(boxing(boolean.class));
        }
        if (!thenChain.isEmpty() || !elseChain.isEmpty()) {
            n.setData(BRANCH_CONVERSIONS, List.of(thenChain, elseChain));
        }
    }

    private Member castFunction(final Class<?> target, final Class<?> argType) {
        return overloadResolver.resolveMethod(null, target.getSimpleName() + "Cast", new Class<?>[] {argType},
                new Class<?>[1][]);
    }

    private Member vectorToArray(final Class<?> vectorType, final Class<?>[] typeArguments) {
        return overloadResolver.resolveMethod(VectorConversions.class, "nullSafeVectorToArray",
                new Class<?>[] {vectorType}, new Class<?>[][] {typeArguments});
    }

    /** The {@code QueryConstants} null value of {@code primitive}. */
    public static Member nullConstant(final Class<?> primitive) {
        try {
            return QueryConstants.class.getField("NULL_" + primitive.getSimpleName().toUpperCase());
        } catch (NoSuchFieldException e) {
            throw new IllegalStateException("No null constant for " + primitive, e);
        }
    }

    /** The {@code xValue()} method of {@code box} that gives {@code unboxed}. */
    public static Member unboxing(final Class<?> box, final Class<?> unboxed) {
        try {
            return box.getMethod(unboxed.getName() + "Value");
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException("No unboxing method for " + box, e);
        }
    }

    /** The {@code valueOf} method that boxes {@code primitive}. */
    public static Member boxing(final Class<?> primitive) {
        try {
            return TypeUtils.getBoxedType(primitive).getMethod("valueOf", primitive);
        } catch (NoSuchMethodException e) {
            throw new IllegalStateException("No boxing method for " + primitive, e);
        }
    }
}
