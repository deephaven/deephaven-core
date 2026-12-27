//
// Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
//
package io.deephaven.engine.table.impl.lang.pass;

import com.github.javaparser.ast.ArrayCreationLevel;
import com.github.javaparser.ast.Node;
import com.github.javaparser.ast.expr.Expression;
import io.deephaven.engine.table.impl.lang.JavaExpressionParser;
import io.deephaven.engine.table.impl.lang.PyCallableWrapperDummyImpl;
import io.deephaven.engine.util.PyCallableWrapper;
import org.jpy.PyObject;
import io.deephaven.engine.table.impl.lang.QueryLanguageFunctionUtils;
import io.deephaven.engine.table.impl.lang.QueryLanguageParser;
import io.deephaven.function.Basic;
import io.deephaven.util.QueryConstants;
import org.junit.Test;

import groovy.lang.Closure;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import static org.junit.Assert.assertTrue;

public class TestTypeAttributor {

    // Q is a query-scope variable read as its primitive; L a List<String>; F a Groovy closure; P, PS, PB, PV and PR
    // Python callables (VALUES); PO a Python object.
    private static final Map<String, Class<?>> VARIABLES = Map.ofEntries(Map.entry("X", int.class),
            Map.entry("S", String.class), Map.entry("B", Integer.class), Map.entry("Z", Boolean.class),
            Map.entry("IA", int[].class), Map.entry("Q", int.class), Map.entry("L", List.class),
            Map.entry("F", Closure.class), Map.entry("P", PyCallableWrapper.class),
            Map.entry("PS", PyCallableWrapper.class), Map.entry("PB", PyCallableWrapper.class),
            Map.entry("PV", PyCallableWrapper.class), Map.entry("PR", PyCallableWrapper.class),
            Map.entry("PO", PyObject.class));
    private static final Map<String, Object> VALUES = Map.of(
            "F", new Closure<Object>(null) {},
            "P", python(int.class, false),
            "PS", python(String.class, false),
            "PB", python(boolean[].class, false),
            "PV", python(null, false),
            "PR", python(int.class, true));
    private static final Map<String, Class<?>[]> TYPE_ARGUMENTS = Map.of("L", new Class<?>[] {String.class});
    private static final Set<String> PRIMITIVE_SCOPE_VARIABLES = Set.of("Q");
    private static final List<Package> PACKAGES = List.of(Math.class.getPackage());
    private static final List<Class<?>> STATICS =
            List.of(QueryConstants.class, QueryLanguageFunctionUtils.class, Basic.class);

    // Each expression node in `expression`, in source order, as text:type, text:FAIL, or text:- when untyped.
    private static String types(final String expression) {
        final Expression parsed = attribute(expression);
        return parsed.findAll(Expression.class).stream().map(TestTypeAttributor::describe)
                .collect(Collectors.joining(" "));
    }

    // Parses `expression`, binds its names and types it.
    private static Expression attribute(final String expression) {
        final Expression parsed = JavaExpressionParser.parseExpression(expression);
        final NameResolver names = new NameResolver(PACKAGES, List.of(), STATICS, VARIABLES);
        names.resolve(parsed);
        new TypeAttributor(names, new ClassLookup(PACKAGES, List.of(), STATICS),
                new OverloadResolver(STATICS, VARIABLES, TYPE_ARGUMENTS), PRIMITIVE_SCOPE_VARIABLES,
                new ScopeFunctions(VALUES)).attribute(parsed);
        return parsed;
    }

    // A Python callable declaring returnType (none when null) that rejects every call when rejecting.
    private static PyCallableWrapper python(final Class<?> returnType, final boolean rejecting) {
        return new PyCallableWrapperDummyImpl(List.of()) {
            @Override
            public Signature getSignature() {
                return new Signature(List.of(), returnType);
            }

            @Override
            public void verifyArguments(final Class<?>[] argTypes) {
                if (rejecting) {
                    throw new IllegalArgumentException("rejected");
                }
            }
        };
    }

    private static String describe(final Node n) {
        final String type = n.containsData(TypeAttributor.TYPE)
                ? (n.getData(TypeAttributor.TYPE) == QueryLanguageParser.NULL_CLASS ? "null"
                        : n.getData(TypeAttributor.TYPE).getSimpleName())
                : n.containsData(TypeAttributor.FAILURE) ? "FAIL" : "-";
        return n + ":" + type;
    }

    private static void check(final List<String> mismatches, final String expression, final String expected) {
        final String actual = types(expression);
        if (!actual.equals(expected)) {
            mismatches.add(expression + "\n    expected " + expected + "\n    actual   " + actual);
        }
    }

    private static void assertNone(final List<String> mismatches) {
        assertTrue("types differ:\n" + String.join("\n", mismatches), mismatches.isEmpty());
    }

    @Test
    public void literals() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "'a'", "'a':char");
        check(mismatches, "\"s\"", "\"s\":String");
        check(mismatches, "true", "true:boolean");
        check(mismatches, "null", "null:null");
        check(mismatches, "1.5", "1.5:double");
        check(mismatches, "1.5f", "1.5f:float");
        check(mismatches, "1.5F", "1.5F:float");
        check(mismatches, "1", "1:int");
        check(mismatches, "1L", "1L:long");
        check(mismatches, "0xFFFFFFFFFFFFFFFFL", "0xFFFFFFFFFFFFFFFFL:long");
        assertNone(mismatches);
    }

    // An int literal too large for int is a long; hex and binary literals are read unsigned.
    @Test
    public void integerLiteralRange() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "2147483647", "2147483647:int");
        check(mismatches, "2147483648", "2147483648:long");
        check(mismatches, "0x7FFFFFFF", "0x7FFFFFFF:int");
        check(mismatches, "0xFFFFFFFF", "0xFFFFFFFF:long");
        check(mismatches, "1_000", "1_000:int");
        assertNone(mismatches);
    }

    // Literals the parser rejects: a leading zero, which Java reads as octal, in an int or a long literal.
    @Test
    public void rejectedLiterals() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "012", "012:FAIL");
        check(mismatches, "012L", "012L:FAIL");
        assertNone(mismatches);
    }

    @Test
    public void namesAndParentheses() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "X", "X:int");
        check(mismatches, "S", "S:String");
        check(mismatches, "NULL_INT", "NULL_INT:int");
        check(mismatches, "Math", "Math:Math");
        check(mismatches, "nope", "nope:FAIL");
        check(mismatches, "(X)", "(X):int X:int");
        check(mismatches, "((1.5f))", "((1.5f)):float (1.5f):float 1.5f:float");
        check(mismatches, "(nope)", "(nope):- nope:FAIL");
        assertNone(mismatches);
    }

    // A cast has its target type, or fails where the parser rejects it: a JLS cast check, an unknown class, or no cast
    // function for the operand.
    @Test
    public void casts() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "(int) X", "(int) X:int X:int");
        check(mismatches, "(long) X", "(long) X:long X:int");
        check(mismatches, "(int) 1.5", "(int) 1.5:int 1.5:double");
        check(mismatches, "(double) 'a'", "(double) 'a':double 'a':char");
        check(mismatches, "(boolean) true", "(boolean) true:boolean true:boolean");
        check(mismatches, "(Integer) X", "(Integer) X:Integer X:int");
        check(mismatches, "(Object) X", "(Object) X:Object X:int");
        check(mismatches, "(int) S", "(int) S:int S:String");
        check(mismatches, "(String) null", "(String) null:String null:null");
        check(mismatches, "(int) null", "(int) null:int null:null");
        check(mismatches, "(java.util.List) S", "(java.util.List) S:List S:String");
        check(mismatches, "(long) B", "(long) B:long B:Integer");
        check(mismatches, "(int) B", "(int) B:int B:Integer");
        check(mismatches, "(int[]) null", "(int[]) null:int[] null:null");
        assertNone(mismatches);
    }

    @Test
    public void rejectedCasts() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "(Long) X", "(Long) X:FAIL X:int");
        check(mismatches, "(boolean) X", "(boolean) X:FAIL X:int");
        check(mismatches, "(short) B", "(short) B:FAIL B:Integer");
        check(mismatches, "(char) B", "(char) B:FAIL B:Integer");
        check(mismatches, "(Nope) X", "(Nope) X:FAIL X:int");
        assertNone(mismatches);
    }

    // An operator has the return type of the function it becomes (plus, eq, divide, ...), except string +, && and ||,
    // and ==, !=, |, & and ^ on two booleans, which stay operators.
    @Test
    public void binaryOperators() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "X + 1", "X + 1:int X:int 1:int");
        check(mismatches, "X + 1.5", "X + 1.5:double X:int 1.5:double");
        check(mismatches, "X + 1L", "X + 1L:long X:int 1L:long");
        check(mismatches, "X / 2", "X / 2:double X:int 2:int");
        check(mismatches, "X % 2", "X % 2:int X:int 2:int");
        check(mismatches, "X & 1", "X & 1:int X:int 1:int");
        check(mismatches, "X == 1", "X == 1:boolean X:int 1:int");
        check(mismatches, "X != 1", "X != 1:boolean X:int 1:int");
        check(mismatches, "X >= 1", "X >= 1:boolean X:int 1:int");
        check(mismatches, "S > S", "S > S:boolean S:String S:String");
        check(mismatches, "IA == IA", "IA == IA:boolean[] IA:int[] IA:int[]");
        assertNone(mismatches);
    }

    @Test
    public void operatorsThatStayOperators() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "S + X", "S + X:String S:String X:int");
        check(mismatches, "X + S", "X + S:String X:int S:String");
        check(mismatches, "true && false", "true && false:boolean true:boolean false:boolean");
        check(mismatches, "Z || Z", "Z || Z:boolean Z:Boolean Z:Boolean");
        check(mismatches, "true ^ false", "true ^ false:boolean true:boolean false:boolean");
        check(mismatches, "true != false", "true != false:boolean true:boolean false:boolean");
        assertNone(mismatches);
    }

    // `x == null` and `null == x` become isNull(x); `!=` becomes the negation of `==`.
    @Test
    public void nullTests() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "B == null", "B == null:boolean B:Integer null:null");
        check(mismatches, "null == S", "null == S:boolean null:null S:String");
        check(mismatches, "X != null", "X != null:boolean X:int null:null");
        assertNone(mismatches);
    }

    // Unary minus becomes negate, unboxing a boxed operand first; ! becomes not, except on a boolean, which keeps the
    // operand's type. Minus on a boolean and other unary operators are rejected.
    @Test
    public void unaryOperators() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "-X", "-X:int X:int");
        check(mismatches, "-1.5", "-1.5:double 1.5:double");
        check(mismatches, "-B", "-B:int B:Integer");
        check(mismatches, "!true", "!true:boolean true:boolean");
        check(mismatches, "!Z", "!Z:Boolean Z:Boolean");
        check(mismatches, "-true", "-true:FAIL true:boolean");
        check(mismatches, "+X", "+X:FAIL X:int");
        check(mismatches, "~X", "~X:FAIL X:int");
        assertNone(mismatches);
    }

    // The function an operator or cast becomes is recorded on it; operators that stay operators record none. A box
    // cast to a primitive binds the cast function's null-safe Object overload, as javac does, and when the cast also
    // widens, that overload unboxes it first.
    @Test
    public void members() {
        final List<String> mismatches = new ArrayList<>();
        for (final String[] c : new String[][] {
                {"X + 1", "plus(int,int)"},
                {"X == 1", "eq(int,int)"},
                {"X != 1", "eq(int,int)"},
                {"B == null", "isNull(java.lang.Object)"},
                {"-B", "negate(int)"},
                {"!Z", "not(java.lang.Boolean)"},
                {"(long) X", "longCast(int)"},
                {"(int) B", "intCast(java.lang.Object)"},
                {"(long) B", "longCast(int) after intCast(java.lang.Object)"},
                {"(double) B", "doubleCast(int) after intCast(java.lang.Object)"},
                {"S + X", "none"},
                {"(Integer) X", "none"}}) {
            final Expression parsed = attribute(c[0]);
            final String actual = (parsed.containsData(TypeAttributor.MEMBER)
                    ? signature(parsed.getData(TypeAttributor.MEMBER))
                    : "none")
                    + (parsed.containsData(TypeAttributor.UNBOXING_MEMBER)
                            ? " after " + signature(parsed.getData(TypeAttributor.UNBOXING_MEMBER))
                            : "");
            if (!actual.equals(c[1])) {
                mismatches.add(c[0] + "\n    expected " + c[1] + "\n    actual   " + actual);
            }
        }
        assertNone(mismatches);
    }

    private static String signature(final java.lang.reflect.Executable member) {
        return member.getName() + "(" + java.util.Arrays.stream(member.getParameterTypes()).map(Class::getName)
                .collect(Collectors.joining(",")) + ")";
    }

    // Branch types unify by the language's assignability rule, preferring the primitive; the parser's wider type for
    // char with int is kept (FormulaConditionalTypingTest).
    @Test
    public void conditionals() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "true ? 1 : 2", "true ? 1 : 2:int true:boolean 1:int 2:int");
        check(mismatches, "true ? 1 : 2L", "true ? 1 : 2L:long true:boolean 1:int 2L:long");
        check(mismatches, "true ? 1 : 2.0", "true ? 1 : 2.0:double true:boolean 1:int 2.0:double");
        check(mismatches, "true ? 'a' : 1", "true ? 'a' : 1:char true:boolean 'a':char 1:int");
        check(mismatches, "true ? 1 : 'a'", "true ? 1 : 'a':char true:boolean 1:int 'a':char");
        check(mismatches, "true ? (byte) 1 : -2",
                "true ? (byte) 1 : -2:byte true:boolean (byte) 1:byte 1:int -2:int 2:int");
        check(mismatches, "true ? 'a' : 70000", "true ? 'a' : 70000:int true:boolean 'a':char 70000:int");
        check(mismatches, "true ? 'a' : X", "true ? 'a' : X:int true:boolean 'a':char X:int");
        check(mismatches, "true ? 'a' : (char) 1",
                "true ? 'a' : (char) 1:char true:boolean 'a':char (char) 1:char 1:int");
        check(mismatches, "X > 1 ? B : X", "X > 1 ? B : X:int X > 1:boolean X:int 1:int B:Integer X:int");
        check(mismatches, "true ? S : S", "true ? S : S:String true:boolean S:String S:String");
        assertNone(mismatches);
    }

    // A null branch beside a type with a primitive form becomes that primitive's NULL_ constant; a boolean beside a
    // Boolean is boxed.
    @Test
    public void conditionalNullsAndBooleans() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "true ? null : 1", "true ? null : 1:int true:boolean null:null 1:int");
        check(mismatches, "true ? 1 : null", "true ? 1 : null:int true:boolean 1:int null:null");
        check(mismatches, "true ? null : B", "true ? null : B:int true:boolean null:null B:Integer");
        check(mismatches, "true ? null : S", "true ? null : S:String true:boolean null:null S:String");
        check(mismatches, "true ? null : null", "true ? null : null:null true:boolean null:null null:null");
        check(mismatches, "true ? true : Z", "true ? true : Z:Boolean true:boolean true:boolean Z:Boolean");
        check(mismatches, "true ? Z : false", "true ? Z : false:Boolean true:boolean Z:Boolean false:boolean");
        check(mismatches, "true ? null : true", "true ? null : true:Boolean true:boolean null:null true:boolean");
        assertNone(mismatches);
    }

    @Test
    public void incompatibleBranches() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "true ? S : X", "true ? S : X:FAIL true:boolean S:String X:int");
        check(mismatches, "true ? (short) 1 : 'a'",
                "true ? (short) 1 : 'a':FAIL true:boolean (short) 1:short 1:int 'a':char");
        assertNone(mismatches);
    }

    // A call has its method's return type, inferred for a generic return from the scope variable's type arguments or
    // the arguments; a primitive query-scope variable as receiver is its box.
    @Test
    public void methodCalls() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "Math.abs(X)", "Math.abs(X):int Math:Math X:int");
        check(mismatches, "Math.max(X, 1L)", "Math.max(X, 1L):long Math:Math X:int 1L:long");
        check(mismatches, "S.length()", "S.length():int S:String");
        check(mismatches, "S.substring(1)", "S.substring(1):String S:String 1:int");
        check(mismatches, "plus(X, 1)", "plus(X, 1):int X:int 1:int");
        check(mismatches, "isNull(B)", "isNull(B):boolean B:Integer");
        check(mismatches, "isNull(X)", "isNull(X):boolean X:int");
        check(mismatches, "Q.toString()", "Q.toString():String Q:int");
        check(mismatches, "L.get(0)", "L.get(0):String L:List 0:int");
        check(mismatches, "Math.nope(X)", "Math.nope(X):FAIL Math:Math X:int");
        assertNone(mismatches);
    }

    // An implicit call is the function's call(...); a Python callable's call is cast to the return type it declares,
    // when the parser can cast to it, and its arguments are checked against its signature.
    @Test
    public void implicitCalls() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "F(X)", "F(X):Object X:int");
        check(mismatches, "P(X)", "P(X):int X:int");
        check(mismatches, "PS(X)", "PS(X):String X:int");
        check(mismatches, "PB(X)", "PB(X):Boolean[] X:int");
        check(mismatches, "PV(X)", "PV(X):Object X:int");
        check(mismatches, "PR(X)", "PR(X):FAIL X:int");
        assertNone(mismatches);
    }

    // A method or field of a Python object is reached through getAttribute; call and getAttribute themselves are
    // ordinary calls. Kept quirk: a method call is checked against a top-level function of the same name.
    @Test
    public void pythonMembers() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "PO.foo(X)", "PO.foo(X):Object PO:PyObject X:int");
        check(mismatches, "PO.bar", "PO.bar:PyObject PO:PyObject");
        check(mismatches, "P.call(X)", "P.call(X):Object P:PyCallableWrapper X:int");
        check(mismatches, "PO.getAttribute(S)", "PO.getAttribute(S):PyObject PO:PyObject S:String");
        check(mismatches, "PO.PR(X)", "PO.PR(X):FAIL PO:PyObject X:int");
        assertNone(mismatches);
    }

    @Test
    public void constructors() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "new StringBuilder(S)", "new StringBuilder(S):StringBuilder S:String");
        check(mismatches, "new java.util.ArrayList()", "new java.util.ArrayList():ArrayList");
        check(mismatches, "new StringBuilder(X, X)", "new StringBuilder(X, X):FAIL X:int X:int");
        check(mismatches, "new Nope()", "new Nope():FAIL");
        assertNone(mismatches);
    }

    // A dotted name is a class when it loads as one; else its scope's array length, nested class or public field. The
    // leading segments of a qualified name fail alone, and the parser never visits them.
    @Test
    public void fieldAccess() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "Math.PI", "Math.PI:double Math:Math");
        check(mismatches, "Integer.MAX_VALUE", "Integer.MAX_VALUE:int Integer:Integer");
        check(mismatches, "IA.length", "IA.length:int IA:int[]");
        check(mismatches, "java.lang.Integer.MAX_VALUE",
                "java.lang.Integer.MAX_VALUE:int java.lang.Integer:Integer java.lang:FAIL java:FAIL");
        check(mismatches, "java.util.Map.Entry",
                "java.util.Map.Entry:Entry java.util.Map:Map java.util:FAIL java:FAIL");
        check(mismatches, "S.nope", "S.nope:FAIL S:String");
        assertNone(mismatches);
    }

    // As the parser, a class literal is typed as the raw Class.
    @Test
    public void classLiterals() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "Integer.class", "Integer.class:Class");
        check(mismatches, "int[].class", "int[].class:Class");
        check(mismatches, "Nope.class", "Nope.class:FAIL");
        assertNone(mismatches);
    }

    // Indexing an array gives its component; indexing anything else is a get call.
    @Test
    public void arrayAccess() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "IA[0]", "IA[0]:int IA:int[] 0:int");
        check(mismatches, "L[X]", "L[X]:String L:List X:int");
        check(mismatches, "S[0]", "S[0]:FAIL S:String 0:int");
        assertNone(mismatches);
    }

    // Array initializers are typed by their creation, not alone, as in the parser.
    @Test
    public void arrayCreation() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "new int[3]", "new int[3]:int[] 3:int");
        check(mismatches, "new int[2][X]", "new int[2][X]:int[][] 2:int X:int");
        check(mismatches, "new String[] { S }", "new String[] { S }:String[] { S }:- S:String");
        check(mismatches, "new Nope[1]", "new Nope[1]:FAIL 1:int");
        assertNone(mismatches);
    }

    // Every independent failure is reported, in source order; a failed chain once, at its top; nothing under a typed
    // node, nor for a construct only the parser rejects.
    @Test
    public void reportedFailures() {
        final List<String> mismatches = new ArrayList<>();
        for (final String[] c : new String[][] {
                {"S.nope + IA.nope", "S.nope | IA.nope"},
                {"Math.abs(S.nope) + (X > 1 ? S : 1)", "S.nope | X > 1 ? S : 1"},
                {"(S.nope)", "S.nope"},
                {"java.lang.Nope.X", "java.lang.Nope.X"},
                {"java.lang.Integer.MAX_VALUE + 1", ""},
                {"IA[nope] + S.nope2", "nope | S.nope2"},
                {"new int[nope]", "nope"},
                {"new int[] { nope }", "nope"},
                {"X + 1", ""},
                {"X instanceof Integer", ""}}) {
            final String actual = TypeAttributor.reportedFailures(attribute(c[0])).stream().map(Node::toString)
                    .collect(Collectors.joining(" | "));
            if (!actual.equals(c[1])) {
                mismatches.add(c[0] + "\n    expected " + c[1] + "\n    actual   " + actual);
            }
        }
        assertNone(mismatches);
    }

    // As the parser, a creation level has its dimension's type, and none without a dimension.
    @Test
    public void arrayCreationLevels() {
        final String actual = attribute("new int[X][]").findAll(ArrayCreationLevel.class).stream()
                .map(TestTypeAttributor::describe).collect(Collectors.joining(" "));
        assertTrue("levels: " + actual, actual.equals("[X]:int []:-"));
    }

    @Test
    public void callMembers() {
        final List<String> mismatches = new ArrayList<>();
        for (final String[] c : new String[][] {
                {"Math.abs(X)", "abs(int)"},
                {"isNull(B)", "isNull(java.lang.Object)"},
                {"Q.toString()", "toString()"},
                {"new StringBuilder(S)", "java.lang.StringBuilder(java.lang.String)"},
                {"L[0]", "get(int)"},
                {"P(X)", "call([Ljava.lang.Object;)"}}) {
            final Expression parsed = attribute(c[0]);
            final String actual = parsed.containsData(TypeAttributor.MEMBER)
                    ? parsed.getData(TypeAttributor.MEMBER).getName() + "(" + java.util.Arrays
                            .stream(parsed.getData(TypeAttributor.MEMBER).getParameterTypes())
                            .map(Class::getName).collect(Collectors.joining(",")) + ")"
                    : "none";
            if (!actual.equals(c[1])) {
                mismatches.add(c[0] + "\n    expected " + c[1] + "\n    actual   " + actual);
            }
        }
        assertNone(mismatches);
    }

    // A node whose children are not all typed stays untyped.
    @Test
    public void untypedChild() {
        final List<String> mismatches = new ArrayList<>();
        check(mismatches, "nope + 1", "nope + 1:- nope:FAIL 1:int");
        assertNone(mismatches);
    }
}
