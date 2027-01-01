---
title: Formula validation configuration
---

When you work with Deephaven tables, you often create custom columns or filter data using [formula](../how-to-guides/formulas.md) expressions like:

- `my_table.update("MyColumn = X + Y * 2")`
- `my_table.where("Double.isFinite(Price)")`

Client APIs — such as the [Python client (`pydeephaven`)](/core/client-api/python/), the [Java client](../how-to-guides/java-client.md), and the [JS API](../how-to-guides/use-jsapi.md) — send these expressions to the server over gRPC. The server compiles them into executable code. For security reasons, the server validates that these expressions call only approved methods and constructors.

This guide explains how to configure formula validation using two main approaches:

- Annotations, for methods in your own Java code.
- Pointcut expressions, for methods in libraries you don't control. A pointcut expression is a pattern that matches method signatures.

## When does validation occur?

Formula validation happens when any Deephaven client API sends a gRPC request to:

- Create calculated columns using [`select`](../reference/table-operations/select/select.md), [`update`](../reference/table-operations/select/update.md), [`view`](../reference/table-operations/select/view.md), [`update_view`](../reference/table-operations/select/update-view.md), or [`lazy_update`](../reference/table-operations/select/lazy-update.md).
- Filter tables using [`where`](../reference/table-operations/filter/where.md) or structured filter conditions, such as the filters the [JS API](../how-to-guides/use-jsapi.md) builds.
- Perform [aggregations](./aggregations.md) with formula-based operations like [`formula`](../reference/table-operations/group-and-aggregate/AggFormula.md) or [`count_where`](../reference/table-operations/group-and-aggregate/AggCountWhere.md).
- Use formula-based [`update_by`](../reference/table-operations/update-by-operations/updateBy.md) operations: [`rolling_formula_tick`](../reference/table-operations/update-by-operations/rolling-formula-tick.md), [`rolling_formula_time`](../reference/table-operations/update-by-operations/rolling-formula-time.md), [`cum_count_where`](../reference/table-operations/update-by-operations/cum-count-where.md), [`rolling_count_where_tick`](../reference/table-operations/update-by-operations/rolling-count-where-tick.md), and [`rolling_count_where_time`](../reference/table-operations/update-by-operations/rolling-count-where-time.md).
- Create [rollup tables](../how-to-guides/rollup-table.md) with formula-based [aggregations](./aggregations.md).
- Filter [rollup tables](../how-to-guides/rollup-table.md) or [tree tables](../how-to-guides/tree-table.md).
- Add or format columns in [rollup tables](../how-to-guides/rollup-table.md).
- Specify grouping columns in [`head_by`](../reference/table-operations/group-and-aggregate/headBy.md) or [`tail_by`](../reference/table-operations/group-and-aggregate/tailBy.md). The server validates these strings, but both methods accept only existing column names, not calculated grouping expressions.

Validation does **not** apply to Python code that runs on the server. That includes code you run in the console or script editor, [Application Mode](../how-to-guides/application-mode.md) scripts, and code in the Python process that starts a [pip-installed](../getting-started/pip-install.md) server. To prevent clients from running code in the console, disable the [console service](../how-to-guides/configuration/console-service.md#configuration).

## How validation works

When a client sends a formula over gRPC, the server:

1. Parses your expression to find all method and constructor calls.
2. Checks each call against two rule sets that you enable in configuration:
   - [`@UserInvocationPermitted`](/core/javadoc/io/deephaven/util/annotations/UserInvocationPermitted.html) annotations on the called code. Each annotation lists one or more _annotation values_, which are names for groups of methods. The annotation counts only if at least one of its values is enabled.
   - Pointcut patterns that match method signatures.
3. Permits a call if either rule set allows it, and rejects the expression if any call is not permitted.

The default `parsed` validator always rejects a formula sent over gRPC that calls a Python function from the [query scope](../how-to-guides/query-scope.md) by name, such as `my_func(X)`, or a method of a Python object, such as `my_obj.method(X)`. No annotation or pointcut setting permits these calls.

You enable annotation values and pointcut patterns with `ColumnExpressionValidator` properties, in a [configuration file](../how-to-guides/configuration/config-file.md) or as JVM flags. See [Configuration properties](../how-to-guides/configuration/configuration-properties.md) for how to set properties in each deployment.

## Permit your own code with annotations

Use this approach when you're writing your own Java classes and want to make specific methods available in Deephaven formulas.

An annotation is a marker in your Java code that identifies a method formulas may call. Deephaven checks for the [`@UserInvocationPermitted`](/core/javadoc/io/deephaven/util/annotations/UserInvocationPermitted.html) annotation.

### Steps to permit a method with an annotation

1. **Add the annotation** to a class or to individual methods and constructors.
2. **Choose an annotation value** with the `value` parameter. The value names a group of methods that you enable together.
3. **Optionally limit a class annotation** to static or instance methods with `classScope`.
4. **Deploy the class.** Put the compiled class on the server's classpath, as described in [Install and use Java packages](../how-to-guides/install-and-use-java-packages.md). Formulas refer to the class by its fully qualified name, as described in [Java objects and classes in query strings](../how-to-guides/java-classes.md).
5. **Configure Deephaven** to recognize that annotation value. See [Enable annotation values](#enable-annotation-values).

### Annotate entire classes

When you annotate a class, **all public methods** that the class declares become available. The annotation is inherited, so methods declared in its subclasses become available too. When you annotate an interface, the instance methods that implement that interface's methods become available.

```java syntax
package com.example.formulas;

import io.deephaven.util.annotations.UserInvocationPermitted;

// This makes ALL public methods declared in this class available to formulas
@UserInvocationPermitted(value = "my_math_utils")
public class MathUtils {
    public static double square(double x) { return x * x; }
    public static double cube(double x) { return x * x * x; }
    // Both methods are available once my_math_utils is enabled
}
```

A class annotation doesn't cover constructors. Annotate each constructor that formulas may call, as described in [Annotate individual methods](#annotate-individual-methods).

### Annotate individual methods

For more precise control, annotate specific methods or constructors instead of entire classes:

```java syntax
package com.example.formulas;

import io.deephaven.util.annotations.UserInvocationPermitted;

public class MixedUtilities {
    @UserInvocationPermitted(value = "safe_math")
    public static double safeDivide(double a, double b) {
        return b != 0 ? a / b : 0;  // Available in formulas
    }

    @UserInvocationPermitted(value = "text_processing")
    public String cleanText(String input) {
        return input.trim().toLowerCase();  // Available in formulas
    }

    public void dangerousOperation() {
        // No annotation, so not available in formulas
    }
}
```

### Limit annotations to static or instance methods

Set the `classScope` parameter to permit only the static methods or only the instance methods of an annotated class. This class permits only its static methods:

```java syntax
package com.example.formulas;

import io.deephaven.util.annotations.UserInvocationPermitted;

// Only STATIC methods are allowed from this class
@UserInvocationPermitted(value = "static_math_methods", classScope = UserInvocationPermitted.ScopeType.Static)
public class MathOperations {
    public String instanceMethod() {
        return "not allowed";  // Not available in formulas
    }

    public static double add(double a, double b) {
        return a + b;  // Available in formulas
    }
}
```

This class permits only its instance methods:

```java syntax
package com.example.formulas;

import io.deephaven.util.annotations.UserInvocationPermitted;

// Only INSTANCE methods are allowed from this class
@UserInvocationPermitted(value = "string_helpers", classScope = UserInvocationPermitted.ScopeType.Instance)
public class StringHelper {
    public String format(String input) {
        return input.toUpperCase();  // Available in formulas
    }

    public static String staticHelper() {
        return "not allowed";  // Not available in formulas
    }
}
```

An annotation on a class does not cover its constructors. A formula can call `format` only on a `StringHelper` that already exists, such as one in the query scope. To let formulas create a `StringHelper`, annotate one of its constructors too. The same applies to `cleanText` in the `MixedUtilities` class [above](#annotate-individual-methods).

### Enable annotation values

After adding annotations to your code, you must tell Deephaven to recognize them by setting configuration properties.

A property in the form `ColumnExpressionValidator.annotationSets.<label>` enables annotation values:

- `<label>` is a name you choose. It doesn't change which methods are permitted.
- The value is a comma-separated list of annotation values.

Formulas may call any method or constructor covered by an annotation that names a value from any of these properties.

The built-in `dh-defaults.prop` file enables three annotation values:

- `function_library` covers Deephaven's [built-in functions](../how-to-guides/built-in-functions.md).
- `vector` covers most methods of Deephaven's [vector types](../how-to-guides/work-with-arrays.md), such as [`get`](/core/javadoc/io/deephaven/vector/ObjectVector.html#get(long)), [`subVector`](/core/javadoc/io/deephaven/vector/Vector.html#subVector(long,long)), and [`copyToArray`](/core/javadoc/io/deephaven/vector/Vector.html#copyToArray()). It does not cover calling [`toArray`](/core/javadoc/io/deephaven/vector/Vector.html#toArray()) on a vector column. `base` covers the size methods they share.

The default property is:

```properties
ColumnExpressionValidator.annotationSets.default=base,vector,function_library
```

A [configuration file](../how-to-guides/configuration/config-file.md) that doesn't include `dh-defaults.prop` gets none of these defaults.

To enable your own annotation values, add a property with a new label:

```properties
# Enable the annotation values you defined
ColumnExpressionValidator.annotationSets.myapp=my_math_utils,static_math_methods,string_helpers,safe_math,text_processing
```

A property that reuses a label replaces the earlier value, so redefining `annotationSets.default` without `base`, `vector`, and `function_library` turns off the built-in annotation values.

### Best practices for annotations

When designing your annotations, follow these recommendations:

- **Annotate only methods that are safe for user formulas.** Once you enable its annotation value, an annotated method is callable by any client that sends a formula.
- **Use descriptive annotation values.** A value such as `math_operations` or `string_utilities` says what the methods do.
- **Group related methods under one annotation value.** Many small annotation values make configuration harder to manage.

## Permit library methods with pointcut expressions

Use this approach to permit methods from libraries you don't control, such as the JDK's built-in classes or third-party libraries.

Since you can't add annotations to external code, you use pointcut expressions instead: patterns that match method signatures. The pattern syntax is adapted from [AspectJ](https://eclipse.dev/aspectj/) method patterns. One pattern can match one Java method or many.

### Pointcut pattern syntax

A pointcut expression has three parts. Separate the class name from the method name with a space or `#` (`java.lang.String length()` and `java.lang.String#length()` are the same).

1. **Class name**: The fully qualified class name — for example, `java.util.Collections`. A class in `java.lang` may omit its package (`String` is the same as `java.lang.String`). Write a nested class as `java.util.Map.Entry` or `java.util.Map$Entry`, and use `*..*` for every class. Deephaven assumes `java.lang` only for a name without dots or wildcards. For a nested `java.lang` class, write `Thread$State` or `java.lang.Thread.State`. `Thread.State` doesn't match, because Deephaven reads it as a fully qualified name.
2. **Method name**: The specific method, a name with `*` wildcards such as `to*Case`, `<constructor>` for a constructor, or `*` for any method or constructor.
3. **Parameters**: The parameter types or `(..)` for any parameters. Write primitive types by their keyword (`int`, `double`). Other types must be fully qualified, except for types in `java.lang` such as `String`. Write an array parameter as `T[]` in any position, such as `java.util.Arrays fill(int[], int)`. The last parameter may instead be written `T...`, which is the same as `T[]`; `...` is rejected anywhere else.

For example:

- `java.lang.Math max(int, int)` matches `Math.max` with two `int` parameters.
- `java.lang.Math *(..)` matches every method and constructor that `Math` declares.
- `java.math.MathContext <constructor>(int)` matches the `MathContext` constructor that takes an `int`.

### Pattern matching symbols

Two symbols match more than one name or type, in more places than the examples above show:

- `*`: A wildcard. What it matches depends on where you use it:
  - In a method name, it matches any run of characters: `to*Case` matches `toUpperCase` and `toLowerCase`. A method name of only `*` matches constructors as well as methods.
  - In a class or parameter type name, it matches any run of characters except a `.`. For example, `java.util.*` matches every class in `java.util`, including nested classes such as `java.util.Map.Entry`. To match every class, use `*..*`. A class name of only `*` is rejected.
  - As a whole parameter, `*` matches any one parameter type, including primitive and array types, while `*..*` matches any one type that is not an array.
  - Within a parameter type name, it does not match arrays. Add `[]` for each array dimension: `java.lang.*[]` matches a one-dimensional array of any class in `java.lang`, and `*..*[]` matches any one-dimensional array.
- `..`: Matches any number of items. What it matches depends on where you use it:
  - In a parameter list, it matches any number of parameters of any type. A parameter list may contain at most one `..`.
  - In a class name, it matches any number of package or enclosing class names. For example, `java.util..*` matches every class in `java.util` and its sub-packages, while `java.util.*` does not include sub-packages. `java.util..Entry` matches `java.util.Map.Entry`.

### Inherited methods

A pattern also matches every instance method that overrides a matching method. For example, `java.lang.Object toString()` permits `toString` on any class, and `java.lang.Number intValue()` permits `intValue` on `Integer`, `BigDecimal`, and every other subclass of `Number`. Static methods match only the class that declares them.

A class pattern matches only the methods and constructors that the class itself declares, plus overrides of those methods in subclasses. It does not match methods the class inherits without overriding: `java.lang.String *(..)` does not permit `getClass` on a `String`, because `Object` declares it and `String` does not override it.

### Enable pointcut patterns

A property in the form `ColumnExpressionValidator.allowedMethods.<label>=<patterns>` enables pointcut patterns:

- `<label>` is a name you choose. It doesn't change which methods are permitted.
- `<patterns>` is one or more patterns separated by `;`.

The built-in `dh-defaults.prop` file permits these methods and constructors from common Java classes:

```properties
# Methods and constructors declared by the primitive wrapper classes (Integer, Double, etc.)
ColumnExpressionValidator.allowedMethods.primitives=java.lang.Character *(..);java.lang.Byte *(..);java.lang.Short *(..);java.lang.Integer *(..);java.lang.Long *(..);java.lang.Float *(..);java.lang.Double *(..);java.lang.Boolean *(..)

# Methods and constructors declared by String (safe because strings are immutable)
ColumnExpressionValidator.allowedMethods.basic=java.lang.String *(..)

# Methods and constructors declared by BigInteger, BigDecimal, and Number, and overrides of those methods in subclasses
ColumnExpressionValidator.allowedMethods.numbers=java.math.BigInteger *(..);java.math.BigDecimal *(..);java.lang.Number *(..)

# Methods and constructors declared by Instant, LocalTime, LocalDate, and ZonedDateTime
ColumnExpressionValidator.allowedMethods.time=java.time.Instant *(..);java.time.LocalTime *(..);java.time.LocalDate *(..);java.time.ZonedDateTime *(..)

# Common Object methods that are permitted
ColumnExpressionValidator.allowedMethods.toString=java.lang.Object toString()
ColumnExpressionValidator.allowedMethods.equals=java.lang.Object equals(java.lang.Object)
ColumnExpressionValidator.allowedMethods.hashCode=java.lang.Object hashCode()
```

As with annotation values, a configuration file that doesn't include `dh-defaults.prop` gets none of these defaults.

To permit more methods, add a property with a new label. A property that reuses a default label, such as `numbers`, replaces that default group.

Every method or constructor a pattern matches becomes callable by any client that sends a formula. See [Best practices for pointcut patterns](#best-practices-for-pointcut-patterns) for how to keep patterns narrow.

### Common examples

Each of these properties adds a new group of patterns:

```properties
# Allow any method or constructor declared by Math, with any parameters
ColumnExpressionValidator.allowedMethods.math=java.lang.Math *(..)

# Allow size() on java.util.List and every override of it, such as ArrayList.size (no parameters)
ColumnExpressionValidator.allowedMethods.list_size=java.util.List size()

# Allow specific methods on the StrictMath class
ColumnExpressionValidator.allowedMethods.strict_math=java.lang.StrictMath sqrt(double);java.lang.StrictMath hypot(double, double)

# Allow the methods and constructors declared by several time classes
ColumnExpressionValidator.allowedMethods.more_time=java.time.Duration *(..);java.time.Period *(..);java.time.LocalDateTime *(..)

# Allow the MathContext constructor that takes a precision
ColumnExpressionValidator.allowedMethods.math_context=java.math.MathContext <constructor>(int)
```

### Best practices for pointcut patterns

When writing pointcut patterns, follow these recommendations:

- **Prefer exact signatures for classes whose methods have side effects.** A pattern such as `*(..)` permits every method and constructor on the class, including ones you didn't review.
- **Never write a wildcard pattern on `java.lang.Object`.** `java.lang.Object *(..)` permits every method that `Object` declares, such as `getClass`, and every override of those methods, on any object a formula can reach. The defaults already permit `toString`, `equals`, and `hashCode`.
- **Remember that a pattern also covers overrides.** A pattern that names an interface or a class that isn't final also permits every override of the methods it matches, in any subclass or implementation on the classpath, including user classes. For example, `java.util.List size()` also permits `size` on `ArrayList` and every other `List` implementation.
- **Add a property with a new label rather than redefining a default one.** Redefining a default label, such as `numbers`, removes the patterns it held.

## Test your configuration from a client

Once a method is permitted — by an enabled annotation value or by a pointcut pattern — and its class is on the server's classpath, a client can call it by its fully qualified name. Send a formula that calls the method to confirm your configuration works. This [Python client](/core/client-api/python/) example calls `MathUtils.square` from [Annotate entire classes](#annotate-entire-classes), then sends a formula that nothing permits:

```python syntax
from pydeephaven import Session

# Add auth_type and auth_token to match your server's authentication
session = Session(host="localhost", port=10000)

source = session.empty_table(5).update(["X = i * 1.5"])

# Permitted: MathUtils is annotated with the enabled my_math_utils value
squares = source.update(["Y = com.example.formulas.MathUtils.square(X)"])

# Rejected: no annotation or pointcut pattern permits System.getenv
env = source.update(["Home = java.lang.System.getenv(`HOME`)"])
```

When a formula calls a method that isn't permitted, the server returns an error of the form `Details Logged w/ID '<id>'` and records the reason in its log under that ID. The Python client raises a [`DHError`](/core/client-api/python/code/pydeephaven.dherror.html#pydeephaven.dherror.DHError) such as `failed to finish UpdateOp operation`. The ID is in the gRPC error that caused it, earlier in the same traceback. For the rejected formula above, the server log gives this reason:

```text
User expressions are not permitted to use static method getenv(java.lang.String) on class java.lang.System
```

A rejected constructor call produces a message that starts with `User expressions are not permitted to instantiate`, followed by the class and its parameter types.

## Backwards compatibility (Deephaven 0.39.x and earlier)

Deephaven 0.39.x and earlier validated formulas against a simple allowlist of method names. Deephaven 0.40.0 replaced that allowlist with the [annotation](#permit-your-own-code-with-annotations) and [pointcut expression](#permit-library-methods-with-pointcut-expressions) rules on this page.

The method-name allowlist is less secure and less flexible than the annotation and pointcut rules. It checks only the name of each method, so it permits a call to a Python function or a method of a Python object if the name is on the list. If you still need it, revert to the old behavior with:

```properties
ColumnExpressionValidator=method_name
```

With this setting, Deephaven ignores the `ColumnExpressionValidator.annotationSets` and `ColumnExpressionValidator.allowedMethods` properties, and the allowlist can't be changed.

## Related documentation

- [Aggregations in Deephaven](./aggregations.md)
- [Application Mode](../how-to-guides/application-mode.md)
- [Arrays](../how-to-guides/work-with-arrays.md)
- [Built-in query language functions](../how-to-guides/built-in-functions.md)
- [Configuration properties reference](../how-to-guides/configuration/configuration-properties.md)
- [Configure the Deephaven console service](../how-to-guides/configuration/console-service.md#configuration)
- [Create a Deephaven configuration file](../how-to-guides/configuration/config-file.md)
- [Create a hierarchical rollup table programmatically](../how-to-guides/rollup-table.md)
- [Create a hierarchical tree table](../how-to-guides/tree-table.md)
- [Extract data with a Java client](../how-to-guides/java-client.md)
- [Formulas](../how-to-guides/formulas.md)
- [Install and run Deephaven with pip](../getting-started/pip-install.md)
- [Install and use Java packages](../how-to-guides/install-and-use-java-packages.md)
- [Java objects and classes in query strings](../how-to-guides/java-classes.md)
- [Python client (`pydeephaven`)](/core/client-api/python/)
- [Query scope](../how-to-guides/query-scope.md)
- [Select and create columns](../how-to-guides/use-select-view-update.md)
- [Use the JS API](../how-to-guides/use-jsapi.md)
- [`count_where`](../reference/table-operations/group-and-aggregate/AggCountWhere.md)
- [`formula`](../reference/table-operations/group-and-aggregate/AggFormula.md)
- [`cum_count_where`](../reference/table-operations/update-by-operations/cum-count-where.md)
- [`head_by`](../reference/table-operations/group-and-aggregate/headBy.md)
- [`lazy_update`](../reference/table-operations/select/lazy-update.md)
- [`rolling_count_where_tick`](../reference/table-operations/update-by-operations/rolling-count-where-tick.md)
- [`rolling_count_where_time`](../reference/table-operations/update-by-operations/rolling-count-where-time.md)
- [`rolling_formula_tick`](../reference/table-operations/update-by-operations/rolling-formula-tick.md)
- [`rolling_formula_time`](../reference/table-operations/update-by-operations/rolling-formula-time.md)
- [`rollup`](../reference/table-operations/create/rollup.md)
- [`select`](../reference/table-operations/select/select.md)
- [`tail_by`](../reference/table-operations/group-and-aggregate/tailBy.md)
- [`tree`](../reference/table-operations/create/tree.md)
- [`update`](../reference/table-operations/select/update.md)
- [`update_by`](../reference/table-operations/update-by-operations/updateBy.md)
- [`update_view`](../reference/table-operations/select/update-view.md)
- [`view`](../reference/table-operations/select/view.md)
- [`where`](../reference/table-operations/filter/where.md)
- [`UserInvocationPermitted` Javadoc](/core/javadoc/io/deephaven/util/annotations/UserInvocationPermitted.html)
