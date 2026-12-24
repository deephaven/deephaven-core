---
title: Query scope
---

The query scope holds the [variables](../../../how-to-guides/groovy-variables.md) and functions that [query strings](../../../how-to-guides/query-string-overview.md) can refer to by name.

In Groovy, [query strings](../../../how-to-guides/query-string-overview.md) look up names in the [`QueryScope`](/core/javadoc/io/deephaven/engine/context/QueryScope.html) of the current [execution context](../../../conceptual/execution-context.md). In a Groovy console session, this scope is the script's variable binding: the set of named variables that the session holds.

> [!NOTE]
> Variable names and function names are case-sensitive.

## Syntax

```groovy syntax
QueryScope.addParam(name, value)
QueryScope.getParamValue(name)
```

- [`QueryScope.addParam`](/core/javadoc/io/deephaven/engine/context/QueryScope.html#addParam(java.lang.String,T)) adds a variable to the query scope. If the name already exists, its value is replaced.
- [`QueryScope.getParamValue`](/core/javadoc/io/deephaven/engine/context/QueryScope.html#getParamValue(java.lang.String)) returns the value of a variable in the query scope. If the name does not exist, it throws a [`MissingVariableException`](/core/javadoc/io/deephaven/engine/context/QueryScope.MissingVariableException.html).

## Parameters

<ParamTable>
<Param name="name" type="String">

The name that [query strings](../../../how-to-guides/query-string-overview.md) use to refer to the variable.

</Param>
<Param name="value" type="T">

The value of the variable. It can be any [object](../types/objects.md), including a function.

</Param>
</ParamTable>

## Examples

### Automatically add variables

A variable assigned at the top level of a script without `def` or a type is in the query scope automatically. A variable declared with `def` or a type, such as `def b = 3` or `int b = 3`, is not. To use one of those in a [query string](../../../how-to-guides/query-string-overview.md), add it with [`QueryScope.addParam`](/core/javadoc/io/deephaven/engine/context/QueryScope.html#addParam(java.lang.String,T)).

In the following example, `b` is assigned at the top level, so the [query string](../../../how-to-guides/query-string-overview.md) can use it.

```groovy order=source,result
b = 3

source = newTable(intCol("A", 1, 2, 3))

result = source.update("X = 2 + 3 * sqrt(A) + b")
```

### Manually add variables

In the following example, [`QueryScope.addParam`](/core/javadoc/io/deephaven/engine/context/QueryScope.html#addParam(java.lang.String,T)) adds the variable `a` with the value 7, and the [query string](../../../how-to-guides/query-string-overview.md) uses it.

```groovy order=source,result
QueryScope.addParam("a", 7)

source = newTable(intCol("A", 1, 2, 3))

result = source.update("X = 2 + 3 * sqrt(A) + a")
```

### User-defined functions in a query string

A [closure](../../../how-to-guides/groovy-closures.md) assigned at the top level without `def` or a type is in the query scope, so [query strings](../../../how-to-guides/query-string-overview.md) can call it by name. A closure declared with `def`, or a script method such as `def myFunction(int a) { ... }`, is not in the query scope. A [closure](../../../how-to-guides/groovy-closures.md) returns an [`Object`](../types/objects.md), so the example casts the result to `int` before it multiplies.

```groovy order=source,result
myFunction = { int a -> a * (a + 1) }

source = newTable(intCol("A", 1, 2, 3))

result = source.update("X = 2 + 3 * (int)myFunction(A)")
```

### Encapsulated query logic in functions

A function can encapsulate query logic. Its parameters and local variables are not in the query scope, so the function must add them with [`QueryScope.addParam`](/core/javadoc/io/deephaven/engine/context/QueryScope.html#addParam(java.lang.String,T)) before a [query string](../../../how-to-guides/query-string-overview.md) uses them.

In the following example, `compute` queries the `source` [table](../../../how-to-guides/new-and-empty-table.md) with the parameter `a`. It adds `a` to the query scope before it runs the [query string](../../../how-to-guides/query-string-overview.md).

```groovy order=source,result1,result2
f = { int a, int b -> a * b }

compute = { Table source, int a ->

    // Values must be added to the query scope to be used in query strings.
    QueryScope.addParam("a", a)

    return source.update("X = (int)f(a, A)")
}

source = newTable(intCol("A", 1, 2, 3))

result1 = compute(source, 10)
result2 = compute(source, 3)
```

[`QueryScope.addParam`](/core/javadoc/io/deephaven/engine/context/QueryScope.html#addParam(java.lang.String,T)) writes to the same scope as top-level variables. In this example, it replaces any existing variable named `a`, and `a` stays in the query scope after `compute` returns.

## Related documentation

- [Execution context](../../../conceptual/execution-context.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Groovy closures in queries](../../../how-to-guides/groovy-closures.md)
- [Groovy variables in query strings](../../../how-to-guides/groovy-variables.md)
- [How to use variables and functions in query strings](../../../how-to-guides/query-scope.md)
- [How to use Deephaven's built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Query string overview](../../../how-to-guides/query-string-overview.md)
- [Query language functions](../query-library/query-language-function-reference.md)
- [`emptyTable`](../../table-operations/create/emptyTable.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [Objects](../types/objects.md)
- [`QueryScope.MissingVariableException` Javadoc](/core/javadoc/io/deephaven/engine/context/QueryScope.MissingVariableException.html)
- [Javadoc](/core/javadoc/io/deephaven/engine/context/QueryScope.html)
