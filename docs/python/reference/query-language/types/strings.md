---
title: Strings
---

In Deephaven [query strings](../../../how-to-guides/query-string-overview.md), backticks (`` ` ``) enclose string literals.

## Syntax

```syntax
`string`
```

## Description

- Text in backticks is a string literal, which produces a `java.lang.String` value.
- Before Deephaven compiles a [query string](../../../how-to-guides/query-string-overview.md), it converts each backtick to a double quote. A backtick inside a double-quoted literal or a [char literal](../../../how-to-guides/string-char-literals.md#char-literals) stays a backtick.
- A Java double-quoted literal also works, as in the [query string](../../../how-to-guides/query-string-overview.md) `'Value = "C"'`.
- Deephaven escapes double quotes inside a backtick literal automatically, so `` `Say "hi"` `` is a valid string literal.
- In Python, a double quote ends a double-quoted Python string, even inside a backtick literal. Put a [query string](../../../how-to-guides/query-string-overview.md) that contains a double quote in Python single quotes, or escape the quote (`\"`). Backticks are the usual choice because a backtick literal without double quotes or apostrophes needs no escaping in either kind of Python string.
- In [formulas](../../../how-to-guides/formulas.md), string literals support Java escape sequences such as `\t` (tab) and `\n` (newline).
- Python turns `\n` into a real line break before Deephaven sees the [query string](../../../how-to-guides/query-string-overview.md). A Java string literal cannot contain a line break, so a [formula](../../../how-to-guides/formulas.md) whose string literal contains one fails to compile. Write the backslash twice (`\\n`) or use a raw string (`r"..."`) so the escape sequence reaches the query language.
- A [match filter](../../../how-to-guides/filters.md#match-filters) compares the text between the backticks as written and does not process escape sequences. For example, ``r"Value = `a\tb`"`` matches a backslash followed by `t`, not a tab.
- To match a tab in a [match filter](../../../how-to-guides/filters.md#match-filters), let Python send a real tab: ``"Value = `a\tb`"``, without the `r` prefix. A [formula filter](../../../how-to-guides/filters.md#keep-match-and-range-filters-in-their-own-clauses) that calls a method also works, because it compiles the escape sequence: ``r"`a\tb`.equals(Value)"``.
- The [`+` operator](../../../how-to-guides/operators.md#arithmetic-operators) concatenates two values when either of them is a string.

For examples of quotes and escape sequences in a string literal, see [String and char literals in query strings](../../../how-to-guides/string-char-literals.md#quotes-and-escape-sequences-in-a-string-literal).

## Usage

### Filter

The following example uses a string literal in a [filter](../../../how-to-guides/filters.md). The [`where`](../../table-operations/filter/where.md) call keeps the rows whose `Value` column equals the string literal `` `C` ``.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col

source = new_table([string_col("Value", ["A", "B", "C", "D", "E"])])

result = source.where("Value = `C`")
```

### Formula

The following example uses a string literal in a [formula](../../../how-to-guides/formulas.md). The [`update`](../../table-operations/select/update.md) call adds a `Greeting` column that concatenates the string literal `` `Hello, ` `` with each value in the `Value` column, so the first row holds `Hello, A`.

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col

source = new_table([string_col("Value", ["A", "B", "C", "D", "E"])])

result = source.update(["Greeting = `Hello, ` + Value"])
```

## Related documentation

- [Query string overview](../../../how-to-guides/query-string-overview.md)
- [String and char literals in query strings](../../../how-to-guides/string-char-literals.md)
- [Work with strings](../../../how-to-guides/work-with-strings.md)
- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Formulas in query strings](../../../how-to-guides/formulas.md)
- [Filters in query strings](../../../how-to-guides/filters.md)
- [Operators in query strings](../../../how-to-guides/operators.md)
- [Query scope](../../../how-to-guides/query-scope.md)
- [Python variables in query strings](../../../how-to-guides/python-variables.md)
- [Python functions in query strings](../../../how-to-guides/python-functions.md)
- [Python classes in query strings](../../../how-to-guides/python-classes.md)
- [Auto-imported functions](../query-library/auto-imported/index.md)
- [`where`](../../table-operations/filter/where.md)
- [`update`](../../table-operations/select/update.md)
- [`new_table`](../../table-operations/create/newTable.md)
- [`string_col`](../../table-operations/create/stringCol.md)
- [Pydoc](/core/pydoc/code/deephaven.dtypes.html#deephaven.dtypes.string)
