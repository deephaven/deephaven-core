---
title: String and char literals in query strings
---

A literal value is one that is explicitly defined in the code rather than computed or derived from other values. In the query language, literals commonly define constant values in expressions.

This guide covers char literals and string literals in [query strings](./query-string-overview.md). Query strings use Java syntax for literals, so they follow Java conventions. A char literal is one character in single quotes, such as `'a'`. A string literal goes in backticks, a Deephaven addition that stands in for Java's double quotes.

## Char literals

A char literal holds exactly one character between single quotes (`'`).

In Java, a [`char`](./data-types.md#primitive-types) is a primitive data type that stores a single character, while a [string](../reference/query-language/types/strings.md) is an object that represents a sequence of characters. Because [`char`](./data-types.md#primitive-types) is a primitive type, it uses less memory and is faster to process than a [string](../reference/query-language/types/strings.md) object that holds one character. In Groovy, `'a'` is a one-character [`String`](../reference/query-language/types/strings.md), not a [`char`](./data-types.md#primitive-types).

The following code block creates two char columns. The `sourceMeta` table shows that each column's data type is [`char`](./data-types.md#primitive-types):

```groovy order=source,sourceMeta
source = emptyTable(1).update("CharLiteralOne = 'a'", "CharLiteralTwo = 'A'")
sourceMeta = source.meta()
```

Unlike in Groovy, you can't put a [string](../reference/query-language/types/strings.md) in single quotes in a [query string](./query-string-overview.md). Deephaven reads single-quoted text longer than one character as a [date-time literal](./date-time-literals.md), and the query fails if the text isn't a valid date-time value. The exception is text that starts with a backslash, which is a char literal with an escape sequence. Use backticks for [strings](../reference/query-language/types/strings.md), as described in [String literals](#string-literals).

In [formulas](./formulas.md) and in filters that use [`=`](../reference/query-language/match-filters/equals.md), [`==`](../reference/query-language/match-filters/equals.md), or [`!=`](../reference/query-language/match-filters/not-equals.md), char literals can hold Java escape sequences such as `'\t'`, as long as the backslash reaches the query language: write `'\\t'`. The [`in`](../reference/query-language/match-filters/in.md) and [`not in`](../reference/query-language/match-filters/not-in.md) filters don't accept escape sequences in char literals, so the filter `"C in '\\t'"` fails. Use the character's code point instead: `C in 9` matches a tab in a `char` column named `C`.

## String literals

[String](../reference/query-language/types/strings.md) literals in [query strings](./query-string-overview.md) contain zero or more characters inside backticks (`` ` ``). For example, `` `Hello, World!` `` is a string literal.

### Quote a string literal

Deephaven converts backticks to Java double quotes before it compiles the [query string](./query-string-overview.md). [Query strings](./query-string-overview.md) also accept Java double quotes directly, so you can write a string literal in a Groovy [query string](./query-string-overview.md) in two ways:

- Backticks inside a Groovy double-quoted string, such as ``"Greeting = `Hello`"``. No quotes need escaping.
- Java double quotes inside a Groovy single-quoted string, such as `'Greeting = "Hello"'`.

In Groovy, a double-quoted string is a GString, so `$` starts interpolation. To put a `$` in a query string, escape it (``"Price = `\$3.50`"``) or use a single-quoted Groovy string (``'Price = `$3.50`'``).

### Quotes and escape sequences in a string literal

A backtick literal can contain double quotes. Deephaven escapes them when it converts the backticks. In Groovy, though, a double quote would end a double-quoted [query string](./query-string-overview.md). Put such a query string in Groovy single quotes, as `StringWithQuotesColumn` does in the example below.

In [formulas](./formulas.md), string literals can contain Java escape sequences such as `\t` (tab) and `\n` (newline). Because the [query string](./query-string-overview.md) is itself a Groovy string, Groovy turns `\n` into a real line break before Deephaven sees it. A Java string literal can't contain a line break, so the formula fails. Escape the backslash (`\\n`) so the escape sequence reaches the query language.

A [match filter](./filters.md#match-filters) takes the text between the backticks as written and does not process escape sequences. To match a tab or newline, let Groovy send the real character, as in ``"Value = `a\nb`"``.

The following query creates three string columns in the `source` table:

- `StringLiteralColumn` holds a plain string literal.
- `StringWithQuotesColumn` holds a literal that contains double quotes.
- `StringWithEscapeCharacter` holds a literal with a tab. Its [query string](./query-string-overview.md) doubles the backslash, so `\t` reaches the query language as an escape sequence.

```groovy order=source,sourceMeta
source = emptyTable(1).update(
    "StringLiteralColumn = `Hello, World!`",
    'StringWithQuotesColumn = `"This is a string with quotes!"`',
    "StringWithEscapeCharacter = `This\\tcontains a tab`"
)
sourceMeta = source.meta()
```

### Apostrophes in a string literal

A string literal can contain apostrophes, such as `` `Bob's and Al's` ``. Deephaven does not look for [date-time literals](./date-time-literals.md) inside string literals, so text between two apostrophes in a string literal stays as written. Put the [query string](./query-string-overview.md) in double quotes, because an apostrophe would end a single-quoted Groovy string.

In the following example, `Message` holds `Bob's and Al's`:

```groovy order=source
source = emptyTable(1).update("Message = `Bob's and Al's`")
```

## Concatenate string and char literals

Use the [`+` operator](./operators.md#arithmetic-operators) to concatenate [strings](../reference/query-language/types/strings.md) and [chars](./data-types.md#primitive-types) in a [query string](./query-string-overview.md), whether they are literals or columns. [`+`](./operators.md#arithmetic-operators) is evaluated left to right, and each [`+`](./operators.md#arithmetic-operators) concatenates only when one of its two operands is a [string](../reference/query-language/types/strings.md).

Two [chars](./data-types.md#primitive-types) add as numbers. [`+`](./operators.md#arithmetic-operators) adds their numeric character codes and returns an [`int`](./data-types.md#primitive-types), so `'a' + 'b'` is `195` and `` 'a' + 'b' + `!` `` gives `195!`. To get `ab`, start the expression with a [string](../reference/query-language/types/strings.md): `+ 'a' + 'b'`.

The following example builds `Sentence` from three columns that hold string literals, builds `StringPlusChar` by concatenating a string literal directly with a char literal, and builds `CharPlusChar` from two char literals:

```groovy order=source,sourceMeta
source = emptyTable(1).update(
    "NameOne = `Greg`",
    "Verb = ` supports `",
    "NameTwo = `Megan`",
    "Sentence = NameOne + Verb + NameTwo",
    "StringPlusChar = `Benjami` + 'n'",
    "CharPlusChar = 'a' + 'b'"
)
sourceMeta = source.meta()
```

In the `source` table, `CharPlusChar` holds `195`, not `ab`. The `sourceMeta` table shows that its type is [`int`](./data-types.md#primitive-types), while `StringPlusChar` is a [`String`](../reference/query-language/types/strings.md).

## Related documentation

- [Query string overview](./query-string-overview.md)
- [Filters](./filters.md)
- [Formulas](./formulas.md)
- [Operators](./operators.md)
- [Work with strings](./work-with-strings.md)
- [Boolean and numeric literals](./boolean-numeric-literals.md)
- [Date-time literals](./date-time-literals.md)
- [Data types](./data-types.md)
- [Groovy variables in query strings](./groovy-variables.md)
- [`emptyTable`](../reference/table-operations/create/emptyTable.md)
- [`meta`](../reference/table-operations/metadata/meta.md)
- [`update`](../reference/table-operations/select/update.md)
- [`==`](../reference/query-language/match-filters/equals.md)
- [`in`](../reference/query-language/match-filters/in.md)
- [`!=`](../reference/query-language/match-filters/not-equals.md)
- [`not in`](../reference/query-language/match-filters/not-in.md)
- [Strings](../reference/query-language/types/strings.md)
- [`emptyTable` Javadoc](/core/javadoc/io/deephaven/engine/util/TableTools.html#emptyTable(long))
- [`Table` Javadoc](/core/javadoc/io/deephaven/engine/table/Table.html)
