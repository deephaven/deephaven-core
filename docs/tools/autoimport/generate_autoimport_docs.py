"""
Auto-import documentation generator

This script generates documentation for Deephaven's auto-imported functions.
It must be run inside a Deephaven session.

Usage:
    1. Start a Deephaven server
    2. Copy this script to the data volume
    3. Run it in the Deephaven IDE or via script execution
    4. Copy the generated files from /data/autoimport_output/python/ and
       /data/autoimport_output/groovy/ to the matching docs directories

Output:
    - Generates separate markdown files for each category and language
    - Files are written to /data/autoimport_output/python/ and /data/autoimport_output/groovy/
"""

import os
import subprocess

subprocess.check_call(["pip", "install", "beautifulsoup4", "requests"])

from deephaven.pandas import to_pandas
from deephaven import empty_table
from deephaven import merge

from datetime import timedelta
from datetime import datetime
from bs4 import BeautifulSoup
from typing import Optional
import functools
import requests
import jpy
import re

# Configuration: Category filters
# Maps category names to package/class prefixes
CATEGORY_FILTERS = {
    "java": [
        "java.lang.",
        "java.util.",
    ],
    "constants": [
        "io.deephaven.util.QueryConstants",
    ],
    "basic": [
        "io.deephaven.function.Basic",
    ],
    "data-types": [
        "io.deephaven.function.Cast",
        "io.deephaven.vector.VectorConversions",
        "io.deephaven.util.type.TypeUtils",
        "io.deephaven.util.type.ArrayTypeUtils",
        "io.deephaven.base.string.cache.CompressedString",
        "io.deephaven.engine.table.impl.verify.TableAssertions",
    ],
    "parse": [
        "io.deephaven.function.Parse",
    ],
    "time": [
        "java.time.",
        "io.deephaven.time.",
    ],
    "math": [
        "io.deephaven.function.Random",
        "io.deephaven.function.Numeric",
    ],
    "logic": [
        "io.deephaven.function.Logic",
    ],
    "search": [
        "io.deephaven.function.BinSearch",
    ],
    "sort": [
        "io.deephaven.function.Sort",
    ],
    "gui": [
        "io.deephaven.gui.",
        "io.deephaven.engine.util.ColorUtilImpl",
    ],
}

# Category metadata for generating page headers
CATEGORY_METADATA = {
    "basic": {
        "title": "Basic functions",
        "description": "Array manipulation, counting, null handling, and utility functions.",
        "source_class": "io.deephaven.function.Basic",
    },
    "math": {
        "title": "Math functions",
        "description": "Mathematical operations including abs, sum, avg, min, max, trigonometry, and statistics.",
        "source_class": "io.deephaven.function.Numeric",
    },
    "time": {
        "title": "Time functions",
        "description": "Date and time utilities for parsing, formatting, arithmetic, and time zone handling.",
        "source_class": "io.deephaven.time.DateTimeUtils",
    },
    "logic": {
        "title": "Logic functions",
        "intro": """The logic functions combine or negate Boolean values inside [query strings](../../../../how-to-guides/query-string-overview.md). They are auto-imported, so a query string can call them by name, without a class or package prefix.

- `and` returns `true` if every value is `true`. For an empty array, it returns `true`.
- `or` returns `true` if at least one value is `true`. For an empty array, it returns `false`.
- `not` returns an array that contains the negation of each value. Null elements stay null.

> [!IMPORTANT]
> `and` and `or` can {raise_error} if any element is null. For values that can be null, pass an array followed by the Boolean to use in place of null.

In the following example, column `B` contains a null, so the last formula passes an array and treats null as `false`:""",
        "example": {
            "python": """```python order=result,source
from deephaven import new_table
from deephaven.column import bool_col

source = new_table(
    [
        bool_col("A", [True, True, True, False]),
        bool_col("B", [True, None, None, False]),
        bool_col("C", [True, True, False, False]),
    ]
)

result = source.update(
    [
        "BothTrue = and(A, C)",
        "EitherTrue = or(A, C)",
        "AllTrue = and(new Boolean[]{A, B, C}, false)",
    ]
)
```""",
            "groovy": """```groovy order=result,source
source = newTable(
    booleanCol("A", true, true, true, false),
    booleanCol("B", true, null, null, false),
    booleanCol("C", true, true, false, false)
)

result = source.update(
    "BothTrue = and(A, C)",
    "EitherTrue = or(A, C)",
    "AllTrue = and(new Boolean[]{A, B, C}, false)"
)
```""",
        },
        "outro": """In the second row, `A` and `C` are `true`, so `AllTrue` is `false` only because the null in `B` counts as `false`.""",
        "source_class": "io.deephaven.function.Logic",
    },
    "parse": {
        "title": "Parse functions",
        "intro": """The parse functions convert strings to numeric and Boolean values inside [query strings](../../../../how-to-guides/query-string-overview.md). They are auto-imported, so a query string can call them by name, without a class or package prefix.

- A null string, or a null radix, returns the [null value](../../types/nulls.md) for the return type.
- A string that is not a valid number {raises_error}, and so does an integer that is out of range for the function. The unsigned functions accept values from 0 to the largest unsigned 32-bit or 64-bit integer. A radix outside the range 2 to 36 also {raises_error}.
- `parseDouble` and `parseFloat` accept a number that is out of range. A number that is too large becomes positive or negative infinity, and a number that is too close to zero becomes zero.
- `parseBoolean` returns `true` for `"true"` in any combination of uppercase and lowercase, and `false` for every other non-null string.

The two-argument functions take a radix, which is the base of the number in the string. The following example parses decimal numbers, hexadecimal numbers, and Booleans:""",
        "example": {
            "python": """```python order=result,source
from deephaven import new_table
from deephaven.column import string_col

source = new_table(
    [
        string_col("Decimal", ["10", "-3", None]),
        string_col("Hex", ["ff", "1A", None]),
        string_col("Flag", ["TRUE", "yes", None]),
    ]
)

result = source.update(
    [
        "DecimalValue = parseInt(Decimal)",
        "HexValue = parseInt(Hex, 16)",
        "FlagValue = parseBoolean(Flag)",
    ]
)
```""",
            "groovy": """```groovy order=result,source
source = newTable(
    stringCol("Decimal", "10", "-3", null),
    stringCol("Hex", "ff", "1A", null),
    stringCol("Flag", "TRUE", "yes", null)
)

result = source.update(
    "DecimalValue = parseInt(Decimal)",
    "HexValue = parseInt(Hex, 16)",
    "FlagValue = parseBoolean(Flag)"
)
```""",
        },
        "source_class": "io.deephaven.function.Parse",
    },
    "sort": {
        "title": "Sort functions",
        "intro": """The sort functions order the values in an [array or vector](../../../../how-to-guides/work-with-arrays.md) inside [query strings](../../../../how-to-guides/query-string-overview.md). They are auto-imported, so a query string can call them by name, without a class or package prefix.

Array columns come from operations such as [`{group_by}`](../../../table-operations/group-and-aggregate/groupBy.md). To sort the rows of a table instead, use the [`sort`](../../../table-operations/sort/sort.md) or [`{sort_descending}`](../../../table-operations/sort/sort-descending.md) table operation.

- `sort` and `sortDescending` return the sorted values.
- `rank` and `rankDescending` return the indices that put the values in sorted order. The first element is the index of the first value in sorted order, not the rank of the first value.
- The functions with names that end in `Obj` work on objects, such as strings. They accept an optional `Comparator`.

The following rules apply to null values, [`NaN`](../../types/NaNs.md) values, and comparators:

- Null is the smallest value, so ascending functions put nulls first and descending functions put them last. The exception is a boxed array, such as an `Integer[]`: `sort` and `sortDescending` {raise_error} when it contains a null.
- `NaN` is the largest value.
- A `Comparator` argument replaces the default order, so the comparator must handle nulls. The descending functions sort in the reverse of the comparator's order.

The following example sorts and ranks the values in each group:""",
        "example": {
            "python": """```python order=result,source
from deephaven import new_table
from deephaven.column import int_col, string_col

source = new_table(
    [
        string_col("Group", ["A", "A", "A", "B", "B"]),
        int_col("Value", [30, 10, 20, 5, 15]),
    ]
)

result = source.group_by("Group").update(
    [
        "Sorted = sort(Value)",
        "Descending = sortDescending(Value)",
        "SortIndices = rank(Value)",
    ]
)
```""",
            "groovy": """```groovy order=result,source
source = newTable(
    stringCol("Group", "A", "A", "A", "B", "B"),
    intCol("Value", 30, 10, 20, 5, 15)
)

result = source.groupBy("Group").update(
    "Sorted = sort(Value)",
    "Descending = sortDescending(Value)",
    "SortIndices = rank(Value)"
)
```""",
        },
        "outro": """In group `A`, the smallest value is `10`, which is at index `1`, so the first element of `SortIndices` is `1`.""",
        "source_class": "io.deephaven.function.Sort",
    },
    "search": {
        "title": "Search functions",
        "intro": """The search functions find the position of a value in a sorted [array or vector](../../../../how-to-guides/work-with-arrays.md) inside [query strings](../../../../how-to-guides/query-string-overview.md). They are auto-imported, so a query string can call them by name, without a class or package prefix.

`binSearchIndex` and `rawBinSearchIndex` return the same index when the key is found. They differ when it is not:

- `binSearchIndex` returns the insertion point, which is the index where the key belongs in the sorted order. The result alone does not show whether the key was found.
- `rawBinSearchIndex` returns `-(insertion point) - 1`, which is always negative. A null result is also less than zero, so check for null first.

The last argument selects the index to return when the key occurs more than once: `BS_ANY` for any match, `BS_LOWEST` for the first match, or `BS_HIGHEST` for the last match.

The search has the following requirements:

- The values must be in ascending order. Unsorted values give meaningless results.
- The values must not contain null. A null in the values can {raise_error}.
- In primitive arrays and vectors — such as a `double[]` or a `double` array column — neither the values nor the key can be [`NaN`](../../types/NaNs.md). A `NaN` can return a false match or make the query run forever. Boxed arrays, such as a `Double[]`, accept `NaN` as the largest value.

A null array or a null key returns [`NULL_INT`](./constants.md).

The following example searches for a key that occurs twice and for a key that is missing:""",
        "example": {
            "python": """```python order=result
from deephaven import new_table
from deephaven.column import int_col

source = new_table([int_col("Values", [10, 20, 20, 30])]).group_by()

result = source.update(
    [
        "First20 = binSearchIndex(Values, 20, BS_LOWEST)",
        "Last20 = binSearchIndex(Values, 20, BS_HIGHEST)",
        "Missing25 = binSearchIndex(Values, 25, BS_ANY)",
        "RawMissing25 = rawBinSearchIndex(Values, 25, BS_ANY)",
    ]
)
```""",
            "groovy": """```groovy order=result
source = newTable(intCol("Values", 10, 20, 20, 30)).groupBy()

result = source.update(
    "First20 = binSearchIndex(Values, 20, BS_LOWEST)",
    "Last20 = binSearchIndex(Values, 20, BS_HIGHEST)",
    "Missing25 = binSearchIndex(Values, 25, BS_ANY)",
    "RawMissing25 = rawBinSearchIndex(Values, 25, BS_ANY)"
)
```""",
        },
        "outro": """The key `20` is at indices `1` and `2`. The key `25` is missing and belongs at index `3`, so `binSearchIndex` returns `3` and `rawBinSearchIndex` returns `-3 - 1`, which is `-4`.""",
        "source_class": "io.deephaven.function.BinSearch",
    },
    "gui": {
        "title": "GUI functions",
        "intro": """The GUI functions and constants set the colors of table cells in [`{format_columns}`](../../../table-operations/format/format-columns.md) and the other [formatting operations](../../../../how-to-guides/format-columns.md). They are auto-imported, so a [query string](../../../../how-to-guides/query-string-overview.md) can use them by name, without a class or package prefix.

A format formula that sets a color can return any of the following:

- A color, such as `LIGHTBLUE` or `colorRGB(173, 216, 230)`. It sets the background and picks a contrasting text color.
- A string that contains a color name or a hexadecimal value, such as `` `#ADD8E6` ``. It has the same effect as a color.
- The `long` value from a [formatting function](#formatting-functions), which encodes a background color, a foreground (text) color, or both.

Wherever a function takes a color as a string, the string is a color name in any combination of uppercase and lowercase, or six hexadecimal digits after a `#`.

The following example applies a heat map to one column and a fixed text color to another:""",
        "example": {
            "python": """```python order=result
from deephaven import new_table
from deephaven.column import double_col, string_col

source = new_table(
    [string_col("Sym", ["A", "B", "C"]), double_col("Price", [1.0, 5.0, 9.0])]
)

result = source.format_columns(
    ["Price = heatmap(Price, 0, 10, WHITE, LIGHTBLUE)", "Sym = fg(RED)"]
)
```""",
            "groovy": """```groovy order=result
source = newTable(
    stringCol("Sym", "A", "B", "C"),
    doubleCol("Price", 1.0, 5.0, 9.0)
)

result = source.formatColumns("Price = heatmap(Price, 0, 10, WHITE, LIGHTBLUE)", "Sym = fg(RED)")
```""",
        },
        "source_class": "io.deephaven.gui.color.Color",
    },
    "constants": {
        "title": "Constants",
        "intro": """The constants on this page come from [`QueryConstants`](/core/javadoc/io/deephaven/util/QueryConstants.html). They are auto-imported, so a [query string](../../../../how-to-guides/query-string-overview.md) can use them by name, without a class or package prefix. The name of each constant starts with its meaning and ends with its type:

- `NULL_` constants are the values that represent [null](../../types/nulls.md) in Deephaven. Each primitive type except `boolean` reserves one of its values for null. Names that end in `_BOXED` hold the same null value as a boxed object.
- `MIN_` and `MAX_` constants are the smallest and largest non-null values of a type. For `float` and `double`, these are negative and positive infinity, and the `MIN_FINITE_` and `MAX_FINITE_` constants are the finite limits.
- `MIN_POS_` constants are the smallest values that are greater than zero.
- `NEG_INFINITY_`, `POS_INFINITY_`, and `NAN_` constants are the special `float` and `double` values.

In the following example, `NULL_INT` replaces values that are out of range:""",
        "example": {
            "python": """```python order=result,source
from deephaven import new_table
from deephaven.column import int_col

source = new_table([int_col("Reading", [12, 999, 47])])

result = source.update("Valid = Reading > 100 ? NULL_INT : Reading")
```""",
            "groovy": """```groovy order=result,source
source = newTable(intCol("Reading", 12, 999, 47))

result = source.update("Valid = Reading > 100 ? NULL_INT : Reading")
```""",
        },
        "source_class": "io.deephaven.util.QueryConstants",
    },
    "java": {
        "title": "Java classes",
        "intro": """Every public class and interface in the `java.lang` and `java.util` packages is auto-imported, along with `java.lang.reflect.Array` and `java.util.concurrent.ConcurrentHashMap`. A [query string](../../../../how-to-guides/query-string-overview.md) can refer to these types — such as `String`, `Integer`, `List`, and `Map` — without a package prefix. The auto-imported `java.time` classes are on the [Time functions](./time.md) page.

The available classes depend on the version of Java that runs the server. The table on this page lists the top-level types in Java {java_version}, without preview APIs. Nested types, such as `Map.Entry`, are also available.

The following example calls static methods of `Integer` and `Math`:""",
        "example": {
            "python": """```python order=result,source
from deephaven import new_table
from deephaven.column import int_col

source = new_table([int_col("X", [1, 26, 255])])

result = source.update(["Hex = Integer.toHexString(X)", "AtLeast10 = Math.max(X, 10)"])
```""",
            "groovy": """```groovy order=result,source
source = newTable(intCol("X", 1, 26, 255))

result = source.update("Hex = Integer.toHexString(X)", "AtLeast10 = Math.max(X, 10)")
```""",
        },
        "source_class": "java.lang",
    },
    "data-types": {
        "title": "Data types",
        "description": "Casting functions, type and array utility classes, compressed strings, and table assertions.",
        "source_class": "io.deephaven.function.Cast",
    },
}

OUTPUT_DIR = "/data/autoimport_output"
LANGUAGES = ["python", "groovy"]

# Java version of the published server images. Used for links to the Java API documentation.
JAVA_VERSION = 25

# Words that differ between the Python and Groovy pages. Used to fill in "intro" and RELATED_LINKS.
LANGUAGE_TERMS = {
    "python": {
        "raise_error": "raise an error",
        "raises_error": "raises an error",
        "group_by": "group_by",
        "sort_descending": "sort_descending",
        "format_columns": "format_columns",
        "format_column_where": "format_column_where",
        "format_row_where": "format_row_where",
        "java_version": JAVA_VERSION,
    },
    "groovy": {
        "raise_error": "throw an exception",
        "raises_error": "throws an exception",
        "group_by": "groupBy",
        "sort_descending": "sortDescending",
        "format_columns": "formatColumns",
        "format_column_where": "formatColumnWhere",
        "format_row_where": "formatRowWhere",
        "java_version": JAVA_VERSION,
    },
}

_QUERY_STRINGS_LINK = "- [An overview of query strings](../../../../how-to-guides/query-string-overview.md)"
_BUILT_IN_LINK = "- [Built-in query language functions](../../../../how-to-guides/built-in-functions.md)"
_ARRAYS_LINK = "- [Arrays](../../../../how-to-guides/work-with-arrays.md)"
_NULLS_GUIDE_LINK = "- [Null, NaN, and infinity values](../../../../how-to-guides/null-inf-nan.md)"
_NULLS_LINK = "- [Nulls](../../types/nulls.md)"
_NANS_LINK = "- [NaNs](../../types/NaNs.md)"
_INDEX_LINK = "- [Auto-imported functions](./index.md)"

# Links for the "Related documentation" section. Categories that are not listed get the default links.
RELATED_LINKS = {
    "logic": [_QUERY_STRINGS_LINK, _BUILT_IN_LINK, _NULLS_GUIDE_LINK, _INDEX_LINK],
    "parse": [_QUERY_STRINGS_LINK, _BUILT_IN_LINK, _INDEX_LINK, _NULLS_LINK],
    "sort": [
        _QUERY_STRINGS_LINK,
        _BUILT_IN_LINK,
        _ARRAYS_LINK,
        _INDEX_LINK,
        "- [`{group_by}`](../../../table-operations/group-and-aggregate/groupBy.md)",
        "- [`sort`](../../../table-operations/sort/sort.md)",
        "- [`{sort_descending}`](../../../table-operations/sort/sort-descending.md)",
        _NANS_LINK,
    ],
    "search": [
        _QUERY_STRINGS_LINK,
        _BUILT_IN_LINK,
        _ARRAYS_LINK,
        _INDEX_LINK,
        "- [Constants](./constants.md)",
        _NANS_LINK,
    ],
    "gui": [
        _QUERY_STRINGS_LINK,
        _BUILT_IN_LINK,
        "- [Apply color formatting to columns](../../../../how-to-guides/format-columns.md)",
        _INDEX_LINK,
        "- [`{format_column_where}`](../../../table-operations/format/format-column-where.md)",
        "- [`{format_columns}`](../../../table-operations/format/format-columns.md)",
        "- [`{format_row_where}`](../../../table-operations/format/format-row-where.md)",
        "- [Named colors](../../../table-operations/format/named-colors.md)",
    ],
    "constants": [
        _QUERY_STRINGS_LINK,
        _BUILT_IN_LINK,
        _NULLS_GUIDE_LINK,
        _INDEX_LINK,
        _NULLS_LINK,
        _NANS_LINK,
    ],
    "java": [_QUERY_STRINGS_LINK, _BUILT_IN_LINK, _INDEX_LINK, "- [Time functions](./time.md)"],
}

DEFAULT_RELATED_LINKS = [
    _INDEX_LINK,
    "- [Query language functions](../../../../how-to-guides/built-in-functions.md)",
]

# Descriptions for the values in QueryConstants. {boxed} constants are handled in describe_constant.
_FLOATING_POINT = {
    "float": {"null": "-3.4028235E38", "min": "-3.4028233E38", "max": "3.4028235E38", "pos": "1.4E-45"},
    "double": {
        "null": "-1.7976931348623157E308",
        "min": "-1.7976931348623155E308",
        "max": "1.7976931348623157E308",
        "pos": "4.9E-324",
    },
}
_INTEGRAL_BITS = {"byte": 8, "short": 16, "int": 32, "long": 64}
_BOXED_TYPES = {
    "Byte": "byte",
    "Short": "short",
    "Integer": "int",
    "Long": "long",
    "Float": "float",
    "Double": "double",
    "Character": "char",
}


def describe_constant(name: str, typ: str) -> Optional[str]:
    """Describe a constant from QueryConstants, including its value."""
    if name == "NULL_BOOLEAN":
        return "The null `Boolean`, which is a Java `null`."
    if name.endswith("_BOXED"):
        return f"The null `{_BOXED_TYPES[typ]}` value as a boxed `{typ}`."
    if name.startswith("NAN_"):
        return f"The `{typ}` NaN (not-a-number) value."
    if name.startswith("POS_INFINITY_"):
        return f"The `{typ}` positive infinity."
    if name.startswith("NEG_INFINITY_"):
        return f"The `{typ}` negative infinity."

    if typ in _FLOATING_POINT:
        limits = _FLOATING_POINT[typ]
        suffix = typ.upper()
        return {
            f"NULL_{suffix}": f"The null `{typ}`: `{limits['null']}`, which is the smallest finite `{typ}` in Java.",
            f"MIN_{suffix}": f"The smallest `{typ}`: negative infinity, the same as `NEG_INFINITY_{suffix}`.",
            f"MAX_{suffix}": f"The largest `{typ}`: positive infinity, the same as `POS_INFINITY_{suffix}`.",
            f"MIN_FINITE_{suffix}": f"The smallest finite `{typ}` that is not null: `{limits['min']}`.",
            f"MAX_FINITE_{suffix}": f"The largest finite `{typ}`: `{limits['max']}`.",
            f"MIN_POS_{suffix}": f"The smallest `{typ}` that is greater than zero: `{limits['pos']}`.",
        }.get(name)

    if typ == "char":
        return {
            "NULL_CHAR": "The null `char`: `65535`, which is the largest `char` in Java.",
            "MIN_CHAR": "The smallest `char`: `0`.",
            "MAX_CHAR": "The largest non-null `char`: `65534`. `NULL_CHAR` reserves `65535`.",
        }.get(name)

    if typ in _INTEGRAL_BITS:
        limit = 2 ** (_INTEGRAL_BITS[typ] - 1)
        suffix = typ.upper()
        return {
            f"NULL_{suffix}": f"The null `{typ}`: `{-limit}`, which is the smallest `{typ}` in Java.",
            f"MIN_{suffix}": f"The smallest non-null `{typ}`: `{-limit + 1}`. `NULL_{suffix}` reserves `{-limit}`.",
            f"MAX_{suffix}": f"The largest `{typ}`: `{limit - 1}`.",
        }.get(name)

    return None


# What each formatting function does. Short names and long names do the same thing.
_BACKGROUND = "Encodes a background color and leaves the foreground unformatted."
_FOREGROUND = "Encodes a foreground color and leaves the background unformatted."
_BACKGROUND_OVERRIDE = "Encodes a background color and marks it as an override for the selection highlight."
_FOREGROUND_OVERRIDE = "Encodes a foreground color and marks it as an override for the selection highlight."
_BOTH = "Encodes a background color and a foreground color, in that order."
_AUTO = "Encodes a background color and picks a contrasting foreground color."
_HEATMAP = (
    "Encodes a background color between two colors, based on where a value falls between a minimum and a maximum, "
    "and picks a contrasting foreground color."
)
_HEATMAP_FOREGROUND = (
    "Encodes a foreground color between two colors, based on where a value falls between a minimum and a maximum, "
    "and leaves the background unformatted."
)
GUI_DESCRIPTIONS = {
    "background": _BACKGROUND,
    "bg": _BACKGROUND,
    "backgroundOverride": _BACKGROUND_OVERRIDE,
    "bgo": _BACKGROUND_OVERRIDE,
    "foreground": _FOREGROUND,
    "fg": _FOREGROUND,
    "foregroundOverride": _FOREGROUND_OVERRIDE,
    "fgo": _FOREGROUND_OVERRIDE,
    "backgroundForeground": _BOTH,
    "bgfg": _BOTH,
    "backgroundForegroundAuto": _AUTO,
    "bgfga": _AUTO,
    "heatmap": _HEATMAP,
    "heatmapForeground": _HEATMAP_FOREGROUND,
    "heatmapFg": _HEATMAP_FOREGROUND,
}
_ENCODED = "Takes a color that is already encoded as a `long`."
GUI_ARGUMENT_NOTES = {
    "Color": "Takes a color.",
    "String": "Takes a color as a string.",
    "long": _ENCODED,
    "long, long, long": "Takes red, green, and blue components from 0 to 255.",
    "Color, Color": "Takes colors.",
    "String, String": "Takes colors as strings.",
    "long, long": "Takes colors that are already encoded as `long` values.",
    "long, long, long, long, long, long": "Takes red, green, and blue components from 0 to 255 for each color.",
    "double, double, double, Color, Color": "Takes colors.",
    "double, double, double, String, String": "Takes colors as strings.",
    "double, double, double, long, long": "Takes colors that are already encoded as `long` values.",
}

# Descriptions that replace the Javadoc text, by category, name, and signature. A signature of None matches every
# overload that has no entry of its own.
DESCRIPTION_OVERRIDES = {
    "logic": {
        ("and", None): "Returns `true` if every value is `true`.",
        ("and", "Boolean(Boolean[], Boolean)"): "Returns `true` if every value is `true`. "
        "The second argument is used in place of null elements.",
        ("and", "Boolean(ObjectVector, Boolean)"): "Returns `true` if every value is `true`. "
        "The second argument is used in place of null elements.",
        ("or", None): "Returns `true` if at least one value is `true`.",
        ("or", "Boolean(Boolean[], Boolean)"): "Returns `true` if at least one value is `true`. "
        "The second argument is used in place of null elements.",
        ("not", None): "Returns an array that contains the negation of each value.",
    },
    "parse": {
        ("parseBoolean", None): "Parses a string as a `Boolean`.",
        ("parseByte", "byte(String)"): "Parses a decimal string as a `byte`.",
        ("parseByte", "byte(String, int)"): "Parses a string as a `byte` in the specified radix.",
        ("parseShort", "short(String)"): "Parses a decimal string as a `short`.",
        ("parseShort", "short(String, int)"): "Parses a string as a `short` in the specified radix.",
        ("parseInt", "int(String)"): "Parses a decimal string as an `int`.",
        ("parseInt", "int(String, int)"): "Parses a string as an `int` in the specified radix.",
        ("parseLong", "long(String)"): "Parses a decimal string as a `long`.",
        ("parseLong", "long(String, int)"): "Parses a string as a `long` in the specified radix.",
        ("parseUnsignedInt", "int(String)"): "Parses a decimal string as an unsigned 32-bit integer and returns the "
        "bits as a signed `int`. Values above `2147483647` become null or negative.",
        ("parseUnsignedInt", "int(String, int)"): "Parses a string as an unsigned 32-bit integer in the specified "
        "radix and returns the bits as a signed `int`. Values above `2147483647` become null or negative.",
        ("parseUnsignedLong", "long(String)"): "Parses a decimal string as an unsigned 64-bit integer and returns the "
        "bits as a signed `long`. Values above `9223372036854775807` become null or negative.",
        ("parseUnsignedLong", "long(String, int)"): "Parses a string as an unsigned 64-bit integer in the specified "
        "radix and returns the bits as a signed `long`. Values above `9223372036854775807` become null or negative.",
        ("parseFloat", None): "Parses a string as a `float`.",
        ("parseDouble", None): "Parses a string as a `double`.",
    },
    "sort": {
        ("sort", None): "Returns the values sorted from smallest to largest.",
        ("sortObj", None): "Returns the values sorted from smallest to largest.",
        ("sortDescending", None): "Returns the values sorted from largest to smallest.",
        ("sortDescendingObj", None): "Returns the values sorted from largest to smallest.",
        ("rank", None): "Returns the indices that sort the values from smallest to largest.",
        ("rankObj", None): "Returns the indices that sort the values from smallest to largest.",
        ("rankDescending", None): "Returns the indices that sort the values from largest to smallest.",
        ("rankDescendingObj", None): "Returns the indices that sort the values from largest to smallest.",
    },
    "search": {
        ("BS_ANY", None): "Selects the index of any match.",
        ("BS_HIGHEST", None): "Selects the index of the last match.",
        ("BS_LOWEST", None): "Selects the index of the first match.",
        ("binSearchIndex", None): "Returns the index of the key, or the insertion point if the key is not found.",
        ("rawBinSearchIndex", None): "Returns the index of the key, or `-(insertion point) - 1` if the key is not "
        "found.",
    },
    "java": {
        ("BootstrapMethodError", None): "Thrown to indicate that an invokedynamic instruction or a dynamic constant "
        "failed to resolve its bootstrap method and arguments, or for an invokedynamic instruction the bootstrap "
        "method has failed to provide a call site with a target of the correct method type, or for a dynamic "
        "constant the bootstrap method has failed to provide a constant value of the required type.",
        ("ClassNotFoundException", None): "Thrown when an application tries to load a class by name and no definition "
        "of the class is found.",
        ("IllegalFormatFlagsException", None): "Unchecked exception thrown when an illegal combination of flags is "
        "given.",
        ("NoSuchFieldException", None): "Signals that the class does not have a field of a specified name.",
        ("Random", None): "A generator of pseudorandom numbers.",
        ("SecurityManager", None): "SecurityManager was originally specified to allow an application to implement a "
        "security policy.",
        ("SplittableRandom", None): "A generator of uniform pseudorandom values for isolated parallel computations "
        "that may generate subtasks.",
    },
    "gui": {
        ("COLOR_SET_BIT", None): "The flag that marks a color as set.",
        ("FOREGROUND_SET_BIT", None): "The flag that marks an encoded color as a foreground color.",
        ("SELECTION_OVERRIDE_BIT", None): "The flag that marks a color as an override for the selection highlight.",
        ("NO_FORMATTING", None): "Applies no format when a formula returns it directly or passes it to `bg` or "
        "`background`. Other functions can still apply a format to it.",
        ("fg", "long(long)"): f"{_FOREGROUND} Takes an encoded `long` and uses its background color.",
        ("fgo", "long(long)"): f"{_FOREGROUND_OVERRIDE} Takes an encoded `long` and uses its background color.",
        (
            "foregroundOverride",
            "long(long)",
        ): f"{_FOREGROUND_OVERRIDE} Takes an encoded `long` and uses its background color.",
        (
            "heatmapFg",
            "long(double, double, double, long, long)",
        ): f"{_HEATMAP_FOREGROUND} Takes foreground encodings, such as the results of `fg`. "
        "Other encoded values give the wrong colors.",
        (
            "heatmap",
            "long(double, double, double, long, long)",
        ): f"{_HEATMAP} Takes encoded `long` values and returns one of them unchanged when the value is at or outside "
        "the range.",
        ("isBackgroundSelectionOverride", None): "Returns `true` if the background color in an encoded `long` "
        "is marked as an override for the selection highlight.",
        ("isForegroundSelectionOverride", None): "Returns `true` if the foreground color in an encoded `long` "
        "is marked as an override for the selection highlight.",
        ("toLong", "long(Color)"): "Encodes a color the same way as `bgfga`. Null and `NO_FORMATTING` return `0`, "
        "which applies no format.",
        ("toLong", "long(String)"): "Encodes a color string the same way as `bgfga`. Null and `NO_FORMATTING` return "
        "`0`, which applies no format.",
        ("toLong", "long(long)"): "Returns an encoded `long` unchanged. Null returns `0`, which applies no format.",
        ("color", None): "Creates a color from a color string.",
        ("colorNames", None): "Returns the names of the color constants.",
        ("colorRGB", "Color(int, int, int)"): "Creates an opaque color from red, green, and blue components from 0 to "
        "255.",
        ("colorRGB", "Color(int, int, int, int)"): "Creates a color from red, green, blue, and alpha components from 0 "
        "to 255.",
        ("colorRGB", "Color(float, float, float)"): "Creates an opaque color from red, green, and blue components from "
        "0.0 to 1.0.",
        ("colorRGB", "Color(float, float, float, float)"): "Creates a color from red, green, blue, and alpha "
        "components from 0.0 to 1.0.",
        ("colorRGB", "Color(int)"): "Creates an opaque color from a single integer. Red is in bits 16-23, green is in "
        "bits 8-15, and blue is in bits 0-7.",
        ("colorRGB", "Color(int, boolean)"): "Creates a color from a single integer. Alpha is in bits 24-31, red is in "
        "bits 16-23, green is in bits 8-15, and blue is in bits 0-7. If the second argument is `false`, the color is "
        "opaque.",
        ("colorHSL", "Color(float, float, float)"): "Creates an opaque color from a hue in degrees and saturation and "
        "lightness percentages from 0 to 100.",
        ("colorHSL", "Color(float, float, float, float)"): "Creates a color from a hue in degrees, saturation and "
        "lightness percentages from 0 to 100, and an alpha from 0.0 to 1.0.",
    },
}


def color_hex(name: str) -> Optional[str]:
    """Get the hex value of a color constant, or None if the constant is not a color."""
    color_type = jpy.get_type("io.deephaven.gui.color.Color")
    try:
        field = jpy.get_type("java.lang.Class").forName("io.deephaven.gui.color.Color").getField(name)
    except RuntimeError:
        return None
    return str(jpy.cast(field.get(None), color_type).toHex())


def describe(category: str, typ: str, name: str, signature: str, description: str) -> str:
    """Get the description of a table row, using hand-written text where the Javadoc text is not enough."""
    overrides = DESCRIPTION_OVERRIDES.get(category, {})
    override = overrides.get((name, signature)) or overrides.get((name, None))
    if override:
        return override

    if category == "constants":
        return describe_constant(name, signature) or description

    if category == "gui":
        if typ == "CONSTANT":
            hex_value = color_hex(name)
            if hex_value is None:
                return description
            # The string names of the DB_ constants start with LEGACY_ instead.
            note = f" The string name is `LEGACY_{name[3:]}`." if name.startswith("DB_") else ""
            return f"`{hex_value}`.{note}" if note else f"`{hex_value}`"
        if name in GUI_DESCRIPTIONS:
            arguments = signature[signature.index("(") + 1 : -1]
            return f"{GUI_DESCRIPTIONS[name]} {GUI_ARGUMENT_NOTES.get(arguments, '')}".strip()

    return description


# Excluded sources
HashSet = jpy.get_type("java.util.HashSet")
exclude_sources = HashSet()
exclude_sources.add("java.util.Enum")
exclude_sources.add("java.util.Formattables")
exclude_sources.add("java.lang.LoggerFinder")
exclude_sources.add("io.deephaven.engine.table.impl.lang.QueryLanguageFunctionUtils")


def remap_source(source: Optional[str], name: Optional[str], signature: Optional[str]) -> Optional[str]:
    """Remap Deephaven's BinSearchAlgo.valueOf enum."""
    if source == "io.deephaven.function.BinSearchAlgo" and name == "valueOf" and signature == "Enum(Class,String)":
        return "java.lang.Enum"
    return source


def categorize(s: str) -> str:
    """Categorize a class or interface."""
    for n, fs in CATEGORY_FILTERS.items():
        if any([s == f for f in fs]):
            return n

    for n, fs in CATEGORY_FILTERS.items():
        if any([s.startswith(f) for f in fs]):
            return n

    return "uncategorized"


@functools.cache
def get_url_data(url: str) -> str:
    """Download HTML from a URL."""
    print(f"Downloading: {url}")
    r = requests.get(url, timeout=30)
    r.raise_for_status()
    return r.text


@functools.cache
def get_bs(url: str) -> BeautifulSoup:
    """Return BeautifulSoup of HTML."""
    data = get_url_data(url)
    return BeautifulSoup(data, "html.parser")


def package_url(package_name: str) -> str:
    """Get the URL of a particular Java package."""
    if package_name.startswith("java."):
        return f"https://docs.oracle.com/en/java/javase/{JAVA_VERSION}/docs/api/java.base/{package_name.replace('.', '/')}/package-summary.html"
    elif package_name.startswith("io.deephaven."):
        return f"https://deephaven.io/core/javadoc/{package_name.replace('.', '/')}/package-summary.html"
    else:
        raise ValueError(f"Unsupported package name: {package_name}")


def find_all_classes(package_name: str) -> list:
    """Get a list of all classes in a package."""
    url = package_url(package_name)
    bs = get_bs(url)
    bs1 = bs.find("div", {"id": "class-summary.tabpanel"})

    if not bs1:
        return []

    bs2 = bs1.find_all("a")
    rst = []

    for x in bs2:
        t = x.getText()
        cell = x.find_parent("div")
        if "col-first" not in cell.get("class", []):
            # A link inside a description, not the name of a class in this package.
            continue
        if " " in t or "." in t or t[0].islower():
            continue
        summary = cell.find_next_sibling("div")
        if summary and summary.find("span", {"class": "preview-label"}):
            # Preview APIs are disabled unless the server starts with --enable-preview.
            continue
        rst.append(f"{package_name}.{t}")

    return rst


def doc_url(class_name: str) -> str:
    """Get the URL of a particular class."""
    if class_name.startswith("java."):
        url = f"https://docs.oracle.com/en/java/javase/{JAVA_VERSION}/docs/api/java.base/{class_name.replace('.', '/')}.html"
    elif class_name.startswith("io.deephaven."):
        url = f"https://deephaven.io/core/javadoc/{class_name.replace('.', '/')}.html"
    else:
        url = None
    return url.replace("$", ".") if url else None


def method_signature(method) -> str:
    """Obtain the signature of a method."""
    rt = method.getReturnType().getSimpleName()
    args = ",".join([t.getSimpleName() for t in method.getParameterTypes()])

    if method.isVarArgs():
        args = "...".join(args.rsplit("[]", 1))

    return f"{rt}({args})"


def long_signature(method) -> str:
    """Obtain the long signature of a method."""
    rst = method.toString()

    if method.isVarArgs():
        rst = "...".join(rst.rsplit("[]", 1))

    rst = rst.replace("java.lang.Object", "T")
    rst = rst.replace("Object ", "T ")
    rst = rst.replace("java.lang.Comparable", "T")
    rst = rst.replace("Comparable", "T")

    return rst


def fix_descriptions(doc: Optional[str], desc: Optional[str], typ: Optional[str]) -> str:
    """Limits descriptions to their first sentence."""
    if not desc:
        if "Color" in str(doc) and "ColorUtilImpl" not in str(doc) and typ == "CONSTANT":
            return "A color."
        return "No description."
    desc = " ".join(desc.split())
    # A sentence ends at a period followed by a capital letter, except after "e.g." and "i.e."
    match = re.match(r"(.+?(?<!e\.g)(?<!i\.e)\.)(?=\s+[A-Z])", desc)
    if match:
        desc = match.group(1)
    if not desc.endswith("."):
        desc = desc.rstrip(":;,") + "."
    return desc


def remove_html_tags(text: str) -> str:
    """Remove HTML tags from a string, and write superscripts with a caret."""
    text = re.sub(r"<sup>(.*?)</sup>", r"^\1", text)
    return re.sub(r"<.*?>", "", text)


def get_docs(docs: Optional[str]) -> Optional[str]:
    """Get docs for a method."""
    if not docs:
        return None

    if "StaticCalendarMethods" in docs:
        if "calendarDayOfWeek" in docs:
            docs = docs.replace("calendarDayOfWeek", "dayOfWeek")
        elif "calendarTimeZone" in docs:
            docs = docs.replace("calendarTimeZone", "timeZone")
        newdocs = get_docs(docs.replace("StaticCalendarMethods", "Calendar"))
        if not newdocs:
            newdocs = get_docs(docs.replace("StaticCalendarMethods", "BusinessCalendar"))
        return newdocs

    d = docs.split("#")
    url = d[0]
    id = d[1] if len(d) == 2 else None
    bs = get_bs(url)

    if id:
        s = bs.find("section", {"id": id})
        if not s:
            return None
        s = s.find("div", {"class": "block"})
        if not s:
            return None
        return remove_html_tags(str(s))

    s = bs.find("section", {"id": "class-description"})
    if not s:
        return None
    s = s.find("div", {"class": "block"})
    if not s:
        return None
    return remove_html_tags(str(s))


def better_docs(docs: Optional[str], signature: Optional[str]) -> Optional[str]:
    """Improve the docs for any class, constant, or function."""
    if signature:
        if "(" not in signature:
            suffix = signature.split(".")[-1]
        else:
            i1 = signature.index("(")
            i2 = signature.rindex(".", 0, i1)
            suffix = signature[i2 + 1 :]
        return f"{docs}#{suffix}"
    return docs


def sep_signature(sig: Optional[str]) -> Optional[str]:
    """Separate a signature (add a space after any comma)."""
    if sig:
        return sig.replace(",", ", ")
    return sig


def escape_link_text(text: Optional[str]) -> Optional[str]:
    """Escape link text for markdown."""
    if text:
        return text.replace("(", r"\(").replace(")", r"\)").replace("[", r"\[").replace("]", r"\]")
    return text


def generate_page_header(category: str, language: str = "python") -> str:
    """Generate the markdown header for a category page."""
    meta = CATEGORY_METADATA.get(category, {})
    title = meta.get("title", category.replace("-", " ").title())

    sections = [f"---\ntitle: {title}\n---"]
    if "intro" in meta:
        sections.append(meta["intro"].format(**LANGUAGE_TERMS[language]))
    else:
        sections.append(meta.get("description", ""))
    if "example" in meta:
        sections.append(meta["example"][language])
    if "outro" in meta:
        sections.append(meta["outro"])

    return "\n\n".join(sections) + "\n\n"


def generate_page_footer(category: str, language: str = "python") -> str:
    """Generate the markdown footer for a category page."""
    links = RELATED_LINKS.get(category, DEFAULT_RELATED_LINKS)
    lines = "\n".join(link.format(**LANGUAGE_TERMS[language]) for link in links)
    return f"\n## Related documentation\n\n{lines}\n"


def member_table(category: str, df) -> str:
    """Generate a table of functions and constants.

    CheckAutoImportDocSync parses the Type, Name, and Signature columns, so keep them first and in this order.
    """
    lines = [
        "| Type | Name | Signature | Description |",
        "| ---- | ---- | --------- | ----------- |",
    ]
    for row in df.itertuples():
        signature = str(row.Signature)
        link_text = "Javadoc" if row.Type == "CLASS" else escape_link_text(signature)
        link = f"[{link_text}](<{row.Docs}>)"
        description = describe(category, row.Type, row.Name, signature, row.Description)
        lines.append(f"| {row.Type} | {row.Name} | {link} | {description} |")
    return "\n".join(lines) + "\n"


def class_table(df) -> str:
    """Generate a table of classes."""
    lines = ["| Class | Description |", "| ----- | ----------- |"]
    for row in df.sort_values("Name").itertuples():
        description = describe("java", row.Type, row.Name, None, row.Description)
        lines.append(f"| [`{row.Name}`](<{row.Docs}>) | {description} |")
    return "\n".join(lines) + "\n"


def generate_page_body(category: str, df) -> str:
    """Generate the tables for a category page."""
    if len(df) == 0:
        return "No items in this category.\n"

    if category == "java":
        return "## Classes\n\n" + class_table(df)

    if category == "gui":
        is_function = df["Type"] == "FUNCTION"
        is_color = df["Source"] == "io.deephaven.gui.color.Color"
        sections = [
            (
                "Formatting functions",
                "These functions return a `long` that encodes the format of a cell, or work with that `long`. "
                "Most functions have a short name and a long name, such as `bg` and `background`. Both names accept a "
                "color or a string. Most overloads that take color components or an encoded `long` exist only under the "
                "short name.\n\n"
                "The Deephaven web UI does not use the selection override mark, so a selected cell looks the same with "
                "`bgo` as with `bg`, and the same with `fgo` as with `fg`.\n\n"
                "`heatmap`, `heatmapFg`, and `heatmapForeground` give a null value the color for the minimum.",
                df[is_function & ~is_color],
            ),
            (
                "Color functions",
                "These functions create colors and list the named colors. Table formatting ignores the alpha "
                "(transparency) component. `float` arguments need an `f` suffix, as in `colorRGB(0.5f, 0.5f, 0.5f)`, "
                "because a plain decimal is a `double`.",
                df[is_function & is_color],
            ),
            (
                "Color constants",
                "Each constant is a color, except for `NO_FORMATTING`. The description is the hexadecimal value of the "
                "color. For more on using these names, see "
                "[Named colors](../../../table-operations/format/named-colors.md).",
                df[~is_function & is_color],
            ),
            (
                "Format flags",
                "These constants are the flag bits inside an encoded format. Most format formulas do not need them. "
                "`COLOR_SET_BIT` and `SELECTION_OVERRIDE_BIT` are shifted left by 56 bits for the background or 24 bits "
                "for the foreground. `FOREGROUND_SET_BIT` is always shifted left by 24 bits.",
                df[~is_function & ~is_color],
            ),
        ]
        return "\n".join(f"## {title}\n\n{text}\n\n{member_table(category, rows)}" for title, text, rows in sections)

    if "intro" in CATEGORY_METADATA.get(category, {}):
        heading = "Constants" if category == "constants" else "Functions"
        if category == "search":
            heading = "Functions and constants"
        return f"## {heading}\n\n" + member_table(category, df)

    return member_table(category, df)


def write_category_files(category: str, df, output_dir: str):
    """Write the page for a category in each language."""
    df = df.assign(Signature=df["Signature"].fillna("None"))
    body = generate_page_body(category, df)

    for language in LANGUAGES:
        filepath = os.path.join(output_dir, language, f"{category}.md")
        with open(filepath, "w") as f:
            f.write(generate_page_header(category, language))
            f.write(body)
            f.write(generate_page_footer(category, language))
        print(f"Wrote: {filepath}")


def main():
    """Main function to generate all documentation."""
    print("Starting auto-import documentation generation...")

    # Create output directories
    for language in LANGUAGES:
        os.makedirs(os.path.join(OUTPUT_DIR, language), exist_ok=True)

    # Get query library imports
    QLID = jpy.get_type("io.deephaven.engine.table.lang.impl.QueryLibraryImportsDefaults")
    qlid = QLID()
    qlid_packages = [p.getName() for p in qlid.packages().toArray()]
    qlid_classes = [c.getName() for c in qlid.classes().toArray()]
    qlid_statics = [s.getName() for s in qlid.statics().toArray()]

    print(f"Found {len(qlid_packages)} packages, {len(qlid_classes)} classes, {len(qlid_statics)} statics")

    # Expand packages to classes
    for p in qlid_packages:
        cc = find_all_classes(p)
        qlid_classes.extend(cc)

    class_imports = [[categorize(x), x] for x in qlid_classes]
    static_imports = [[categorize(x), x] for x in qlid_statics]

    # Build raw table
    raw = None

    print("Processing class imports...")
    for category, class_import in class_imports:
        doc = doc_url(class_import)
        name = class_import.split(".")[-1]

        c = empty_table(1).update(
            [
                f"Category=`{category}`",
                "Type=`CLASS`",
                f"Source=`{class_import}`",
                f"Docs=`{doc}`",
                f"Name=`{name}`",
                "Signature=(String)null",
                "LongSignature=(String)null",
            ]
        )

        raw = merge([raw, c]) if raw else c

    print("Processing static imports...")
    for category, static_import in static_imports:
        doc = doc_url(static_import)

        c = (
            empty_table(1)
            .update(
                [
                    "Type=`CONSTANT`",
                    f"Category=`{category}`",
                    f"Source=`{static_import}`",
                    f"Docs=`{doc}`",
                    f"Field={static_import}.class.getFields()",
                ]
            )
            .ungroup()
            .where(
                [
                    "java.lang.reflect.Modifier.isStatic(Field.getModifiers())",
                    "java.lang.reflect.Modifier.isPublic(Field.getModifiers())",
                ]
            )
            .update(
                [
                    "Name=Field.getName()",
                    "Signature=Field.getType().getSimpleName()",
                    "LongSignature=Field.toString()",
                ]
            )
            .drop_columns("Field")
        )

        func = (
            empty_table(1)
            .update(
                [
                    "Type=`FUNCTION`",
                    f"Category=`{category}`",
                    f"Source=`{static_import}`",
                    f"Docs=`{doc}`",
                    f"Method={static_import}.class.getMethods()",
                ]
            )
            .ungroup()
            .where(
                [
                    "java.lang.reflect.Modifier.isStatic(Method.getModifiers())",
                    "java.lang.reflect.Modifier.isPublic(Method.getModifiers())",
                ]
            )
            .update(
                [
                    "Name=Method.getName()",
                    "Signature=method_signature(Method)",
                    "LongSignature=long_signature(Method)",
                ]
            )
            .drop_columns("Method")
        )

        raw = merge([raw, c, func]) if raw else merge([c, func])

    print("Processing results...")
    rst = (
        raw.where("!exclude_sources.contains(Source)")
        .update(["Source = remap_source(Source, Name, Signature)"])
        .select()
    )

    rst = (
        rst.last_by(["Category", "Type", "Name", "Signature"])
        .sort(["Category", "Type", "Name", "Signature"])
        .update(
            [
                "Docs=better_docs(Docs,LongSignature)",
                "Description=get_docs(Docs)",
                "Signature = sep_signature(Signature)",
            ]
        )
        .view(["Category", "Type", "Name", "Signature", "Source", "Docs", "Description"])
        .where(["!Name.matches(`valueOf`)", "!Name.matches(`values`)"])
    )

    rst = rst.update(["Description = fix_descriptions(Docs, Description, Type)"])

    print("Writing category files...")
    unique_categories = to_pandas(rst.select_distinct(["Category"]))["Category"].tolist()

    for category in unique_categories:
        df_category = to_pandas(rst.where([f"Category == `{category}`"]))
        write_category_files(category, df_category, OUTPUT_DIR)

    print(f"\nDONE! Files written to {OUTPUT_DIR}")
    print(f"Categories generated: {unique_categories}")


# Run main
main()
