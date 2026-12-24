---
title: Query language functions reference
---

Deephaven imports many functions and constants automatically, so [query strings](../../../how-to-guides/query-string-overview.md) can use them without an import or a class name. For the full list, organized by category, see [Auto-imported functions](./auto-imported/index.md).

## Classes

The following table lists the main classes whose static methods and constants are imported automatically:

| Class                                                                                                                     | Contents                                              |
| ------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------- |
| [`io.deephaven.function.Basic`](/core/javadoc/io/deephaven/function/Basic.html)                                           | Counting, null handling, and array utilities          |
| [`io.deephaven.function.BinSearch`](/core/javadoc/io/deephaven/function/BinSearch.html)                                   | Binary searches of sorted data                        |
| [`io.deephaven.function.BinSearchAlgo`](/core/javadoc/io/deephaven/function/BinSearchAlgo.html)                           | Which matching index a binary search returns          |
| [`io.deephaven.function.Cast`](/core/javadoc/io/deephaven/function/Cast.html)                                             | Conversions between numeric types                     |
| [`io.deephaven.function.Logic`](/core/javadoc/io/deephaven/function/Logic.html)                                           | Boolean operations                                    |
| [`io.deephaven.function.Numeric`](/core/javadoc/io/deephaven/function/Numeric.html)                                       | Math and statistics                                   |
| [`io.deephaven.function.Parse`](/core/javadoc/io/deephaven/function/Parse.html)                                           | Conversions from strings to primitive types           |
| [`io.deephaven.function.Random`](/core/javadoc/io/deephaven/function/Random.html)                                         | Random numbers                                        |
| [`io.deephaven.function.Sort`](/core/javadoc/io/deephaven/function/Sort.html)                                             | Sorts of arrays and vectors                           |
| [`io.deephaven.gui.color.Color`](/core/javadoc/io/deephaven/gui/color/Color.html)                                         | Named colors and color functions for table formatting |
| [`io.deephaven.time.DateTimeUtils`](/core/javadoc/io/deephaven/time/DateTimeUtils.html)                                   | Dates, times, and durations                           |
| [`io.deephaven.time.calendar.Calendars`](/core/javadoc/io/deephaven/time/calendar/Calendars.html)                         | Access to business calendars                          |
| [`io.deephaven.time.calendar.StaticCalendarMethods`](/core/javadoc/io/deephaven/time/calendar/StaticCalendarMethods.html) | Business calendar functions                           |
| [`io.deephaven.util.QueryConstants`](/core/javadoc/io/deephaven/util/QueryConstants.html)                                 | Null values, infinities, and numeric limits           |

The default set of imported packages, classes, and static methods is defined in the [`QueryLibraryImportsDefaults` Java class](https://github.com/deephaven/deephaven-core/blob/main/engine/table/src/main/java/io/deephaven/engine/table/lang/impl/QueryLibraryImportsDefaults.java).

## Related documentation

- [How to use automatically imported query language functions](../../../how-to-guides/built-in-functions.md)
- [Query string overview](../../../how-to-guides/query-string-overview.md)
- [Auto-imported functions](./auto-imported/index.md)
