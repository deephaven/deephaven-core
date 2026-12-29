---
title: Automatic Groovy imports
---

The Deephaven Groovy console automatically imports the static members, classes, and packages listed on this page, so Groovy code can use them without an `import` statement. For example, [`emptyTable`](../table-operations/create/emptyTable.md) and [`AggSum`](../table-operations/group-and-aggregate/AggSum.md) work without naming [`TableTools`](/core/javadoc/io/deephaven/engine/util/TableTools.html) or [`Aggregation`](/core/javadoc/io/deephaven/api/agg/Aggregation.html):

```groovy order=result,source
source = emptyTable(5).update("Group = i % 2", "X = i")

result = source.aggBy([AggSum("X")], "Group")
```

These imports apply to Groovy code, not to the code inside [query strings](../../how-to-guides/query-string-overview.md). Query strings have their own imports, which are listed in [Auto-imported functions](../query-language/query-library/auto-imported/index.md) and [Automatic backend imports](./backend-imports.md). Some names, such as [`isNull`](../query-language/query-library/auto-imported/basic.md) and [`now`](../time/datetime/now.md), are available in both.

> [!NOTE]
> [Groovy files that are loaded from the classpath](../../how-to-guides/groovy-closures.md#import-closures-from-groovy-files) do not get these imports, so those files need their own `import` statements. To add the imports to them, set `GroovyDeephavenSession.includeDefaultImportsInGroovyScripts` to `true` in the [configuration file](../../how-to-guides/configuration/config-file.md).

## Static imports

The public static methods and constants of these classes are available without the class name. The class name itself is available only if the class is also listed in [Class imports](#class-imports). For example, [`NULL_INT`](../query-language/query-library/auto-imported/constants.md) is available, but `QueryConstants.NULL_INT` is not.

| Class                                                                                                                                                 | Purpose                                                                                                                                                                                                                                                                                                    |
| ----------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`io.deephaven.api.agg.Aggregation`](/core/javadoc/io/deephaven/api/agg/Aggregation.html)                                                             | Creates aggregations, such as [`AggSum`](../table-operations/group-and-aggregate/AggSum.md), for [`aggBy`](../table-operations/group-and-aggregate/aggBy.md).                                                                                                                                              |
| [`io.deephaven.api.updateby.UpdateByOperation`](/core/javadoc/io/deephaven/api/updateby/UpdateByOperation.html)                                       | Creates [`updateBy`](../table-operations/update-by-operations/updateBy.md) operations, such as [`CumSum`](../table-operations/update-by-operations/cum-sum.md), [`Delta`](../table-operations/update-by-operations/delta.md), and [`RollingAvg`](../table-operations/update-by-operations/rolling-avg.md). |
| [`io.deephaven.engine.table.impl.lang.QueryLanguageFunctionUtils`](/core/javadoc/io/deephaven/engine/table/impl/lang/QueryLanguageFunctionUtils.html) | Provides the query language operators as methods, such as `eq` and `less`.                                                                                                                                                                                                                                 |
| [`io.deephaven.engine.table.impl.util.TableLoggers`](/core/javadoc/io/deephaven/engine/table/impl/util/TableLoggers.html)                             | Gets the tables of performance and process logs, such as `queryPerformanceLog`.                                                                                                                                                                                                                            |
| [`io.deephaven.engine.util.TableTools`](/core/javadoc/io/deephaven/engine/util/TableTools.html)                                                       | Creates, merges, compares, and prints tables, with methods such as [`emptyTable`](../table-operations/create/emptyTable.md), [`newTable`](../table-operations/create/newTable.md), and [`intCol`](../table-operations/create/intCol.md).                                                                   |
| [`io.deephaven.libs.GroovyStaticImports`](/core/javadoc/io/deephaven/libs/GroovyStaticImports.html)                                                   | Provides numeric, logic, sorting, searching, and parsing functions that are also available in query strings.                                                                                                                                                                                               |
| [`io.deephaven.time.DateTimeUtils`](/core/javadoc/io/deephaven/time/DateTimeUtils.html)                                                               | Provides date and time constants and functions, such as [`now`](../time/datetime/now.md) and [`parseInstant`](../time/datetime/parseInstant.md).                                                                                                                                                           |
| [`io.deephaven.time.calendar.Calendars`](/core/javadoc/io/deephaven/time/calendar/Calendars.html)                                                     | Gets, adds, and removes [business calendars](../../how-to-guides/business-calendar.md), with methods such as `calendar` and `calendarNames`.                                                                                                                                                               |
| [`io.deephaven.time.calendar.StaticCalendarMethods`](/core/javadoc/io/deephaven/time/calendar/StaticCalendarMethods.html)                             | Provides [business calendar](../../how-to-guides/business-calendar.md) methods, such as `isBusinessDay`, that use the default calendar.                                                                                                                                                                    |
| [`io.deephaven.util.QueryConstants`](/core/javadoc/io/deephaven/util/QueryConstants.html)                                                             | Defines the null, minimum, maximum, infinity, and NaN constants, such as [`NULL_INT`](../query-language/query-library/auto-imported/constants.md).                                                                                                                                                         |

## Class imports

These classes and interfaces are available by their short names, such as `Table`.

| Class                                                                                                                       | Purpose                                                                                                           |
| --------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------- |
| [`io.deephaven.api.updateby.BadDataBehavior`](/core/javadoc/io/deephaven/api/updateby/BadDataBehavior.html)                 | Selects how exponential moving operations handle null and NaN values.                                             |
| [`io.deephaven.api.updateby.DeltaControl`](/core/javadoc/io/deephaven/api/updateby/DeltaControl.html)                       | Selects how the [`Delta`](../table-operations/update-by-operations/delta.md) operation handles nulls.             |
| [`io.deephaven.api.updateby.OperationControl`](/core/javadoc/io/deephaven/api/updateby/OperationControl.html)               | Configures how exponential moving operations handle bad data and `BigDecimal` precision.                          |
| [`io.deephaven.api.updateby.UpdateByControl`](/core/javadoc/io/deephaven/api/updateby/UpdateByControl.html)                 | Configures an [`updateBy`](../table-operations/update-by-operations/updateBy.md) operation as a whole.            |
| [`io.deephaven.engine.context.ExecutionContext`](/core/javadoc/io/deephaven/engine/context/ExecutionContext.html)           | Holds the [execution context](../../conceptual/execution-context.md) that a thread needs to run table operations. |
| [`io.deephaven.engine.context.QueryScope`](/core/javadoc/io/deephaven/engine/context/QueryScope.html)                       | Holds the variables that [query strings can use](../../how-to-guides/query-scope.md).                             |
| [`io.deephaven.engine.context.QueryScopeParam`](/core/javadoc/io/deephaven/engine/context/QueryScopeParam.html)             | Holds the name and value of one [query scope](../../how-to-guides/query-scope.md) variable.                       |
| [`io.deephaven.engine.rowset.RowSet`](/core/javadoc/io/deephaven/engine/rowset/RowSet.html)                                 | Represents a set of row keys.                                                                                     |
| [`io.deephaven.engine.rowset.TrackingRowSet`](/core/javadoc/io/deephaven/engine/rowset/TrackingRowSet.html)                 | Represents a set of row keys that also keeps its state from the previous update cycle.                            |
| [`io.deephaven.engine.table.ColumnSource`](/core/javadoc/io/deephaven/engine/table/ColumnSource.html)                       | Reads the values of a column by row key.                                                                          |
| [`io.deephaven.engine.table.PartitionedTable`](/core/javadoc/io/deephaven/engine/table/PartitionedTable.html)               | Represents a table that is divided into constituent tables.                                                       |
| [`io.deephaven.engine.table.PartitionedTableFactory`](/core/javadoc/io/deephaven/engine/table/PartitionedTableFactory.html) | Creates [partitioned tables](../../how-to-guides/partitioned-tables.md).                                          |
| [`io.deephaven.engine.table.Table`](/core/javadoc/io/deephaven/engine/table/Table.html)                                     | Represents a table and defines the table operations.                                                              |
| [`io.deephaven.engine.table.TableFactory`](/core/javadoc/io/deephaven/engine/table/TableFactory.html)                       | Creates tables.                                                                                                   |
| [`io.deephaven.time.DateTimeUtils`](/core/javadoc/io/deephaven/time/DateTimeUtils.html)                                     | Provides date and time constants and functions.                                                                   |
| [`io.deephaven.util.type.ArrayTypeUtils`](/core/javadoc/io/deephaven/util/type/ArrayTypeUtils.html)                         | Creates, converts, and compares arrays.                                                                           |
| [`io.deephaven.util.type.TypeUtils`](/core/javadoc/io/deephaven/util/type/TypeUtils.html)                                   | Converts between primitive and boxed types and values.                                                            |
| `java.lang.reflect.Array`                                                                                                   | Creates and accesses Java arrays.                                                                                 |
| `java.time.Instant`                                                                                                         | Represents a point in time.                                                                                       |
| `java.time.LocalDate`                                                                                                       | Represents a date without a time or time zone.                                                                    |
| `java.time.LocalTime`                                                                                                       | Represents a time of day without a date or time zone.                                                             |
| `java.time.ZoneId`                                                                                                          | Represents a time zone.                                                                                           |
| `java.time.ZonedDateTime`                                                                                                   | Represents a date and time in a time zone.                                                                        |

## Package imports

Every public class and interface in these packages is available by its short name. Groovy adds its own default imports, such as `java.io` and `java.time`.

| Package                                                                                 | Purpose                                                                                               |
| --------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| [`io.deephaven.api`](/core/javadoc/io/deephaven/api/package-summary.html)               | Defines the building blocks of table operations, such as `ColumnName`, `JoinMatch`, and `SortColumn`. |
| [`io.deephaven.api.filter`](/core/javadoc/io/deephaven/api/filter/package-summary.html) | Defines filters, such as `Filter` and `FilterPattern`.                                                |
| `java.lang`                                                                             | Provides the core Java classes, such as `String`, `Integer`, and `Math`.                              |
| `java.util`                                                                             | Provides the Java collections and utility classes, such as `List`, `Map`, and `Random`.               |

## Related documentation

- [Execution Context](../../conceptual/execution-context.md)
- [An overview of query strings](../../how-to-guides/query-string-overview.md)
- [Query scope](../../how-to-guides/query-scope.md)
- [Groovy closures in queries](../../how-to-guides/groovy-closures.md)
- [Create a Deephaven configuration file](../../how-to-guides/configuration/config-file.md)
- [Create and use partitioned tables](../../how-to-guides/partitioned-tables.md)
- [Work with calendars](../../how-to-guides/business-calendar.md)
- [Auto-imported functions](../query-language/query-library/auto-imported/index.md)
- [Automatic backend imports](./backend-imports.md)
- [Basic functions](../query-language/query-library/auto-imported/basic.md)
- [Constants](../query-language/query-library/auto-imported/constants.md)
- [`emptyTable`](../table-operations/create/emptyTable.md)
- [`newTable`](../table-operations/create/newTable.md)
- [`intCol`](../table-operations/create/intCol.md)
- [`AggSum`](../table-operations/group-and-aggregate/AggSum.md)
- [`aggBy`](../table-operations/group-and-aggregate/aggBy.md)
- [`updateBy`](../table-operations/update-by-operations/updateBy.md)
- [`Delta`](../table-operations/update-by-operations/delta.md)
- [`CumSum`](../table-operations/update-by-operations/cum-sum.md)
- [`RollingAvg`](../table-operations/update-by-operations/rolling-avg.md)
- [`DeltaControl`](../table-operations/update-by-operations/DeltaControl.md)
- [`OperationControl`](../table-operations/update-by-operations/OperationControl.md)
- [`now`](../time/datetime/now.md)
- [`parseInstant`](../time/datetime/parseInstant.md)
