---
title: How do row keys and positional indices behave during table operations?
---

_When working with tables in Deephaven, I understand that "shifts" can happen when tables grow beyond their allocated row key slots. How do the row key (k) and positional index (i) attributes change during these shifts, and what impact does this have on downstream operations?_

When you [`merge`](../table-operations/merge/merge.md) tables, the engine reserves a range of row keys for each input table. If an input table outgrows its range, the engine shifts other tables' row keys to make room. Understanding how row keys (`k`) and positional indices (`i`) behave during these changes is crucial for working with formulas that reference these attributes.

## Key terms

Before diving into the details, let's define the key concepts:

- **Row key (`k`)**: A unique identifier assigned to each row in a table. Row keys are used internally by the engine to track rows and are typically sequential integers starting from 0. See [RowSet](/core/javadoc/io/deephaven/engine/rowset/RowSet.html) in the Javadoc for more details.

- **Positional index (`i` and `ii`)**: The current position of a row within a table, starting from 0 for the first row. Unlike row keys, positional indices always reflect the current order of rows.

- **Shifts**: When rows need to be inserted between existing rows (such as in sorted tables), Deephaven communicates row shift data that moves ranges of row keys by a positive or negative shift delta. This allows the engine to maintain proper ordering without spurious modifications. The row data itself doesn't change, but the row keys do. See [Incremental update model: Shifts](../../conceptual/table-update-model.md#shifts) for detailed technical information.

- **Constituent tables**: The individual tables that make up a larger table structure, such as the tables passed to a [`merge`](../table-operations/merge/merge.md) or the subtables within a [partitioned table](../../how-to-guides/partitioned-tables.md). In a merge, each constituent table gets its own allocated range of row keys in the result.

- **Row key slots**: Pre-allocated ranges of row keys reserved for each constituent table. By default, the engine allocates in units of 65,536 (2^16) row keys. For example, table A might get slots 0–65,535, while table B gets slots 65,536–131,071. This size is an internal detail that can change, so do not write queries that depend on it.

- **Refreshing tables**: Tables that can change over time (live data), as opposed to static tables that never change after creation. This includes:
  - tables created from live data sources (like [`timeTable`](../table-operations/create/timeTable.md), Kafka streams, etc.).
  - tables that are the result of operations on refreshing tables.
  - any table where rows can be added, removed, or shifted after creation.

- **[Static tables](../../conceptual/table-types.md#static-tables)**: Tables that never change after creation — they contain fixed data that remains constant.

- **Append-only tables**: A special type of refreshing table where new rows are only added (never moved or deleted), making positional indices safe to use. See [Table types - Append-only](../../conceptual/table-types.md#specialization-1-append-only) for more information.

> [!CAUTION]
> **Formulas that use the positional indices `i` and `ii`, the row key `k`, or [column array variables](../../how-to-guides/work-with-arrays.md#using-the-underscore-operator) are unsafe on most refreshing tables, and the engine rejects them with an `IllegalArgumentException`.** You can override this check with the system property `AbstractFormulaColumn.allowUnsafeRefreshingFormulas=true`, but formulas can then produce **incorrect results** when rows are added, removed, or shifted.
>
> `i` and `ii` are safe on static, [append-only](../../conceptual/table-types.md#specialization-1-append-only), and [blink](../../conceptual/table-types.md#specialization-3-blink) tables (like `timeTable("PT1s").update("X = ii")`). `k` is safe on static, [add-only](../../conceptual/table-types.md#specialization-2-add-only), and blink tables. Column array variables are safe on static and blink tables, and simple constant-offset accesses such as `X_[ii - 1]` are safe on all tables. See [Refreshing table restrictions](../query-language/variables/special-variables.md#refreshing-table-restrictions) for the full rules.

## Row key allocation and shifts

When you create a merged table, the engine reserves contiguous ranges of row keys for each constituent table:

```groovy test-set=1 order=tableA,tableB,myMergedTable
// Create two tables with sample data
tableA = newTable(
    stringCol("SomeValue", "apple", "banana")
)
tableB = newTable(
    stringCol("SomeValue", "zebra", "bear")
)

// Merge them
myMergedTable = merge(
    tableA.view("SourceTable=`tableA`", "SomeValue"),
    tableB.view("SourceTable=`tableB`", "SomeValue")
)
```

Initially, the engine allocates:

- **`tableA`**: row key slots \[0, 65535\]
- **`tableB`**: row key slots \[65536, 131071\]

## Initial state with few rows

When `tableA` and `tableB` each contain two rows, the merged table assigns each table a separate range of row keys:

| SourceTable | SomeValue | i | k     |
| ----------- | --------- | - | ----- |
| `tableA`    | `apple`   | 0 | 0     |
| `tableA`    | `banana`  | 1 | 1     |
| `tableB`    | `zebra`   | 2 | 65536 |
| `tableB`    | `bear`    | 3 | 65537 |

## What happens during a shift

When a constituent table outgrows its reserved row key range, the engine shifts other constituent tables to make room. Suppose `tableA` is a refreshing table that grows beyond its allocated 65,536 slots. The engine shifts `tableB` to a higher range. After adding 65,536 new rows to `tableA`, the allocation becomes:

- **`tableA`**: row key slots \[0, 131071\]
- **`tableB`**: row key slots \[131072, 196607\]

The merged table now looks like:

| SourceTable | SomeValue   | i     | k      |
| ----------- | ----------- | ----- | ------ |
| `tableA`    | `apple`     | 0     | 0      |
| `tableA`    | `banana`    | 1     | 1      |
| ...         | ...         | ...   | ...    |
| `tableA`    | `avocado`   | 65535 | 65535  |
| `tableA`    | `peach`     | 65536 | 65536  |
| `tableA`    | `blueberry` | 65537 | 65537  |
| `tableB`    | `zebra`     | 65538 | 131072 |
| `tableB`    | `bear`      | 65539 | 131073 |

## Key behavior: row keys change, but row data doesn't

During a shift, moved rows get new row keys but keep their original data. The `zebra` and `bear` rows **were not modified** — they were simply shifted to new row key positions. Their row keys changed from 65536/65537 to 131072/131073, but the actual row data remains unchanged.

## Impact on formulas using positional index (i)

When rows are added or removed ahead of a row, its positional index `i` changes, but the engine doesn't re-evaluate formulas for rows that weren't modified. Any formula that references `i` can therefore produce stale or incorrect results. Consider what would happen if you tried to add a formula that depends on `i`:

```groovy test-set=1 order=myMergedTableWithIdx
// On most refreshing tables, this throws IllegalArgumentException unless you enable unsafe formulas.
// The static tables in this example allow it, but on live data the engine blocks it (see the caution above).
myMergedTableWithIdx = myMergedTable.update("MyRowIdx = SomeValue + i")
```

Downstream operations don't know that the positional index `i` changed for the `zebra`/`bear` rows when rows are added ahead of them. **This is why the engine blocks such formulas by default on refreshing tables** — they would produce incorrect results when rows are added, removed, or shifted.

If you enabled unsafe formulas on a refreshing table, `MyRowIdx` would evolve like this:

**Initially:**

| SourceTable | SomeValue | i | k     | MyRowIdx |
| ----------- | --------- | - | ----- | -------- |
| `tableA`    | `apple`   | 0 | 0     | apple0   |
| `tableA`    | `banana`  | 1 | 1     | banana1  |
| `tableB`    | `zebra`   | 2 | 65536 | zebra2   |
| `tableB`    | `bear`    | 3 | 65537 | bear3    |

**After adding one row to `tableA`:**

| SourceTable | SomeValue | i | k     | MyRowIdx |
| ----------- | --------- | - | ----- | -------- |
| `tableA`    | `apple`   | 0 | 0     | apple0   |
| `tableA`    | `banana`  | 1 | 1     | banana1  |
| `tableA`    | `orange`  | 2 | 2     | orange2  |
| `tableB`    | `zebra`   | 3 | 65536 | zebra2   |
| `tableB`    | `bear`    | 4 | 65537 | bear3    |

The `zebra` and `bear` rows now have positional indices 3 and 4, but they keep their original `MyRowIdx` values (`zebra2`, `bear3`) because those rows were never modified.

**After a major shift (65,538 rows in `tableA`):**

| SourceTable | SomeValue   | i     | k      | MyRowIdx       |
| ----------- | ----------- | ----- | ------ | -------------- |
| `tableA`    | `apple`     | 0     | 0      | apple0         |
| `tableA`    | `banana`    | 1     | 1      | banana1        |
| `tableA`    | `orange`    | 2     | 2      | orange2        |
| ...         | ...         | ...   | ...    | ...            |
| `tableA`    | `avocado`   | 65535 | 65535  | avocado65535   |
| `tableA`    | `peach`     | 65536 | 65536  | peach65536     |
| `tableA`    | `blueberry` | 65537 | 65537  | blueberry65537 |
| `tableB`    | `zebra`     | 65538 | 131072 | zebra2         |
| `tableB`    | `bear`      | 65539 | 131073 | bear3          |

The `zebra` and `bear` rows maintain their original `MyRowIdx` values because the engine never re-evaluates formulas for rows that weren't actually modified — this is the key performance benefit of the shift mechanism.

## Why shifts exist

Shifts are a performance optimization that allows the engine to avoid re-evaluating formulas, joins, and aggregations when rows are simply moved to accommodate table growth. Only when row data is actually modified does the engine need to recalculate dependent operations.

For more detailed information about shifts and the table update model, see [Incremental update model: Shifts](../../conceptual/table-update-model.md#shifts).

While this example focuses on [`merge`](../table-operations/merge/merge.md) operations, shifts can reach any operation downstream of a refreshing table, whether they originate in that table or in an operation such as [`sort`](../table-operations/sort/sort.md) or [`merge`](../table-operations/merge/merge.md). The same safety concerns about positional indices apply regardless of which operation triggers the shift. Note that even without shifts, any operations that add or remove rows from refreshing tables can similarly cause positional indices (`i`, `ii`) to become incorrect in downstream operations.

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not answered in our documentation, [join our Community](/slack) and ask it there. We are happy to help!
