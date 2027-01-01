---
title: When does Deephaven load data into memory for Parquet reads?
---

_I know that when Deephaven loads a Parquet file into a table, it doesn't read the entire file into memory. Is this still true if we merge the loaded data with, say, Kafka streaming data? What effect does performing an aggregation like [`last_by`](../table-operations/group-and-aggregate/lastBy.md) on the merged table have on memory use?_

Yes, it's still true. Deephaven reads Parquet data only when an operation needs it, including when you merge, join, or aggregate the table.

Deephaven reads a Parquet table in phases:

1. **Discovery and schema inference**: Deephaven finds the Parquet files based on the layout of the data. If you don't supply a table definition, it infers one from a single file's schema.
2. **Partitioning column filtering**: If the layout has [partitioning columns](../../how-to-guides/data-import-export/parquet-import.md#read-partitioned-parquet-directories), whose values come from directory names such as `Year=2024`, a [`where`](../table-operations/filter/where.md) filter on those columns rules out whole files.
3. **Metadata reads**: Deephaven reads metadata to find out how rows are distributed across files and row groups. The metadata comes from the `_metadata` and `_common_metadata` files or from the footers of the remaining Parquet files.
4. **Column data reads**: When something accesses a column, Deephaven reads the data pages that contain the required rows. When a read needs only a few scattered rows of a page, Deephaven may decode and cache just those rows' values. Otherwise, it decodes and caches the whole page. The cache releases data when the heap runs low on space. See [Parquet reads](../../how-to-guides/configuration/configuration-properties.md#parquet-reads) for when this applies and the properties that tune it.

For example, suppose you filter a Parquet table on its partitioning columns and on other columns, merge it with a Kafka table, and aggregate the result:

- The filters on partitioning columns rule out files.
- Deephaven reads the metadata of the remaining files.
- The other filters read the columns they use. [Predicate pushdown](../../how-to-guides/predicate-pushdown.md) can skip files and row groups that can't contain a match.
- The [`merge`](../table-operations/merge/merge.md) reads no column data.
- The aggregation reads the columns it needs, for the rows that passed the filters.

The columns that an aggregation needs depend on the aggregation. Suppose you group by columns `A` and `B`, and compute the maximum of `C` and the last value of `D`. Deephaven reads `A`, `B`, and `C`. It doesn't read `D` to compute the result, because it only tracks which row is last in each group. It reads `D` when something accesses that column of the result, and then only for the last row in each group. [`last_by`](../table-operations/group-and-aggregate/lastBy.md) works the same way: it reads the grouping columns, and reads the other columns only for the rows in the result.

> [!NOTE]
> These FAQ pages contain answers to questions about Deephaven Community Core that our users have asked in our [Community Slack](/slack). If you have a question that is not in our documentation, [join our Community](/slack) and we'll be happy to help!
