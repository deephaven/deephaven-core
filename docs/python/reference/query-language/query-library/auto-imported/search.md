---
title: Search functions
---

The search functions find the position of a value in a sorted [array or vector](../../../../how-to-guides/work-with-arrays.md) inside [query strings](../../../../how-to-guides/query-string-overview.md). They are auto-imported, so a query string can call them by name, without a class or package prefix.

`binSearchIndex` and `rawBinSearchIndex` return the same index when the key is found. They differ when it is not:

- `binSearchIndex` returns the insertion point, which is the index where the key belongs in the sorted order. The result alone does not show whether the key was found.
- `rawBinSearchIndex` returns `-(insertion point) - 1`, which is always negative. A null result is also less than zero, so check for null first.

The last argument selects the index to return when the key occurs more than once: `BS_ANY` for any match, `BS_LOWEST` for the first match, or `BS_HIGHEST` for the last match.

The search has the following requirements:

- The values must be in ascending order. Unsorted values give meaningless results.
- The values must not contain null. A null in the values can raise an error.
- In primitive arrays and vectors — such as a `double[]` or a `double` array column — neither the values nor the key can be [`NaN`](../../types/NaNs.md). A `NaN` can return a false match or make the query run forever. Boxed arrays, such as a `Double[]`, accept `NaN` as the largest value.

A null array or a null key returns [`NULL_INT`](./constants.md).

The following example searches for a key that occurs twice and for a key that is missing:

```python order=result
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
```

The key `20` is at indices `1` and `2`. The key `25` is missing and belongs at index `3`, so `binSearchIndex` returns `3` and `rawBinSearchIndex` returns `-3 - 1`, which is `-4`.

## Functions and constants

| Type     | Name              | Signature                                                                                                                                                                                                           | Description                                                                        |
| -------- | ----------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------- |
| CONSTANT | BS_ANY            | [BinSearchAlgo](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearchAlgo.html#BS_ANY)                                                                                                                  | Selects the index of any match.                                                    |
| CONSTANT | BS_HIGHEST        | [BinSearchAlgo](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearchAlgo.html#BS_HIGHEST)                                                                                                              | Selects the index of the last match.                                               |
| CONSTANT | BS_LOWEST         | [BinSearchAlgo](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearchAlgo.html#BS_LOWEST)                                                                                                               | Selects the index of the first match.                                              |
| FUNCTION | binSearchIndex    | [int\(ByteVector, byte, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(io.deephaven.vector.ByteVector,byte,io.deephaven.function.BinSearchAlgo))            | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(CharVector, char, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(io.deephaven.vector.CharVector,char,io.deephaven.function.BinSearchAlgo))            | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(Comparable\[\], Comparable, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(T[],T,io.deephaven.function.BinSearchAlgo))                                | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(DoubleVector, double, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(io.deephaven.vector.DoubleVector,double,io.deephaven.function.BinSearchAlgo))    | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(FloatVector, float, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(io.deephaven.vector.FloatVector,float,io.deephaven.function.BinSearchAlgo))        | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(IntVector, int, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(io.deephaven.vector.IntVector,int,io.deephaven.function.BinSearchAlgo))                | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(LongVector, long, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(io.deephaven.vector.LongVector,long,io.deephaven.function.BinSearchAlgo))            | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(ObjectVector, Comparable, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(io.deephaven.vector.ObjectVector,T,io.deephaven.function.BinSearchAlgo))     | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(ShortVector, short, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(io.deephaven.vector.ShortVector,short,io.deephaven.function.BinSearchAlgo))        | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(byte\[\], byte, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(byte[],byte,io.deephaven.function.BinSearchAlgo))                                      | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(char\[\], char, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(char[],char,io.deephaven.function.BinSearchAlgo))                                      | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(double\[\], double, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(double[],double,io.deephaven.function.BinSearchAlgo))                              | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(float\[\], float, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(float[],float,io.deephaven.function.BinSearchAlgo))                                  | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(int\[\], int, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(int[],int,io.deephaven.function.BinSearchAlgo))                                          | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(long\[\], long, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(long[],long,io.deephaven.function.BinSearchAlgo))                                      | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | binSearchIndex    | [int\(short\[\], short, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#binSearchIndex(short[],short,io.deephaven.function.BinSearchAlgo))                                  | Returns the index of the key, or the insertion point if the key is not found.      |
| FUNCTION | rawBinSearchIndex | [int\(ByteVector, byte, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(io.deephaven.vector.ByteVector,byte,io.deephaven.function.BinSearchAlgo))         | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(CharVector, char, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(io.deephaven.vector.CharVector,char,io.deephaven.function.BinSearchAlgo))         | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(Comparable\[\], Comparable, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(T[],T,io.deephaven.function.BinSearchAlgo))                             | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(DoubleVector, double, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(io.deephaven.vector.DoubleVector,double,io.deephaven.function.BinSearchAlgo)) | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(FloatVector, float, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(io.deephaven.vector.FloatVector,float,io.deephaven.function.BinSearchAlgo))     | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(IntVector, int, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(io.deephaven.vector.IntVector,int,io.deephaven.function.BinSearchAlgo))             | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(LongVector, long, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(io.deephaven.vector.LongVector,long,io.deephaven.function.BinSearchAlgo))         | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(ObjectVector, Comparable, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(io.deephaven.vector.ObjectVector,T,io.deephaven.function.BinSearchAlgo))  | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(ShortVector, short, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(io.deephaven.vector.ShortVector,short,io.deephaven.function.BinSearchAlgo))     | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(byte\[\], byte, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(byte[],byte,io.deephaven.function.BinSearchAlgo))                                   | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(char\[\], char, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(char[],char,io.deephaven.function.BinSearchAlgo))                                   | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(double\[\], double, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(double[],double,io.deephaven.function.BinSearchAlgo))                           | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(float\[\], float, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(float[],float,io.deephaven.function.BinSearchAlgo))                               | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(int\[\], int, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(int[],int,io.deephaven.function.BinSearchAlgo))                                       | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(long\[\], long, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(long[],long,io.deephaven.function.BinSearchAlgo))                                   | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |
| FUNCTION | rawBinSearchIndex | [int\(short\[\], short, BinSearchAlgo\)](https://deephaven.io/core/javadoc/io/deephaven/function/BinSearch.html#rawBinSearchIndex(short[],short,io.deephaven.function.BinSearchAlgo))                               | Returns the index of the key, or `-(insertion point) - 1` if the key is not found. |

## Related documentation

- [An overview of query strings](../../../../how-to-guides/query-string-overview.md)
- [Built-in query language functions](../../../../how-to-guides/built-in-functions.md)
- [Arrays](../../../../how-to-guides/work-with-arrays.md)
- [Auto-imported functions](./index.md)
- [Constants](./constants.md)
- [NaNs](../../types/NaNs.md)
