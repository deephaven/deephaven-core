---
title: Objects
---

The Deephaven Query Language has native support for objects within [query strings](../../../how-to-guides/query-string-overview.md). A query string can use:

- Objects assigned to variables in the [query scope](../../../how-to-guides/query-scope.md).
- The methods and attributes of those objects.
- The static members of a class.
- Columns that contain objects.

The result of a Python method has the type `java.lang.Object`, and the value of a Python attribute has the type [`org.jpy.PyObject`](../../../how-to-guides/pyobjects.md). Use a [cast](../control-flow/casting.md), such as `(String)` or `(int)`, to give the resulting column a specific type. For more on Python classes, see [Python classes and objects in query strings](../../../how-to-guides/python-classes.md). For Java objects, see [Java objects and classes in query strings](../../../how-to-guides/java-classes.md).

## Examples

The following example creates an object and calls one of its methods in a query string. `Match` is `true` where the value in `Strings` equals the string that the method returns:

```python order=source,result
from deephaven import new_table
from deephaven.column import string_col


class MyStringClass:
    def __init__(self, strn):
        self.strn = strn

    def my_string(self):
        return self.strn


obj = MyStringClass("A")

source = new_table([string_col("Strings", ["A", "B", "C"])])

result = source.update(formulas=["Match = Strings == (String)obj.my_string()"])
```

The following example stores objects in a table column with [`pyobj_col`](../../table-operations/create/pyobj_col.md). The query string calls a method and reads an attribute on the object in each row:

```python order=result,result_meta
from deephaven import new_table
from deephaven.column import pyobj_col


class Rectangle:
    def __init__(self, width, height):
        self.width = width
        self.height = height

    def area(self):
        return self.width * self.height


source = new_table([pyobj_col("Shape", [Rectangle(2, 3), Rectangle(4, 5)])])

result = source.view(formulas=["Width = (int)Shape.width", "Area = (int)Shape.area()"])
result_meta = result.meta_table
```

## Related documentation

- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#new_table)
- [Handle PyObjects in tables](../../../how-to-guides/pyobjects.md)
- [Java objects and classes in query strings](../../../how-to-guides/java-classes.md)
- [Python classes and objects in query strings](../../../how-to-guides/python-classes.md)
- [Query scope](../../../how-to-guides/query-scope.md)
- [Query strings](../../../how-to-guides/query-string-overview.md)
- [Casting](../control-flow/casting.md)
- [`meta_table`](../../table-operations/metadata/meta_table.md)
- [`new_table`](../../table-operations/create/newTable.md)
- [`pyobj_col`](../../table-operations/create/pyobj_col.md)
- [`string_col`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`view`](../../table-operations/select/view.md)
