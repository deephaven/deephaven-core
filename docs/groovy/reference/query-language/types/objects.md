---
title: Objects
---

The Deephaven Query Language has native support for objects within [query strings](../../../how-to-guides/query-string-overview.md). A query string can use:

- Objects assigned to variables in the [query scope](../../../how-to-guides/query-scope.md).
- The methods and public fields of those objects.
- The static members of a class that is [imported into the query library](../../../how-to-guides/groovy-classes.md#make-a-groovy-class-available-to-query-strings).
- Columns that contain objects.

A column created from a method or a field has the declared type of that method or field. The result of a method declared with `def` has the type `java.lang.Object`. Use a [cast](../control-flow/casting.md) to give such a column a specific type. For more on Groovy classes, see [Groovy classes and objects in query strings](../../../how-to-guides/groovy-classes.md). For Java objects, see [Java objects and classes in query strings](../../../how-to-guides/java-classes.md).

## Examples

The following example creates an object and calls one of its methods in a query string. `Match` is `true` where the value in `Strings` equals the string that the method returns:

```groovy order=source,result
class MyStringClass {
    private String strn

    MyStringClass(String strn) {
        this.strn = strn
    }

    String myString() {
        return this.strn
    }
}

obj = new MyStringClass("A")

source = newTable(
    stringCol("Strings", "A", "B", "C")
)

result = source.update("Match = Strings == obj.myString()")
```

The following example stores objects in a table column with [`col`](../../table-operations/create/col.md). The query string calls a method and reads a public field on the object in each row. The typed array gives the column the type `Rectangle`. Without it, the column has the type `java.lang.Object`, and the query string cannot find the members of `Rectangle`:

```groovy order=result,resultMeta
class Rectangle {
    public int width
    public int height

    Rectangle(int width, int height) {
        this.width = width
        this.height = height
    }

    int area() {
        return width * height
    }
}

source = newTable(
    col("Shape", [new Rectangle(2, 3), new Rectangle(4, 5)] as Rectangle[])
)

result = source.view("Width = Shape.width", "Area = Shape.area()")
resultMeta = result.meta()
```

## Related documentation

- [Built-in query language constants](../../../how-to-guides/built-in-constants.md)
- [Built-in query language functions](../../../how-to-guides/built-in-functions.md)
- [Built-in query language variables](../../../how-to-guides/built-in-variables.md)
- [Create a new table](../../../how-to-guides/new-and-empty-table.md#newtable)
- [Groovy classes and objects in query strings](../../../how-to-guides/groovy-classes.md)
- [Java objects and classes in query strings](../../../how-to-guides/java-classes.md)
- [Query scope](../../../how-to-guides/query-scope.md)
- [Query strings](../../../how-to-guides/query-string-overview.md)
- [Casting](../control-flow/casting.md)
- [Query language functions](../query-library/query-language-function-reference.md)
- [`col`](../../table-operations/create/col.md)
- [`meta`](../../table-operations/metadata/meta.md)
- [`newTable`](../../table-operations/create/newTable.md)
- [`stringCol`](../../table-operations/create/stringCol.md)
- [`update`](../../table-operations/select/update.md)
- [`view`](../../table-operations/select/view.md)
