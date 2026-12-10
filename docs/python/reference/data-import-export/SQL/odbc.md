---
title: odbc.read_cursor
---

`deephaven.dbc.odbc.read_cursor` converts the result set of a `turbodbc` cursor into a Deephaven table.

This function requires [`turbodbc`](https://turbodbc.readthedocs.io/en/latest/), a third-party Python library for connecting to databases through ODBC (Open Database Connectivity), installed with Apache Arrow support. It also requires an ODBC driver manager and the ODBC driver for the target database.

Importing `deephaven.dbc.odbc` without `turbodbc` installed emits a warning, not an error. Calling `read_cursor` then raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError). See [Supported drivers and required packages](../../../how-to-guides/data-import-export/execute-sql-queries.md#supported-drivers-and-required-packages).

## Syntax

```python syntax
read_cursor(cursor: turbodbc.cursor.Cursor) -> Table
```

## Parameters

<ParamTable>
<Param name="cursor" type="turbodbc.cursor.Cursor">

A `turbodbc` cursor. The cursor's `execute` method must already have run a query that produces a result set.

</Param>
</ParamTable>

## Returns

A new static, in-memory table that holds the cursor's result set. The table does not update if the database changes.

Raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if `turbodbc` is not installed, if the result set cannot be fetched as an Arrow table, or if the Arrow table cannot be converted to a Deephaven table. Raises a `TypeError` if `cursor` is not a `turbodbc.cursor.Cursor`.

## Examples

The following example runs a SQL query on a PostgreSQL database and converts the result into a Deephaven table. The connection string's `Driver` value, `PostgreSQL Unicode` here, must match the name under which the PostgreSQL ODBC driver is registered with the ODBC driver manager.

```python skip-test
from deephaven.dbc import odbc as dhodbc
import os
import turbodbc

username = os.environ["POSTGRES_USERNAME"]
password = os.environ["POSTGRES_PASSWORD"]
host = os.environ["POSTGRES_HOST"]
port = os.environ["POSTGRES_PORT"]

sql_query = (
    "SELECT t_ts AS Timestamp, CAST(t_id AS text) AS Id, "
    "CAST(t_instrument AS text) AS Instrument, "
    "t_exchange AS Exchange, t_price AS Price, t_size AS Size "
    "FROM crypto_trades"
)

connection_string = f"Driver={{PostgreSQL Unicode}};Server={host};Port={port};Database=postgres;Uid={username};Pwd={password};"

with turbodbc.connect(connection_string=connection_string) as conn:
    with conn.cursor() as cursor:
        cursor.execute(sql_query)
        crypto_trades = dhodbc.read_cursor(cursor)
```

If the username or password contains special characters such as `;` or `}`, enclose the value in braces, and double any `}` inside it. Quoting rules vary by driver, so check the ODBC driver's documentation.

PostgreSQL converts unquoted identifiers to lowercase, so the columns of `crypto_trades` are `timestamp`, `id`, `instrument`, `exchange`, `price`, and `size`. To keep the capitalized names, put each alias in double quotes, for example `t_ts AS "Timestamp"`.

## Related documentation

- [Execute SQL queries in Deephaven](../../../how-to-guides/data-import-export/execute-sql-queries.md)
- [`adbc.read_cursor`](./adbc.md)
- [`read_sql`](./read_sql.md)
- [`odbc.read_cursor` Pydoc](/core/pydoc/code/deephaven.dbc.odbc.html#deephaven.dbc.odbc.read_cursor)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
