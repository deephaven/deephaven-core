---
title: adbc.read_cursor
---

`deephaven.dbc.adbc.read_cursor` converts the result set of an ADBC cursor into a Deephaven table.

The `deephaven.dbc.adbc` module requires the `adbc-driver-manager` package. Importing the module without it raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError).

Opening a cursor to pass to this function also requires the [ADBC (Arrow Database Connectivity)](https://arrow.apache.org/adbc/) driver package for the target database, such as `adbc-driver-postgresql`. See [Supported drivers and required packages](../../../how-to-guides/data-import-export/execute-sql-queries.md#supported-drivers-and-required-packages) for the ADBC driver packages that the SQL guide covers.

## Syntax

```python syntax
read_cursor(cursor: adbc_driver_manager.dbapi.Cursor) -> Table
```

## Parameters

<ParamTable>
<Param name="cursor" type="adbc_driver_manager.dbapi.Cursor">

A cursor from the Python [DB-API](https://peps.python.org/pep-0249/) interface of an ADBC driver, such as a cursor opened from a connection that `adbc_driver_postgresql.dbapi.connect` returns. The cursor's `execute` method must already have run a query that returns a result set, such as a `SELECT` statement. The function fetches that result set as an Arrow table.

</Param>
</ParamTable>

## Returns

A new static, in-memory table that holds the cursor's result set. The table does not update if the database changes.

Raises a `TypeError` if `cursor` is not an `adbc_driver_manager.dbapi.Cursor`, and a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) if the result cannot be fetched as an Arrow table or cannot be converted to a Deephaven table.

## Examples

The following example runs a SQL query on a PostgreSQL database and converts the result into a Deephaven table. It reads the database's username, password, host, and port from environment variables. It URL-encodes the username and password with `quote` before it builds the connection URI.

```python skip-test
from deephaven.dbc import adbc as dhadbc
from adbc_driver_postgresql import dbapi
from urllib.parse import quote
import os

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

uri = f"postgresql://{host}:{port}/postgres?user={quote(username)}&password={quote(password)}"

with dbapi.connect(uri) as conn:
    with conn.cursor() as cursor:
        cursor.execute(sql_query)
        crypto_trades = dhadbc.read_cursor(cursor)
```

PostgreSQL converts unquoted identifiers such as `Timestamp` to lowercase, so the columns of `crypto_trades` are `timestamp`, `id`, `instrument`, `exchange`, `price`, and `size`. To keep the capitalized names, put the aliases in double quotes, for example `AS "Timestamp"`.

## Related documentation

- [Execute SQL queries in Deephaven](../../../how-to-guides/data-import-export/execute-sql-queries.md)
- [`odbc.read_cursor`](./odbc.md)
- [`read_sql`](./read_sql.md)
- [`adbc.read_cursor` Pydoc](/core/pydoc/code/deephaven.dbc.adbc.html#deephaven.dbc.adbc.read_cursor)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
