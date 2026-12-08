---
title: read_sql
---

`deephaven.dbc.read_sql` executes a SQL query on a database and reads the result directly into a table.

Each value of the `driver` argument requires its own packages:

- `driver="connectorx"` (the default): the `connectorx` package.
- `driver="odbc"`: the `turbodbc` package, built with Apache Arrow support, plus an ODBC driver manager and the database's ODBC driver.
- `driver="adbc"`: the `adbc-driver-manager` package plus the database's ADBC driver package (`adbc-driver-postgresql` for PostgreSQL, or `adbc-driver-sqlite` for an empty, temporary SQLite database).

See [Supported drivers and required packages](../../../how-to-guides/data-import-export/execute-sql-queries.md#supported-drivers-and-required-packages).

## Syntax

```python syntax
read_sql(
    conn: Any,
    query: str,
    driver: Literal["odbc", "adbc", "connectorx"] = "connectorx",
) -> Table
```

## Parameters

<ParamTable>
<Param name="conn" type="Any">

The database connection: either a connection string for the given driver or a DB-API `Connection` object from `turbodbc` or ADBC.

When `conn` is a string and `driver` is `adbc`, `conn` must be one of the following:

- A URI that starts with `postgresql:`, for PostgreSQL.
- An empty string, which opens a new, empty, temporary SQLite database.

To query an existing SQLite database file, pass an ADBC `Connection` object instead, such as the one that `adbc_driver_sqlite.dbapi.connect` returns for the file's path.

</Param>
<Param name="query" type="str">

The SQL query to execute on the database.

</Param>
<Param name="driver" type="str" optional>

The driver to use: `connectorx` (the default), `odbc`, or `adbc`. `read_sql` ignores this argument when `conn` is a `Connection` object.

</Param>
</ParamTable>

## Returns

A new static, in-memory table that holds the query's result set. The table does not update if the database changes.

Raises a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError) when:

- `conn` is neither a string nor a supported `Connection` object.
- `conn` is a string and `driver` is not a supported driver.
- `conn` is a string, `driver` is `connectorx`, and the `connectorx` package is not installed.
- `conn` is a string, `driver` is `connectorx`, and ConnectorX fails to run the query or Deephaven cannot convert its result to a table.
- `conn` is a string, `driver` is `adbc`, and the `adbc-driver-manager` package is not installed.
- `conn` is a string, `driver` is `adbc`, and `conn` is neither a `postgresql:` URI nor an empty string.
- `read_sql` runs the query through ADBC or turbodbc and cannot fetch the result as an Arrow table.
- The query result cannot be converted to a Deephaven table, for example because a column has an unsupported Arrow type.

Other failures on the `odbc` and `adbc` paths raise the underlying library's exception, not a [`DHError`](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError):

- A missing `turbodbc` package (with `driver="odbc"`) or ADBC driver package raises `ImportError`, such as `ModuleNotFoundError`.
- An error that turbodbc or ADBC reports while connecting to the database or running the query raises that library's exception.

Errors from reading the result are those of [`odbc.read_cursor`](./odbc.md) and [`adbc.read_cursor`](./adbc.md).

## Examples

The following example uses `read_sql` to run a SQL query on a PostgreSQL database through the `connectorx` driver. It reads the username, password, host, and port from environment variables. It URL-encodes the username and password with `quote` before it builds the connection URI.

```python skip-test
from deephaven.dbc import read_sql
from urllib.parse import quote
import os

my_query = (
    "SELECT t_ts AS Timestamp, CAST(t_id AS text) AS Id, "
    "CAST(t_instrument AS text) AS Instrument, "
    "t_exchange AS Exchange, t_price AS Price, t_size AS Size "
    "FROM crypto_trades"
)

username = os.environ["POSTGRES_USERNAME"]
password = os.environ["POSTGRES_PASSWORD"]
host = os.environ["POSTGRES_HOST"]
port = os.environ["POSTGRES_PORT"]

sql_uri = f"postgresql://{host}:{port}/postgres?user={quote(username)}&password={quote(password)}"

crypto_trades = read_sql(conn=sql_uri, query=my_query, driver="connectorx")
```

PostgreSQL converts unquoted identifiers such as `Timestamp` to lowercase, so the columns of `crypto_trades` are `timestamp`, `id`, `instrument`, `exchange`, `price`, and `size`. To keep the capitalized names, put the aliases in double quotes, for example `AS "Timestamp"`.

![The crypto_trades table, with lowercase columns timestamp, id, instrument, exchange, price, and size](../../../assets/how-to/crypto-trades.png)

The following example passes an ADBC `Connection` object instead of a connection string. `read_sql` ignores the `driver` argument for a `Connection` object, so the example omits it.

```python skip-test
from deephaven.dbc import read_sql
from adbc_driver_postgresql import dbapi
from urllib.parse import quote
import os

username = os.environ["POSTGRES_USERNAME"]
password = os.environ["POSTGRES_PASSWORD"]
host = os.environ["POSTGRES_HOST"]
port = os.environ["POSTGRES_PORT"]

uri = f"postgresql://{host}:{port}/postgres?user={quote(username)}&password={quote(password)}"

with dbapi.connect(uri) as conn:
    crypto_trades = read_sql(conn=conn, query="SELECT * FROM crypto_trades")
```

## Related documentation

- [Execute SQL queries in Deephaven](../../../how-to-guides/data-import-export/execute-sql-queries.md)
- [`adbc.read_cursor`](./adbc.md)
- [`odbc.read_cursor`](./odbc.md)
- [`read_sql` Pydoc](/core/pydoc/code/deephaven.dbc.html#deephaven.dbc.read_sql)
- [`DHError` Pydoc](/core/pydoc/code/deephaven.dherror.html#deephaven.dherror.DHError)
