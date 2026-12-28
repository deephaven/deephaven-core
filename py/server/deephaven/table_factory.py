#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
"""This module provides various ways to make a Deephaven table."""

from collections.abc import Callable, Iterable, Mapping, Sequence
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from functools import wraps
from typing import TYPE_CHECKING, Any

import jpy
import numpy as np
import pandas as pd

from deephaven import DHError, execution_context
from deephaven._wrapper import JObjectWrapper
from deephaven.column import InputColumn
from deephaven.dtypes import DType
from deephaven.execution_context import ExecutionContext
from deephaven.jcompat import j_lambda, j_list_to_list, to_sequence
from deephaven.table import Table, TableDefinition, TableDefinitionLike
from deephaven.time import DurationLike, InstantLike, to_j_duration, to_j_instant
from deephaven.update_graph import auto_locking_ctx

if TYPE_CHECKING:
    import pyarrow as pa

_JTableFactory = jpy.get_type("io.deephaven.engine.table.TableFactory")
_JNameValidator = jpy.get_type("io.deephaven.api.util.NameValidator")
_JTableTools = jpy.get_type("io.deephaven.engine.util.TableTools")
_JDynamicTableWriter = jpy.get_type(
    "io.deephaven.engine.table.impl.util.DynamicTableWriter"
)
_JAppendOnlyArrayBackedInputTable = jpy.get_type(
    "io.deephaven.engine.table.impl.util.AppendOnlyArrayBackedInputTable"
)
_JKeyedArrayBackedInputTable = jpy.get_type(
    "io.deephaven.engine.table.impl.util.KeyedArrayBackedInputTable"
)
_JTableDefinition = jpy.get_type("io.deephaven.engine.table.TableDefinition")
_JTable = jpy.get_type("io.deephaven.engine.table.Table")
_J_InputTableUpdater = jpy.get_type("io.deephaven.engine.util.input.InputTableUpdater")
_JRingTableTools = jpy.get_type(
    "io.deephaven.engine.table.impl.sources.ring.RingTableTools"
)
_JSupplier = jpy.get_type("java.util.function.Supplier")
_JOptional = jpy.get_type("java.util.Optional")
_JDuration = jpy.get_type("java.time.Duration")
_JFunctionGeneratedTableFactory = jpy.get_type(
    "io.deephaven.engine.table.impl.util.FunctionGeneratedTableFactory"
)
_JFunctionGeneratedTableSpec = jpy.get_type(
    "io.deephaven.engine.table.impl.util.FunctionGeneratedTableSpec"
)
_JPythonInputTableStatusListenerAdapter = jpy.get_type(
    "io.deephaven.integrations.python.PythonInputTableStatusListenerAdapter"
)


def _DEFAULT_INPUT_TABLE_ON_ERROR_CALLBACK(e: Exception) -> None:
    print(f"An error occurred during InputTable async operation: {e}")
    return


def _error_callback_wrapper(
    callback: Callable[[Exception], None],
) -> Callable[[Exception], None]:
    @wraps(callback)
    def wrapper(e: Exception) -> None:
        callback(RuntimeError(e))

    return wrapper


def empty_table(size: int) -> Table:
    """Creates a table with rows but no columns.

    Args:
        size (int): the number of rows

    Returns:
         a Table

    Raises:
        DHError
    """
    try:
        return Table(j_table=_JTableTools.emptyTable(size))
    except Exception as e:
        raise DHError(e, "failed to create an empty table.") from e


def time_table(
    period: DurationLike,
    start_time: InstantLike | None = None,
    blink_table: bool = False,
) -> Table:
    """Creates a table that adds a new row on a regular interval.

    Args:
        period (DurationLike):
            time interval between new row additions, can be expressed as an integer in nanoseconds,
            a time interval string, e.g. "PT00:00:00.001" or "PT1s", or other time duration types.
        start_time (InstantLike | None):
            start time for adding new rows, defaults to None which means use the current time
            as the start time.
        blink_table (bool): if the time table should be a blink table, defaults to False

    Returns:
        a Table

    Raises:
        DHError
    """
    try:
        builder = _JTableTools.timeTableBuilder()

        if period is None:
            raise ValueError("period must be specified")

        builder.period(to_j_duration(period))

        # An int start_time of 0 is the Epoch, so test for None rather than for truth.
        if start_time is not None:
            builder.startTime(to_j_instant(start_time))

        if blink_table:
            builder.blinkTable(blink_table)

        return Table(j_table=builder.build())
    except Exception as e:
        raise DHError(e, "failed to create a time table.") from e


def new_table(cols: Sequence[InputColumn] | Mapping[str, Sequence]) -> Table:
    """Creates an in-memory table from a list of input columns or a Dict (mapping) of column names and column data.
    Each column must have an equal number of elements.

    When the input is a mapping, each column's type is inferred from its data. In a float column, a None becomes a null
    and a NaN stays NaN. The whole mapping goes through a pandas DataFrame instead when a column isn't a plain one, such
    as a pandas Series, a column that mixes types, or one that is empty or all None, or when a name has non-ASCII
    letters. Then pandas infers the types, and a float column can't tell NaN from None.

    Args:
        cols (Sequence[InputColumn] | Mapping[str, Sequence]): a list of InputColumns or a mapping of columns
            names and column data.

    Returns:
        a Table

    Raises:
        DHError
    """
    try:
        if isinstance(cols, Mapping):
            return _new_table_from_mapping(cols)
        else:
            return Table(
                j_table=_JTableFactory.newTable(*[col.j_column for col in cols])
            )
    except Exception as e:
        raise DHError(e, "failed to create a new table.") from e


def _arrow_import_type(arrow_type: "pa.DataType") -> "pa.DataType | None":
    """Returns the type to cast arrow_type to before the Arrow import, or None if the import can't be trusted with it.

    The Arrow import reads the bits of uint8, uint32, uint64 and float16 as a signed or half-float value, and uint16 as a
    char, and takes Deephaven's null constant for a null. Without a wider type, 128 in a uint8 column, 65535 in a uint16
    column, 2**31 in a uint32 column, 2**63 in a uint64 column and -0.0 in a float16 column become nulls, or wrong values
    inside a list cell. The import also overflows on times that don't fit in nanoseconds, while a cast to nanoseconds
    raises. It turns a timestamp with a time zone other than UTC into a ZonedDateTime, so the zone becomes UTC to get an
    Instant.

    The replacement reaches into lists and dictionary-encoded types. A dictionary-encoded type that needs it becomes its
    plain value type, because the import doesn't keep the encoding anyway. It doesn't reach into maps, unions, or
    run-end encoded values inside another type, so those give None.
    """
    import pyarrow as pa

    from deephaven import arrow

    widened = {
        pa.uint8(): pa.int16(),
        pa.uint16(): pa.int32(),
        pa.uint32(): pa.int64(),
        # No integer type is wider than uint64. 20 digits hold its largest value, 2**64 - 1.
        pa.uint64(): pa.decimal128(20, 0),
        pa.float16(): pa.float32(),
    }
    if arrow_type in widened:
        return widened[arrow_type]
    if isinstance(arrow_type, pa.TimestampType):
        return pa.timestamp("ns", tz=arrow_type.tz and "UTC")
    if isinstance(arrow_type, pa.DurationType):
        return pa.duration("ns")
    if isinstance(arrow_type, (pa.ListType, pa.ListViewType, pa.FixedSizeListType)):
        value_type = _arrow_import_type(arrow_type.value_type)
        if value_type is None:
            return None
        if value_type == arrow_type.value_type:
            return arrow_type
        value_field = arrow_type.value_field.with_type(value_type)
        if isinstance(arrow_type, pa.FixedSizeListType):
            return pa.list_(value_field, arrow_type.list_size)
        if isinstance(arrow_type, pa.ListViewType):
            return pa.list_view(value_field)
        return pa.list_(value_field)
    if isinstance(arrow_type, pa.DictionaryType):
        value_type = _arrow_import_type(arrow_type.value_type)
        return arrow_type if value_type == arrow_type.value_type else value_type
    # An all-None column has the Arrow null type, which would become a java.lang.Object column.
    if arrow_type == pa.null() or isinstance(
        arrow_type, (pa.MapType, pa.UnionType, pa.RunEndEncodedType)
    ):
        return None
    return arrow_type if arrow.is_deephaven_compatible(arrow_type) else None


def _uint64_metadata(arrow_type: "pa.DataType") -> dict[str, str]:
    """Returns the Deephaven field metadata that makes a uint64 column, or a list column of uint64 values, import as
    BigInteger after _arrow_import_type made it decimal128. Without it the import makes it BigDecimal. Returns an
    empty dict for any other type.
    """
    import pyarrow as pa

    dims = 0
    while True:
        if isinstance(arrow_type, (pa.ListType, pa.ListViewType, pa.FixedSizeListType)):
            dims += 1
        elif not isinstance(arrow_type, pa.DictionaryType):
            break
        arrow_type = arrow_type.value_type
    if arrow_type != pa.uint64():
        return {}
    metadata = {"deephaven:type": "java.math.BigInteger" + "[]" * dims}
    if dims:
        metadata["deephaven:componentType"] = "java.math.BigInteger" + "[]" * (dims - 1)
    return metadata


def _value_kinds(values: Iterable[Any]) -> set[Any]:
    """Returns the kinds of the Python values in a column, leaving out None. pyarrow reads a column right only when all
    its values are of one kind. In a mixed column it goes by the first value and, for example, drops the time of a
    datetime that follows a date.

    Raises:
        TypeError: if pyarrow can't be trusted with one of the values
    """
    kinds: set[Any] = set()
    for value_type in set(map(type, values)) - {type(None)}:
        if value_type in (int, float, np.float64):
            kinds.add("number")
        elif value_type in (bool, str, bytes, Decimal, date, timedelta) or issubclass(
            value_type,
            (
                np.bool_,
                np.integer,
                np.floating,
                np.str_,
                np.bytes_,
                np.datetime64,
                np.timedelta64,
            ),
        ):
            kinds.add(value_type)
        elif value_type is datetime:
            # pyarrow takes a datetime without a time zone for UTC when another one has a zone.
            kinds.update(
                ("datetime", v.tzinfo is None) for v in values if type(v) is datetime
            )
        elif value_type is time and all(
            v.tzinfo is None for v in values if type(v) is time
        ):
            kinds.add(time)
        elif value_type in (list, tuple, np.ndarray):
            for v in values:
                if type(v) is value_type:
                    kinds.update(("list", kind) for kind in _column_kinds(v))
        else:
            # This includes pd.Timestamp and pd.Timedelta, because pyarrow drops their nanoseconds, and pd.NaT, because
            # pyarrow reads it as the date 0001-01-01.
            raise TypeError(f"pyarrow may misread {value_type.__name__} values")
    return kinds


def _column_kinds(values: Any) -> set[Any]:
    """Returns the kinds of the values in a column or a list cell. A typed array has one kind, its type.

    Raises:
        TypeError: if pyarrow can't be trusted with the column
    """
    import pyarrow as pa

    if isinstance(values, (pa.Array, pa.ChunkedArray)):
        return {values.type}
    if isinstance(values, (np.ndarray, pd.Index, pd.api.extensions.ExtensionArray)):
        if isinstance(values.dtype, pd.CategoricalDtype):
            return _column_kinds(values.dtype.categories)
        # The object dtype of a pd.array doesn't equal object, but has the same name.
        if values.dtype.name == "object":
            return _value_kinds(values)
        if values.dtype == np.dtype("datetime64[D]"):
            # pyarrow keeps the days in 32 bits and drops the higher bits of a day that doesn't fit.
            days = np.asarray(values)
            days = days[~np.isnat(days)].astype(np.int64)
            if not np.array_equal(days, days.astype(np.int32)):
                raise TypeError("pyarrow may misread datetime64[D] values")
        return {values.dtype}
    # pandas repeats a str or bytes value on every row, and lines up the rows of a Series or a dict by their keys.
    # pyarrow splits the first two into characters, ignores the index, and reads the keys of a dict as the values.
    if isinstance(values, Sequence) and not isinstance(values, (str, bytes, bytearray)):
        return _value_kinds(values)
    raise TypeError(f"pyarrow may misread a {type(values).__name__} column")


def _arrow_table_from_mapping(
    cols: Mapping[str, Sequence],
) -> "tuple[pa.Table, dict[str, dict[str, str]]] | None":
    """Creates a pyarrow table that is safe to import from a mapping of column names to column data.

    Returns:
        the pyarrow table and the Deephaven field metadata by column name, or None if pyarrow or the Arrow import would
        fail on a column or change its values
    """
    import pyarrow as pa
    import pyarrow.compute as pc

    # The Arrow import removes non-ASCII letters from column names and renames the ones that aren't valid. The pandas
    # path keeps the former and raises on the latter.
    if not all(
        name.isascii() and _JNameValidator.isValidColumnName(name) for name in cols
    ):
        return None

    dh_metadata = {}
    try:
        # A column with no values but None has no kinds. pandas picks its type.
        if any(len(_column_kinds(values)) != 1 for values in cols.values()):
            return None
        # pa.table reads a Mapping that isn't a dict as a list of columns.
        pa_table = pa.table(dict(cols))
        for i, field in enumerate(pa_table.schema):
            column = pa_table.column(i)
            column_type = field.type
            if isinstance(column_type, pa.RunEndEncodedType):
                column_type = column_type.value_type
            import_type = _arrow_import_type(column_type)
            if import_type is None:
                return None
            if import_type == column_type:
                continue
            # pyarrow can't cast a run-end encoded column to another type, so decode it first.
            if isinstance(field.type, pa.RunEndEncodedType):
                column = pc.run_end_decode(column)
            try:
                column = column.cast(import_type)
            except pa.ArrowNotImplementedError:
                # pyarrow can't cast the values of a list view, so rebuild the column from its Python values.
                column = pa.chunked_array([pa.array(column.to_pylist(), import_type)])
            pa_table = pa_table.set_column(i, field.with_type(import_type), column)
            if metadata := _uint64_metadata(column_type):
                dh_metadata[field.name] = metadata
    except (pa.ArrowException, OverflowError, TypeError, ValueError):
        return None
    return pa_table, dh_metadata


def _new_table_from_mapping(cols: Mapping[str, Sequence]) -> Table:
    """Creates an in-memory table from a mapping of column names to column data."""
    from deephaven import arrow
    from deephaven.numpy import _to_column_name
    from deephaven.pandas import to_table

    # The Arrow import and the pandas path rename keys in different ways. Renaming them here keeps a column's name the
    # same whichever path its data takes.
    renamed = {_to_column_name(name): values for name, values in cols.items()}
    if len(renamed) != len(cols):
        raise ValueError(f"some of the keys {list(cols)} become the same column name")

    # Arrow goes first because it keeps None apart from NaN and keeps whole-number floats as floats. pandas loses
    # both, but reads the odd columns that pyarrow gets wrong.
    if arrow_table := _arrow_table_from_mapping(renamed):
        return arrow._to_table(*arrow_table)
    return to_table(pd.DataFrame(renamed).convert_dtypes())


def merge(tables: Sequence[Table]) -> Table:
    """Combines two or more tables into one aggregate table. This essentially appends the tables one on top of the
    other.

    Args:
        tables (Sequence[Table]): the source tables

    Returns:
        a Table

    Raises:
        DHError
    """
    try:
        with auto_locking_ctx(*tables):
            return Table(j_table=_JTableTools.merge([t.j_table for t in tables]))
    except Exception as e:
        raise DHError(e, "merge tables operation failed.") from e


def merge_sorted(tables: Sequence[Table], order_by: str) -> Table:
    """Combines two or more tables into one sorted, aggregate table. This essentially stacks the tables one on top
    of the other and sorts the result. merge_sorted is more efficient than using merge
    followed by sort. The input tables must be already sorted on the order_by column.

    Args:
        tables (Sequence[Table]): the source tables
        order_by (str): the name of the key column

    Returns:
         a Table

    Raises:
        DHError
    """
    try:
        with auto_locking_ctx(*tables):
            return Table(
                j_table=_JTableTools.mergeSorted(order_by, *[t.j_table for t in tables])
            )
    except Exception as e:
        raise DHError(e, "merge sorted operation failed.") from e


class DynamicTableWriter(JObjectWrapper):
    """The DynamicTableWriter creates a new in-memory table and supports writing data to it.

    This class implements the context manager protocol and thus can be used in with statements.
    """

    j_object_type = _JDynamicTableWriter

    def __init__(self, col_defs: dict[str, DType]):
        """Initializes the writer and creates a new in-memory table.

        Args:
            col_defs(dict[str, DTypes]): a map of column names and types of the new table

        Raises:
            DHError
        """
        col_names = list(col_defs.keys())
        col_dtypes = list(col_defs.values())
        try:
            self._j_table_writer = _JDynamicTableWriter(
                col_names, [t.qst_type for t in col_dtypes]
            )
            self.table = Table(j_table=self._j_table_writer.getTable())
        except Exception as e:
            raise DHError(e, "failed to create a DynamicTableWriter.") from e

    @property
    def j_object(self) -> jpy.JType:
        return self._j_table_writer

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()

    def close(self) -> None:
        """Closes the writer.

        Raises:
            DHError
        """
        try:
            self._j_table_writer.close()
        except Exception as e:
            raise DHError(e, "failed to close the writer.") from e

    def write_row(self, *values: Any) -> None:
        """Writes a row to the newly created table.

        The type of value must be convertible (safely or unsafely, e.g. lose precision, overflow, etc.) to the type
        of the corresponding column.

        Args:
            *values (Any): the values of the new row, the data types of these values must match the column definitions
                of the table

        Raises:
            DHError
        """
        try:
            values = tuple(to_sequence(values))
            self._j_table_writer.logRowPermissive(values)
        except Exception as e:
            raise DHError(e, "failed to write a row.") from e


class InputTable(Table):
    """InputTable is a subclass of Table that allows the users to dynamically add/delete/modify data in it.

    Users should always create InputTables through factory methods rather than directly from the constructor.
    """

    def __init__(self, j_table: jpy.JType):
        super().__init__(j_table)
        try:
            self.j_input_table = getattr(_J_InputTableUpdater, "from")(self.j_table)
        except Exception as e:
            raise DHError(
                e, "the provided table input is not suitable for input tables."
            ) from e
        if not self.j_input_table:
            raise DHError("the provided table input is not suitable for input tables.")

    def add(self, table: Table) -> None:
        """Synchronously writes rows from the provided table to this input table. If this is a keyed input table,
        added rows with keys that match existing rows will replace those rows.

        Args:
            table (Table): the table that provides the rows to write

        Raises:
            DHError
        """
        try:
            self.j_input_table.add(table.j_table)
        except Exception as e:
            raise DHError(e, "add to InputTable failed.") from e

    def delete(self, table: Table) -> None:
        """Synchronously  deletes the keys contained in the provided table from this keyed input table. If this
        method is called on an append-only input table, an error will be raised.

        Args:
            table (Table): the table with the keys to delete

        Raises:
            DHError
        """
        try:
            self.j_input_table.delete(table.j_table)
        except Exception as e:
            raise DHError(e, "delete data in the InputTable failed.") from e

    def add_async(
        self,
        table: Table,
        on_success: Callable[[], None] | None = None,
        on_error: Callable[[Exception], None] | None = None,
    ) -> None:
        """Asynchronously writes rows from the provided table to this input table. If this is a keyed input table,
        added rows with keys that match existing rows will replace those rows. This method returns immediately without
        waiting for the operation to complete. If the operation succeeds, the optional on_success callback if provided
        will be called. If the operation fails, the optional on_error callback if provided will be called. If on_error
        is not provided, a default callback function will be called that simply prints out the received exception.

        Note, multiple calls to this method on the same thread will be queued and processed in order. However, ordering
        is not guaranteed across threads.

        Args:
            table (Table): the table that provides the rows to write
            on_success (Callable[[], None] | None): the success callback function, default is None
            on_error (Callable[[Exception], None] | None): the error callback function, default is None. When None, a default
                callback function will be provided that simply prints out the received exception. If the callback
                function itself raises an exception, the new exception will be logged in the Deephaven server log and
                will not be further processed by the server.

        Raises:
            DHError
        """
        try:
            if on_error:
                on_error_callback = _error_callback_wrapper(on_error)
            else:
                on_error_callback = _error_callback_wrapper(
                    _DEFAULT_INPUT_TABLE_ON_ERROR_CALLBACK
                )

            j_input_table_status_listener = (
                _JPythonInputTableStatusListenerAdapter.create(
                    on_success, on_error_callback
                )
            )
            self.j_input_table.addAsync(table.j_table, j_input_table_status_listener)
        except Exception as e:
            raise DHError(e, "async add to InputTable failed.") from e

    def delete_async(
        self,
        table: Table,
        on_success: Callable[[], None] | None = None,
        on_error: Callable[[Exception], None] | None = None,
    ) -> None:
        """Asynchronously deletes the keys contained in the provided table from this keyed input table. If this
        method is
        called on an append-only input table, an error will be raised. This method returns immediately without
        waiting for
        the operation to complete. If the operation succeeds, the optional on_success callback if provided
        will be called. If the operation fails, the optional on_error callback if provided will be called. If on_error
        is not provided, a default callback function will be called that simply prints out the received exception.

        Note, multiple calls to this method on the same thread will be queued and processed in order. However, ordering
        is not guaranteed across threads.

        Args:
            table (Table): the table with the keys to delete
            on_success (Callable[[], None] | None): the success callback function, default is None
            on_error (Callable[[Exception], None] | None): the error callback function, default is None. When None, a default
                callback function will be provided that simply prints out the received exception. If the callback
                function itself raises an exception, the new exception will be logged in the Deephaven server log and
                will not be further processed by the server.

        Raises:
            DHError
        """
        try:
            if on_error:
                on_error_callback = _error_callback_wrapper(on_error)
            else:
                on_error_callback = _error_callback_wrapper(
                    _DEFAULT_INPUT_TABLE_ON_ERROR_CALLBACK
                )

            j_input_table_status_listener = (
                _JPythonInputTableStatusListenerAdapter.create(
                    on_success, on_error_callback
                )
            )
            self.j_input_table.deleteAsync(table.j_table, j_input_table_status_listener)
        except Exception as e:
            raise DHError(e, "async delete data in the InputTable failed.") from e

    @property
    def key_names(self) -> list[str]:
        """The names of the key columns of the InputTable."""
        return j_list_to_list(self.j_input_table.getKeyNames())

    @property
    def value_names(self) -> list[str]:
        """The names of the value columns. By default, any column not marked as a key column is a value column."""
        return j_list_to_list(self.j_input_table.getValueNames())


def input_table(
    col_defs: TableDefinitionLike | None = None,
    init_table: Table | None = None,
    key_cols: str | Sequence[str] | None = None,
) -> InputTable:
    """Creates an in-memory InputTable from either column definitions or an initial table. When key columns are
    provided, the InputTable will be keyed, otherwise it will be append-only.

    There are two types of in-memory InputTable - append-only and keyed.

    The append-only input table is not keyed, all rows are added to the end of the table, and deletions and edits are
    not permitted.

    The keyed input table has keys for each row and supports addition/deletion/modification of rows by the keys.

    Args:
        col_defs (TableDefinitionLike | None): the table definition
        init_table (Table | None): the initial table
        key_cols (str | Sequence[str] | None): the name(s) of the key column(s)

    Returns:
        an InputTable

    Raises:
        DHError
    """

    try:
        if col_defs is None and init_table is None:
            raise ValueError(
                "either column definitions or init table should be provided."
            )
        elif col_defs and init_table:
            raise ValueError("both column definitions and init table are provided.")

        if init_table:
            j_arg_1 = init_table.j_table
        else:
            j_arg_1 = TableDefinition(col_defs).j_table_definition

        key_cols = to_sequence(key_cols)
        if key_cols:
            j_table = _JKeyedArrayBackedInputTable.make(j_arg_1, key_cols)
        else:
            j_table = _JAppendOnlyArrayBackedInputTable.make(j_arg_1)
    except Exception as e:
        raise DHError(e, "failed to create an in-memory InputTable.") from e

    return InputTable(j_table)


def ring_table(parent: Table, capacity: int, initialize: bool = True) -> Table:
    """Creates a ring table that retains the latest 'capacity' number of rows from the parent table.
    Latest rows are determined solely by the new rows added to the parent table, deleted rows are ignored,
    and updated rows are not expected and will raise an exception.

    Ring table is mostly used with blink tables which do not retain their own data for more than an update cycle.

    Args:
        parent (Table): the parent table
        capacity (int): the capacity of the ring table
        initialize (bool): whether to initialize the ring table with a snapshot of the parent table, default is True

    Returns:
        a Table

    Raises:
        DHError
    """
    try:
        return Table(j_table=_JRingTableTools.of(parent.j_table, capacity, initialize))
    except Exception as e:
        raise DHError(e, "failed to create a ring table.") from e


def function_generated_table(
    table_generator: Callable[..., Table | None],
    source_tables: Table | Sequence[Table] | None = None,
    refresh_interval_ms: int | None = None,
    exec_ctx: ExecutionContext | None = None,
    args: tuple = (),
    kwargs: dict | None = None,
    copy_data: bool = True,
    blink_table: bool = False,
    table_definition: TableDefinitionLike | None = None,
) -> Table:
    """Creates an abstract table that is generated by running the table_generator() function. The function will first be
    run to generate the table when this method is called, then subsequently either (a) whenever one of the
    'source_tables' ticks or (b) after refresh_interval_ms have elapsed. At most one of 'refresh_interval_ms' or
    'source_tables' may be set. When neither is set there is no refresh trigger: the 'table_generator' runs exactly
    once, and the result is a static table.

    Function-generated tables can be used to produce dynamic tables from sources outside Deephaven. For example,
    function-generated tables can create tables that are produced by arbitrary Python logic (including using Pandas or
    numpy). They can also be used to retrieve data from external sources (such as files or websites).

    Every generated table must have the same column names and types as the result's definition (column order may
    differ), or an exception is raised.

    Every refresh in which 'table_generator' produces a table replaces the result in full: the update removes all
    previous rows and adds all newly generated rows, with no modifications or shifts, even when the generated data is
    identical to the previous cycle's. A refresh in which 'table_generator' returns None retains the previous result
    with no update (or clears a blink result). The 'copy_data' and 'blink_table' arguments refine this behavior
    independently of one another.

    Note that the 'table_generator' may access data in the 'source_tables' but should not perform further table
    operations on them without careful handling. Table operations may be memoized, and it is possible that a table
    operation will return a table created by a previous invocation of the same operation. Since that result will not
    have been included in the 'source_tables', it's not automatically treated as a dependency for purposes of
    determining when it's safe to invoke 'table_generator', allowing races to exist between accessing the operation
    result and that result's own update processing. It's best to include all dependencies directly in 'source_tables',
    or only compute on-demand inputs under a LivenessScope.

    Args:
        table_generator (Callable[..., Table | None]): The table generator function. This function must return a Table, or None
            to decline producing a new table, in which case the previous cycle's result is retained (or, for a blink
            table, cleared). If the very first invocation returns None, 'table_definition' must be provided so the
            result's columns are known.
        source_tables (Table | Sequence[Table] | None): Source tables used by the 'table_generator' function. The
            'table_generator' is rerun when any of these tables tick.
        refresh_interval_ms (int | None): Interval (in milliseconds) at which the 'table_generator' function is
            rerun. The interval is checked once per update cycle, so the 'table_generator' runs on the first cycle
            after the interval elapses, and never more than once per cycle. A non-positive interval is treated the same
            as no trigger at all, producing a static result. An interval greater than 2,147,483,647 ms (about 24.8 days)
            raises an error.
        exec_ctx (ExecutionContext | None): A custom execution context. If 'None', the current
            execution context is used.
        args (tuple): Optional tuple of positional arguments to pass to table_generator. Defaults to ()
        kwargs (dict | None): Optional dictionary of keyword arguments to pass to table_generator. Defaults to None,
            meaning no keyword arguments are passed
        copy_data (bool): When True (the default), the generated data is copied into the result's own column sources
            and the result uses a flat, contiguous row set. When False, the result delegates directly to the generated
            table's column sources, avoiding the copy and adopting the generated table's row set as-is: the added rows
            of each update are the generated table's row set, and the removed rows are the previous cycle's row set. In
            that case a refreshing generated table must expose immutable column sources; a generated table that changes
            values in place is rejected. Defaults to True.
        blink_table (bool): When True, the result is presented as a blink table, retaining only the rows generated
            during the current cycle. Each update is still a full replacement; the blink attribute changes how
            downstream operations interpret it and is independent of 'copy_data'. Rows generated in one update cycle
            are removed on the next cycle whether or not 'table_generator' runs again. On a cycle where
            'table_generator' returns None, the blink result is cleared. Requires a refresh trigger
            ('refresh_interval_ms' or 'source_tables'). Defaults to False.
        table_definition (TableDefinitionLike | None): When provided, it is authoritative: it defines the result's
            columns and their order, and every table the 'table_generator' produces must be compatible with it. Defaults
            to None, in which case the generated table's definition is used.

    Returns:
        a new table

    Raises:
        DHError
    """
    if refresh_interval_ms is not None and source_tables is not None:
        raise DHError(
            "At most one of refresh_interval_ms and source_tables may be provided."
        )

    # If no execution context is provided, assume we want to use the current one.
    if exec_ctx is None:
        exec_ctx = execution_context.get_exec_ctx()

    def table_generator_function():
        with exec_ctx:
            result = table_generator(*args, **(kwargs if kwargs is not None else {}))

        # A None result means "no new table"; the previously produced result is retained for the next cycle.
        if result is None:
            return _JOptional.empty()

        if isinstance(result, Table) is False:
            raise DHError("table_generator did not return a Table")

        return _JOptional.of(result.j_table)

    # Treat the table_generator_function as a Java lambda (i.e., wrap it in a Java Supplier<Optional<Table>>):
    table_generator_j_function = j_lambda(table_generator_function, _JSupplier)

    if isinstance(source_tables, Table):
        source_tables = [source_tables]

    try:
        builder = _JFunctionGeneratedTableSpec.builder()
        builder.retainingLastTableSupplier(table_generator_j_function)
        builder.copyData(copy_data)
        builder.blinkTable(blink_table)
        if table_definition is not None:
            builder.tableDefinition(
                TableDefinition(table_definition).j_table_definition
            )
        if source_tables is not None:
            builder.addDependencies([tbl.j_table for tbl in source_tables])
        elif refresh_interval_ms is not None and refresh_interval_ms > 0:
            builder.refreshInterval(_JDuration.ofMillis(refresh_interval_ms))
        spec = builder.build()

        if source_tables is not None:
            # Create the function-generated table under a lock covering the source tables:
            with auto_locking_ctx(*source_tables):
                j_function_generated_table = _JFunctionGeneratedTableFactory.create(
                    spec
                )
        else:
            j_function_generated_table = _JFunctionGeneratedTableFactory.create(spec)

        return Table(j_function_generated_table)
    except Exception as e:
        raise DHError(e, "failed to create a function-generated table.") from e
