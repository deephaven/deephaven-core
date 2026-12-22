#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

"""This package contains experimental Deephaven features. Their interfaces are not yet stable and are subject to
change."""

import jpy

from deephaven import DHError
from deephaven.table import Table
from deephaven.update_graph import auto_locking_ctx

_JWindowCheck = jpy.get_type("io.deephaven.engine.util.WindowCheck")


def time_window(table: Table, ts_col: str, window: int, bool_col: str) -> Table:
    """Creates a new table by applying a time window to the source table and adding a new Boolean column.

    The value of the new Boolean column is true when the timestamp column value is less than window nanoseconds
    before now, and false when it is window or more nanoseconds before now. A timestamp exactly window nanoseconds
    before now is outside the window.

    When the window is 0 or more, timestamps after now are inside the window. A window of 0 therefore marks the rows
    whose timestamps have not yet passed, such as unexpired options when ts_col holds the expiration time. A negative
    window marks only the rows whose timestamps are more than -window nanoseconds after now.

    If the timestamp column value is null, the Boolean column value is null as well. The result table ticks whenever
    the source table ticks, or modifies a row when it passes out of the window.

    Args:
        table (Table): the source table
        ts_col (str): the timestamp column name
        window (int): the size of the window in nanoseconds
        bool_col (str): the name of the new Boolean column.

    Returns:
        a new Table

    Raises:
        DHError
    """
    try:
        with auto_locking_ctx(table):
            return Table(
                j_table=_JWindowCheck.addTimeWindow(
                    table.j_table, ts_col, window, bool_col
                )
            )
    except Exception as e:
        raise DHError(e, "failed to create a time window table.") from e
