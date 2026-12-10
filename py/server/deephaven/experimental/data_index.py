#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#
"""This module provides the ability to create, check, and retrieve DataIndex objects from Deephaven tables."""

from collections.abc import Sequence

import jpy

from deephaven import DHError
from deephaven._wrapper import JObjectWrapper
from deephaven.jcompat import j_list_to_list
from deephaven.table import Table

_JDataIndexer = jpy.get_type("io.deephaven.engine.table.impl.indexer.DataIndexer")
_JDataIndex = jpy.get_type("io.deephaven.engine.table.DataIndex")


class DataIndex(JObjectWrapper):
    """A DataIndex is an index used to improve the speed of data access operations for a Deephaven table.  The index
    applies to one or more indexed (key) column(s) of a Deephaven table.

    Note that a DataIndex itself is backed by a table."""

    j_object_type = _JDataIndex

    def __init__(self, j_data_index: jpy.JType):
        self._j_data_index = j_data_index

    @property
    def j_object(self) -> jpy.JType:
        return self._j_data_index

    @property
    def keys(self) -> list[str]:
        """The names of the columns indexed by the DataIndex."""
        return j_list_to_list(self._j_data_index.keyColumnNames())

    @property
    def table(self) -> Table:
        """The backing table of the DataIndex. Accessing it creates the table if needed, after which operations such
        as where can use the DataIndex."""
        return Table(self._j_data_index.table())


def has_data_index(table: Table, key_cols: Sequence[str]) -> bool:
    """Checks if a table currently has a DataIndex for the given key columns.

    Args:
        table (Table): the table to check
        key_cols (Sequence[str]): the names of the key columns indexed

    Returns:
        bool: True if the table has a DataIndex, False otherwise
    """
    return _JDataIndexer.hasDataIndex(table.j_table, key_cols)


def _get_data_index(table: Table, key_cols: Sequence[str]) -> DataIndex | None:
    """Gets a DataIndex for the given key columns. Returns None if the DataIndex does not exist.

    Args:
        table (Table): the table to get the DataIndex from
        key_cols (Sequence[str]): the names of the key columns indexed

    Returns:
        a DataIndex or None
    """
    j_di = _JDataIndexer.getDataIndex(table.j_table, key_cols)
    return DataIndex(j_di) if j_di else None


def data_index(
    table: Table, key_cols: Sequence[str], create_if_absent: bool = True
) -> DataIndex | None:
    """Gets the DataIndex for the given key columns on the provided table. When the DataIndex already exists, returns it.
    When the DataIndex doesn't already exist, if create_if_absent is True, creates the DataIndex first then returns it;
    otherwise returns None.

    Operations such as where use a DataIndex only once its backing table exists. When create_if_absent is True, the
    backing table is created before the DataIndex is returned, so operations can use it right away. The exception is a
    DataIndex that the table's source provides, such as the index of an indexed Parquet column: its backing table is
    created when an operation first needs it. When create_if_absent is False, the returned DataIndex may not have a
    backing table yet; reading its table property creates one.

    When create_if_absent is True, the caller does not need to hold a reference to the returned DataIndex to keep it
    available to other operations: the DataIndex is kept for the table, and for every other table for which data_index
    returned it, until remove_data_index removes it for that table. On a refreshing table, the DataIndex and its
    backing table are kept up to date until the liveness scope that manages the DataIndex is released. To limit how
    long that is, create the DataIndex within a liveness scope. On a static table, the DataIndex is kept for as long as
    one of the tables for which it is kept is in use.

    Some derived tables, such as the results of update and view, share their parent's row set. Every table that shares
    the row set and has the DataIndex's key columns finds the DataIndex, whether or not it is kept for that table, for
    as long as it is kept for any of them.

    Args:
        table (Table): the table to index
        key_cols (Sequence[str]): the names of the key columns to index
        create_if_absent (bool): if True, create the DataIndex if it does not already exist, default is True

    Returns:
        a DataIndex or None

    Raises:
        DHError
    """
    try:
        if not create_if_absent:
            return _get_data_index(table, key_cols)
        return DataIndex(_JDataIndexer.getOrCreateDataIndex(table.j_table, key_cols))
    except Exception as e:
        raise DHError(e, "failed to create DataIndex.") from e


def remove_data_index(table: Table, key_cols: Sequence[str]) -> bool:
    """Stops keeping the DataIndex for the given key columns for the provided table, for which data_index returned it,
    and removes the DataIndex if it is no longer kept for any table.

    Some derived tables, such as the results of update and view, share their parent's row set. While the DataIndex is
    still kept for another table that shares the row set, it is not removed, and every such table that has the
    DataIndex's key columns, the provided table included, still finds it. Otherwise the DataIndex is removed: operations
    no longer find it, and data_index creates a new one. Operations that already use a removed DataIndex continue to use
    it. On a static table, a removed DataIndex is reclaimed once nothing else references it. On a refreshing table, it
    remains live, with its backing table kept up to date, while it is referenced, until the liveness scopes that manage
    it release it.

    A DataIndex that the table's source provides (such as the index of an indexed Parquet column) cannot be removed.

    Args:
        table (Table): the table for which to stop keeping the DataIndex
        key_cols (Sequence[str]): the names of the key columns indexed

    Returns:
        bool: True if the table had a DataIndex for the key columns that is no longer kept for it, either because it
            was kept for the table or because it was kept for no table and so was removed; False otherwise

    Raises:
        DHError
    """
    try:
        return _JDataIndexer.removeDataIndex(table.j_table, key_cols)
    except Exception as e:
        raise DHError(e, "failed to remove DataIndex.") from e
