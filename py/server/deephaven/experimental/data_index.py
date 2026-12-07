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

    Operations such as where use only data indexes whose backing tables already exist, and do not create them. When
    create_if_absent is True, the returned DataIndex's backing table is created before it is returned, unless the
    DataIndex is one that the table's source provides (such as the index of an indexed Parquet column), which creates
    its backing table when an operation first needs it. When create_if_absent is False, the backing table may not have
    been created; accessing the DataIndex's table property creates it. A DataIndex returned with create_if_absent True
    remains available to other operations whether or not a reference to it is kept. On a refreshing table, it remains
    available, with its backing table kept up to date, for as long as the DataIndex is live; create it within a
    liveness scope to control how long it is maintained. On a static table, it remains available for as long as the
    table does, unless remove_data_index removes it.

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
    """Removes the DataIndex for the given key columns from the provided table, if it has one. Operations no longer
    find the removed DataIndex, and data_index creates a new one. Operations that already use the removed DataIndex
    continue to use it. On a static table, the removed DataIndex is reclaimed once nothing else references it. On a
    refreshing table, it remains live, with its backing table kept up to date, until the liveness scopes that manage it
    release it.

    A DataIndex that the table's source provides (such as the index of an indexed Parquet column) cannot be removed.

    Args:
        table (Table): the table whose DataIndex to remove
        key_cols (Sequence[str]): the names of the key columns indexed

    Returns:
        bool: True if the table had a DataIndex for the key columns, False otherwise

    Raises:
        DHError
    """
    try:
        return _JDataIndexer.removeDataIndex(table.j_table, key_cols)
    except Exception as e:
        raise DHError(e, "failed to remove DataIndex.") from e
