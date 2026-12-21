#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

"""This module supports reading an external Parquet files into Deephaven tables and writing Deephaven tables out as
Parquet files."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from enum import Enum

import jpy

from deephaven import DHError
from deephaven._wrapper import JObjectWrapper
from deephaven.experimental import s3
from deephaven.jcompat import j_array_list
from deephaven.table import (
    PartitionedTable,
    Table,
    TableDefinition,
    TableDefinitionLike,
)

_JParquetTools = jpy.get_type("io.deephaven.parquet.table.ParquetTools")
_JCompressionCodecName = jpy.get_type(
    "org.apache.parquet.hadoop.metadata.CompressionCodecName"
)
_JParquetInstructions = jpy.get_type("io.deephaven.parquet.table.ParquetInstructions")
_JParquetFileLayout = jpy.get_type(
    "io.deephaven.parquet.table.ParquetInstructions$ParquetFileLayout"
)
_JTableDefinition = jpy.get_type("io.deephaven.engine.table.TableDefinition")
_JRowGroupInfo = jpy.get_type("io.deephaven.parquet.table.metadata.RowGroupInfo")
_JUnsignedLongTarget = jpy.get_type(
    "io.deephaven.parquet.table.ParquetInstructions$UnsignedLongTarget"
)


class UnsignedLongTarget(Enum):
    """The Deephaven type to read a parquet UINT_64 column as; such values have no Java primitive."""

    BIG_INTEGER = _JUnsignedLongTarget.BIG_INTEGER
    """ Read as a Java BigInteger, representing every value exactly. The default. """

    BIG_DECIMAL = _JUnsignedLongTarget.BIG_DECIMAL
    """ Read as a Java BigDecimal with a scale of zero, representing every value exactly. """

    LONG = _JUnsignedLongTarget.LONG
    """ Read as a Java long; values exceeding 2**63 - 1 raise an error when the page containing them is read. """

    SIGNED_LONG = _JUnsignedLongTarget.SIGNED_LONG
    """ Read as a Java long, reinterpreting the bits as signed, so values exceeding 2**63 - 1 read as negative. Note that
    2**63 reads as Deephaven's null long, indistinguishable from an actual null. """


@dataclass
class ColumnInstruction:
    """This class specifies the instructions for reading/writing a Parquet column."""

    column_name: str | None = None
    """ The Deephaven column name. Required when reading and writing. """
    parquet_column_name: str | None = None
    """ The corresponding column name in the Parquet file. Required when reading and writing. """
    codec_name: str | None = None
    """ The fully qualified name of an ObjectCodec class that serializes this column's values to and from bytes, for
    types with no language-agnostic Parquet representation. This is not the compression codec, which is set per file
    with the compression_codec_name argument. """
    codec_args: str | None = None
    """ An implementation-specific argument string passed to codec_name. """
    use_dictionary: bool = False
    """ Whether the writer should use dictionary-based encoding for this column; applies only to String columns and
    String array or vector columns. """
    unsigned_long_target: UnsignedLongTarget | None = None
    """ Applies only to reads, and only to columns with a UINT_64 logical type; it is ignored when writing, since
    Deephaven never writes UINT_64. """


class ParquetFileLayout(Enum):
    """The parquet file layout."""

    SINGLE_FILE = 1
    """ A single parquet file. """

    FLAT_PARTITIONED = 2
    """ A single directory of parquet files. """

    KV_PARTITIONED = 3
    """ A hierarchically partitioned directory layout of parquet files. Directory names are of the format "key=value" 
     with keys derived from the partitioning columns. """

    METADATA_PARTITIONED = 4
    """
    Layout can be used to describe:
        - A directory containing a METADATA_FILE_NAME parquet file and an optional COMMON_METADATA_FILE_NAME parquet file
        - A single parquet METADATA_FILE_NAME file
        - A single parquet COMMON_METADATA_FILE_NAME file
    """


class RowGroupInfo(JObjectWrapper):
    """This class specifies desired RowGroup behavior"""

    j_object_type = _JRowGroupInfo

    @property
    def j_object(self) -> jpy.JType:
        return self.j_row_group_info

    def __init__(self, j_row_group_info: jpy.JType):
        self.j_row_group_info = j_row_group_info

    @classmethod
    def single_group(cls) -> RowGroupInfo:
        """All data is within a single RowGroup. This is the default RowGroupInfo implementation."""
        return cls(_JRowGroupInfo.singleGroup())

    @classmethod
    def max_groups(cls, num_row_groups: int) -> RowGroupInfo:
        """
        Split evenly into a pre-defined number of RowGroups, each of which contains the same number of rows as
        each other. If the input table size is not evenly divisible by the number of RowGroups requested, then a
        number of RowGroups will contain 1 fewer row than the others.

        Args:
            num_row_groups (int): The number of RowGroups to write

        Returns:
            RowGroupInfo: The RowGroupInfo object
        """
        return cls(_JRowGroupInfo.maxGroups(num_row_groups))

    @classmethod
    def max_rows(cls, max_rows: int) -> RowGroupInfo:
        """
        Splits into a number of RowGroups, each of which has no more than the requested number of rows.

        Args:
            max_rows (int): The maximum number of rows in each RowGroup

        Returns:
            RowGroupInfo: The RowGroupInfo object
        """
        return cls(_JRowGroupInfo.maxRows(max_rows))

    @classmethod
    def by_groups(cls, groups: list[str], max_rows: int | None = None) -> RowGroupInfo:
        """
        Splits each unique group into a RowGroup. If the table does not have all values for the group(s)
        contiguously, then an error will be raised. If max_rows is set and a given RowGroup yields a row count greater
        than the requested number of rows, then it will be split further using `max_rows(...)`

        Args:
            groups (list[str]): Grouping column name(s)
            max_rows (int | None): The maximum number of rows in each RowGroup

        Returns:
            RowGroupInfo: The RowGroupInfo object
        """
        if max_rows is not None:
            return cls(_JRowGroupInfo.byGroups(max_rows, _j_string_array(groups)))
        else:
            return cls(_JRowGroupInfo.byGroups(_j_string_array(groups)))


def _build_parquet_instructions(
    col_instructions: list[ColumnInstruction] | None = None,
    compression_codec_name: str | None = None,
    max_dictionary_keys: int | None = None,
    max_dictionary_size: int | None = None,
    is_legacy_parquet: bool = False,
    target_page_size: int | None = None,
    is_refreshing: bool = False,
    force_build: bool = False,
    generate_metadata_files: bool | None = None,
    base_name: str | None = None,
    file_layout: ParquetFileLayout | None = None,
    table_definition: TableDefinitionLike | None = None,
    index_columns: Sequence[Sequence[str]] | None = None,
    row_group_info: RowGroupInfo | None = None,
    special_instructions: s3.S3Instructions | None = None,
):
    if not any(
        [
            force_build,
            col_instructions,
            compression_codec_name,
            max_dictionary_keys is not None,
            max_dictionary_size is not None,
            is_legacy_parquet,
            target_page_size is not None,
            is_refreshing,
            generate_metadata_files is not None,
            base_name is not None,
            file_layout is not None,
            table_definition is not None,
            index_columns is not None,
            row_group_info is not None,
            special_instructions is not None,
        ]
    ):
        return _JParquetInstructions.EMPTY

    builder = _JParquetInstructions.builder()
    if col_instructions is not None:
        for ci in col_instructions:
            # both `ci.column_name` and `ci.parquet_column_name` are required or we will
            # NPE in the call to `builder.addColumnNameMapping(...)` below
            if ci.column_name is None or ci.parquet_column_name is None:
                raise ValueError(
                    "ColumnInstruction requires both column_name and parquet_column_name."
                )

            builder.addColumnNameMapping(ci.parquet_column_name, ci.column_name)
            if ci.codec_name:
                builder.addColumnCodec(ci.column_name, ci.codec_name, ci.codec_args)
            builder.useDictionary(ci.column_name, ci.use_dictionary)
            if ci.unsigned_long_target is not None:
                builder.setUnsignedLongTarget(
                    ci.column_name, ci.unsigned_long_target.value
                )

    if compression_codec_name:
        builder.setCompressionCodecName(compression_codec_name)

    if max_dictionary_keys is not None:
        builder.setMaximumDictionaryKeys(max_dictionary_keys)

    if max_dictionary_size is not None:
        builder.setMaximumDictionarySize(max_dictionary_size)

    if is_legacy_parquet:
        builder.setIsLegacyParquet(is_legacy_parquet)

    if target_page_size is not None:
        builder.setTargetPageSize(target_page_size)

    if is_refreshing:
        builder.setIsRefreshing(is_refreshing)

    if generate_metadata_files:
        builder.setGenerateMetadataFiles(generate_metadata_files)

    if base_name:
        builder.setBaseNameForPartitionedParquetData(base_name)

    if file_layout is not None:
        builder.setFileLayout(_j_file_layout(file_layout))

    if table_definition is not None:
        builder.setTableDefinition(TableDefinition(table_definition).j_table_definition)

    if index_columns is not None:
        builder.addAllIndexColumns(_j_list_of_list_of_string(index_columns))

    if row_group_info:
        builder.setRowGroupInfo(row_group_info.j_object)

    if special_instructions is not None:
        builder.setSpecialInstructions(special_instructions.j_object)

    return builder.build()


def _j_file_layout(file_layout: ParquetFileLayout | None) -> jpy.JType | None:
    if file_layout is None:
        return None
    if file_layout == ParquetFileLayout.SINGLE_FILE:
        return _JParquetFileLayout.SINGLE_FILE
    if file_layout == ParquetFileLayout.FLAT_PARTITIONED:
        return _JParquetFileLayout.FLAT_PARTITIONED
    if file_layout == ParquetFileLayout.KV_PARTITIONED:
        return _JParquetFileLayout.KV_PARTITIONED
    if file_layout == ParquetFileLayout.METADATA_PARTITIONED:
        return _JParquetFileLayout.METADATA_PARTITIONED
    raise DHError(f"Invalid parquet file_layout '{file_layout}'")


def read(
    path: str,
    col_instructions: list[ColumnInstruction] | None = None,
    is_legacy_parquet: bool = False,
    is_refreshing: bool = False,
    file_layout: ParquetFileLayout | None = None,
    table_definition: TableDefinitionLike | None = None,
    special_instructions: s3.S3Instructions | None = None,
) -> Table:
    """Reads in a table from a single parquet, metadata file, or directory with recognized layout.

    Args:
        path (str): the file or directory to examine
        col_instructions (list[ColumnInstruction] | None): instructions for customizations while reading particular
            columns, default is None, which means no specialization for any column.
        is_legacy_parquet (bool): if the parquet data is legacy
        is_refreshing (bool): if the parquet data represents a refreshing source
        file_layout (ParquetFileLayout | None): the parquet file layout, by default None. When None, the layout is
            inferred.
        table_definition (TableDefinitionLike | None): the table definition, by default None. When None,
            the definition is inferred from the parquet file(s). Setting a definition guarantees the returned table will
            have that definition. This is useful for bootstrapping purposes when the initially partitioned directory is
            empty and is_refreshing=True. It is also useful for specifying a subset of the parquet definition.
        special_instructions (s3.S3Instructions | None): Special instructions for reading parquet files, useful when
            reading files from a non-local file system, like S3. By default, None.

    Returns:
        a table

    Raises:
        DHError
    """

    try:
        read_instructions = _build_parquet_instructions(
            col_instructions=col_instructions,
            is_legacy_parquet=is_legacy_parquet,
            is_refreshing=is_refreshing,
            force_build=True,
            special_instructions=special_instructions,
            file_layout=file_layout,
            table_definition=table_definition,
        )
        return Table(_JParquetTools.readTable(path, read_instructions))
    except Exception as e:
        raise DHError(e, "failed to read parquet data.") from e


def _j_string_array(str_seq: Sequence[str]) -> jpy.JType:
    return jpy.array("java.lang.String", str_seq)


def _j_list_of_list_of_string(str_seq_seq: Sequence[Sequence[str]]) -> jpy.JType:
    return j_array_list([j_array_list(str_seq) for str_seq in str_seq_seq])


def delete(path: str) -> None:
    """Deletes a Parquet table on disk.

    Args:
        path (str): path to delete

    Raises:
        DHError
    """
    try:
        _JParquetTools.deleteTable(path)
    except Exception as e:
        raise DHError(e, f"failed to delete a parquet table: {path} on disk.") from e


def write(
    table: Table,
    path: str,
    table_definition: TableDefinitionLike | None = None,
    col_instructions: list[ColumnInstruction] | None = None,
    compression_codec_name: str | None = None,
    max_dictionary_keys: int | None = None,
    max_dictionary_size: int | None = None,
    target_page_size: int | None = None,
    generate_metadata_files: bool | None = None,
    index_columns: Sequence[Sequence[str]] | None = None,
    row_group_info: RowGroupInfo | None = None,
    special_instructions: s3.S3Instructions | None = None,
) -> None:
    """Write a table to a Parquet file.

    Args:
        table (Table): the source table
        path (str): the destination file path or URI; the file name must end in a ".parquet" extension. If the path
            includes any non-existing directories, they are created. If there is an error, any intermediate directories
            previously created are removed; note this makes this method unsafe for concurrent use
        table_definition (TableDefinitionLike | None): the table definition to use for writing,
            instead of the definitions implied by the table. Default is None, which means use the column definitions
            implied by the table. This definition can be used to skip some columns or add additional columns with
            null values.
        col_instructions (list[ColumnInstruction] | None): instructions for customizations while writing particular
            columns, default is None, which means no specialization for any column
        compression_codec_name (str | None): the compression codec to use. Allowed values include "UNCOMPRESSED",
            "SNAPPY", "GZIP", "LZO", "LZ4", "LZ4_RAW", "ZSTD", etc. If not specified, defaults to "SNAPPY".
        max_dictionary_keys (int | None): the maximum number of unique keys the writer should add to a dictionary page
            before switching to non-dictionary encoding; applies only to String columns and String array or vector
            columns, and is ignored for a column whose ColumnInstruction sets use_dictionary=True; defaults to 2^20
            (1,048,576)
        max_dictionary_size (int | None): the maximum number of bytes the writer should add to the dictionary before
            switching to non-dictionary encoding; applies only to String columns and String array or vector columns,
            and is ignored for a column whose ColumnInstruction sets use_dictionary=True; defaults to 2^20 (1,048,576)
        target_page_size (int | None): the target page size in bytes, if not specified, defaults to 2^16 bytes (64 KiB)
        generate_metadata_files (bool | None): whether to generate parquet _metadata and _common_metadata files,
            defaults to False. Generating these files can help speed up reading of partitioned parquet data because these
            files contain metadata (including schema) about the entire dataset, which can be used to skip reading some
            files.
        index_columns (Sequence[Sequence[str]] | None): sequence of sequence containing the column names for indexes
            to persist. The write operation will store the index info for the provided columns as sidecar tables. For
            example, if the input is [["Col1"], ["Col1", "Col2"]], the write operation will store the index info for
            ["Col1"] and for ["Col1", "Col2"]. By default, data indexes to write are determined by those present on the
            source table. This argument can be used to narrow the set of indexes to write, or to be explicit about the
            expected set of indexes present on all sources. Indexes that are specified but missing will be computed on
            demand. An empty sequence writes no indexes.
        row_group_info (RowGroupInfo | None): requested RowGroup instructions, as returned by a call against RowGroupInfo
        special_instructions (s3.S3Instructions | None): Special instructions for writing parquet files, useful when
            writing files to a non-local file system, like S3. By default, None.
    Raises:
        DHError
    """
    try:
        write_instructions = _build_parquet_instructions(
            col_instructions=col_instructions,
            compression_codec_name=compression_codec_name,
            max_dictionary_keys=max_dictionary_keys,
            max_dictionary_size=max_dictionary_size,
            target_page_size=target_page_size,
            generate_metadata_files=generate_metadata_files,
            table_definition=table_definition,
            index_columns=index_columns,
            row_group_info=row_group_info,
            special_instructions=special_instructions,
        )
        _JParquetTools.writeTable(table.j_table, path, write_instructions)
    except Exception as e:
        raise DHError(e, "failed to write to parquet data.") from e


def write_partitioned(
    table: Table | PartitionedTable,
    destination_dir: str,
    table_definition: TableDefinitionLike | None = None,
    col_instructions: list[ColumnInstruction] | None = None,
    compression_codec_name: str | None = None,
    max_dictionary_keys: int | None = None,
    max_dictionary_size: int | None = None,
    target_page_size: int | None = None,
    base_name: str | None = None,
    generate_metadata_files: bool | None = None,
    index_columns: Sequence[Sequence[str]] | None = None,
    row_group_info: RowGroupInfo | None = None,
    special_instructions: s3.S3Instructions | None = None,
) -> None:
    """Write table to disk in parquet format with the partitioning columns written as "key=value" format in a nested
    directory structure. For example, for a partitioned column "date", we will have a directory structure like
    "date=2021-01-01/<base_name>.parquet", "date=2021-01-02/<base_name>.parquet", etc. where "2021-01-01" and
    "2021-01-02" are the partition values and "<base_name>" is passed as an optional parameter. All the necessary
    subdirectories are created if they do not exist.

    If the table has no rows, or the partitioned table has no constituents, nothing is written. Reading the destination
    back may then require a table definition.

    Args:
        table (Table | PartitionedTable): the source table or partitioned table
        destination_dir (str): The path or URI to the destination root directory in which the partitioned parquet data
            will be stored in a nested directory structure format. Non-existing directories in the provided path will be
            created.
        table_definition (TableDefinitionLike | None): the table definition to use for writing,
            instead of the definitions implied by the table. Default is None, which means use the column definitions
            implied by the table. This definition can be used to skip some columns or add additional columns with
            null values.
        col_instructions (list[ColumnInstruction] | None): instructions for customizations while writing particular
            columns, default is None, which means no specialization for any column
        compression_codec_name (str | None): the compression codec to use. Allowed values include "UNCOMPRESSED",
            "SNAPPY", "GZIP", "LZO", "LZ4", "LZ4_RAW", "ZSTD", etc. If not specified, defaults to "SNAPPY".
        max_dictionary_keys (int | None): the maximum number of unique keys the writer should add to a dictionary page
            before switching to non-dictionary encoding; applies only to String columns and String array or vector
            columns, and is ignored for a column whose ColumnInstruction sets use_dictionary=True; defaults to 2^20
            (1,048,576)
        max_dictionary_size (int | None): the maximum number of bytes the writer should add to the dictionary before
            switching to non-dictionary encoding; applies only to String columns and String array or vector columns,
            and is ignored for a column whose ColumnInstruction sets use_dictionary=True; defaults to 2^20 (1,048,576)
        target_page_size (int | None): the target page size in bytes, if not specified, defaults to 2^16 bytes (64 KiB)
        base_name (str | None): The base name for the individual partitioned tables, if not specified, defaults to
            `{uuid}`, so files will have names of the format `<uuid>.parquet` where `uuid` is a randomly generated UUID.
            Users can provide the following tokens in the base_name:
            - The token `{uuid}` will be replaced with a random UUID. For example, a base name of
            "table-{uuid}" will result in files named like "table-8e8ab6b2-62f2-40d1-8191-1c5b70c5f330.parquet".
            - The token `{partitions}` will be replaced with an underscore-delimited, concatenated string of
            partition values. For example, for a base name of "{partitions}-table" and partitioning columns "PC1" and
            "PC2", the file name is generated by concatenating the partition values "PC1=pc1" and "PC2=pc2"
            with an underscore followed by "-table.parquet", like "PC1=pc1_PC2=pc2-table.parquet".
            - The token `{i}` will be replaced with an automatically incremented integer for files in a directory. For
            example, a base name of "table-{i}" will result in files named like "PC=partition1/table-0.parquet",
            "PC=partition1/table-1.parquet", etc.
        generate_metadata_files (bool | None): whether to generate parquet _metadata and _common_metadata files,
            defaults to False. Generating these files can help speed up reading of partitioned parquet data because these
            files contain metadata (including schema) about the entire dataset, which can be used to skip reading some
            files.
        index_columns (Sequence[Sequence[str]] | None): sequence of sequence containing the column names for indexes
            to persist. The write operation will store the index info for the provided columns as sidecar tables. For
            example, if the input is [["Col1"], ["Col1", "Col2"]], the write operation will store the index info for
            ["Col1"] and for ["Col1", "Col2"]. By default, when the source is a Table, data indexes to write are
            determined by those present on the source table; when the source is a PartitionedTable, no indexes are
            written. This argument can be used to narrow the set of indexes to write, or to be explicit about the
            expected set of indexes present on all sources. Indexes that are specified but missing will be computed on
            demand. An empty sequence writes no indexes.
        row_group_info (RowGroupInfo | None): requested RowGroup instructions, as returned by a call against RowGroupInfo
        special_instructions (s3.S3Instructions | None): Special instructions for writing parquet files, useful when
            writing files to a non-local file system, like S3. By default, None.

    Raises:
        DHError
    """
    try:
        write_instructions = _build_parquet_instructions(
            col_instructions=col_instructions,
            compression_codec_name=compression_codec_name,
            max_dictionary_keys=max_dictionary_keys,
            max_dictionary_size=max_dictionary_size,
            target_page_size=target_page_size,
            generate_metadata_files=generate_metadata_files,
            base_name=base_name,
            table_definition=table_definition,
            index_columns=index_columns,
            row_group_info=row_group_info,
            special_instructions=special_instructions,
        )
        _JParquetTools.writeKeyValuePartitionedTable(
            table.j_object, destination_dir, write_instructions
        )
    except Exception as e:
        raise DHError(e, "failed to write to parquet data.") from e


def batch_write(
    tables: list[Table],
    paths: list[str],
    table_definition: TableDefinitionLike | None = None,
    col_instructions: list[ColumnInstruction] | None = None,
    compression_codec_name: str | None = None,
    max_dictionary_keys: int | None = None,
    max_dictionary_size: int | None = None,
    target_page_size: int | None = None,
    generate_metadata_files: bool | None = None,
    index_columns: Sequence[Sequence[str]] | None = None,
    row_group_info: RowGroupInfo | None = None,
    special_instructions: s3.S3Instructions | None = None,
):
    """Writes tables to disk in parquet format to a supplied set of paths.

    Note that either all the tables are written out successfully or none is.

    Args:
        tables (list[Table]): the source tables
        paths (list[str]): the destination paths or URIs; each file name must end in a ".parquet" extension. Any
            non-existing directories in the paths provided are created. If there is an error, any intermediate
            directories previously created are removed; note this makes this method unsafe for concurrent use
        table_definition (TableDefinitionLike | None): the table definition to use for writing.
            This definition can be used to skip some columns or add additional columns with null values. Default is
            None, which means if all tables have the same definition, use the common table definition implied by the
            tables. Otherwise, this parameter must be specified.
        col_instructions (list[ColumnInstruction] | None): instructions for customizations while writing
        compression_codec_name (str | None): the compression codec to use. Allowed values include "UNCOMPRESSED",
            "SNAPPY", "GZIP", "LZO", "LZ4", "LZ4_RAW", "ZSTD", etc. If not specified, defaults to "SNAPPY".
        max_dictionary_keys (int | None): the maximum number of unique keys the writer should add to a dictionary page
            before switching to non-dictionary encoding; applies only to String columns and String array or vector
            columns, and is ignored for a column whose ColumnInstruction sets use_dictionary=True; defaults to 2^20
            (1,048,576)
        max_dictionary_size (int | None): the maximum number of bytes the writer should add to the dictionary before
            switching to non-dictionary encoding; applies only to String columns and String array or vector columns,
            and is ignored for a column whose ColumnInstruction sets use_dictionary=True; defaults to 2^20 (1,048,576)
        target_page_size (int | None): the target page size in bytes, if not specified, defaults to 2^16 bytes (64 KiB)
        generate_metadata_files (bool | None): whether to generate parquet _metadata and _common_metadata files,
            defaults to False. Generating these files can help speed up reading of partitioned parquet data because these
            files contain metadata (including schema) about the entire dataset, which can be used to skip reading some
            files.
        index_columns (Sequence[Sequence[str]] | None): sequence of sequence containing the column names for indexes
            to persist. The write operation will store the index info for the provided columns as sidecar tables. For
            example, if the input is [["Col1"], ["Col1", "Col2"]], the write operation will store the index info for
            ["Col1"] and for ["Col1", "Col2"]. By default, data indexes to write are determined by those present on the
            source table. This argument can be used to narrow the set of indexes to write, or to be explicit about the
            expected set of indexes present on all sources. Indexes that are specified but missing will be computed on
            demand. An empty sequence writes no indexes.
        row_group_info (RowGroupInfo | None): requested RowGroup instructions, as returned by a call against RowGroupInfo
        special_instructions (s3.S3Instructions | None): Special instructions for writing parquet files, useful when
            writing files to a non-local file system, like S3. By default, None.

    Raises:
        DHError
    """
    try:
        write_instructions = _build_parquet_instructions(
            col_instructions=col_instructions,
            compression_codec_name=compression_codec_name,
            max_dictionary_keys=max_dictionary_keys,
            max_dictionary_size=max_dictionary_size,
            target_page_size=target_page_size,
            generate_metadata_files=generate_metadata_files,
            table_definition=table_definition,
            index_columns=index_columns,
            row_group_info=row_group_info,
            special_instructions=special_instructions,
        )
        _JParquetTools.writeTables(
            [t.j_table for t in tables], _j_string_array(paths), write_instructions
        )
    except Exception as e:
        raise DHError(e, "write multiple tables to parquet data failed.") from e
