#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

"""This module provides Java compatibility support including convenience functions to create some widely used Java
data structures from corresponding Python ones in order to be able to call Java methods."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import (
    TYPE_CHECKING,
    Any,
    TypeVar,
    Union,
)
from warnings import warn

import jpy
import numpy as np
import pandas as pd
from pandas.core.dtypes.base import ExtensionDtype

from deephaven import DHError, dtypes
from deephaven._wrapper import JObjectWrapper, unwrap, wrap_j_object
from deephaven.column import ColumnDefinition
from deephaven.dtypes import (
    _PRIMITIVE_DTYPE_NULL_MAP,
    DType,
    bool_,
    byte,
    char,
    float32,
    float64,
    int32,
    int64,
    short,
)

if TYPE_CHECKING:
    from deephaven.table import TableDefinition

_NULL_BOOLEAN_AS_BYTE = jpy.get_type(
    "io.deephaven.util.BooleanUtils"
).NULL_BOOLEAN_AS_BYTE
_JPrimitiveArrayConversionUtility = jpy.get_type(
    "io.deephaven.integrations.common.PrimitiveArrayConversionUtility"
)
_JTableDefinition = jpy.get_type("io.deephaven.engine.table.TableDefinition")
_JLinkedHashMap = jpy.get_type("java.util.LinkedHashMap")
_JArrayList = jpy.get_type("java.util.ArrayList")

_DH_PANDAS_NULLABLE_TYPE_MAP: dict[DType, type[ExtensionDtype]] = {
    bool_: pd.BooleanDtype,
    byte: pd.Int8Dtype,
    short: pd.Int16Dtype,
    char: pd.UInt16Dtype,
    int32: pd.Int32Dtype,
    int64: pd.Int64Dtype,
    float32: pd.Float32Dtype,
    float64: pd.Float64Dtype,
}


def is_java_type(obj: Any) -> bool:
    """Returns True if the object is originated in Java."""
    return isinstance(obj, jpy.JType)


def j_array_list(values: Iterable | None = None) -> jpy.JType | None:
    """Creates a Java ArrayList instance from an iterable."""
    if values is None:
        return None
    # Read the input once. A generator can be read only once, so reading it again would leave the list empty.
    values = list(values)
    r = jpy.get_type("java.util.ArrayList")(len(values))
    for v in values:
        r.add(unwrap(v))
    return r


def j_hashmap(d: dict | None = None) -> jpy.JType | None:
    """Creates a Java HashMap from a dict."""
    if d is None:
        return None

    r = jpy.get_type("java.util.HashMap")(len(d))
    for k, v in d.items():
        k = unwrap(k)
        v = unwrap(v)
        r.put(k, v)
    return r


JsonValue = Union[  # noqa: UP007 - the string forward refs need Union
    None,
    bool,
    int,
    float,
    str,
    dict[Any, "JsonValue"],
    list["JsonValue"],
    tuple["JsonValue", ...],
]
"""A JSON-compatible Python value: a scalar, or a dict/list/tuple of them."""


def j_json_value(value: JsonValue) -> jpy.JType | None | bool | int | float | str:
    """Recursively converts a JSON-compatible Python value into Java objects.

    A dict is converted to a java.util.LinkedHashMap and a list or tuple is converted to a
    java.util.ArrayList, with their keys and values converted recursively. Any other value is
    unwrapped and left for jpy to convert.

    Nested containers must be converted explicitly; otherwise jpy passes them through as opaque
    org.jpy.PyObject values.
    """
    if isinstance(value, dict):
        r = _JLinkedHashMap(len(value))
        for k, v in value.items():
            r.put(j_json_value(k), j_json_value(v))
        return r
    if isinstance(value, (list, tuple)):
        r = _JArrayList(len(value))
        for v in value:
            r.add(j_json_value(v))
        return r
    return unwrap(value)


def j_hashset(s: set | Sequence | None = None) -> jpy.JType | None:
    """Creates a Java HashSet from a set."""
    if s is None:
        return None

    r = jpy.get_type("java.util.HashSet")(len(s))
    for v in s:
        r.add(unwrap(v))
    return r


def j_properties(d: dict | None = None) -> jpy.JType | None:
    """Creates a Java Properties from a dict."""
    if d is None:
        return None
    r = jpy.get_type("java.util.Properties")()
    for k, v in d.items():
        k = unwrap(k)
        v = unwrap(v)
        r.setProperty(k, v)
    return r


def j_map_to_dict(m: jpy.JType | None) -> dict[Any, Any]:
    """Converts a java map to a python dictionary."""
    if not m:
        return {}

    return {e.getKey(): wrap_j_object(e.getValue()) for e in m.entrySet().toArray()}


def j_list_to_list(jlist: jpy.JType | None) -> list[Any]:
    """Converts a java list to a python list."""
    if not jlist:
        return []

    return [wrap_j_object(jlist.get(i)) for i in range(jlist.size())]


def j_collection_to_list(jcollection: jpy.JType | None) -> list[Any]:
    """Converts a java Collection to a python list."""
    if not jcollection:
        return []

    res = []
    it = jcollection.iterator()
    while it.hasNext():
        res.append(wrap_j_object(it.next()))

    return res


T = TypeVar("T")
R = TypeVar("R")


def j_runnable(callable: Callable[[], None]) -> jpy.JType:
    """Constructs a Java 'Runnable' implementation from a Python callable that doesn't take any arguments and returns
    None.

    Args:
        callable (Callable[[], None]): a Python callable that doesn't take any arguments and returns None

    Returns:
        io.deephaven.integrations.python.PythonRunnable instance
    """
    return jpy.get_type("io.deephaven.integrations.python.PythonRunnable")(callable)


def j_function(func: Callable[[T], R], dtype: DType) -> jpy.JType:
    """Constructs a Java 'Function<PyObject, Object>' implementation from a Python callable or an object with an
    'apply' method that accepts a single argument.

    Args:
        func (Callable[[T], R]): a Python callable or an object with an 'apply' method that accepts a single argument
        dtype (DType): the return type of 'func'

    Returns:
        io.deephaven.integrations.python.PythonFunction instance
    """
    return jpy.get_type("io.deephaven.integrations.python.PythonFunction")(
        func, dtype.qst_type.clazz()
    )


def j_unary_operator(func: Callable[[T], T], dtype: DType) -> jpy.JType:
    """Constructs a Java 'Function<PyObject, Object>' implementation from a Python callable or an object with an
    'apply' method that accepts a single argument.

    Args:
        func (Callable[[T], T]): a Python callable or an object with an 'apply' method that accepts a single argument
        dtype (DType): the return type of 'func'

    Returns:
        io.deephaven.integrations.python.PythonFunction instance
    """
    return jpy.get_type(
        "io.deephaven.integrations.python.PythonFunction$PythonUnaryOperator"
    )(func, dtype.qst_type.clazz())


def j_binary_operator(func: Callable[[T, T], T], dtype: DType) -> jpy.JType:
    """Constructs a Java 'Function<PyObject, PyObject, Object>' implementation from a Python callable or an object with an
    'apply' method that accepts a single argument.

    Args:
        func (Callable[[T, T], T]): a Python callable or an object with an 'apply' method that accepts two arguments
        dtype (DType): the return type of 'func'

    Returns:
        io.deephaven.integrations.python.PythonFunction instance
    """
    return jpy.get_type(
        "io.deephaven.integrations.python.PythonBiFunction$PythonBinaryOperator"
    )(func, dtype.qst_type.clazz())


def j_lambda(
    func: Callable, lambda_jtype: jpy.JType, return_dtype: DType | None = None
):
    """Wraps a Python Callable as a Java "lambda" type.

    Java lambda types must contain a single abstract method.

    Args:
        func (Callable): Any Python Callable or object with an 'apply' method that accepts the same arguments
            (number and type) the target Java lambda type
        lambda_jtype (jpy.JType): The Java lambda interface to wrap the provided callable in
        return_dtype (DType | None): The expected return type if conversion should be applied.  None (the default) does not
            attempt to convert the return value and returns a Java Object.
    """
    coerce_to_type = return_dtype.qst_type.clazz() if return_dtype is not None else None
    return jpy.get_type("io.deephaven.integrations.python.JavaLambdaFactory").create(
        lambda_jtype.jclass, func, coerce_to_type
    )


def to_sequence(v: Any | None = None, wrapped: bool = False) -> Sequence[Any]:
    """A convenience function to create a sequence of wrapped or unwrapped object from either one or a sequence of
    input values to help JPY find the matching Java overloaded method to call.

    This also enables a function to provide parameters that can accept both singular and plural values of the same type
    for the convenience of the users, e.g. both x= "abc" and x = ["abc"] are valid arguments.

    Args:
        v (Any | None): the input value(s) to be converted to a sequence
        wrapped (bool): if True, the input value(s) will remain wrapped in a JPy object; otherwise, the input
            value(s) will be unwrapped. Defaults to False.

    Returns:
        Sequence[Any]: a sequence of wrapped or unwrapped objects
    """
    if v is None or isinstance(v, Sequence) and not v:
        return ()

    if isinstance(v, str):
        return (v,)

    if wrapped:
        if not isinstance(v, Sequence):
            return (v,)
        else:
            return tuple(v)

    if not isinstance(v, Sequence):
        return (unwrap(v),)
    else:
        return tuple(unwrap(o) for o in v)


def to_str_sequence(v: str | Sequence[str], what: str = "value") -> Sequence[str]:
    """Returns one value, or a sequence of values, as a sequence of strings. Unlike :func:`to_sequence`, a lone
    string is one value even when it is empty, so that an empty string reaches the Java method as a value for it to
    reject rather than as an empty sequence, and every element must be a string.

    Args:
        v (str | Sequence[str]): one string, or a sequence of strings
        what (str): what each value is, for the error message. Defaults to "value"

    Returns:
        Sequence[str]: the values

    Raises:
        TypeError: if an element is not a string
    """
    values = (v,) if isinstance(v, str) else to_sequence(v)
    for value in values:
        if not isinstance(value, str):
            raise TypeError(f"expected a {what}, not {type(value).__name__}: {value!r}")
    return values


def _j_array_to_sequence(j_array: jpy.JType) -> Sequence[Any]:
    """Converts a Java array to a Python sequence of wrapped objects.

    Args:
        j_array (jpy.JType): the Java array to convert

    Returns:
        Sequence[Any]: a sequence of wrapped objects or an empty tuple if the input is None

    Raises:
        DHError
    """
    if j_array is None:
        return ()

    return tuple(wrap_j_object(j_array[i]) for i in range(len(j_array)))


_NULL_IN_NUMPY_ARRAY_MSG = (
    "the {} data has a null, which a NumPy {} array can't hold. Filter out the nulls first, or read the data in a "
    "way that keeps nulls, such as to_pandas, iter_dict or iter_tuple."
)


def _j_array_to_numpy_array(dtype: DType, j_array: jpy.JType) -> np.ndarray:
    """Produces a numpy array from the DType and given Java array.

    Args:
        dtype (DType): The dtype of the Java array
        j_array (jpy.JType): The Java array to convert

    Returns:
        np.ndarray: The numpy array or None if the Java array is None

    Raises:
        DHError: if a Boolean or String array holds a null
    """

    if dtype.is_primitive:
        np_array = np.frombuffer(j_array, dtype.np_type)
    elif dtype == dtypes.Instant:
        longs = _JPrimitiveArrayConversionUtility.translateArrayInstantToLong(j_array)
        np_long_array = np.frombuffer(longs, np.int64)
        np_array = np_long_array.view(np.dtype(dtype.np_type))
    elif dtype == dtypes.bool_:
        bytes_ = _JPrimitiveArrayConversionUtility.translateArrayBooleanToByte(j_array)
        # A NumPy bool array can't hold a null. Without this check a null reads as True, because its byte isn't 0.
        if (np.frombuffer(bytes_, np.int8) == _NULL_BOOLEAN_AS_BYTE).any():
            raise DHError(message=_NULL_IN_NUMPY_ARRAY_MSG.format("Boolean", "bool"))
        np_array = np.frombuffer(bytes_, dtype.np_type)
    elif dtype == dtypes.string:
        # jpy turns a null String into None. Without this check it reads as the string 'None'.
        np_obj_array = np.array(j_array, np.object_)
        if np.equal(np_obj_array, None).any():  # type: ignore[call-overload]
            raise DHError(message=_NULL_IN_NUMPY_ARRAY_MSG.format("String", "str"))
        np_array = np_obj_array.astype(dtypes.string.np_type)
    elif dtype.np_type is not np.object_:
        try:
            np_array = np.frombuffer(j_array, dtype.np_type)
        except Exception:
            np_array = np.array(j_array, np.object_)
    else:
        np_array = np.array(j_array, np.object_)

    return np_array


def dh_null_to_nan(np_array: np.ndarray, type_promotion: bool = False) -> np.ndarray:
    """Converts Deephaven primitive null values in the given numpy array to np.nan. No conversion is performed on
    non-primitive types.

    The input numpy array is not modified. For primitive types, the result is a new array. An array of a non-primitive
    type is returned as is.

    Args:
        np_array (np.ndarray): The numpy array to convert
        type_promotion (bool): When False, integer, boolean, or character arrays will cause an exception to be raised.
            When True, integer, boolean, or character arrays are converted to new np.float64 arrays and Deephaven null
            values in them are converted to np.nan. Numpy arrays of float or double types are not affected by this flag
            and Deephaven nulls in them are always converted to np.nan in a copy of the array. Defaults to False.

    Returns:
        np.ndarray: The numpy array with Deephaven nulls converted to np.nan.

    Raises:
        DHError
    """
    if not isinstance(np_array, np.ndarray):
        raise DHError(message="The given np_array argument is not a numpy array.")

    dtype = dtypes.from_np_dtype(np_array.dtype)
    # Boolean arrays are read as bytes below, so they use the byte null
    null_dtype = dtypes.byte if dtype is dtypes.bool_ else dtype
    if dh_null := _PRIMITIVE_DTYPE_NULL_MAP.get(null_dtype):
        if dtype in (dtypes.float32, dtypes.float64):
            np_array = np.copy(np_array)
            np_array[np_array == dh_null] = np.nan
        else:
            if not type_promotion:
                raise DHError(
                    message=f"failed to convert DH nulls to np.nan in the numpy array. The array is "
                    f"of {np_array.dtype.type} type  but type_promotion is False"
                )
            if (
                dtype is dtypes.bool_
            ):  # needs to change its type to byte for dh null detection
                np_array = np.frombuffer(np_array, np.byte)

            np_array = np_array.astype(np.float64)
            np_array[np_array == dh_null] = np.nan

    return np_array


def _j_array_to_series(dtype: DType, j_array: jpy.JType, conv_null: bool) -> pd.Series:
    """Produce a copy of the specified Java array as a pandas.Series object.

    Args:
        dtype (DType): the dtype of the Java array
        j_array (jpy.JType): the Java array
        conv_null (bool): whether to check for Deephaven nulls in the data and automatically replace them with
            pd.NA.

    Returns:
        a pandas Series

    Raises:
        DHError
    """
    if conv_null and dtype == dtypes.bool_:
        j_array = _JPrimitiveArrayConversionUtility.translateArrayBooleanToByte(j_array)
        np_array: np.ndarray[Any, Any] | None = np.frombuffer(j_array, dtype=np.byte)
        s: pd.Series = pd.Series(data=np_array, dtype=pd.Int8Dtype(), copy=False)
        s.mask(s == _NULL_BOOLEAN_AS_BYTE, inplace=True)
        return s.astype(pd.BooleanDtype())

    if conv_null and dtype == dtypes.string:
        # jpy turns a null String into None, and the string dtype turns None into pd.NA.
        return pd.Series(
            data=np.array(j_array, dtype=np.object_), dtype=pd.StringDtype()
        )

    np_array = _j_array_to_numpy_array(dtype, j_array)
    if (
        conv_null
        and (nv := _PRIMITIVE_DTYPE_NULL_MAP.get(dtype)) is not None
        and (pd_ex_dtype := _DH_PANDAS_NULLABLE_TYPE_MAP.get(dtype)) is not None
    ):
        s = pd.Series(data=np_array, dtype=pd_ex_dtype(), copy=False)
        s.mask(s == nv, inplace=True)
    else:
        s = pd.Series(data=np_array, copy=False)

    return s


# Note: unable to import TableDefinitionLike due to circular ref (table.py -> agg.py -> jcompat.py)
def j_table_definition(
    table_definition: TableDefinition
    | Mapping[str, dtypes.DType]
    | Iterable[ColumnDefinition]
    | jpy.JType
    | None,
) -> jpy.JType | None:
    """Deprecated for removal next release, prefer TableDefinition. Produce a Deephaven TableDefinition from user input.

    Args:
        table_definition (TableDefinitionLike | None): the table definition as a dictionary of column
            names and their corresponding data types or a list of Column objects

    Returns:
        a Deephaven TableDefinition object or None if the input is None

    Raises:
        DHError
    """
    warn(
        "j_table_definition is deprecated for removal next release, prefer TableDefinition",
        DeprecationWarning,
        stacklevel=2,
    )
    from deephaven.table import TableDefinition

    return (
        TableDefinition(table_definition).j_table_definition
        if table_definition
        else None
    )


class AutoCloseable(JObjectWrapper):
    """A context manager wrapper to allow Java AutoCloseable to be used in with statements.

    When constructing a new instance, the Java AutoCloseable must not be closed."""

    j_object_type = jpy.get_type("java.lang.AutoCloseable")

    def __init__(self, j_auto_closeable):
        self._j_auto_closeable = j_auto_closeable
        self.closed = False

    def __enter__(self):
        return self

    def close(self):
        if not self.closed:
            self.closed = True
            self._j_auto_closeable.close()

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()

    def __del__(self):
        self.close()

    @property
    def j_object(self) -> jpy.JType:
        return self._j_auto_closeable
