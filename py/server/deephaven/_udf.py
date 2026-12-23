#
# Copyright (c) 2016-2026 Deephaven Data Labs and Patent Pending
#

import inspect
import re
import sys
import types
import typing
import warnings
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from functools import partial, partialmethod, wraps
from typing import Any, Union, get_args, get_origin

import jpy
import numpy
import numpy as np
import pandas as pd

from deephaven import dtypes
from deephaven._dep import soft_dependency
from deephaven.dtypes import (
    _BUILDABLE_ARRAY_DTYPE_MAP,
    _NUMPY_FLOATING_TYPE_CODES,
    _NUMPY_INT_TYPE_CODES,
    _PRIMITIVE_DTYPE_NULL_MAP,
    DType,
)
from deephaven.jcompat import _j_array_to_numpy_array
from deephaven.time import to_datetime, to_np_datetime64, to_pd_timestamp

from .dherror import DHError

numba = soft_dependency("numba")


# For unittest vectorization
test_vectorization = False
vectorized_count = 0

# The type codes describe a UDF's signature to the query engine. They must match the ones in
# PyCallableWrapperJpyImpl.java. They are numpy's character codes on platforms where a C long is 64 bits. On Windows a
# C long is 32 bits, so numpy's code for int64 is 'q' and 'l' means int32. Use _np_dtype_code and _code_np_dtype rather
# than numpy.dtype.char and numpy.dtype(code), so that the codes are the same on every platform.
_CODE_TO_NP_DTYPE = {
    "?": np.dtype(np.bool_),
    "b": np.dtype(np.int8),
    "h": np.dtype(np.int16),
    "H": np.dtype(np.uint16),
    "i": np.dtype(np.int32),
    "l": np.dtype(np.int64),
    "f": np.dtype(np.float32),
    "d": np.dtype(np.float64),
}
# numpy dtypes of the same kind and size are equal, so np.longlong is found under np.int64.
_NP_DTYPE_TO_CODE = {np_dtype: code for code, np_dtype in _CODE_TO_NP_DTYPE.items()}

_SUPPORTED_NP_TYPE_CODES = _CODE_TO_NP_DTYPE.keys() | {"U", "M", "O"}


def _np_dtype_code(np_type: Any) -> str:
    """Returns the type code for a numpy dtype, or for anything numpy.dtype() accepts, such as a numpy scalar type. A
    type without a code of its own gets numpy's character code."""
    np_dtype = np.dtype(np_type)
    return _NP_DTYPE_TO_CODE.get(np_dtype, np_dtype.char)


def _code_np_dtype(code: str) -> np.dtype:
    """Returns the numpy dtype for a type code."""
    return _CODE_TO_NP_DTYPE.get(code) or np.dtype(code)


def _numba_type_code(numba_chars: str) -> str:
    """Converts the numpy character codes in a numba signature, which depend on the platform, to type codes. A
    guvectorize function with several outputs has one character for each."""
    return "".join(_np_dtype_code(c) for c in numba_chars)


def _is_lossless_convertible(from_type: str, to_type: str) -> bool:
    """Check if the conversion from one type to another is lossless."""
    if from_type == to_type:
        return True

    if from_type == "b":
        return to_type in {"h", "H", "i", "l"}
    elif from_type == "h" or from_type == "H":
        return to_type in {"i", "l"}
    elif from_type == "i":
        return to_type == "l"
    elif from_type == "f":
        return to_type == "d"

    return False


@dataclass
class _ParsedParam:
    name: str | int = field(init=True)
    orig_types: list[type | DType] = field(default_factory=list)
    effective_types: list[type] = field(default_factory=list)
    encoded_types: list[str] = field(default_factory=list)
    none_allowed: bool = False
    has_array: bool = False
    arg_converter: Callable | None = None

    def setup_arg_converter(self, arg_type_str: str) -> None:
        """Set up the converter function for the parameter based on the encoded argument type string."""
        for param_type_str, effective_type in zip(
            self.encoded_types, self.effective_types, strict=True
        ):
            # unsupported type is treated as object type, no conversion. We'll let the runtime handle them
            # since we want to trust that the user knows what they are doing.
            if arg_type_str in {"X", "O"}:
                self.arg_converter = None
                break

            if _is_lossless_convertible(arg_type_str, param_type_str):
                if arg_type_str.startswith(
                    "["
                ):  # array type (corresponding to numpy ndarray, Sequence, etc.)
                    dtype = dtypes.from_np_dtype(_code_np_dtype(arg_type_str[1]))
                    self.arg_converter = partial(
                        _j_array_to_numpy_array,
                        dtype,
                    )
                elif arg_type_str == "N":
                    self.arg_converter = None
                else:
                    if effective_type in {object, str}:
                        self.arg_converter = None
                    elif (
                        arg_type_str == "M"
                    ):  # datetime types (datetime, pd.Timestamp, np.datetime64)
                        self._setup_datetime_arg_converter(effective_type)
                    else:
                        self.arg_converter = effective_type

                        # Optional typehint on primitive types requires checking for DH nulls
                        if "N" in self.encoded_types:
                            if null_value := _PRIMITIVE_DTYPE_NULL_MAP.get(
                                dtypes.from_np_dtype(_code_np_dtype(arg_type_str))
                            ):
                                if effective_type in {int, float, bool}:
                                    self.arg_converter = partial(
                                        lambda nv, x: None if x == nv else x, null_value
                                    )
                                else:
                                    self.arg_converter = partial(
                                        lambda nv, x: (
                                            None if x == nv else effective_type(x)
                                        ),
                                        null_value,
                                    )

                        # JPY does the conversion for these types
                        if self.arg_converter in {int, float, bool}:
                            self.arg_converter = None

                        if (
                            self.arg_converter
                            and isinstance(self.arg_converter, type)
                            and issubclass(self.arg_converter, np.generic)
                        ):
                            # because numpy scalar types are significantly slower than Python built-in scalar types,
                            # we'll continue to find a Python scalar type that can be used to convert the argument
                            continue
                        else:
                            break

        # we have found the most suitable converter function, but if it is a numpy scalar type, we'll warn the user
        if (
            self.arg_converter
            and isinstance(self.arg_converter, type)
            and issubclass(self.arg_converter, np.generic)
        ):
            warnings.warn(
                f"numpy scalar type {self.arg_converter} is used to annotate parameter '{self.name}'. Note that "
                f"conversion of "
                f"arguments to numpy scalar types is significantly slower than to Python built-in scalar "
                f"types such as int, float, bool, etc. If possible, consider using Python built-in scalar types "
                f"instead."
            )

    def _setup_datetime_arg_converter(self, effective_type):
        if effective_type is datetime:
            self.arg_converter = to_datetime
        elif effective_type is pd.Timestamp:
            if "N" in self.encoded_types:
                self.arg_converter = to_pd_timestamp
            else:
                self.arg_converter = lambda x: (
                    to_np_datetime64(x) if x is not None else pd.Timestamp("NaT")
                )
        else:
            if "N" in self.encoded_types:
                self.arg_converter = to_np_datetime64
            else:
                self.arg_converter = lambda x: (
                    to_np_datetime64(x) if x is not None else np.datetime64("NaT")
                )


class _ParsedReturnAnnotation:
    encoded_type: str
    orig_type: type | None = None
    none_allowed: bool = False
    has_array: bool = False
    ret_converter: Callable | None = None

    def setup_return_converter(self) -> None:
        """Set the converter function for the return value of UDF based on the return type annotation."""
        t = self.encoded_type
        if t == "H":
            if self.none_allowed:
                self.ret_converter = lambda x: (
                    dtypes.Character(int(x)) if x is not None else None
                )
            else:
                self.ret_converter = lambda x: dtypes.Character(int(x))
        elif t in _NUMPY_INT_TYPE_CODES:
            if self.none_allowed:
                null_value = _PRIMITIVE_DTYPE_NULL_MAP.get(
                    dtypes.from_np_dtype(_code_np_dtype(t))
                )
                self.ret_converter = partial(
                    lambda nv, x: nv if x is None else int(x), null_value
                )
            else:
                self.ret_converter = int if self.orig_type is not int else None
        elif t in _NUMPY_FLOATING_TYPE_CODES:
            if self.none_allowed:
                null_value = _PRIMITIVE_DTYPE_NULL_MAP.get(
                    dtypes.from_np_dtype(_code_np_dtype(t))
                )
                self.ret_converter = partial(
                    lambda nv, x: nv if x is None else float(x), null_value
                )
            else:
                self.ret_converter = float if self.orig_type is not float else None
        elif t == "?":
            if self.none_allowed:
                self.ret_converter = lambda x: bool(x) if x is not None else None
            else:
                # Note this is not ideal because in the case where actual return is np.bool_ but type hint is bool,
                # we raise a mystic error (PyObject can't be cast to Boolean). We need to revisit this when
                # https://github.com/deephaven/deephaven-core/issues/5397 and/or
                # https://github.com/deephaven/deephaven-core/issues/4068 is resolved.
                self.ret_converter = None if self.orig_type is bool else bool
        elif t == "M":
            from deephaven.time import to_j_instant

            self.ret_converter = to_j_instant
        else:
            self.ret_converter = None


class _ParsedSignature:
    ret_annotation: _ParsedReturnAnnotation
    fn: Callable
    params: list[_ParsedParam]

    def __init__(self, fn: Callable):
        self.fn = fn
        self.params = []

    @property
    def encoded(self) -> str:
        """Encode the signature of a Python function by mapping the annotations of the parameter types and the return
        type to numpy dtype chars (i,l,h,f,d,b,?,U,M,O) and '[' for array, 'N' for NoneType. and pack them into a
        string with parameter type chars first, in their original order, followed by the delimiter string '->',
        then the return type char. If a parameter or the return of the function is not annotated,
        the default 'O' - object type, will be used.
        """
        param_str = ",".join(
            [str(p.name) + ":" + "".join(p.encoded_types) for p in self.params]
        )
        # ret_annotation has only one parsed annotation, and it might be Optional which means it contains 'N' in the
        # encoded type. We need to remove it.
        return_type_code = re.sub(r"[N]", "", self.ret_annotation.encoded_type)
        return param_str + "->" + return_type_code

    def prepare_auto_arg_conv(self, encoded_arg_types: str) -> bool:
        """Determine whether the auto argument conversion should be used and set the converter functions for the
        parameters."""
        # numba and numpy ufuncs don't need auto argument conversion as they handle the conversion themselves and the
        # arg types are already verified by the query engine
        if numba:
            if isinstance(
                self.fn, (numba.np.ufunc.gufunc.GUFunc, numba.np.ufunc.dufunc.DUFunc)
            ):
                return False

        if isinstance(self.fn, numpy.ufunc):
            return False

        if not self.params or not encoded_arg_types:
            return False

        arg_conv_needed = True
        arg_type_strs = encoded_arg_types.split(",")
        if all([t == "O" for t in arg_type_strs]):
            arg_conv_needed = False

        for arg_type_str, param in zip(arg_type_strs, self.params):
            param.setup_arg_converter(arg_type_str)

        if all([param.arg_converter is None for param in self.params]):
            arg_conv_needed = False

        return arg_conv_needed


def _encode_param_type(t: type) -> str:
    """Returns the numpy based char codes for the given type.
    If the type is a numpy ndarray, prefix the numpy dtype char with '[' using Java convention
    If the type is a NoneType (as in Optional or as None in Union), return 'N'
    If the type is not a supported numpy type, return 'X' (stands for unsupported)
    """
    if t is type(None):
        return "N"

    if t is typing.Any or t is object or t is jpy.JType:
        return "O"

    # find the component type if it is numpy ndarray
    component_type = _np_ndarray_component_type(t)
    if component_type:
        t = component_type

    tc = _np_dtype_char(t)
    tc = tc if tc in _SUPPORTED_NP_TYPE_CODES else "X"

    if component_type and tc != "X":
        tc = "[" + tc
    return tc


def _np_dtype_char(t: type | str) -> str:
    """Returns the numpy dtype character code for the given type."""
    if t is None:
        return "O"

    if t in (datetime, pd.Timestamp):
        return "M"

    # Python ints map to Java longs on every platform, though numpy 1.x makes them 32-bit on Windows
    if t is int:
        return "l"

    try:
        np_dtype = np.dtype(t)
        if (
            np_dtype.char == "O" and t is not object
        ):  # np.dtype() returns np.dtype('O') for unrecognized types
            return "X"
        return _np_dtype_code(np_dtype)
    except (
        Exception
    ):  # numpy raise different types of exceptions for unrecognized types
        return "X"


def _unwrap_type_alias(t: Any) -> Any:
    """If t is a bare PEP 695 TypeAliasType (Python 3.12+), return its underlying __value__, recursively unwrapping
    chained aliases. Otherwise return t unchanged. Safe on Python < 3.12 where TypeAliasType does not exist."""
    if sys.version_info < (3, 12):
        return t
    seen: set[int] = set()
    while isinstance(t, typing.TypeAliasType):  # novermin
        if id(t) in seen:  # guard against pathological self-referential aliases
            break
        seen.add(id(t))
        t = t.__value__
    return t


def _resolve_origin(t: type) -> Any:
    """Returns get_origin(t), unwrapping a TypeAliasType origin (e.g. numpy.typing.NDArray in numpy 2.5.0+) to the
    origin of its underlying value. Never raises.

    For realistic annotations a single unwrap yields a concrete origin (e.g. np.ndarray). In the pathological case of
    chained parameterized aliases (e.g. ``type Outer[T] = Inner[T]``), the result may still be a TypeAliasType, which
    callers safely treat as an unsupported type."""
    origin = _unwrap_type_alias(get_origin(t))
    return get_origin(origin) or origin


def _component_np_dtype_char(t: type) -> str | None:
    """Returns the numpy dtype character code for the given type's component type if the type is a Sequence type or
    numpy ndarray, otherwise return None."""
    t = _unwrap_type_alias(t)
    component_type = _py_sequence_component_type(t)

    if not component_type:
        if t is bytes or t is bytearray:
            return "b"

    if not component_type:
        component_type = _np_ndarray_component_type(t)

    if component_type:
        return _np_dtype_char(component_type)
    else:
        return None


def _py_sequence_component_type(t: type) -> type | None:
    """Returns the component type of a Python subscripted sequence type, otherwise return None."""
    component_type = None

    origin = _resolve_origin(t)
    if isinstance(origin, type) and issubclass(origin, Sequence):
        args = get_args(t)
        if args:
            component_type = args[0]

    # if the component type is a DType, get its numpy type
    if isinstance(component_type, DType):
        component_type = component_type.np_type

    return component_type


def _np_ndarray_component_type(t: type) -> type | None:
    """Returns the numpy ndarray component type if the type is a numpy ndarray, otherwise return None."""

    component_type = None
    if _resolve_origin(t) is np.ndarray:
        args = get_args(t)
        if len(args) == 1:
            component_type = args[0]
        elif len(args) == 2:  # for npt.NDArray[np.int64], etc.
            a0, a1 = args
            # a0 is typing.Any before numpy 2.2.0 or a generic alias of tuple[int, ...] in numpy 2.2.0+. The latter
            # is to support shape typing for numpy arrays. e.g. np.ndarray[tuple[Literal[2], Literal[3]], np.int32]
            # is a 2x3 array of int32.
            dtype_args = get_args(a1)
            if (a0 == typing.Any or get_origin(a0) is tuple) and dtype_args:
                component_type = dtype_args[0]
    return component_type


def _is_union_type(t: type) -> bool:
    """Return True if the type is a Union type"""
    return get_origin(t) in (Union, types.UnionType)


def _parse_param(name: str, annotation: type) -> _ParsedParam:
    """Parse a parameter annotation in a function's signature"""
    p_param = _ParsedParam(name)

    if annotation is inspect.Signature.empty:
        p_param.effective_types.append(object)
        p_param.encoded_types.append("O")
        p_param.none_allowed = True
        return p_param

    annotation = _unwrap_type_alias(annotation)
    if _is_union_type(annotation):
        for t in get_args(annotation):
            _parse_type_no_nested(annotation, p_param, _unwrap_type_alias(t))
    else:
        _parse_type_no_nested(annotation, p_param, annotation)
    return p_param


def _parse_type_no_nested(
    annotation: Any, p_param: _ParsedParam, t: type | dtypes.DType
) -> None:
    """Parse a specific type (top level or nested in a top-level Union annotation) without handling nested types
    (e.g. a nested Union). The result is stored in the given _ParsedAnnotation object.
    """
    p_param.orig_types.append(t)

    # if the annotation is a DH DType instance, we'll use its numpy type
    if isinstance(t, dtypes.DType):
        np_t = t.np_type
        p_param.effective_types.append(np.dtype(np_t).type)
    else:
        p_param.effective_types.append(t)
        np_t = t

    tc = _encode_param_type(np_t)
    if "[" in tc:
        p_param.has_array = True
    if tc in {"N", "O"}:
        p_param.none_allowed = True
    p_param.encoded_types.append(tc)


def _parse_return_annotation(annotation: Any) -> _ParsedReturnAnnotation:
    """Parse a function's return annotation

    The return annotation is treated differently from the parameter annotations. We don't apply the same check and are
    only interested in getting the array-like type right. Any nonsensical annotation will be treated as object type.
    This definitely can be improved in the future.
    """

    pra = _ParsedReturnAnnotation()

    t = _unwrap_type_alias(annotation)
    pra.orig_type = t
    args = get_args(t)
    if _is_union_type(t) and len(args) == 2:
        # if the annotation is a Union of two types, we'll use the non-None type
        if args[1] is type(None):  # noqa: E721
            pra.none_allowed = True
            t = _unwrap_type_alias(args[0])
        elif args[0] is type(None):  # noqa: E721
            pra.none_allowed = True
            t = _unwrap_type_alias(args[1])

    # if the annotation is a DH DType instance, we'll use its numpy type
    if isinstance(t, dtypes.DType):
        t = t.np_type

    component_char = _component_np_dtype_char(t)
    if component_char:
        pra.encoded_type = "[" + component_char
        pra.has_array = True
    else:
        pra.encoded_type = _np_dtype_char(t)

    return pra


if numba:

    def _parse_numba_signature(
        fn: numba.np.ufunc.gufunc.GUFunc | numba.np.ufunc.dufunc.DUFunc,  # type: ignore[name-defined]
    ) -> _ParsedSignature:
        """Parse a numba function's signature"""
        sigs = fn.types  # in the format of ll->l, ff->f,dd->d,OO->O, etc.
        if sigs:
            p_sig = _ParsedSignature(fn)

            # for now, we only support one signature for a numba function because the query engine is not ready to
            # handle
            # multiple signatures for vectorization https://github.com/deephaven/deephaven-core/issues/4762
            sig = sigs[0]
            params, rt_char = sig.split("->")

            p_sig.params = []
            p_sig.ret_annotation = _ParsedReturnAnnotation()
            p_sig.ret_annotation.encoded_type = _numba_type_code(rt_char)

            if isinstance(fn, numba.np.ufunc.dufunc.DUFunc):  # type: ignore[union-attr]
                for i, p in enumerate(params):
                    pa = _ParsedParam(i + 1)
                    pa.encoded_types.append(_numba_type_code(p))
                    pa.effective_types.append(np.dtype(p).type)
                    p_sig.params.append(pa)
            else:  # GUFunc
                # An example: @guvectorize([(int64[:], int64[:], int64[:])], "(m),(n)->(n)"
                input_output_decl = fn.signature  # "(m),(n)->(n)" in the above example
                input_decl, output_decl = input_output_decl.split("->")
                # remove the parentheses so that empty string indicates no array, non-empty string indicates array
                input_decl = re.sub("[()]", "", input_decl).split(",")
                output_decl = re.sub("[()]", "", output_decl)

                for i, (p, d) in enumerate(zip(params, input_decl)):
                    pa = _ParsedParam(i + 1)
                    if d:
                        pa.encoded_types.append("[" + _numba_type_code(p))
                        pa.effective_types.append(np.dtype(p).type)
                        pa.has_array = True
                    else:
                        pa.encoded_types.append(_numba_type_code(p))
                        pa.effective_types.append(np.dtype(p).type)
                    p_sig.params.append(pa)

                if output_decl:
                    p_sig.ret_annotation.has_array = True
            return p_sig
        else:
            raise DHError(
                message=f"numba decorated functions must have an explicitly defined signature: {fn}"
            )


def _parse_np_ufunc_signature(fn: numpy.ufunc) -> _ParsedSignature:
    """Parse the signature of a numpy ufunc"""

    # numpy ufuncs actually have signature encoded in their 'types' attribute, we want to better support
    # them in the future (https://github.com/deephaven/deephaven-core/issues/4762)
    p_sig = _ParsedSignature(fn)
    if fn.nin > 0:
        for i in range(fn.nin):
            pa = _ParsedParam(i + 1)
            pa.encoded_types.append("O")
            pa.effective_types.append(object)
            p_sig.params.append(pa)
    p_sig.ret_annotation = _ParsedReturnAnnotation()
    p_sig.ret_annotation.encoded_type = "O"

    return p_sig


def _hint_globals(fn: Callable) -> dict[str, Any]:
    """Returns the globals of the function that defines fn's type hints, or an empty dict when none is found.

    It peels decorators that set __wrapped__, functools.partial and partialmethod objects, bound methods and callable
    objects, stacked in any order. It stops at a layer with a __signature__, as inspect.signature does.
    """
    # The outer layer's globals are often wrong. A decorator's wrapper has the decorator's module globals, which may
    # lack names a hint uses, like Optional, and a partial or a callable object has no __globals__ at all.
    obj: Any = fn
    seen: set[int] = set()
    while id(obj) not in seen:
        seen.add(id(obj))
        # inspect.signature takes the hints from the first layer with a __signature__ and does not unwrap past it.
        # Peeling further would evaluate those hints in an inner function's module, which may lack their names.
        if getattr(obj, "__signature__", None) is not None:
            obj_globals = getattr(obj, "__globals__", None)
            return obj_globals if isinstance(obj_globals, dict) else {}
        if hasattr(obj, "__wrapped__"):
            obj = obj.__wrapped__
        elif isinstance(obj, partial):
            obj = obj.func
        elif isinstance(obj, types.MethodType):
            obj = obj.__func__
        # A partialmethod read from the class, not an instance, is a function that functools makes, with functools'
        # globals. It keeps the partialmethod in __partialmethod__ on Python 3.13 and later, _partialmethod before.
        elif isinstance(
            pm := getattr(obj, "__partialmethod__", None)
            or getattr(obj, "_partialmethod", None),
            partialmethod,
        ):
            obj = pm.func
        # Not only types.FunctionType: a Cython function is a different type but has __globals__ too.
        elif isinstance(obj_globals := getattr(obj, "__globals__", None), dict):
            return obj_globals
        elif isinstance(
            call := getattr(type(obj), "__call__", None), types.FunctionType
        ):
            obj = call
        else:
            break
    return {}


def _parse_signature(fn: Callable) -> _ParsedSignature | None:
    """Parse the signature of a function"""

    if numba:
        if isinstance(fn, (numba.np.ufunc.gufunc.GUFunc, numba.np.ufunc.dufunc.DUFunc)):
            return _parse_numba_signature(fn)

    if isinstance(fn, numpy.ufunc):
        return _parse_np_ufunc_signature(fn)
    else:
        p_sig = _ParsedSignature(fn=fn)
        try:
            sig = inspect.signature(fn, eval_str=True)
        except ValueError:
            # some built-in functions don't have a signature, neither do some functions from C extensions
            return None

        # eval_str evaluates one layer of strings. Under `from __future__ import annotations`, a hint quoted by hand,
        # like "int | None", is a string inside a string and stays a string. Evaluate it again, or the parsers see a
        # str and lose null handling and array return types.
        fn_globals = _hint_globals(fn)
        for n, p in sig.parameters.items():
            t = (
                eval(p.annotation, fn_globals)
                if isinstance(p.annotation, str)
                else p.annotation
            )
            p_sig.params.append(_parse_param(n, t))

        t = (
            eval(sig.return_annotation, fn_globals)
            if isinstance(sig.return_annotation, str)
            else sig.return_annotation
        )
        p_sig.ret_annotation = _parse_return_annotation(t)
        return p_sig


def _udf_parser(fn: Callable) -> Callable | None:
    """A decorator that acts as a transparent translator for Python UDFs used in Deephaven query formulas between
    Python and Java. This decorator is intended for internal use by the Deephaven query engine and should not be used by
    users.

    It carries out two conversions:
    1. convert Python function return values to Java values.
        For properly annotated functions, including numba vectorized and guvectorized ones, this decorator inspects the
        signature of the function and determines its return type, including supported primitive types and arrays of
        the supported primitive types. It then converts the return value of the function to the corresponding Java value
        of the same type. For unsupported types, the decorator returns the original Python value which appears as
        org.jpy.PyObject in Java.
    2. convert Java function arguments to Python values based on the signature of the function.
    """
    if hasattr(fn, "return_type"):
        return fn

    p_sig = _parse_signature(fn)
    if p_sig is None:
        return None

    return_array = p_sig.ret_annotation.has_array
    ret_np_char = p_sig.ret_annotation.encoded_type[-1]
    ret_dtype: DType = dtypes.from_np_dtype(
        _code_np_dtype(ret_np_char if ret_np_char != "X" else "O")
    )

    @wraps(fn)
    def _udf_decorator(encoded_arg_types: str, for_vectorization: bool) -> Callable:
        """The actual decorator that wraps the Python UDF and converts the arguments and return values.
        It is called by the query engine with the runtime argument types to create a wrapper that can efficiently
        convert the arguments and return values based on the provided argument types and the parsed parameters of the
        UDF.
        """
        arg_conv_needed = p_sig.prepare_auto_arg_conv(encoded_arg_types)
        p_sig.ret_annotation.setup_return_converter()
        ret_converter = p_sig.ret_annotation.ret_converter
        nonlocal ret_dtype  # used in converting array-type return values, bring it into the local scope before exec()

        if (
            not for_vectorization
            and not arg_conv_needed
            and not ret_converter
            and not return_array
        ):
            # no wrapper needed
            return fn

        _wrapper_str = _gen_wrapper_code(
            p_sig, for_vectorization, arg_conv_needed, return_array
        )
        scope = {**globals(), **locals()}
        exec(_wrapper_str, scope)

        if for_vectorization and test_vectorization:
            global vectorized_count
            vectorized_count += 1

        return scope["_wrapper"]

    _udf_decorator.j_name = ret_dtype.j_name  # type: ignore[attr-defined]
    real_ret_dtype = (
        _BUILDABLE_ARRAY_DTYPE_MAP.get(ret_dtype, dtypes.PyObject)
        if return_array
        else ret_dtype
    )

    if hasattr(real_ret_dtype.j_type, "jclass"):
        j_class = real_ret_dtype.j_type.jclass
    else:
        j_class = real_ret_dtype.qst_type.clazz()

    _udf_decorator.return_type = j_class  # type: ignore[attr-defined]
    _udf_decorator.signature = p_sig.encoded  # type: ignore[attr-defined]

    return _udf_decorator


# region Wrapper Code Generation
# for non-vectorize-able UDFs
INDENT_STR = " " * 4
WRAPPER_HEADER = """def _wrapper(*args):"""
ARG_CONV = """
converted_args = [param.arg_converter(arg) if param.arg_converter else arg
                      for param, arg in zip(p_sig.params, args)]

# if the number of arguments is more than the number of parameters, treat the last parameter as a
# vararg and use its arg_converter to convert the rest of the arguments
if len(args) > len(p_sig.params):
    arg_converter = p_sig.params[-1].arg_converter
    converted_args.extend([arg_converter(arg) if arg_converter else arg for arg in args[len(converted_args):]])
ret = fn(*converted_args)"""
NO_ARG_CONV = """ret = fn(*args)"""
ARRAY_RET = """return dtypes.array(ret_dtype, ret)"""
SCALAR_RET = """return ret_converter(ret) if ret_converter else ret"""

# for vectorize-able UDFs
V_WRAPPER_HEADER = """
def _wrapper(*args):
    chunk_size = args[0]
    chunk_result = args[1]"""
V_ARRAY_RET = """chunk_result[i] = dtypes.array(ret_dtype, ret)"""
V_SCALAR_RET = """chunk_result[i] = ret_converter(ret) if ret_converter else ret"""
V_ZIP_CHUNK_ARGS = """vectorized_args = zip(*args[2:])"""
V_ARG_CONV = """
scalar_args = next(vectorized_args)
converted_args = [param.arg_converter(arg) if param.arg_converter else arg
                                  for param, arg in zip(p_sig.params, scalar_args)]
# if the number of arguments is more than the number of parameters, treat the last
# parameter as a vararg and use its arg_converter to convert the rest of the arguments
if len(args) > len(p_sig.params):
    arg_converter = p_sig.params[-1].arg_converter
    converted_args.extend([arg_converter(arg) if arg_converter else arg
                           for arg in scalar_args[len(converted_args):]])
ret = fn(*converted_args)"""
V_NO_ARG_CONV = """ret = fn(*next(vectorized_args))"""
V_NO_ARG = """ret = fn()"""
V_LOOP_CHUNK = """for i in range(chunk_size):"""
V_RET_CHUNK = "return chunk_result"


def _gen_wrapper_code(
    p_sig: _ParsedSignature,
    for_vectorization: bool,
    arg_conv_needed: bool,
    return_array: bool,
) -> str:
    """Generate the wrapper code for the UDF based on the parsed signature and the context of the UDF usage."""
    if not for_vectorization:
        conv_str = ARG_CONV if arg_conv_needed else NO_ARG_CONV
        ret_str = ARRAY_RET if return_array else SCALAR_RET
        wrapper_str = (
            WRAPPER_HEADER
            + "\n"
            + INDENT_STR
            + conv_str.replace("\n", "\n" + INDENT_STR)
            + "\n"
            + INDENT_STR
            + ret_str.replace("\n", "\n" + INDENT_STR)
            + "\n"
        )
        return wrapper_str + "\n"
    else:
        ret_str = V_ARRAY_RET if return_array else V_SCALAR_RET

        if len(p_sig.params) == 0:
            wrapper_str = (
                V_WRAPPER_HEADER
                + "\n"
                + INDENT_STR
                + V_LOOP_CHUNK
                + "\n"
                + INDENT_STR * 2
                + V_NO_ARG
                + "\n"
                + INDENT_STR * 2
                + ret_str
            )
        else:
            wrapper_str = (
                V_WRAPPER_HEADER
                + "\n"
                + INDENT_STR
                + V_ZIP_CHUNK_ARGS
                + "\n"
                + INDENT_STR
                + V_LOOP_CHUNK
                + "\n"
            )
            if arg_conv_needed:
                wrapper_str = (
                    wrapper_str
                    + INDENT_STR * 2
                    + V_ARG_CONV.replace("\n", "\n" + INDENT_STR * 2)
                    + "\n"
                    + INDENT_STR * 2
                    + ret_str
                    + "\n"
                )
            else:
                wrapper_str = (
                    wrapper_str
                    + INDENT_STR * 2
                    + V_NO_ARG_CONV.replace("\n", "\n" + INDENT_STR * 2)
                    + "\n"
                    + INDENT_STR * 2
                    + ret_str
                    + "\n"
                )

        return wrapper_str + "\n" + INDENT_STR + V_RET_CHUNK + "\n"


# endregion
