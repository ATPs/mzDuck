# Adapted from MSNumpress.cpp, Copyright 2013 Johan Teleman.
# SPDX-License-Identifier: Apache-2.0
# The Python/Numba port is modified from the C++ reference implementation.

"""Fast MS-Numpress decoders for the linear and positive-integer codecs.

These are line-by-line ports of the reference ``MSNumpress.cpp`` decoders
(``decodeLinear``/``decodePic``) compiled with numba. Both codecs use only
integer arithmetic followed by one IEEE double division or conversion, so the
results are bit-identical to ``pynumpress``. They remove the per-call Python
overhead of the ``pynumpress`` wrappers, which copy every input byte through
a Python object and dominate decoding time for spectra with a few hundred
peaks.

The short-logged-float codec (``slof``) calls ``exp`` and is intentionally not
ported; libm differences could change the last bit. When numba is missing,
:func:`available` is false and callers keep using ``pynumpress``. numba is
imported and the kernels compiled lazily, on the first Numpress array.
"""

from __future__ import annotations

import functools
import importlib
import struct

import numpy as np

_ERROR_NONE = 0
_ERROR_CORRUPT = 1


@functools.lru_cache(maxsize=1)
def available() -> bool:
    """Try importing the optional accelerator on first use."""
    try:
        importlib.import_module("numba")
    except (ImportError, OSError, AttributeError):
        return False
    return True


@functools.lru_cache(maxsize=1)
def _kernels():
    """Import numba and compile the decoders on first use only.

    Importing numba costs ~0.3 s, so it is deferred until an MS-Numpress
    array is actually decoded.
    """
    from numba import njit

    @njit(cache=True, nogil=True)
    def _decode_int(data, di, max_di, half):
        # Returns (value as unsigned 32-bit int, di, half, error).
        if half == 0:
            head = np.int64(data[di]) >> 4
        else:
            head = np.int64(data[di]) & 0xF
            di += 1
        half = 1 - half
        res = np.int64(0)
        if head <= 8:
            n = head
        else:
            n = head - 8
            mask = np.int64(0xF0000000)
            for i in range(n):
                res = res | (mask >> (4 * i))
        if n == 8:
            return res, di, half, _ERROR_NONE
        if di + ((8 - n) - (1 - half)) // 2 >= max_di:
            return res, di, half, _ERROR_CORRUPT
        for i in range(n, 8):
            if half == 0:
                hb = np.int64(data[di]) >> 4
            else:
                hb = np.int64(data[di]) & 0xF
                di += 1
            res = res | (hb << ((i - n) * 4))
            half = 1 - half
        return res & 0xFFFFFFFF, di, half, _ERROR_NONE

    @njit(cache=True, nogil=True)
    def _decode_linear(data, fixed_point):
        size = data.shape[0]
        result = np.empty((size - 8) * 2, dtype=np.float64)
        ints1 = np.int64(0)
        for i in range(4):
            ints1 = ints1 | ((np.int64(data[8 + i]) & 0xFF) << (i * 8))
        result[0] = ints1 / fixed_point
        ints2 = np.int64(0)
        for i in range(4):
            ints2 = ints2 | ((np.int64(data[12 + i]) & 0xFF) << (i * 8))
        result[1] = ints2 / fixed_point
        half = 0
        ri = 2
        di = 16
        while di < size:
            if di == size - 1 and half == 1:
                if (data[di] & 0xF) == 0:
                    break
            ints0 = ints1
            ints1 = ints2
            buff, di, half, error = _decode_int(data, di, size, half)
            if error != _ERROR_NONE:
                return result[:ri], error
            diff = buff - 0x100000000 if buff >= 0x80000000 else buff
            extrapol = ints1 + (ints1 - ints0)
            y = extrapol + diff
            result[ri] = y / fixed_point
            ri += 1
            ints2 = y
        return result[:ri], _ERROR_NONE

    @njit(cache=True, nogil=True)
    def _decode_pic(data):
        size = data.shape[0]
        result = np.empty(size * 2, dtype=np.float64)
        half = 0
        ri = 0
        di = 0
        while di < size:
            if di == size - 1 and half == 1:
                if (data[di] & 0xF) == 0:
                    break
            x, di, half, error = _decode_int(data, di, size, half)
            if error != _ERROR_NONE:
                return result[:ri], error
            result[ri] = np.float64(x)
            ri += 1
        return result[:ri], _ERROR_NONE

    return _decode_linear, _decode_pic


def _as_uint8(data) -> np.ndarray:
    if isinstance(data, np.ndarray):
        return data.view(np.uint8) if data.dtype != np.uint8 else data
    return np.frombuffer(data, dtype=np.uint8)


def decode_linear(data) -> np.ndarray:
    """Decode MS-Numpress linear prediction bytes to float64 values."""
    raw = _as_uint8(data)
    size = raw.shape[0]
    if size == 8:
        return np.array([], dtype=float)
    if size < 12:
        component = "fixed point" if size < 8 else "first value"
        raise ValueError(f"Corrupt input data: not enough bytes to read {component}!")
    if 12 < size < 16:
        raise ValueError("Corrupt input data: not enough bytes to read second value!")
    fixed_point = struct.unpack(">d", raw[:8].tobytes())[0]
    if size == 12:
        # The reference stream can end after its first little-endian value.
        first_value = int.from_bytes(raw[8:12], "little")
        return np.array([first_value / fixed_point], dtype=np.float64)
    result, error = _kernels()[0](raw, fixed_point)
    if error != _ERROR_NONE:
        raise ValueError("[MSNumpress::decodeInt] Corrupt input data!")
    return result.copy()


def decode_pic(data) -> np.ndarray:
    """Decode MS-Numpress positive-integer bytes to float64 values."""
    raw = _as_uint8(data)
    if raw.shape[0] == 0:
        return np.array([], dtype=float)
    result, error = _kernels()[1](raw)
    if error != _ERROR_NONE:
        raise ValueError("[MSNumpress::decodeInt] Corrupt input data!")
    return result.copy()
