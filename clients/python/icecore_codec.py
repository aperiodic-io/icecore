"""The trace codec's encoder: Rust's (`icecore_codec::Encoder`, clients/codec) as a shared library,
loaded with ctypes (results/sdk-codec.md: why not a port, and why not WebAssembly here). An
event goes as a zstd frame with its writer log's previous event as its prefix.

The library is `ICECORE_CODEC` if set, else `libicecore_codec.so` (`.dylib`, `icecore_codec.dll`)
beside this file: a wheel carries it there (setup.py), and from source `clients/codec/build.sh`
puts it there."""
import ctypes
import os
import sys
import threading

_NAME = {"darwin": "libicecore_codec.dylib", "win32": "icecore_codec.dll"}.get(sys.platform, "libicecore_codec.so")
_lib = None
_loading = threading.Lock()


def _codec():
    global _lib
    # (once, under a lock: a thread could call the library while another set its signatures)
    with _loading:
        if _lib is not None:
            return _lib
        path = os.environ.get("ICECORE_CODEC") or os.path.join(os.path.dirname(os.path.abspath(__file__)), _NAME)
        lib = ctypes.CDLL(path)
        lib.icecore_encoder.argtypes, lib.icecore_encoder.restype = [ctypes.c_uint32, ctypes.c_size_t], ctypes.c_void_p
        lib.icecore_encoder_free.argtypes, lib.icecore_encoder_free.restype = [ctypes.c_void_p], None
        lib.icecore_encode.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_char_p, ctypes.c_size_t]
        lib.icecore_encode.restype = ctypes.c_ssize_t
        lib.icecore_out.argtypes, lib.icecore_out.restype = [ctypes.c_void_p], ctypes.c_void_p
        lib.icecore_park.argtypes, lib.icecore_park.restype = [ctypes.c_void_p], None
        _lib = lib
    return _lib


class Encoder:
    """One writer log's encoder: its events are encoded in sequence order, and each one encoded
    must be stored before the next (the next names its bytes). Safe to share between threads:
    each call into the native encoder, and the copy of what it wrote, holds the encoder's lock
    (ctypes lets go of the GIL inside a call: two at once raced on its memory)."""

    def __init__(self, reset_events=0, arena_bytes=0):
        # (the library it holds, not the module's: at shutdown `__del__` may run after the
        # module's globals are gone)
        self._lib = _codec()
        self._c = self._lib.icecore_encoder(reset_events, arena_bytes)
        if not self._c:
            raise MemoryError("the codec could not make an encoder")
        self._lock = threading.Lock()

    def encode(self, seq, event):
        """The event at sequence `seq` as its log stores it."""
        event = bytes(event)
        with self._lock:
            n = self._lib.icecore_encode(self._c, seq, event, len(event))
            if n < 0:
                raise ValueError(f"an event of {len(event)} bytes the codec refuses")
            return ctypes.string_at(self._lib.icecore_out(self._c), n)

    def park(self):
        """Forgets the chain: the next event is a root."""
        with self._lock:
            self._lib.icecore_park(self._c)

    def __del__(self):
        lock = getattr(self, "_lock", None)
        if lock is None:
            return
        with lock:
            if self._c:
                self._lib.icecore_encoder_free(self._c)
                self._c = None
