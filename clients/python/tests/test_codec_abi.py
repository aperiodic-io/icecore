"""The codec's C ABI as ctypes calls it: what C allows a host to pass (NULL, a length no
event has) is a defined no-op or refusal, never a crash of the interpreter."""
import ctypes
import unittest

import icecore_codec

MAX_EVENT_BYTES = 256 << 20


class Abi(unittest.TestCase):
    # Why: a binding that clears a handle and frees it again, or asks for room it cannot have,
    # must get an answer it can raise on: a NULL dereference or a panic across the ABI kills
    # the whole interpreter, with every other thread's work.
    def test_null_handles_and_impossible_lengths_are_refused(self):
        lib = ctypes.CDLL(icecore_codec._codec()._name)
        lib.icecore_alloc.argtypes, lib.icecore_alloc.restype = [ctypes.c_size_t], ctypes.c_void_p
        lib.icecore_free.argtypes, lib.icecore_free.restype = [ctypes.c_void_p, ctypes.c_size_t], None
        lib.icecore_encoder_free.argtypes, lib.icecore_encoder_free.restype = [ctypes.c_void_p], None
        lib.icecore_park.argtypes, lib.icecore_park.restype = [ctypes.c_void_p], None
        lib.icecore_out.argtypes, lib.icecore_out.restype = [ctypes.c_void_p], ctypes.c_void_p
        lib.icecore_encode.argtypes = [ctypes.c_void_p, ctypes.c_uint64, ctypes.c_char_p, ctypes.c_size_t]
        lib.icecore_encode.restype = ctypes.c_ssize_t
        lib.icecore_free(None, 0)
        lib.icecore_encoder_free(None)
        lib.icecore_park(None)
        self.assertIsNone(lib.icecore_out(None))
        self.assertEqual(lib.icecore_encode(None, 0, b"x", 1), -1)
        for n in (2**64 - 1, 2**63, MAX_EVENT_BYTES + 1):
            self.assertIsNone(lib.icecore_alloc(n), n)
        room = lib.icecore_alloc(16)
        self.assertTrue(room)
        lib.icecore_free(room, 16)


if __name__ == "__main__":
    unittest.main()
