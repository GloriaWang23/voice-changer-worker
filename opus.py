"""Opus over the stream: every message is a run of [u16 LE length][20 ms packet]; with two channels, packets
alternate voice, music. Uses the system libopus (already there with ffmpeg)."""
import ctypes as C, ctypes.util, os, struct
import numpy as np
L = C.CDLL(os.environ.get("OPUS_LIB") or ctypes.util.find_library("opus") or "libopus.so.0"); V, I = C.c_void_p, C.c_int
for f, r, a in (("opus_encoder_create", V, [C.c_int32, I, I, V]), ("opus_decoder_create", V, [C.c_int32, I, V]), ("opus_encode_float", C.c_int32, [V, V, I, V, C.c_int32]), ("opus_decode_float", I, [V, V, C.c_int32, V, I, I]), ("opus_encoder_destroy", None, [V]), ("opus_decoder_destroy", None, [V])): g = getattr(L, f); g.restype, g.argtypes = r, a
L.opus_encoder_ctl.argtypes = [V, I]  # variadic: only the fixed arguments
RATES = (16000, 24000, 48000)
class Encoder:
    """Speech-and-music mode, 64 kbit/s mono. Holds back what does not fill a 20 ms packet."""
    def __init__(self, rate, bits=64000):
        self.n = rate // 50; self.p = L.opus_encoder_create(rate, 1, 2049, None); self.rest = np.zeros(0, np.float32); self.b = C.create_string_buffer(1500)
        if L.opus_encoder_ctl(self.p, 4002, C.c_int32(bits)): raise ValueError("opus bitrate")
    def __call__(self, y):
        y = np.concatenate([self.rest, y.astype(np.float32)]); k = len(y) // self.n; self.rest = y[k * self.n:]; out = []
        for i in range(k):
            f = np.ascontiguousarray(np.clip(y[i * self.n:(i + 1) * self.n], -1, 1)); m = L.opus_encode_float(self.p, f.ctypes.data, self.n, self.b, 1500)
            if m < 0: raise ValueError("opus encode")
            out.append(struct.pack("<H", m) + self.b.raw[:m])
        return b"".join(out)
    def __del__(self): L.opus_encoder_destroy(self.p)
class Decoder:
    def __init__(self, rate, ch): self.ch, self.max = ch, rate * 120 // 1000; self.p = [L.opus_decoder_create(rate, 1, None) for _ in range(ch)]
    def __call__(self, d):
        out = [[] for _ in range(self.ch)]; a = i = 0
        while a < len(d):
            if a + 2 > len(d): raise ValueError("bad packet")
            m, = struct.unpack_from("<H", d, a); p = d[a + 2:a + 2 + m]; a += 2 + m; y = np.zeros(self.max, np.float32)
            n = L.opus_decode_float(self.p[i % self.ch], p, m, y.ctypes.data, self.max, 0) if m and len(p) == m else -1
            if n < 0: raise ValueError("bad packet")
            out[i % self.ch].append(y[:n]); i += 1
        if i % self.ch or not i: raise ValueError("bad packet")
        return np.stack([np.concatenate(o) for o in out], 1)
    def __del__(self): [L.opus_decoder_destroy(p) for p in self.p]
