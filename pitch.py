"""Median speaking pitch, used to move a host's voice into the target's range."""
import numpy as np, soxr
SR, W, LO, HI = 16000, 1024, 65, 520
def frames(y):
    """Voiced-frame pitches of 16 kHz mono audio (normalised autocorrelation, 32 ms step)."""
    n = (len(y) - W) // 512 + 1
    if n < 1: return np.zeros(0)
    f = np.lib.stride_tricks.sliding_window_view(y, W)[::512][:n]; f = f - f.mean(1, keepdims=True); e = np.sqrt((f ** 2).mean(1)); keep = e > max(.008, .25 * np.percentile(e, 90)); f = f[keep]
    if not len(f): return np.zeros(0)
    a = np.fft.irfft(np.abs(np.fft.rfft(f, 2 * W)) ** 2)[:, : SR // LO + 2]; c = np.concatenate([np.zeros((len(f), 1)), np.cumsum(f ** 2, 1)], 1); k = np.arange(a.shape[1]); r = a / np.sqrt(c[:, W - k] * (c[:, W:W + 1] - c[:, k]) + 1e-9)
    out = []
    for v in r:
        s = v[SR // HI:]; pk = np.flatnonzero((s[1:-1] >= s[:-2]) & (s[1:-1] > s[2:])) + 1
        if len(pk) and s[pk].max() > .6: out.append(SR / (SR // HI + pk[np.argmax(s[pk] > .88 * s[pk].max())]))  # first strong peak avoids octave-down errors
    return np.array(out)
def estimate(y):
    p = frames(np.asarray(y, np.float32)); return float(np.median(p)) if len(p) >= 8 else None
class Tracker:
    """Locks onto the host's pitch: first guess after ~1 s of voice, refined at ~3 s and ~10 s, then fixed."""
    def __init__(self, rate): self.rs = soxr.ResampleStream(rate, SR, 1, "float32") if rate != SR else None; self.b = np.zeros(0, np.float32); self.p = []; self.f0 = None; self.marks = [30, 90, 300]
    def feed(self, x):
        if not self.marks: return
        self.b = np.concatenate([self.b, self.rs.resample_chunk(x) if self.rs else x])
        if len(self.b) < SR // 2: return
        self.p += list(frames(self.b)); self.b = np.zeros(0, np.float32)
        if len(self.p) >= self.marks[0]: self.f0 = float(np.median(self.p)); self.marks = [m for m in self.marks if m > len(self.p)]
