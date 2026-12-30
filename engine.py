"""One engine process = one audio stream at a time. Runs inside that engine's own venv.
stdin/stdout carry frames: 1 byte type + 4 byte length + payload.
  in : J {"open": {voice, ref, shift}} | J {"set": {shift}} | A float32 mono block at `sr`
  out: J {"ready"...} / {"ok"} / {"error"} | A float32 compute_ms + float32 samples (may be empty)
Output sample n is the converted input sample n - offset."""
import json, os, struct, sys, time
from pathlib import Path
import numpy as np
from level import Level
OUT = os.fdopen(os.dup(1), "wb", buffering=0); os.dup2(2, 1); IN = os.fdopen(os.dup(0), "rb")
VC = Path(os.environ.get("VC_ROOT", "/opt/vc")); VOICES = Path(os.environ.get("VOICES", "/opt/voices"))
kind = sys.argv[1]; sys.argv = sys.argv[:1]
def say(t, b): OUT.write(t + struct.pack("<I", len(b)) + b)
def j(o): say(b"J", json.dumps(o, ensure_ascii=False).encode())
def home(d, sub=""): p = VC / d / sub; os.chdir(p); sys.path.insert(0, str(p))
def ref_of(o): return Path(o["ref"]) if o.get("ref") else VOICES / f"{o['voice']}.wav"

class Dummy:
    sr, block, offset = 16000, 1920, 0
    def open(self, o): pass
    def set(self, o): pass
    def push(self, x): time.sleep(.01); return x

class Rvc:
    """The official realtime_gui flow: 2.5 s history, 40 ms crossfade, SOLA alignment."""
    def __init__(self):
        home("RVC"); import glob, torch, torch.nn.functional as F, infer.rtrvc as rt; from configs.config import Config; from torchaudio.transforms import Resample
        rt.printt = lambda *a: print(*a, file=sys.stderr); cfg = Config(); self.torch, self.F, self.dev = torch, F, cfg.device; self.g = {}; last = None
        for p in sorted(VOICES.glob("*.pth")):
            i = VOICES / f"{p.stem}.index"; last = self.g[p.stem] = rt.RVC(0, 0, str(p), str(i), .3 if i.exists() else 0, cfg, last)
        self.sr = last.tgt_sr; z = self.z = self.sr // 100; B = int(os.environ.get("RVC_BLOCK_MS", 160)); self.block = B // 10 * z; self.b16 = B * 16; self.sb, self.cf, self.ex = 4 * z, 5 * z, 250 * z; self.offset = 6 * z
        self.rs = Resample(self.sr, 16000).to(self.dev); self.fi = torch.sin(.5 * np.pi * torch.linspace(0, 1, self.sb, device=self.dev)) ** 2; self.one = torch.ones(1, 1, self.sb, device=self.dev)
    def open(self, o):
        if o["voice"] not in self.g: raise ValueError("RVC 只能用内置音色")
        t = self.torch; self.m = self.g[o["voice"]]; self.set(o); self.m.cache_pitch.zero_(); self.m.cache_pitchf.zero_()
        self.iw = t.zeros(self.ex + self.cf + self.z + self.block, device=self.dev); self.i16 = t.zeros(160 * len(self.iw) // self.z, device=self.dev); self.so = t.zeros(self.sb, device=self.dev)
    def set(self, o): self.m.change_key(o.get("shift", 0))
    def push(self, x):
        t, F, b, sb, z = self.torch, self.F, self.block, self.sb, self.z; iw, i16 = self.iw, self.i16
        iw[:-b] = iw[b:].clone(); iw[-b:] = t.from_numpy(x).to(self.dev); i16[:-self.b16] = i16[self.b16:].clone(); i16[-self.b16 - 160:] = self.rs(iw[-b - 2 * z:])[160:]
        w = self.m.infer(i16, self.b16, self.ex // z, (b + sb + z) // z).clone(); c = w[None, None, : sb + z]
        k = int(t.argmax(F.conv1d(c, self.so[None, None]) / t.sqrt(F.conv1d(c ** 2, self.one) + 1e-8))); w = w[k:]; w[:sb] = w[:sb] * self.fi + self.so * (1 - self.fi); self.so = w[b: b + sb].clone()
        return w[:b].float().cpu().numpy()

class Xvc:
    """2400 ms window: 2160 history + 120 current + 20 smoothing + 100 future."""
    sr, block, offset = 16000, 1920, 1920
    def __init__(self):
        home("X-VC"); import torch; from bins import infer_utils as u; from scipy.signal import lfilter
        w = 2 * np.pi * 40 / 16000; al = np.sin(w) / 2 / .707; c = np.cos(w); self.lfilter, self.hp = lfilter, (np.array([(1 + c) / 2, -1 - c, (1 + c) / 2]) / (1 + al), np.array([1 + al, -2 * c, 1 - al]) / (1 + al))  # same 40 Hz high-pass as the file pipeline
        self.torch, self.u = torch, u; self.cfg, self.m, self.dev = u.load_xvc("configs/xvc.yaml", "ckpts/xvc.pt", 0, False); self.cond = {}; self.up = .5 * (1 - torch.cos(torch.pi * torch.linspace(0, 1, 320, device=self.dev)))
    def open(self, o):
        r = str(ref_of(o))
        if r not in self.cond: _, t, c = self.u.load_pair_as_tensors(r, r, self.cfg, self.dev, 1280, False); self.cond[r] = self.u.precompute_conditions(self.m, t, c)
        self.c = self.cond[r]; self.y = self.torch.zeros(1, 1, 38400, device=self.dev); self.tail = None; self.level = Level(); self.zi = np.zeros(2)
    def set(self, o): pass
    def push(self, x):
        x, self.zi = self.lfilter(*self.hp, x, zi=self.zi); x = x.astype(np.float32); self.y = self.torch.cat([self.y[..., 1920:], self.torch.from_numpy(x).to(self.dev)[None, None]], -1)
        o = self.u.run_stream_chunk_forward(self.m, (self.y * self.level.gain(x)).clamp(-1, 1), *self.c); w = o[0, 0, 34560:36480].clone()
        if self.tail is not None: w[:320] = self.tail * (1 - self.up) + w[:320] * self.up
        self.tail = o[0, 0, 36480:36800].clone(); return w.float().cpu().numpy()

class Tide:
    sr, block, offset = 44100, 1764, 0
    def __init__(self):
        home("TideSvc"); from tidesvc.engine.stream_engine import FastPCMStreamingEngineV2 as E
        self.e = E(root=Path("assets/hqsvc"), recipe_path=Path("config.json"), checkpoint=Path("checkpoint/TideSVC-1226.pth"), device_name="cuda", threads=1, base_seed=2026121500, emit_frames=16, history_frames=144, window_frames=160, ola_frames=0, lookahead_frames=8, f0_tail_mode="reflect", f0_slice_frames=260, f0_left_ctx=128, content_stretch=0.0, content_tail_mode="reflect", denoise_dtype="fp16", steps=10, pair_emit=True)
    def open(self, o): self.s = self.e.start_session(ref_of(o), 2026121500); self.set(o)
    def set(self, o): self.k = 2 ** (o.get("shift", 0) / 12)
    def push(self, x): b = self.s.push_pcm(x, f0_factor=self.k); return np.concatenate(b) if b else None

class Mean:
    sr, block, offset = 16000, 2560, 0
    def __init__(self):
        home("MeanVC2", "runtime"); import run_rt; self.r = run_rt; self.v = run_rt.VCRunner(target_wav=str(next(VOICES.glob("*.wav"))), device="cpu", model="120ms"); self.kv = {}
    def open(self, o):
        r = str(ref_of(o)); v = self.v
        if r not in self.kv:
            import torch
            e = self.r.extract_embedding(v.spk_model, r, device="cpu")
            with torch.no_grad(): self.kv[r] = (e, v.vc.gtm(e))
        v.vc_spk_emb, v.vc_gtm_kv = self.kv[r]; v._init_cache()
    def set(self, o): pass
    def push(self, x): return self.v.process_chunk(x)

try:
    E = dict(dummy=Dummy, rvc=Rvc, xvc=Xvc, tidesvc=Tide, meanvc2=Mean)[kind]()
    if kind != "dummy":  # first blocks compile kernels; do it before anyone is listening
        E.open({"voice": "tianmei", "shift": 0}); rng = np.random.default_rng(0)
        for _ in range(int(4 * E.sr / E.block)): E.push((rng.standard_normal(E.block) * .05).astype(np.float32))
    j(dict(ready=True, sr=E.sr, block=E.block, offset=E.offset))
except Exception as e: j(dict(error=f"{type(e).__name__}: {e}")); raise
def read(n):
    b = IN.read(n)
    if len(b) < n: sys.exit(0)
    return b
while True:
    t, n = struct.unpack("<cI", read(5)); b = read(n)
    try:
        if t == b"A":
            a = time.perf_counter(); y = E.push(np.frombuffer(b, np.float32).copy()); ms = (time.perf_counter() - a) * 1e3
            say(b"A", struct.pack("<f", ms) + (b"" if y is None else np.asarray(y, np.float32).tobytes()))
        else:
            o = json.loads(b); E.open(o["open"]) if "open" in o else E.set(o["set"]); j(dict(ok=True))
    except Exception as e: print("engine error", repr(e), file=sys.stderr, flush=True); j(dict(error=f"{type(e).__name__}: {e}"))
