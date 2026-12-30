"""Drives engine.py exactly like the gateway does, on the CPU: real reference clip in, check audio out."""
import json, os, struct, subprocess, sys, time, wave
import numpy as np
kind, py, voices, out = sys.argv[1:]; kind = {"mean": "meanvc2", "tide": "tidesvc"}.get(kind, kind)
import librosa, soundfile as sf
while not os.path.isdir(voices): time.sleep(3)  # the workflow downloads them in parallel
p = subprocess.Popen([py, "-W", "ignore", "/w/engine.py", kind], stdin=-1, stdout=-1, env={**os.environ, "VOICES": voices, "HF_HUB_OFFLINE": "1", "CUDA_VISIBLE_DEVICES": ""}); t0 = time.time()
def read():
    t, n = struct.unpack("<cI", p.stdout.read(5)); b = p.stdout.read(n); return b if t == b"A" else json.loads(b)
def ask(t, b): p.stdin.write(t + struct.pack("<I", len(b)) + b); p.stdin.flush(); return read()
i = read(); print("就绪", i, f"{time.time() - t0:.1f}s"); assert i.get("ready"); assert ask(b"J", json.dumps({"open": {"voice": "yujie", "shift": -5}}).encode()) == {"ok": True}
y = librosa.load(f"{voices}/tianmei.wav", sr=i["sr"], duration=3)[0].astype(np.float32); o = []
for a in range(0, len(y) - i["block"] + 1, i["block"]): r = ask(b"A", y[a:a + i["block"]].tobytes()); assert isinstance(r, bytes), r; o.append(np.frombuffer(r[4:], np.float32))
w = np.concatenate(o); print("输出秒", len(w) / i["sr"], "响度", float(np.sqrt((w ** 2).mean()))); assert len(w) > len(y) * .6 and np.sqrt((w ** 2).mean()) > .005 and np.isfinite(w).all(); sf.write(out, w, i["sr"]); p.kill()
