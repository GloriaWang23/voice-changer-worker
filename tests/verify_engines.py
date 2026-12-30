"""Real engines on a live session: converts the clips used in the offline comparison and checks the results against
those outputs (median pitch, loudness envelope), then streams one clip per engine for live delay. Env: API, API_KEY, SID."""
import asyncio, io, json, os, subprocess, sys, time
sys.path.insert(0, str(__import__("pathlib").Path(__file__).parent.parent))
import aiohttp, numpy as np, soundfile as sf, soxr, opus
from pitch import estimate
R2 = "../result2"; OLD = {"rvc": "rvc_160ms", "xvc": "xvc", "meanvc2": "meanvc2_120ms", "tidesvc": "tidesvc"}; V = {"tianmei": "A1", "yujie": "B1"}; CL = ["H1_S03", "H1_S06"]; ONLY = os.environ.get("ONLY", ",".join(OLD)).split(",")
API = os.environ["API"] + "/api/v1"; H = {"Authorization": "Bearer " + os.environ["API_KEY"]}; os.makedirs("/tmp/ve", exist_ok=True)
def load(p): b = subprocess.run(["ffmpeg", "-v", "error", "-i", p, "-ac", "1", "-ar", "48000", "-f", "f32le", "-"], capture_output=True, check=True).stdout; return np.frombuffer(b, np.float32)
def f0(y): x = soxr.resample(y, 48000, 16000); v = estimate(x); return float(v or 0)
def env(y): n = len(y) // 960; return np.log(np.sqrt((y[:n * 960].reshape(n, 960) ** 2).mean(1)) + 1e-3)
def sim(a, b):
    a, b = env(a), env(b); n = min(len(a), len(b)); a, b = a[:n], b[:n]; return max(float(np.corrcoef(a[max(0, k):n + min(0, k)], b[max(0, -k):n - max(0, k)])[0, 1]) for k in range(-25, 26))
async def main():
    async with aiohttp.ClientSession() as s:
        async with s.get(f"{API}/sessions/{os.environ['SID']}", headers=H) as r: d = await r.json()
        U, T = d["url"], d["token"]
        async with s.get(U + "/ping") as r: print("状态", await r.json())
        async def conv(e, v, c):
            f = aiohttp.FormData(); w = io.BytesIO(); sf.write(w, load(f"{R2}/clips/{c}.m4a"), 48000, format="WAV"); f.add_field("audio", w.getvalue(), filename="a.wav"); f.add_field("options", json.dumps(dict(engine=e, voice=v))); t = time.time()
            async with s.post(U + "/convert", data=f, headers={"Authorization": "Bearer " + T}) as r: b = await r.read(); ok = r.status == 200
            if not ok: return print("失败", e, v, c, b.decode()[:300])
            open(f"/tmp/ve/{e}_{V[v]}_{c}.wav", "wb").write(b); y = load(f"/tmp/ve/{e}_{V[v]}_{c}.wav"); o = load(f"{R2}/out/{OLD[e]}/{V[v]}/{c}.m4a"); x = load(f"{R2}/clips/{c}.m4a")
            print(f"{e:8}{v:8}{c} 用时 {time.time() - t:5.1f}s/{len(x) / 48000:.1f}s 音高 原 {f0(x):.0f} 之前 {f0(o):.0f} 现在 {f0(y):.0f} 响度走势吻合 原声 {sim(x, y):.2f} 之前 {sim(o, y):.2f}", flush=True)
        for e in ONLY: await asyncio.gather(*[conv(e, v, c) for v in V for c in CL])
        async def live(e):
            ws = await s.ws_connect(U + "/stream", max_msg_size=0); t0 = time.time(); await ws.send_json(dict(type="start", token=T, engine=e, voice="tianmei", rate=48000, codec="opus")); m = await ws.receive_json()
            if m["type"] != "ready": return print("实时失败", e, m)
            up = time.time() - t0; y = (load(f"{R2}/clips/H1_S03.m4a")[:48000 * 12] * 32767).astype("<i2"); st = []; n = [0]; enc, dec = opus.Encoder(48000), opus.Decoder(48000, 1)
            async def rx():
                async for m in ws:
                    if m.type == aiohttp.WSMsgType.BINARY: n[0] += len(dec(m.data))
                    else: o = json.loads(m.data); o["type"] == "stats" and st.append((o["wait_ms"], o["compute_ms"], o.get("dropped", 0))); o["type"] in ("error", "notice") and print(e, o)
            k = asyncio.ensure_future(rx()); t1 = time.time()
            for i in range(0, len(y), 960): await ws.send_bytes(enc(y[i:i + 960].astype(np.float32) / 32768)); await asyncio.sleep(max(0, t1 + (i + 960) / 48000 - time.time()))
            await asyncio.sleep(1.5); await ws.send_json(dict(type="stop")); await asyncio.wait_for(k, 10); a = np.array(st)
            print(f"实时 {e:8} 开始用时 {up:.1f}s 发 {len(y) / 48000:.1f}s 收 {n[0] / 48000:.1f}s 等待 {np.median(a[:, 0]):.0f} + 计算 {np.median(a[:, 1]):.0f} (P95 {np.percentile(a[:, 1], 95):.0f}) ms 丢 {a[:, 2].max():.0f}", flush=True)
        for e in ONLY: await live(e)
asyncio.run(main())
