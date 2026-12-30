"""Runs against a gateway. Default: local one with DUMMY engines (voice comes back unchanged, so alignment can be
measured exactly). Against real engines: BASE=https://... TOKEN=... python tests/test_gateway.py"""
import asyncio, base64, hashlib, hmac, io, json, os, time
import subprocess, sys; sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import aiohttp, numpy as np, soundfile as sf, opus
BASE = os.environ.get("BASE", "http://127.0.0.1:8788"); R = 48000; bad = 0
def token(sid="local-test", sec=b"local-only-secret", exp=None):
    b = f"{sid}.{exp or int(time.time()) + 600}"; return b + "." + base64.urlsafe_b64encode(hmac.new(sec, b.encode(), "sha256").digest()).rstrip(b"=").decode()
T = os.environ.get("TOKEN") or token()
def ok(n, v, d=""):
    global bad; bad += not v; print("通过" if v else "失败", n, d, flush=True)
rng = np.random.default_rng(1); t = np.arange(R * 4) / R; V = (np.sin(2 * np.pi * 220 * t) * .2 * (np.sin(2 * np.pi * 1.3 * t) > 0) + rng.standard_normal(len(t)) * .01).astype(np.float32); M = np.convolve(rng.standard_normal(len(t)), np.ones(16) / 16, "same").astype(np.float32) * .1
def lag(a, b):
    """delay of b relative to a, in ms"""
    n = min(len(a), len(b)); a, b = a[:n], b[:n]; c = np.fft.irfft(np.conj(np.fft.rfft(a, 2 * n)) * np.fft.rfft(b, 2 * n)); k = int(np.argmax(np.abs(c))); return (k if k < n else k - 2 * n) / R * 1e3
async def run(s, frames, acts=(), stop=.6, **start):
    out, msgs = [], []; dec = opus.Decoder(R, 1) if start.get("codec") == "opus" else None; ws = await s.ws_connect(BASE + "/stream", max_msg_size=0); await ws.send_json({"type": "start", "token": T, "engine": "xvc", "voice": "tianmei", "rate": R, "channels": 1, **start})
    async def rx():
        async for m in ws: got[0] += len(m.data) if m.type == aiohttp.WSMsgType.BINARY else 0; out.append(np.frombuffer(m.data, "<i2") if not dec else dec(m.data)[:, 0] * 32768) if m.type == aiohttp.WSMsgType.BINARY else msgs.append(json.loads(m.data))
    k = asyncio.ensure_future(rx()); t0 = time.time()
    while not msgs and time.time() - t0 < 60 and not k.done(): await asyncio.sleep(.01)
    if msgs and msgs[0]["type"] == "ready":
        t0 = time.time(); acts = list(acts)
        for i, f in enumerate(frames):
            while acts and acts[0][0] <= i * .02: a = acts.pop(0)[1]; (await a(msgs)) if callable(a) else await ws.send_json(a)
            await ws.send_bytes(f); await asyncio.sleep(max(0, t0 + (i + 1) * .02 - time.time()))
        await asyncio.sleep(stop)
        if not ws.closed: await ws.send_json({"type": "stop"})
    await asyncio.wait_for(k, 10); return (np.concatenate(out) / 32768 if out else np.zeros(0)), msgs
def cut(*ch): x = (np.stack(ch, 1) * 32767).astype("<i2"); return [x[i:i + 960].tobytes() for i in range(0, len(x), 960)]
got = [0]
def cuto(*ch): e = [opus.Encoder(R) for _ in ch]; return [b"".join(k(c[i:i + 960]) for k, c in zip(e, ch)) for i in range(0, len(ch[0]) - 959, 960)]
async def main():
    async with aiohttp.ClientSession() as s:
        for n, tk in [("乱写", "x"), ("过期", token(exp=1)), ("别人签的", token(sec=b"no"))]: o, m = await run(s, [], token=tk); ok(f"口令{n}被拒", m and m[0]["type"] == "error", m[0].get("message", ""))
        o, m = await run(s, [], voice="nobody"); ok("不存在的音色被拒", m[0]["type"] == "error", m[0]["message"])
        o, m = await run(s, [], voice="custom", ref="AAAA"); ok("坏的参考音频被拒", m[0]["type"] == "error", m[0]["message"])
        o, m = await run(s, [b"\0" * 3]); ok("坏的数据包被拒", m[-1]["type"] == "error", m[-1]["message"])
        heard = []
        async def join(ms):
            w = await s.ws_connect(BASE + "/stream"); await w.send_json({"type": "listen", "key": ms[0]["listen"]})
            async def rx():
                async for x in w: heard.append(x)
                heard.append("closed")
            asyncio.ensure_future(rx())
        rvc = dict(type="set", engine="meanvc2")
        a, b, c = await asyncio.gather(run(s, cut(V), [(1, join)]), run(s, cut(V, M), channels=2), run(s, cut(V), [(1.5, {"type": "set", "voice": "yujie"}), (2.5, rvc), (3, {"type": "set", "bypass": True}), (3.2, {"type": "ping", "t": 5})]))
        o, m = a; st = [x for x in m if x["type"] == "stats"]; w = np.array([x["wait_ms"] + x["compute_ms"] for x in st]); ok("声音回来了", len(o) > 3.5 * R, f"{len(o) / R:.2f} 秒"); ok("延迟统计合理", 100 < np.median(w) < 400, f"中位 {np.median(w):.0f} 毫秒")
        if "BASE" not in os.environ: ok("声音对齐", abs(lag(V, o)) < 3, f"{lag(V, o):.1f} 毫秒")
        o, m = b; ok("背景音乐对齐", abs(lag(M, o)) < 3, f"{lag(M, o):.1f} 毫秒")
        o, m = c; ok("中途换音色、换方案、切原声都有回执", [x["type"] for x in m].count("set") == 3 and any(x["type"] == "pong" and x["t"] == 5 for x in m), str([x.get("engine") for x in m if x["type"] == "set"])); ok("换方案后声音没断", len(o) > 3 * R, f"{len(o) / R:.2f} 秒")
        ok("观众收到声音并在停播后断开", sum(getattr(x, "type", 0) == aiohttp.WSMsgType.BINARY for x in heard) > 10 and heard[-1] == "closed", f"{len(heard)} 包")
        got[0] = 0; o, m = await run(s, cuto(V, M), channels=2, codec="opus"); a_ = lag(M, o); z = min(len(o), len(V)); ref = (V + M)[:z]; sh = int(round(a_ * R / 1e3)); n_ = z - max(sh, 0); c_ = float(np.corrcoef(ref[:n_], o[max(sh, 0):max(sh, 0) + n_])[0, 1]); kb = got[0] / (len(o) / R + 1e-9) / 1024; ok("Opus 音质", c_ > .9 and 4 < kb < 14, f"和原声吻合 {c_:.3f}，下行 {kb:.1f} KB/秒"); ok("Opus 双声道对齐", len(o) > 3.5 * R and -3 < a_ < 25, f"{a_:.1f} 毫秒，下行 {got[0] / (len(o) / R + 1e-9) / 1024:.1f} KB/秒")
        o, m = await run(s, [b"\xff\xffabc"], codec="opus"); ok("坏的 Opus 包被拒", m[-1]["type"] == "error", m[-1]["message"])
        sf.write("/tmp/vt.wav", V, R); subprocess.run(["ffmpeg", "-v", "error", "-y", "-i", "/tmp/vt.wav", "-c:a", "aac", "/tmp/vt.m4a"], check=True); f = aiohttp.FormData(); f.add_field("audio", open("/tmp/vt.m4a", "rb").read(), filename="a.m4a"); f.add_field("options", json.dumps(dict(engine="xvc", voice="tianmei")))
        async with s.post(BASE + "/convert", data=f, headers={"Authorization": "Bearer " + T}) as r: d = await r.read(); ok("m4a 文件能变声", r.status == 200 and len(d) > 100000, d[:80] if r.status != 200 else "")
        def form(**o): f = aiohttp.FormData(); b = io.BytesIO(); sf.write(b, V, R, format="WAV"); f.add_field("audio", b.getvalue(), filename="a.wav"); f.add_field("options", json.dumps(o)); return f
        async def conv(**o):
            async with s.post(BASE + "/convert", data=form(voice="tianmei", **o), headers={"Authorization": "Bearer " + T}) as r: return r.status, await r.read()
        for (c_, d), e in zip(await asyncio.gather(*[conv(engine=e) for e in ("rvc", "xvc", "meanvc2", "tidesvc")]), ("rvc", "xvc", "meanvc2", "tidesvc")):
            if c_ != 200: ok(f"文件变声 {e}", False, d.decode()[:200]); continue
            y, _ = sf.read(io.BytesIO(d)); ok(f"文件变声 {e}", len(y) == len(V) and np.sqrt((y ** 2).mean()) > .005 and ("BASE" in os.environ or abs(lag(V, y)) < 3), f"{len(y) / R:.2f} 秒 偏移 {lag(V, y):.1f} 毫秒")
        c_, d = await conv(engine="nope"); ok("不存在的方案报错", c_ == 400, d.decode())
        if "BASE" not in os.environ:
            rs = await asyncio.gather(*[run(s, cut(V[: R * 2])) for _ in range(7)]); good = sum(r[1][0]["type"] == "ready" for r in rs); full = [r[1][0]["message"] for r in rs if r[1][0]["type"] == "error"]; ok("X-VC 满 5 路后拒绝新的", good == 5 and len(full) == 2, full[0] if full else "")
            f = cut(V); o, m = await run(s, f * 2); 
            async with s.post(BASE + "/end", headers={"Authorization": "Bearer " + T}) as r: pass
            o, m = await run(s, []); ok("结束会话后口令失效", m[0]["type"] == "error", m[0]["message"])
        async with s.get(BASE + "/ping") as r: p = await r.json(); ok("没有遗留占用", p["streams"] == 0, str(p))
    print("全部通过" if not bad else f"{bad} 项失败"); raise SystemExit(bool(bad))
asyncio.run(main())
