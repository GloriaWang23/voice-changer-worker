"""Whole path as a business server would use it: web API → session → direct stream. soak.py <seconds> <engine> [voice]
Reports gaps, round trips and total delay; saves what came back. Env: API (site), API_KEY."""
import asyncio, json, os, sys, time, statistics as st
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import aiohttp, numpy as np, soundfile as sf, soxr, opus
SEC, ENG = float(sys.argv[1]), sys.argv[2]; VOICE = sys.argv[3] if len(sys.argv) > 3 else "tianmei"; API = os.environ["API"] + "/api/v1"; H = {"Authorization": "Bearer " + os.environ["API_KEY"]}
say = lambda *a: print(time.strftime("%H:%M:%S"), *a, flush=True)
async def main():
    y, sr = sf.read(os.environ.get("WAV", "../voices/train/ref/A1.wav"), dtype="float32", always_2d=True); y = (soxr.resample(y.mean(1), sr, 48000) * 32767).astype("<i2"); n = len(y) // 960
    async with aiohttp.ClientSession() as s:
        t0 = time.time(); sid = os.environ.get("SID")
        if not sid:
            async with s.post(API + "/sessions", headers=H, json={"max_seconds": int(SEC + 900)}) as r: d = await r.json(); say("开会话", r.status, d); sid = d["id"]
        last = None
        while True:
            async with s.get(f"{API}/sessions/{sid}", headers=H) as r: d = await r.json()
            if (d.get("status"), d.get("detail")) != last: last = (d.get("status"), d.get("detail")); say(f"{time.time() - t0:.0f}s", last)
            if d.get("status") == "ready": break
            if d.get("status") != "starting" or time.time() - t0 > 1500: say("放弃", d); return
            await asyncio.sleep(2)
        say("地址", d["url"])
        for k in range(20):
            try: ws = await s.ws_connect(d["url"] + "/stream", max_msg_size=0, heartbeat=None); break
            except Exception as e: say("连接失败", repr(e)[:160]); await asyncio.sleep(3)
        else: return
        await ws.send_json(dict(type="start", token=d["token"], engine=ENG, voice=VOICE, rate=48000, codec="opus")); m = await ws.receive_json(); say("首条", m)
        if m["type"] != "ready": return
        enc, dec = opus.Encoder(48000), opus.Decoder(48000, 1); out, rtt, tot, gaps, note = [], [], [], [], []; prev = [0.]; t1 = time.time()
        async def rx():
            async for m in ws:
                if m.type == aiohttp.WSMsgType.BINARY:
                    now = time.time(); prev[0] and now - prev[0] > .6 and gaps.append((round(now - t1), round(now - prev[0], 2))); prev[0] = now
                    if len(out) < 2000: out.append(dec(m.data)[:, 0])
                else:
                    o = json.loads(m.data)
                    if o["type"] == "pong": rtt.append((time.time() - o["t"]) * 1e3)
                    elif o["type"] == "stats": tot.append((o["wait_ms"], o["compute_ms"]))
                    else: note.append((round(time.time() - t1), o))
            say("连接关闭", ws.close_code)
        k = asyncio.ensure_future(rx()); i = 0
        while time.time() - t1 < SEC and not k.done():
            await ws.send_bytes(enc(y[(i % n) * 960:(i % n + 1) * 960].astype(np.float32) / 32768)); i += 1
            if i % 50 == 0: await ws.send_json(dict(type="ping", t=time.time()))
            if i % 3000 == 0: say(f"{i / 50:.0f}s 网络来回 {st.median(rtt[-60:]):.0f}ms 等待 {st.median(x[0] for x in tot[-300:]):.0f} 计算 {st.median(x[1] for x in tot[-300:]):.0f} 断续 {len(gaps)}")
            await asyncio.sleep(max(0, t1 + i * .02 - time.time()))
        alive = time.time() - t1
        if not ws.closed: await ws.send_json(dict(type="stop")); await asyncio.wait_for(k, 10)
        q = lambda a, p: sorted(a)[min(len(a) - 1, int(len(a) * p))] if a else -1
        say(f"撑了 {alive:.0f}s / {SEC:.0f}s；网络来回 中位 {q(rtt, .5):.0f} P99 {q(rtt, .99):.0f}ms；等待 {q([x[0] for x in tot], .5):.0f}，计算 {q([x[1] for x in tot], .5):.0f} P99 {q([x[1] for x in tot], .99):.0f}ms；收到间隔超 0.6 秒 {len(gaps)} 次 {gaps[:8]}；提示 {note[:5]}")
        if out: sf.write(os.environ.get("OUT", "/tmp/soak.wav"), np.concatenate(out), 48000)
        if not os.environ.get("KEEP"):
            async with s.delete(f"{API}/sessions/{sid}", headers=H) as r: say("结束会话", r.status)
asyncio.run(main())
