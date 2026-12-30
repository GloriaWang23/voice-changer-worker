"""Runpod queue worker + audio server. One job = one session: the job reports this worker's address,
clients stream to it with a token signed for that job, and the job ends when the session does."""
import asyncio, base64, hashlib, hmac, io, json, os, secrets, struct, subprocess, tempfile, threading, time, traceback
from collections import deque
from pathlib import Path
import numpy as np, soundfile as sf, soxr
from aiohttp import WSMsgType, web
import opus
from pitch import Tracker, estimate

HERE = Path(__file__).parent; ENV = os.environ
SECRET = ENV["SESSION_SECRET"].encode(); IDLE = int(ENV.get("IDLE_SECONDS", 120)); PORT = int(ENV.get("PORT", 8000))
# engine → (python, max streams on one RTX 4090 as measured 2026-12-30, VRAM MB per stream)
ENG = {"rvc": ("/opt/env/rvc/bin/python", 12, 1000), "xvc": ("/opt/env/xvc/bin/python", 5, 3300), "tidesvc": ("/opt/env/tide/bin/python", 8, 2300), "meanvc2": ("/opt/env/mean/bin/python", 12, 0)}
if ENV.get("DUMMY"): ENG = {k: (ENV["DUMMY"], n, v) for k, (_, n, v) in ENG.items()}
VRAM = int(ENV.get("VRAM_MB", 21500)); VOICE_F0 = json.loads((HERE / "voices.json").read_text()); PITCHED = {"rvc", "tidesvc"}
log = lambda *a: print(time.strftime("%H:%M:%S"), *a, flush=True)
class Oops(Exception): pass

class Proc:
    """An engine process; busy while one stream or file owns it."""
    def __init__(self, kind): self.kind, self.busy, self.info, self.p, self.spare, self.up = kind, True, None, None, False, asyncio.Event()
    async def start(self):
        env = {**ENV, "OMP_NUM_THREADS": "1", "MKL_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1", "NUMBA_NUM_THREADS": "1", "HF_HOME": "/opt/vc/hf", "HF_HUB_OFFLINE": "1"}; env.pop("SESSION_SECRET", None); env.pop("RUNPOD_AI_API_KEY", None)
        t = time.time(); self.p = await asyncio.create_subprocess_exec(ENG[self.kind][0], "-W", "ignore", str(HERE / "engine.py"), "dummy" if ENV.get("DUMMY") else self.kind, stdin=-1, stdout=-1, env=env, limit=2 ** 22)
        _, m = await asyncio.wait_for(self.read(), 240)
        if not m.get("ready"): raise Oops(f"{self.kind} 启动失败：{m.get('error')}")
        self.info = m; log(self.kind, f"就绪 {time.time() - t:.1f}s"); return self
    async def read(self):
        t, n = struct.unpack("<cI", await self.p.stdout.readexactly(5)); b = await self.p.stdout.readexactly(n); return (t, b) if t == b"A" else (t, json.loads(b))
    async def ask(self, t, b):
        self.p.stdin.write(t + struct.pack("<I", len(b)) + b); await self.p.stdin.drain(); return await self.read()
    async def cmd(self, o):
        _, m = await asyncio.wait_for(self.ask(b"J", json.dumps(o).encode()), 60)
        if "error" in m: raise Oops(m["error"])
    async def push(self, x):
        t, b = await asyncio.wait_for(self.ask(b"A", x.astype(np.float32).tobytes()), 30)
        if t == b"J": raise Oops(b["error"])
        return struct.unpack("<f", b[:4])[0], np.frombuffer(b[4:], np.float32)
    @property
    def alive(self): return self.p and self.p.returncode is None
    def kill(self):
        if self.alive: self.p.kill()

class Pool:
    def __init__(self): self.ps, self.lock, self.err = [], asyncio.Lock(), {}
    async def get(self, kind, spare=False):
        if kind not in ENG: raise Oops(f"没有这个方案：{kind}")
        async with self.lock:
            self.ps = [p for p in self.ps if p.alive or p.info is None]
            for p in self.ps:
                if p.kind == kind and not p.busy and p.info: p.busy = True; return p
            ps = [p for p in self.ps if p.kind == kind and p.spare]
            if ps: p = ps[0]; p.spare = False  # already loading: this caller takes it over
        if ps:
            await p.up.wait()
            if not p.info: raise Oops(f"{kind} 启动失败")
            return p
        async with self.lock:
            if sum(p.kind == kind for p in self.ps) >= ENG[kind][1]: raise Oops(f"{kind} 已满，一张卡最多 {ENG[kind][1]} 路")
            need = ENG[kind][2]; used = lambda: sum(ENG[p.kind][2] for p in self.ps)
            for p in [p for p in self.ps if not p.busy and ENG[p.kind][2]]:  # make room from idle engines
                if need and used() + need > VRAM: p.kill(); self.ps.remove(p)
            if need and used() + need > VRAM: raise Oops("显存已满，先停掉几路")
            p = Proc(kind); p.spare = spare; self.ps.append(p)
        try: return await p.start()
        except BaseException:
            p.kill(); self.ps.remove(p) if p in self.ps else None; raise
        finally: p.up.set()
    async def spare(self, kind):
        """A room just took the last ready engine: load the next one now, so the next room starts at once."""
        if ENG[kind][2] and sum(ENG[p.kind][2] for p in self.ps) + ENG[kind][2] > VRAM or any(p.kind == kind and (not p.busy or p.info is None) for p in self.ps): return
        try:
            p = await self.get(kind, True)
            if p.spare: p.spare = False; self.put(p)
        except Exception as e: log("备用引擎没起来", kind, repr(e))
    def put(self, p, ok=True):
        p.busy = False
        if not ok: p.kill()
    async def warm(self):
        async def one(k):
            try: self.put(await self.get(k))
            except Exception as e: self.err[k] = str(e); log("预热失败", k, repr(e))
        t = time.time(); await asyncio.gather(*map(one, ENG)); S.warm = True; log(f"预热完成 {time.time() - t:.1f}s 失败 {self.err}")

class State: sessions = {}; warm = False; rooms = {}
S = State(); pool = None

def check(tok):
    """`<session>.<expiry>.<hmac>`, signed by the web app with the shared secret."""
    try: body, sig = str(tok).rsplit(".", 1); sid, exp = body.rsplit(".", 1); good = hmac.compare_digest(sig, base64.urlsafe_b64encode(hmac.new(SECRET, body.encode(), "sha256").digest()).rstrip(b"=").decode()) and int(exp) > time.time()
    except Exception: good = False
    if not good: raise Oops("口令无效")
    if ENV.get("LOCAL"): S.sessions.setdefault(sid, dict(last=time.time(), end=None))
    if sid not in S.sessions or S.sessions[sid]["end"]: raise Oops("会话已结束")
    return S.sessions[sid]

def decode(raw):
    """Any audio (or video) file → mono float32, rate. libsndfile first, ffmpeg for m4a/aac/webm/mp4…"""
    try: y, sr = sf.read(io.BytesIO(raw), dtype="float32", always_2d=True); return y.mean(1), sr
    except Exception: pass
    with tempfile.NamedTemporaryFile() as f:  # a real file: mp4/m4a may need seeking
        f.write(raw); f.flush(); r = subprocess.run(["ffmpeg", "-v", "error", "-nostdin", "-protocol_whitelist", "file", "-i", f.name, "-vn", "-ac", "1", "-ar", "48000", "-t", "600", "-f", "f32le", "-"], capture_output=True, timeout=60)
    if r.returncode or not r.stdout: raise ValueError("not audio")
    return np.frombuffer(r.stdout, np.float32).copy(), 48000

def voice_spec(o):
    """→ ({voice, ref}, target median pitch). A custom clip is decoded, cut to 20 s and kept in /tmp only."""
    if o.get("voice") == "custom" or o.get("ref"):
        try: raw = base64.b64decode(o["ref"], validate=True); y, sr = decode(raw)
        except Exception: raise Oops("参考音频读不了")
        y = y[: 20 * sr]
        if len(y) < 3 * sr: raise Oops("参考音频太短")
        f = Path(tempfile.gettempdir()) / f"ref_{hashlib.sha256(raw).hexdigest()[:20]}.wav"
        if not f.exists(): sf.write(f, soxr.resample(y, sr, 44100), 44100)
        return dict(voice="custom", ref=str(f)), estimate(soxr.resample(y, sr, 16000)) or 220.0
    if o.get("voice") not in VOICE_F0: raise Oops(f"没有这个音色：{o.get('voice')}")
    return dict(voice=o["voice"]), VOICE_F0[o["voice"]]
semis = lambda dst, src: int(np.clip(round(12 * np.log2(dst / src)), -18, 18)) if src else 0
clampi = lambda v, a, b: max(a, min(b, int(v or 0)))

class Pipe:
    """Client rate ⇄ engine rate around one engine. Music and the untouched voice travel through
    queues of the same length as the engine's delay, so what comes out is always aligned."""
    def __init__(self, proc, rate, ch):
        i = proc.info; self.p, self.rate, self.ch, self.sr, self.block = proc, rate, ch, i["sr"], i["block"]; self.down = soxr.ResampleStream(rate, self.sr, 1, "float32"); self.back = soxr.ResampleStream(self.sr, rate, 1, "float32")
        self.off = i["offset"] / self.sr; z = np.zeros(int(self.off * rate), np.float32); self.voice, self.music = [z], [z] if ch == 2 else []; self.buf = np.zeros(0, np.float32); self.fed = 0.; self.made = 0.; self.marks = deque()
    def feed(self, x, now):
        """x: float32 (n, ch) → list of engine blocks."""
        v = x[:, 0]; self.voice.append(v.copy())
        if self.ch == 2: self.music.append(x[:, 1].copy())
        self.fed += len(v) / self.rate; self.marks.append((self.fed, now)); self.buf = np.concatenate([self.buf, self.down.resample_chunk(v)]); out = []
        while len(self.buf) >= self.block: out.append(self.buf[: self.block]); self.buf = self.buf[self.block:]
        return out
    @staticmethod
    def take(q, n):
        a = np.concatenate(q) if q else np.zeros(0, np.float32); q[:] = [a[n:]]; a = a[:n]; return a if len(a) == n else np.pad(a, (0, n - len(a)))
    async def run(self, b, bypass=False):
        ms, y = await self.p.push(b)
        if not len(y): return ms, None, None
        y = self.back.resample_chunk(y); c = self.made - self.off; self.made += len(y) / self.rate; raw = self.take(self.voice, len(y)); m = self.take(self.music, len(y)) if self.ch == 2 else 0
        while len(self.marks) > 1 and self.marks[0][0] <= c: self.marks.popleft()
        end, at = self.marks[0]; lag = (time.time() - (at - (end - c))) * 1e3 if c >= 0 else None
        return ms, ((raw if bypass else y) + m), lag

pcm = lambda y: (np.clip(y, -1, 1) * 32767).astype("<i2").tobytes()

async def stream(req):
    ws = web.WebSocketResponse(max_msg_size=8 * 2 ** 20, heartbeat=20); await ws.prepare(req); pipe = proc = None; key = ""; tasks = []
    try:
        m = json.loads((await ws.receive(timeout=20)).data)
        if m.get("type") == "listen":
            r = S.rooms.get(m.get("key"))
            if r is None: raise Oops("这场直播已经结束")
            r["ws"].add(ws); await ws.send_json(dict(type="ready", rate=r["rate"], codec=r["codec"]))
            async for _ in ws: pass
            r["ws"].discard(ws); return ws
        if m.get("type") != "start": raise Oops("第一条消息必须是 start")
        sess = check(m.get("token")); rate = int(m.get("rate", 48000)); ch = 2 if m.get("channels") == 2 else 1
        if rate not in (16000, 24000, 32000, 44100, 48000): raise Oops("采样率只支持 16000/24000/32000/44100/48000")
        zip_ = m.get("codec") == "opus"
        if zip_ and rate not in opus.RATES: raise Oops("Opus 的采样率只支持 16000/24000/48000")
        enc, dec = (opus.Encoder(rate), opus.Decoder(rate, ch)) if zip_ else (pcm, None)
        st = dict(engine=m.get("engine"), bypass=False, pitch=clampi(m.get("pitch"), -24, 24), shift=0, dropped=0); st["spec"], st["f0"] = voice_spec(m); trk = Tracker(rate); q = asyncio.Queue()
        async def attach(kind):
            nonlocal pipe, proc
            p = await pool.get(kind)
            try: st["shift"] = semis(st["f0"], trk.f0) + st["pitch"]; await p.cmd({"open": {**st["spec"], "shift": st["shift"]}})
            except BaseException: pool.put(p); raise
            old = proc; proc, pipe = p, Pipe(p, rate, ch); st["engine"] = kind
            if old: pool.put(old)
        await attach(st["engine"]); asyncio.ensure_future(pool.spare(st["engine"])); key = secrets.token_urlsafe(8); room = S.rooms[key] = dict(ws=set(), rate=rate, codec="opus" if zip_ else "pcm")
        await ws.send_json(dict(type="ready", engine=st["engine"], voice=st["spec"]["voice"], rate=rate, codec=room["codec"], listen=key))
        async def work():
            while True:
                b, owner = await q.get()
                if owner is None:
                    o = b; st["switching"] = True
                    try:
                        if "bypass" in o: st["bypass"] = bool(o["bypass"])
                        if "pitch" in o: st["pitch"] = clampi(o["pitch"], -24, 24)
                        if o.get("voice"): st["spec"], st["f0"] = voice_spec(o)
                        if o.get("engine", st["engine"]) != st["engine"]: await attach(o["engine"])
                        elif o.get("voice"): st["shift"] = semis(st["f0"], trk.f0) + st["pitch"]; await proc.cmd({"open": {**st["spec"], "shift": st["shift"]}}); renew()
                        await ws.send_json(dict(type="set", engine=st["engine"], voice=st["spec"]["voice"], pitch=st["pitch"], bypass=st["bypass"]))
                    except Oops as e: await ws.send_json(dict(type="notice", message=str(e)))
                    st["switching"] = False; continue
                if owner is not pipe: continue
                want = semis(st["f0"], trk.f0) + st["pitch"]
                if want != st["shift"] and st["engine"] in PITCHED: st["shift"] = want; await proc.cmd({"set": {"shift": want}})
                ms, y, lag = await pipe.run(b, st["bypass"])
                if y is None or not len(y): continue
                d = enc(y)
                if d: await ws.send_bytes(d)
                for l in list(room["ws"]) if d else ():
                    if not l.closed: asyncio.ensure_future(l.send_bytes(d))
                if lag is not None: await ws.send_json(dict(type="stats", wait_ms=round(max(0, lag - ms), 1), compute_ms=round(ms, 1), shift=st["shift"], queued=q.qsize(), dropped=st["dropped"]))
        def renew():  # blocks still queued for the old pipe are skipped by the owner check
            nonlocal pipe
            pipe = Pipe(proc, rate, ch)
        w = asyncio.ensure_future(work()); tasks.append(w)
        while True:
            rx = asyncio.ensure_future(ws.receive()); await asyncio.wait({rx, w}, return_when=asyncio.FIRST_COMPLETED)
            if w.done(): rx.cancel(); w.result()
            r = await rx
            if r.type == WSMsgType.BINARY:
                sess["last"] = now = time.time()
                if sess["end"]: raise Oops("会话已结束")
                if zip_:
                    try: x = dec(r.data)
                    except ValueError: raise Oops("声音数据不对，要「2 字节长度 + Opus 包」")
                elif len(r.data) % (2 * ch): raise Oops("声音数据长度不对，要 16 位 PCM")
                else: x = np.frombuffer(r.data, "<i2").astype(np.float32).reshape(-1, ch) / 32768
                trk.feed(x[:, 0]); pp = pipe
                for b in pp.feed(x, now): q.put_nowait((b, pp))
                if q.qsize() * pp.block / pp.sr > 1.5:  # too slow: skip ahead instead of falling further behind
                    old = [q.get_nowait() for _ in range(q.qsize())]; [q.put_nowait(i) for i in old if i[1] is None]; renew()
                    if not st.get("switching"): st["dropped"] += len(old); await ws.send_json(dict(type="notice", message="算不过来，已跳过一小段"))
            elif r.type == WSMsgType.TEXT:
                o = json.loads(r.data)
                if o.get("type") == "ping": await ws.send_json(dict(type="pong", t=o.get("t")))
                elif o.get("type") == "set": q.put_nowait((o, None))
                elif o.get("type") == "stop": break
            else: break
    except (Oops, KeyError, ValueError, TypeError) as e:
        if not isinstance(e, Oops): traceback.print_exc()
        if not ws.closed: await ws.send_json(dict(type="error", message=str(e) if isinstance(e, Oops) else "消息格式不对"))
    except (ConnectionError, asyncio.TimeoutError, asyncio.IncompleteReadError, RuntimeError) as e: log("连接中断", repr(e))
    finally:
        busy = any(not t.done() for t in tasks)
        for t in tasks: t.cancel()
        if proc: pool.put(proc, ok=not busy or await settle(proc))
        for l in S.rooms.pop(key, dict(ws=()))["ws"]: asyncio.ensure_future(l.close())
        if not ws.closed: await ws.close()
    return ws
async def settle(p):
    """A cancelled request may leave its reply unread; resync the pipe, or drop the process."""
    try:
        await asyncio.sleep(.25)
        while True:
            try: await asyncio.wait_for(p.p.stdout.read(65536), .2)
            except asyncio.TimeoutError: return p.alive
    except Exception: return False

async def convert(req):
    sess = check(req.headers.get("Authorization", "")[7:]); f = await req.post(); o = json.loads(f.get("options") or "{}")
    if "audio" not in f: raise Oops("缺少 audio")
    try: y, sr = await asyncio.to_thread(decode, f["audio"].file.read())
    except Exception: raise Oops("音频读不了，请换一个文件")
    if len(y) > 180 * sr: raise Oops("最长 3 分钟")
    spec, dst = voice_spec(o); src = estimate(soxr.resample(y, sr, 16000)); p = await pool.get(o.get("engine")); ok = False
    try:
        await p.cmd({"open": {**spec, "shift": semis(dst, src) + clampi(o.get("pitch"), -24, 24)}}); rate = 48000; y = soxr.resample(y, sr, rate); pipe = Pipe(p, rate, 1); out = []; got = 0; skip = int(pipe.off * rate); pad = np.concatenate([y, np.zeros(rate * 3, np.float32)])
        for a in range(0, len(pad), rate // 5):
            for b in pipe.feed(pad[a:a + rate // 5, None], 0):
                _, w, _ = await pipe.run(b); sess["last"] = time.time()
                if w is not None: out.append(w); got += len(w)
            if got >= len(y) + skip: break
        ok = True
    finally: pool.put(p, ok)
    w = np.concatenate(out)[skip: skip + len(y)]; b = io.BytesIO(); sf.write(b, w, rate, format="WAV", subtype="PCM_16"); return web.Response(body=b.getvalue(), content_type="audio/wav")
async def end(req): check(req.headers.get("Authorization", "")[7:])["end"] = "stopped"; return web.json_response(dict(ok=True))
async def ping(_): return web.json_response(dict(ok=True, warm=S.warm, streams=sum(p.busy for p in pool.ps), failed=pool.err), status=200)

@web.middleware
async def cors(request, handler):
    head = {"Access-Control-Allow-Origin": "*", "Access-Control-Allow-Headers": "*", "Access-Control-Allow-Methods": "*"}
    if request.method == "OPTIONS": return web.Response(headers=head)
    try: r = await handler(request)
    except Oops as e: r = web.json_response(dict(error=str(e)), status=401 if "口令" in str(e) or "会话" in str(e) else 400)
    except web.HTTPException: raise
    except Exception: traceback.print_exc(); r = web.json_response(dict(error="变声失败"), status=500)
    if not r.prepared: r.headers.update(head)
    return r
async def serve():
    global pool
    pool = Pool(); app = web.Application(middlewares=[cors], client_max_size=60 * 2 ** 20); app.add_routes([web.get("/ping", ping), web.get("/stream", stream), web.post("/convert", convert), web.post("/end", end)]); r = web.AppRunner(app, access_log=None); await r.setup(); await web.TCPSite(r, "0.0.0.0", PORT).start(); log("监听", PORT); await pool.warm(); await asyncio.Event().wait()

async def handler(job):
    import runpod
    sid, cfg = job["id"], job.get("input") or {}; limit = clampi(cfg.get("max_seconds") or 3600, 60, 21600); t0 = time.time()
    while not S.warm:
        if time.time() - t0 > 400: return {"error": "模型加载超时"}
        await asyncio.sleep(.3)
    s = S.sessions[sid] = dict(last=time.time(), end=None); url = f"https://{ENV.get('RUNPOD_POD_ID')}-{PORT}.proxy.runpod.net"; t0 = time.time(); runpod.serverless.progress_update(job, {"url": url, "failed": pool.err}); log("会话开始", sid, url)
    try:
        while not s["end"]:
            await asyncio.sleep(.5)
            if time.time() - t0 > limit: s["end"] = "time limit"
            elif time.time() - s["last"] > IDLE: s["end"] = "idle"
        await asyncio.sleep(1)
    finally: s["end"] = s["end"] or "cancelled"; S.sessions.pop(sid, None)  # a cancelled job must also close its streams
    log("会话结束", sid, s["end"]); return {"ended": s["end"], "seconds": round(time.time() - t0)}
if __name__ == "__main__":
    if ENV.get("LOCAL"): asyncio.run(serve())
    else:
        import runpod
        threading.Thread(target=lambda: asyncio.run(serve()), daemon=True).start(); t0 = time.time()
        # The SDK forks a heartbeat process. If that fork lands while an engine is being spawned, it keeps the
        # spawn pipe open and Popen never returns, freezing the server. So: all engines first, then the SDK.
        while time.time() - t0 < 60 and not (pool and sum(bool(p.p) for p in pool.ps) + len(pool.err) >= len(ENG)): time.sleep(.02)
        runpod.serverless.start({"handler": handler, "concurrency_modifier": lambda _: 8})
