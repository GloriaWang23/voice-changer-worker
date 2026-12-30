"""Stands in for Runpod: hands out two session jobs, then checks that both report an address while both are running.
The old SDK (1.7.x) only started a job when another finished, so a second room could never open."""
import asyncio, json, sys
from aiohttp import web
jobs, seen = [{"id": f"job-{i}", "input": {"max_seconds": 600}} for i in (1, 2)], {}
async def take(r):
    if not jobs: await asyncio.sleep(3); return web.Response(status=204)
    j = jobs.pop(0); return web.json_response([j] if "batch" in r.path else j)
async def done(r):
    b = json.loads(await r.text() or "{}"); o = b.get("output"); o = json.loads(o) if isinstance(o, str) else o
    if isinstance(o, dict) and o.get("url"): seen[r.path.split("/")[2]] = o["url"]
    return web.json_response({})
async def ping(r): return web.json_response({})
async def main():
    a = web.Application(); a.add_routes([web.get("/job-take/{x:.*}", take), web.get("/job-take-batch/{x:.*}", take), web.post("/done/{x:.*}", done), web.route("*", "/{x:.*}", ping)]); r = web.AppRunner(a, access_log=None); await r.setup(); await web.TCPSite(r, "0.0.0.0", 9100).start()
    for _ in range(60):
        await asyncio.sleep(.5)
        if len(seen) == 2: print("两个会话同时开着", seen); sys.exit(0)
    print("只开起来", seen); sys.exit(1)
asyncio.run(main())
