# voice-changer-worker
Runpod Serverless worker for real-time voice conversion: RVC, X-VC, MeanVC2 and TideSVC on one GPU.
One queue job is one session. The worker reports its address as job progress; clients then stream 20 ms PCM16 frames over a WebSocket.
- `gateway.py` sessions, streaming, resampling, pitch matching, engine processes · `engine.py` one engine process, run in that engine's own venv
- `engines/` pinned versions and the layer build · `merge.py` / `assemble.sh` stack layers in the registry, so code changes rebuild in seconds
- `opus.py` optional compressed transport (`"codec": "opus"` in `start`), about 8 KB/s instead of 96 · `level.py` live input levelling for X-VC
- Env: `SESSION_SECRET` (shared with the web app), `IDLE_SECONDS`, `RVC_BLOCK_MS`. Local run without a GPU: `LOCAL=1 DUMMY=$(which python) SESSION_SECRET=x python gateway.py`
