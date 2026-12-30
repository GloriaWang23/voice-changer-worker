#!/bin/bash
# Boots an image repeatedly through the real Runpod worker path (heartbeat included) with stand-in engines.
# boot.sh <image> [times]: counts boots whose server answers and reports warm within 12 s.
ok=0; n=${2:-12}; for i in $(seq $n); do docker rm -f boot >/dev/null 2>&1; docker run -d --name boot -p 8000:8000 -e SESSION_SECRET=x -e DUMMY=/opt/gw/bin/python -e RUNPOD_AI_API_KEY=x -e RUNPOD_POD_ID=x -e RUNPOD_WEBHOOK_PING=http://127.0.0.1:9/ping/\$RUNPOD_POD_ID -e RUNPOD_WEBHOOK_GET_JOB=http://127.0.0.1:9/job/\$ID "$1" >/dev/null
for k in $(seq 12); do sleep 1; curl -s -m 2 localhost:8000/ping | grep -q '"warm": true' && { ok=$((ok+1)); break; }; done; done; [ $ok -lt $n ] && docker logs boot 2>&1 | tail -5; docker rm -f boot >/dev/null; echo "$1 启动 $ok/$n"; [ $ok = $n ]
r=$?; docker run -d --name boot -v "$PWD/tests:/t" -e SESSION_SECRET=x -e DUMMY=/opt/gw/bin/python -e RUNPOD_AI_API_KEY=x -e RUNPOD_POD_ID=x -e RUNPOD_WEBHOOK_PING=http://127.0.0.1:9100/ping/x -e RUNPOD_WEBHOOK_GET_JOB='http://127.0.0.1:9100/job-take/$ID' -e RUNPOD_WEBHOOK_POST_OUTPUT='http://127.0.0.1:9100/done/$ID' "$1" >/dev/null
docker exec boot /opt/gw/bin/python /t/fake_queue.py || { r=1; docker logs boot 2>&1 | tail -8; }; docker rm -f boot >/dev/null; exit $r
