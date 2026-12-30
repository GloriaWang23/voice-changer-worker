FROM ubuntu:24.04
RUN apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates ffmpeg libsndfile1 libportaudio2 libgomp1 && rm -rf /var/lib/apt/lists/*
COPY --from=ghcr.io/astral-sh/uv:0.9 /uv /usr/local/bin/uv
ENV UV_PYTHON_INSTALL_DIR=/opt/gw-py UV_LINK_MODE=copy
RUN uv venv -q --managed-python --python 3.12 /opt/gw && uv pip install -q --no-cache -p /opt/gw/bin/python "runpod==1.7.13" "aiohttp<4" numpy soxr soundfile
COPY voices /opt/voices
WORKDIR /app
ENV PYTHONUNBUFFERED=1
EXPOSE 8000
CMD ["/opt/gw/bin/python", "/app/gateway.py"]
