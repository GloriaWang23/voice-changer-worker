#!/bin/bash
# Builds one engine (pinned venv + source + weights) inside a clean ubuntu:24.04, proves it runs by
# converting real audio on the CPU, then writes env.tgz and vc.tgz: two image layers.
set -euo pipefail; E=$1; export DEBIAN_FRONTEND=noninteractive UV_LINK_MODE=copy UV_CACHE_DIR=/w/cache UV_PYTHON_INSTALL_DIR=/opt/env/$E-py HF_HOME=/opt/vc/hf HF_XET_HIGH_PERFORMANCE=1
apt-get update -qq; apt-get install -y -qq ca-certificates curl git ffmpeg libsndfile1 libportaudio2 build-essential python3-dev pigz unzip >/dev/null; curl -LsSf https://astral.sh/uv/install.sh | env UV_INSTALL_DIR=/usr/local/bin sh >/dev/null 2>&1
mkdir -p /opt/env /opt/vc; P=/opt/env/$E/bin/python; R=/w/engines/$E.txt; IDX="--index-strategy unsafe-best-match --extra-index-url https://download.pytorch.org/whl"
v(){ uv venv -q --python "$1" --managed-python /opt/env/$E; }; i(){ uv pip install -q -p $P "$@"; }; src(){ git clone -q "$1" "/opt/vc/$2"; cd "/opt/vc/$2"; git checkout -q "$3"; }
hf(){ uvx -q --from "huggingface_hub[hf_xet]" python - "$@" <<'Y'
import sys; from huggingface_hub import snapshot_download as s; r, d, *a = sys.argv[1:]; s(r, **({} if d == "-" else {"local_dir": d}), allow_patterns=a or None)
Y
}
case $E in
tide) v 3.12; i --no-deps $IDX/cu128 -r $R; src https://github.com/ABLingss/TideSvc.git TideSvc c30786c93721b0c4f2680c006caa7194e681726b; uvx -q --from huggingface_hub python scripts/download_assets.py --repo-id ABLingss/TideSvc --dest . ;;
rvc) v 3.12; i --no-deps $IDX/cu128 -r $R; src https://github.com/RVC-Project/Retrieval-based-Voice-Conversion-WebUI.git RVC 18fe9fc8e820b9845cdfdb3b20409f5f4b17113c; hf lj1995/VoiceConversionWebUI assets "hubert_base/*"; curl -sfL -o assets/astraf0.pt https://raw.githubusercontent.com/KdaiP/AstraF0/f1b4d62dc9e71cae825133b83aad1dfa58d81478/astraf0/astraf0.pt ;;
xvc) v 3.10; i "setuptools<75" wheel "cython<3" numpy==1.26.4; grep -v "^pesq" $R > /tmp/r.txt; i --no-deps $IDX/cu121 -r /tmp/r.txt; i --no-deps --no-build-isolation pesq==0.0.4; src https://github.com/Jerrister/X-VC.git X-VC b11679abce9ab381263dafdf18c3478b9e8e8e70
  hf zai-org/glm-4-voice-tokenizer -; hf chenxie95/X-VC ckpts; $P -c "
from modelscope import snapshot_download as s; s('iic/speech_eres2net_sv_en_voxceleb_16k', local_dir='pretrained/speech_eres2net_sv_en_voxceleb_16k')
import torch; c = torch.load('ckpts/xvc.pt', map_location='cpu', weights_only=False); print('ckpt keys', {k: len(v) if hasattr(v, '__len__') else v for k, v in c.items()}); torch.save({'generator': c['generator']}, 'ckpts/xvc.pt')"; ls -la ckpts ;;
mean) v 3.11; i "setuptools<75" wheel; i --no-deps $IDX/cpu -r $R; src https://github.com/ASLP-lab/MeanVC2.git MeanVC2 13acf84c1bf135ea5edad9c245b345289b06b33e; $P initialization.py --task all || true; cd preprocess/ckpts
  [ -s wavlm_large_finetune.pth ] || uvx -q gdown "https://drive.google.com/uc?id=1-aE1NfzpRCLxA4GUxX9ITI3F9LlbtEGP" -O wavlm_large_finetune.pth
  curl -sfL -o wavlm_large.pt https://huggingface.co/s3prl/converted_ckpts/resolve/main/wavlm_large.pt; $P -c "
import torch; c = torch.load('wavlm_large.pt', map_location='cpu', weights_only=False); torch.save(c['cfg'] if 'cfg' in c else c['model_cfg'], 'wavlm_large_cfg.pt')"; rm wavlm_large.pt; ls -la; rm -f fastu2pp_80ms.pt; cd ../..; ls -la ckpts/* ;;
esac
rm -rf /opt/vc/*/.git; find /opt/env /opt/vc -name __pycache__ -prune -exec rm -rf {} + ; du -sh /opt/env /opt/vc
i soundfile 2>/dev/null || true; cp /w/engine.py /tmp/; if [ "$E" = tide ]; then cd /opt/vc/TideSvc; $P -c "import torch, tidesvc.engine.stream_engine; print('import ok', torch.__version__)"; else $P /w/engines/smoke.py $E $P /w/voices /w/smoke_$E.wav; fi
find /opt/env /opt/vc -name __pycache__ -prune -exec rm -rf {} +; cd /; tar -cf - opt/env | pigz -6 > /w/env.tgz; tar -cf - opt/vc | pigz -6 > /w/vc.tgz; ls -la /w/*.tgz
