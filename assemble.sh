#!/bin/bash
# base + engine layers + code layer → :sha-<commit> (full) or :lite-<commit> (gateway only)
set -euo pipefail; h(){ cat "$@" | sha256sum | cut -c1-12; }; crane auth login ghcr.io -u "$GH_USER" -p "$GH_TOKEN"; S=${GITHUB_SHA:0:7}; B=base-$(h base.Dockerfile); L=()
[ "$1" = full ] && for e in tide rvc xvc mean; do L+=("layer-$e-$(h engines/build.sh engines/$e.txt)"); done
mkdir -p r/app; cp engine.py gateway.py pitch.py voices.json r/app/; tar -czf code.tgz -C r --owner=0 --group=0 app; crane append --oci-empty-base -f code.tgz -t "$IMAGE:code-$S"
T=$([ "$1" = full ] && echo "sha-$S" || echo "lite-$S"); python3 merge.py "$REPO" "$B" "$T" ${L[@]+"${L[@]}"} "code-$S"; crane config "$IMAGE:$T" | head -c 400; crane auth logout ghcr.io; crane manifest "$IMAGE:$T" >/dev/null && echo " 匿名可拉取 $IMAGE:$T" || echo "::warning::镜像还不是公开的"
