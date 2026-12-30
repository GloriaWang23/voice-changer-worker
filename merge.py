"""Stacks already-pushed layers onto a base image inside GHCR: merge.py <repo> <base tag> <new tag> <layer tag>...
Only manifests move, so changing the code never rebuilds or re-uploads the 30 GB of engines."""
import base64, hashlib, json, os, sys, urllib.request as u
repo, base, new, *layers = sys.argv[1:]; H = "https://ghcr.io"; A = base64.b64encode(f"{os.environ['GH_USER']}:{os.environ['GH_TOKEN']}".encode()).decode()
tok = json.load(u.urlopen(u.Request(f"{H}/token?service=ghcr.io&scope=repository:{repo}:pull,push", headers={"Authorization": "Basic " + A})))["token"]
OCI = "application/vnd.oci.image.manifest.v1+json"; ACC = f"{OCI},application/vnd.docker.distribution.manifest.v2+json"
def call(m, path, data=None, **h): return u.urlopen(u.Request(path if path.startswith("http") else f"{H}/v2/{repo}/{path}", data=data, method=m, headers={"Authorization": "Bearer " + tok, "Accept": ACC, **{k.replace("_", "-"): v for k, v in h.items()}}))
def blob(d):
    class N(u.HTTPRedirectHandler):
        def redirect_request(s, r, f, c, m, h, n): return u.Request(n)
    return u.build_opener(N).open(u.Request(f"{H}/v2/{repo}/blobs/{d}", headers={"Authorization": "Bearer " + tok})).read()
def img(t): m = json.load(call("GET", f"manifests/{t}")); return m, json.loads(blob(m["config"]["digest"]))
m, c = img(base)
for t in layers:
    a, b = img(t); m["layers"] += a["layers"]; c["rootfs"]["diff_ids"] += b["rootfs"]["diff_ids"]; c.setdefault("history", []).extend({"created_by": f"layer {t}"} for _ in a["layers"])
assert len(m["layers"]) == len(c["rootfs"]["diff_ids"]); c["config"].setdefault("Labels", {})["org.opencontainers.image.source"] = f"https://github.com/{os.environ['GITHUB_REPOSITORY']}"
raw = json.dumps(c).encode(); d = "sha256:" + hashlib.sha256(raw).hexdigest(); loc = call("POST", "blobs/uploads/").headers["Location"]; loc = loc if loc.startswith("http") else H + loc
call("PUT", f"{loc}{'&' if '?' in loc else '?'}digest={d}", raw, Content_Type="application/octet-stream"); m["config"].update(digest=d, size=len(raw)); m["mediaType"] = OCI; m["config"]["mediaType"] = "application/vnd.oci.image.config.v1+json"
for l in m["layers"]: l["mediaType"] = "application/vnd.oci.image.layer.v1.tar+gzip"
call("PUT", f"manifests/{new}", json.dumps(m).encode(), Content_Type=OCI); print(new, f"{sum(l['size'] for l in m['layers']) / 1e9:.1f} GB 压缩后，{len(m['layers'])} 层")
