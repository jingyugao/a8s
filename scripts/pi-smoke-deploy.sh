#!/usr/bin/env bash
# Deploy the explicitly fixed-binding, in-memory Pi smoke installation.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
CONTEXT=${CONTEXT:-k3s}
NAMESPACE=${NAMESPACE:-a8s-test}
MODEL_CONFIG_NAME=${MODEL_CONFIG_NAME:-a8s-host-config}
K=(kubectl --context "$CONTEXT" -n "$NAMESPACE")
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
umask 077

python3 - "$work/rendered.yaml" <<'PY'
import os, sys
values = {}
with open("tmp/pi-smoke-images.env") as f:
    for line in f:
        key, value = line.rstrip("\n").split("=", 1)
        values[key] = value
values["A8S_NAMESPACE"] = os.environ["NAMESPACE"]
text = open("deploy/k3s/pi-smoke.yaml").read()
for key, value in values.items():
    text = text.replace("${" + key + "}", value)
for key in ("BOX_IMAGE", "HARNESS_IMAGE", "PLATFORM_IMAGE", "A8S_NAMESPACE"):
    if "${" + key + "}" in text or not values.get(key):
        raise SystemExit("unresolved " + key)
open(sys.argv[1], "w").write(text)
PY

"${K[@]}" get configmap "$MODEL_CONFIG_NAME" -o json | \
  python3 scripts/pi-smoke-model-config.py "${A8S_MODEL_ID:-gpt-6.2-sol}" >"$work/models.json"
"${K[@]}" create configmap pi-smoke-model --from-file=models.json="$work/models.json" \
  --dry-run=client -o yaml | "${K[@]}" apply -f - >/dev/null
if ! "${K[@]}" get secret pi-smoke-runtime >/dev/null 2>&1; then
  printf 'A8S_HARNESS_TOKEN=%s\n' "$(openssl rand -hex 24)" >"$work/runtime.env"
  printf 'A8S_BOX_TOKEN=%s\n' "$(openssl rand -hex 24)" >>"$work/runtime.env"
  "${K[@]}" create secret generic pi-smoke-runtime --from-env-file="$work/runtime.env" >/dev/null
fi
"${K[@]}" apply -f "$work/rendered.yaml"
for name in box harness platform; do
  "${K[@]}" rollout status "deployment/pi-smoke-$name" --timeout=180s
done
printf 'Pi smoke is ready in context=%s namespace=%s\n' "$CONTEXT" "$NAMESPACE"
