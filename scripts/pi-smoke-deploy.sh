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

python3 - "$work/rendered.yaml" "$work/chat.yaml" <<'PY'
import os, sys
values = {}
with open("tmp/pi-smoke-images.env") as f:
    for line in f:
        key, value = line.rstrip("\n").split("=", 1)
        values[key] = value
values["A8S_NAMESPACE"] = os.environ["NAMESPACE"]
for template, output in (("deploy/k3s/pi-smoke.yaml", sys.argv[1]), ("deploy/k3s/pi-chat.yaml", sys.argv[2])):
    text = open(template).read()
    for key, value in values.items():
        text = text.replace("${" + key + "}", value)
    for key in ("BOX_IMAGE", "HARNESS_IMAGE", "PLATFORM_IMAGE", "CHAT_IMAGE", "A8S_NAMESPACE"):
        if not values.get(key):
            raise SystemExit("unresolved " + key)
    if "${" in text:
        raise SystemExit("unresolved placeholder in " + template)
    open(output, "w").write(text)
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
"${K[@]}" apply -f "$work/chat.yaml"
for name in box harness platform; do
  "${K[@]}" rollout status "deployment/pi-smoke-$name" --timeout=180s
done
"${K[@]}" rollout status deployment/pi-chat --timeout=180s
printf 'Pi smoke and chat are ready in context=%s namespace=%s\n' "$CONTEXT" "$NAMESPACE"
