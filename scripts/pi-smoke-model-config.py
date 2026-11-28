#!/usr/bin/env python3
"""Convert the existing nonsecret Codex provider endpoint to Pi models.json."""
import json
import sys
import tomllib

if len(sys.argv) != 2:
    raise SystemExit("usage: pi-smoke-model-config.py MODEL_ID")
configmap = json.load(sys.stdin)
config = tomllib.loads(configmap["data"]["config.toml"])
provider_name = config["model_provider"]
provider = config["model_providers"][provider_name]
base_url = provider["base_url"]
if not isinstance(base_url, str) or not base_url.startswith(("http://", "https://")):
    raise SystemExit("invalid model base_url")
model = {
    "id": sys.argv[1], "name": "a8s smoke model", "reasoning": True,
    "input": ["text"], "cost": {"input": 0, "output": 0, "cacheRead": 0, "cacheWrite": 0},
    "contextWindow": 500000, "maxTokens": 16384,
}
json.dump({"providers": {"a8s-smoke": {
    "baseUrl": base_url, "api": "openai-responses", "apiKey": "$A8S_MODEL_API_KEY",
    "models": [model],
}}}, sys.stdout, separators=(",", ":"))
