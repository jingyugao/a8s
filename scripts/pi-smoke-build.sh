#!/usr/bin/env bash
# Build and publish the fixed-binding Pi smoke and chat images. No deployment.
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/.." && pwd)
cd "$ROOT"
REGISTRY=${REGISTRY:?'Set REGISTRY to a writable OCI registry origin/repository prefix'}
TAG=${TAG:-dev}
DOCKERFILE=images/pi-smoke/Dockerfile

docker build -f "$DOCKERFILE" --target box -t "$REGISTRY/a8s-pi-box:$TAG" .
docker push "$REGISTRY/a8s-pi-box:$TAG"
BOX_IMAGE=$(docker inspect --format '{{index .RepoDigests 0}}' "$REGISTRY/a8s-pi-box:$TAG")

go build -trimpath -o dist/a8s-agent ./cmd/a8s-agent
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
rm -rf dist/pi-smoke-packages
mkdir -p dist/pi-smoke-packages
for version in v1 v2 chat; do
  source="examples/pi-smoke/$version"
  if [[ "$version" == chat ]]; then source="examples/pi-chat-agent"; fi
  cp -R "$source" "$work/$version"
  printf 'serviceKind: pod\nimage: %s\nresources:\n  cpu: 500m\n  memory: 512Mi\n' "$BOX_IMAGE" >"$work/$version/sandbox.yaml"
  dist/a8s-agent validate --source "$work/$version"
  dist/a8s-agent build --source "$work/$version" --output "dist/pi-smoke-packages/$version"
done

docker build -f "$DOCKERFILE" --target harness -t "$REGISTRY/a8s-pi-harness:$TAG" .
docker push "$REGISTRY/a8s-pi-harness:$TAG"
HARNESS_IMAGE=$(docker inspect --format '{{index .RepoDigests 0}}' "$REGISTRY/a8s-pi-harness:$TAG")
docker build -f "$DOCKERFILE" --target platform -t "$REGISTRY/a8s-pi-platform:$TAG" .
docker push "$REGISTRY/a8s-pi-platform:$TAG"
PLATFORM_IMAGE=$(docker inspect --format '{{index .RepoDigests 0}}' "$REGISTRY/a8s-pi-platform:$TAG")
docker build -f "$DOCKERFILE" --target chat -t "$REGISTRY/a8s-pi-chat:$TAG" .
docker push "$REGISTRY/a8s-pi-chat:$TAG"
CHAT_IMAGE=$(docker inspect --format '{{index .RepoDigests 0}}' "$REGISTRY/a8s-pi-chat:$TAG")

mkdir -p tmp
{
  printf 'BOX_IMAGE=%q\n' "$BOX_IMAGE"
  printf 'HARNESS_IMAGE=%q\n' "$HARNESS_IMAGE"
  printf 'PLATFORM_IMAGE=%q\n' "$PLATFORM_IMAGE"
  printf 'CHAT_IMAGE=%q\n' "$CHAT_IMAGE"
} > tmp/pi-smoke-images.env
printf '\nPublished immutable smoke images:\nBOX_IMAGE=%s\nHARNESS_IMAGE=%s\nPLATFORM_IMAGE=%s\nCHAT_IMAGE=%s\n' \
  "$BOX_IMAGE" "$HARNESS_IMAGE" "$PLATFORM_IMAGE" "$CHAT_IMAGE"
printf 'Package identities:\n'
for version in v1 v2 chat; do dist/a8s-agent inspect --layout "dist/pi-smoke-packages/$version"; done
