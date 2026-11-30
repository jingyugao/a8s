# Pi Chat demo

A small generic Web client for the a8s Pi Platform. The Node backend owns the
Platform credential and uses the TypeScript SDK; browsers never receive the
Platform bearer token or Pi-internal credentials.

## Features

- Lists Workspaces and Sessions, creates a new conversation.
- Sends a Run with a caller-generated request key.
- Replays and follows Session events using SSE and opaque cursors.
- Shows user/assistant messages, streaming deltas, tool input summaries, output/diff,
  duration, errors, usage and Run failures; supports cancellation and automatic reconnect.
- Includes a reusable browser SDK and safe Markdown renderer; see
  [`docs/pi-chat-protocol.md`](../../docs/pi-chat-protocol.md).
- Serves a dependency-free dark responsive Web UI.

## Run

The backend needs Node.js 22.19+ and an existing Platform Workspace.

```sh
cd ../.. # a8s repository root
pnpm --dir sdk/ts install --frozen-lockfile
pnpm --dir sdk/ts build
pnpm --dir web/pi-chat install --frozen-lockfile
pnpm --dir web/pi-chat build

A8S_ENDPOINT=http://127.0.0.1:18092 \
A8S_TOKEN=<platform-token> \
A8S_TENANT=default A8S_PROJECT=pi-smoke \
PORT=18080 pnpm --dir web/pi-chat start
```

Open `http://127.0.0.1:18080`. Environment variables are `HOST`, `PORT`,
`A8S_ENDPOINT`, `A8S_TOKEN`, `A8S_TENANT`, `A8S_PROJECT`, and optional
`A8S_REQUEST_TIMEOUT_MS` (default `30000`; see [Cellbox scale-to-zero](../../docs/pi-cellbox-idle.md)).

The checked k3s template is `deploy/k3s/pi-chat.yaml`; `pi-smoke-build.sh` and
`pi-smoke-deploy.sh` also build and deploy the Chat image. `pi-chat-publish.mjs`
publishes the `examples/pi-chat-agent/` package and ensures the fixed smoke
Workspace exists after the in-memory Platform restarts.

This is a demo, not a production authenticated multi-user UI. The Platform is
currently single-replica and the smoke Platform uses memory. Run the Web Service
only in a trusted network or behind an authenticated gateway.
