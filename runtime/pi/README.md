# a8s Pi Harness

Private, single-Workspace P0/P1 runtime. It embeds `@earendil-works/pi-coding-agent` **1.6.1** in Node.js (22.19+) and forwards Workspace tools to one Box. Do not mount a writable Workspace into the Harness. The Harness requires distinct trusted content and state roots, a private network, and exclusive ownership of its state volume.

## Start locally

```sh
cd runtime/pi
pnpm install --frozen-lockfile
pnpm typecheck
pnpm test
pnpm build

# Example paths and a dummy token for loopback development only.
mkdir -p /tmp/a8s-local/agent
A8S_HARNESS_TOKEN=local-dev-only \
A8S_CONTENT_ROOT=/tmp/a8s-local/agent \
A8S_SESSION_ROOT=/tmp/a8s-local/pi-state \
pnpm start
```

The listener defaults to `127.0.0.1:8080` (`A8S_HARNESS_HOST`, `A8S_HARNESS_PORT`). `GET /healthz` reports `unprepared` until Platform supplies a binding. With no model configured, session construction, reload, and recovery still work; a submitted prompt terminates as `failed`. To select a built-in model explicitly, inject all of `A8S_MODEL_PROVIDER`, `A8S_MODEL_ID`, and `A8S_MODEL_API_KEY` through the host. Set `A8S_MODELS_PATH` to an absolute, platform-owned `models.json` for a compatible custom provider. The runtime does not load a user's Pi credentials or model configuration.

## Durable Pi worker

`pnpm build` produces `dist/durable-main.js` for the Go durable worker. Each process runs one claimed Run from its own private state root and uses the model environment described above. The parent passes the Box binding and Run input on stdin, and stages the committed native JSONL under `sessions/<sessionId>.jsonl` with the saved Pi leaf. The subprocess reports public events, requests a durable dispatch acknowledgement before each Box command or file mutation, and flushes the native snapshot before returning a successful terminal result. Packages for this entry point must omit MCP configuration.

### Real Box local contract test

After installing dependencies, run `pnpm test:local` from `runtime/pi`. This separate suite requires Linux with the Box prerequisites in `box/README.md`, a local Go toolchain matching `go.mod`, and the Box's Go dependencies already in the module cache (`go mod download golang.org/x/sys` from the repository root if needed). The test build is offline, and the Box binary, process state, materializations and Workspace are temporary. Both HTTP listeners use kernel-selected loopback ports and throwaway tokens. The real Pi SDK uses a scripted in-memory model stream; no model provider, cluster, deployment or credentials are needed.

The test exercises all seven remote tools, Box execution lookup and Harness-initiated cancellation, and an update on the same Pi session while a prior Run stays pinned. It supplies separate compatible local materializations to Harness and Box, not an Agent Package publish, Platform rollout, or OCI pull. Disconnect/recovery is tested separately with a fixture in `pnpm test`.

## Internal HTTP API

Except for liveness at `GET /healthz`, send `Authorization: Bearer <A8S_HARNESS_TOKEN>`. JSON requests use `Content-Type: application/json`; structured failures use `{"error":{"code":"…","message":"…"}}`. IDs are 1–128 ASCII path-safe characters with alphanumeric endpoints. Bodies are capped at 256 KiB and prompt text at 128 KiB.

| Endpoint | Request / semantics |
| --- | --- |
| `POST /v1/workspaces/prepare` | `{workspaceId,box:{endpoint,token,boxId?,epoch?,contentRoot?},contentRoot,sessionRoot}`. Host-provided roots must match startup config. Box endpoint is an HTTP(S) origin. Repeat with the same binding in this process. |
| `POST /v1/versions/sync` | `{workspaceId,version:{id,digest,sourcePath}}`. Validate materialization, sync Box, then publish as available. To roll back, sync an existing version again. |
| `POST /v1/sessions` | `{workspaceId,sessionId,agentVersion:{id,digest,sourcePath}}`. New sessions use the available version (first create can bootstrap it). Retrying the original create returns its original receipt, not a version that was subsequently activated. |
| `POST /v1/runs` | `{workspaceId,sessionId,runId,requestKey,text}`. Persist acceptance and pin the version before returning `202`; model work happens asynchronously. A key is scoped to its session. Matching key/text returns the original Run; conflicting payloads or a busy session return `409`. |
| `GET /v1/runs/{runId}` | Run receipt and terminal outcome, if any. |
| `POST /v1/runs/{runId}/cancel` | Request abort; terminal status comes from `GET` or events. No unrelated execution is cancelled. |
| `GET /v1/events?workspaceId=…&after=0&limit=100` | Poll `{events,nextAfter,hasMore}`. `after` is an exclusive Workspace-wide numeric cursor. A page is limited by event count and bytes; use `nextAfter` to continue. |
| `POST /v1/workspaces/drain` | `{workspaceId}`. Close admission, wait for accepted work, close extensions, and return `drained`. Retry the call to observe completion if the first caller times out; it does not reopen admission. |

The authenticated `prepare` caller is trusted to select the Box. Box credentials and model credentials are process-local; the Harness never forwards its environment to shell tools. The optional Box ID and epoch are sent as `X-A8s-Box-Id` and `X-A8s-Binding-Epoch`, not enforced as a distributed writer fence by this runtime. The Box tool boundary must enforce filesystem/symlink and process isolation independently. Do not expose either listener publicly.

## Versions, tools and recovery

- Materialize versions before sync: `sourcePath` must be exactly `<A8S_CONTENT_ROOT>/versions/sha256:<64 lowercase hex>`. The Harness rejects symlinks, hard links and special files and loads `AGENTS.md`, `skills/`, and `prompts/`; it does not load package extensions. Storage must be immutable to the workload and remain available for active sessions and rollback. The Harness does not fetch OCI artifacts or recompute their manifests.
- For the current Go Box, materialize the same Agent Package v2 into its configured content root. Box verifies `a8s-package.json` and the complete immutable tree; the legacy `a8s.box.materialized/v1` format remains supported for existing local fixtures. If the Box canonical path differs, set `box.contentRoot` at prepare. Neither sync API copies files. Mount Box content read-only at `/agent` for shell commands that use logical Skill paths; Box's file API also understands that prefix. Pi sees a logical `/workspace`; file RPCs and the initial Bash cwd use paths relative to Box's configured work root. Absolute `/workspace/...` references *inside* shell commands still require that actual mount.
- `read`, `write`, `edit`, `bash`, `find`, `ls`, and `grep` use Box. `edit` sends an expected digest. Bash streams bounded bytes and queries/cancels using its original `executionId`; an ambiguous result is not a reason to resend Execute. `read` currently uses Box's bounded base64 JSON endpoint, not range/streaming file RPC. Search syntax and ignore behavior follow Box, not local `rg` or `fd`.
- The loader binds Pi's HTTP MCP, codemode, and tool-search extensions explicitly. HTTP MCP endpoints must use an origin allowed in `A8S_MCP_ORIGINS` (comma-separated) and cannot redirect or carry package credentials. Set a network egress policy separately. There is no Box stdio HTTP bridge yet; active stdio entries fail validation instead of spawning a local command.
- A Run pins its version at durable acceptance. Reload waits for the session to be idle, both `prompt()` and Pi `agent_settled`, and any tracked nested tool cleanup. One busy session does not block other sessions. If an accepted Run cannot confirm its tool outcome, it ends `outcome_unknown` rather than retrying. Reconnecting a transport or resyncing content is not a replay of a tool or prompt.
- `<A8S_SESSION_ROOT>/harness.jsonl` stores Run receipts and cursor events together; `sessions/<sessionId>.jsonl` is Pi's native transcript. On restart, call `prepare` again with the same Workspace; active receipts are finalized as interrupted or unknown, and incomplete context is abandoned on a separate Pi branch. New Runs restore from disk and re-verify their version against this Box process before prompting. If only Box restarts while Harness stays up, call version sync again before admitting tools. Logs/transcripts contain conversation and tool data and must stay private.

This skeleton does not implement Pod provisioning, cross-process volume locks or epoch fencing, distributed recovery, event push subscriptions, retention/compaction of the Harness journal, interaction APIs, or live Box activity attestation. Drain is a Harness-side quiescence operation, not Box activity attestation; it refuses to acknowledge quiescence if this process observed unconfirmed tool work. Provider retry and automatic Pi compaction are disabled for this initial runtime.
