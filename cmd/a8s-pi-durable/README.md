# Durable Pi Threads

`a8s-pi-durable` serves one pre-provisioned Workspace. Its gateway mounts
Workspace `GetWorkspace` and `ListWorkspaces`, plus the Pi Session and Run
Connect services. The bearer authorizes only the configured Workspace and its
children. The Pi Chat backend can use this gateway with `A8S_ENDPOINT`, the
gateway bearer as `A8S_TOKEN`, and the same tenant and project.

1. Provision the [Pi Platform PostgreSQL schema](../../storage/platform.sql)
   in a dedicated database and one exclusive, running [Box](../../box/README.md) with the same
   Workspace ID. The gateway checks the schema at startup. The Box content
   directory must hold the same read-only version as the Worker, via a shared
   mount or separate verified materialization. Keep writer access exclusive
   to this Workspace and turn off other schedulers for this Box.
2. Build the Pi runtime with `pnpm install --frozen-lockfile` and
   `pnpm build` under `runtime/pi`. Set the shared and registration
   environment variables below, then run
   `go run ./cmd/a8s-pi-durable -role register`. It verifies the pinned local
   OCI package and checks the authenticated Box Workspace identity before
   registering the binding. Repeating identical registration is safe.
   Start with an Agent Package that uses Box tools and has no MCP servers.
3. Set the gateway and Worker variables for the roles you want. Run
   `go run ./cmd/a8s-pi-durable -role both` for one combined process, or
   start `-role gateway` and one or more `-role worker` processes separately.
   Give each Worker its own ID and private state root. All replicas for
   this Workspace use the same PostgreSQL database, pinned Agent Version,
   and Box. The Worker verifies or materializes the local content before
   claiming work. The gateway defaults to `127.0.0.1:8096`. Terminate TLS in
   front of it when exposing it beyond loopback.
4. Create a Session with its Workspace ID. `SendMessage` returns
   `ACCEPTED` after the Run is durably queued. Use `SubscribeEvents`
   to observe `RUNNING` and the final outcome. Reconnect to the same
   target using the last processed cursor. Keep the cursor key consistent
   across gateway restarts and replicas.

Installations using the earlier `sessions.context_jsonl` schema use
[`pi_threads_v2.sql`](../../storage/pi_threads_v2.sql). Stop the durable
gateway and workers, then apply the migration with `psql -X -v ON_ERROR_STOP=1 -f`.
The script checks active leases, preserves event IDs, and verifies the bytes
of every migrated Session before dropping the old snapshot column.

| Roles | Environment | Purpose |
| --- | --- | --- |
| All | `A8S_PI_DATABASE_URL`, `A8S_TENANT`, `A8S_PROJECT`, `A8S_PI_WORKSPACE_ID` | Database and exact Workspace scope |
| Register, Worker | `A8S_PI_AGENT_ID`, `A8S_PI_AGENT_VERSION_ID`, `A8S_PI_PACKAGE_LAYOUT` | Fixed Agent Version and absolute path to a verified local OCI layout |
| Register, Worker | `A8S_PI_PACKAGE_REF`, `A8S_PI_PACKAGE_DIGEST`, `A8S_PI_MANIFEST_DIGEST` | Package reference and canonical SHA-256 pins |
| Register, Worker | `A8S_BOX_ID`, `A8S_BOX_URL`, `A8S_BOX_TOKEN` | Dedicated Box ID, HTTP origin, and bearer |
| Worker | `A8S_PI_CONTENT_ROOT`, `A8S_PI_STATE_ROOT`, `A8S_PI_SCRIPT`, `A8S_PI_WORKER_ID` | Absolute content and private state directories, absolute `runtime/pi/dist/durable-main.js` path, and unique Worker ID |
| Worker | `A8S_MODEL_PROVIDER`, `A8S_MODEL_ID`, `A8S_MODEL_API_KEY` | Pi model and credential |
| Worker, optional | `A8S_BOX_CONTENT_ROOT`, `A8S_PI_NODE`, `A8S_MODELS_PATH` | Box-side path when mounts differ, Node executable, and absolute model config path |
| Worker, optional | `A8S_PI_HEARTBEAT`, `A8S_PI_LEASE`, `A8S_PI_RUN_TIMEOUT`, `A8S_PI_POLL_INTERVAL` | Go durations, defaulting to `10s`, `45s`, `15m`, and `1s` |
| Gateway | `A8S_PI_GATEWAY_TOKEN`, `A8S_PI_CURSOR_KEY` | Bearer and separate persistent 32-byte hex-encoded signing key |

## Confirming isolation

PostgreSQL caps each lease at one minute after the earlier of the Run deadline
or the first cancellation request. This gives the Worker time to reconcile Box
operations. Lease expiry checks continue while its Pi child is cleaning up.

After a lost Worker, the expired Run holds the Workspace in `BLOCKED`.
A trusted operator first confirms that the old Worker and all Box mutations
it dispatched have stopped or are safely isolated. Then run
`go run ./cmd/a8s-pi-durable -role confirm-isolation` with the shared
environment, `A8S_PI_RUN_ID` for the blocked Run, and a short private
`A8S_PI_ISOLATION_EVIDENCE` describing how isolation was confirmed. This
preserves the Run's `OUTCOME_UNKNOWN` and allows the next queued Run to
start from the last committed Pi context.
