# Pi Agent hosting implementation status

Status recorded on **2026-11-27**. This is an experimental P0/P1 implementation,
not the supported Codex runtime described in the main project guides.

## Fixed Harness mode

The new Pi path fixes `ServiceKind` to `pod`. One Workspace owns exactly one
Harness binding and one Box binding. Multiple Sessions share that pair; one
Session accepts at most one active or unresolved Run. There are no replicas,
standbys, cross-instance takeover, or disaster-recovery claims.

| Module | Implementation |
| --- | --- |
| `agentpkg/` | Validated `a8s.package/v2` source, normalized manifest and file digests, deterministic local OCI layout, verified read-only materialization |
| `cmd/a8s-agent/` | Local `validate`, `build`, `inspect`, and `materialize` commands |
| `runtime/pi/` | Pi SDK 1.6.1 Harness, multiple Sessions, asynchronous Runs, native JSONL persistence, durable Harness event journal, versioned resources and idle reload |
| `box/` | Bearer-authenticated file/search/command API, execution receipts and cancellation, atomic writes, controlled MCP process manager |
| `platform/` | Single-replica domain service, CAS Store, request replay/conflict handling, one-to-one Workspace bindings, content rollout and event reconciliation |
| `platform/platformconnect/` | Public Connect adapter with scoped authorization, safe projections and opaque event cursors |
| `sdk/ts/` | Namespaced Platform types and Agent/Workspace/Session/Run clients sharing bounded transport |

Content activation materializes an immutable version before making it available.
A Run keeps its AgentVersion. A busy Session reloads only after it settles;
content activation does not replace the Box or advance its epoch.

## Public RPC coverage

Implemented using the current domain service:

- Agent: `PublishAgent`, `GetAgent`, `ListAgentVersions`, `RollbackAgent`.
- Workspace: `CreateWorkspace`, `GetWorkspace`, `ListWorkspaces`,
  `UpdateWorkspaceAgent`, `SetWorkspaceDesiredState`.
- Session: `CreateSession`, `GetSession`, `ListSessions`.
- Run: `SendMessage`, `GetRun`, `LookupRun`, `CancelRun`, `SubscribeEvents`.

`ReadSession`, `ForkSession`, `DeleteWorkspace`, and `RespondInteraction` pass
authorization and then return `Unimplemented`. They are not partially simulated.

The development server uses in-memory storage and loopback by default. The host
must inject authorization, verified package resolution, exclusive binding
reservation, and reconciliation scheduling. Internal endpoints and credentials
must not be exposed in public resources.

## Verification

The merged tree passes:

```sh
make build
make check
make binaries
buf lint
pnpm --dir sdk/ts check
pnpm --dir sdk/ts build
node --test sdk/ts/test/*.test.mjs
pnpm --dir runtime/pi typecheck
pnpm --dir runtime/pi test
pnpm --dir runtime/pi test:local
pnpm --dir runtime/pi build
```

`test:local` builds and starts the real Go Box on a random loopback port and uses
the real Pi SDK Harness with a fake model stream. It verifies all seven remote
Workspace tools, command receipts/cancellation, file placement, and hot update
from v1 to v2 while retaining Session history. It does not consume model tokens.

## k3s validation

The fixed-binding smoke assembly was deployed to an existing test namespace on
k3s using separate `pi-smoke-*` resources. Existing model/API Secrets were
referenced without copying their values. The public Connect/SDK flow completed:

1. Publish Agent Package v1, create the one-to-one Workspace and a Session.
2. A real `gpt-6.2-sol` Run used remote write/read tools and produced
   `pi-smoke-result.txt` in Box.
3. Publish v2 on the same Workspace, then run the same Session on v2; the model
   returned the v2-only instruction marker.
4. Harness, Box and Platform remained single Running Pods with zero restarts;
   both immutable content versions and the Pi Session JSONL remained present.

A separate `pi-chat` Deployment serves the generic Web demo in `web/pi-chat/`.
A headless browser created a Session through the Web backend, sent a Workspace
prompt, received streamed events, and completed with no browser errors. The real
Agent created and read `/workspace/hello.txt`; Box contained `Hello Pi`. The UI
supports Workspace/Session selection, new conversations, cancellation, usage,
run failures, and SSE replay/reconnect. Platform credentials remain server-side.

The scripts are `scripts/pi-smoke-build.sh`, `scripts/pi-smoke-deploy.sh`, and
`scripts/pi-smoke-client.mjs`. They require an operator-supplied registry,
namespace, immutable images, and existing secret references. This is recorded
manual validation, not a production installation or automated live CI suite.

## Optional Box scale-to-zero

A fixed-binding Platform can opt into [Cellbox checkpoint/restore](pi-cellbox-idle.md)
for a pre-provisioned Box. The default k3s smoke Deployment remains unchanged.

## Optional PostgreSQL Thread mode

The [durable Pi gateway and Worker](../cmd/a8s-pi-durable/README.md) share a
PostgreSQL queue, a committed Pi snapshot per Session, and an event stream for
a pre-provisioned Workspace. A different Worker can run the next turn using the
same Box. Lease expiry holds the Workspace until an operator confirms isolation.
This mode uses a pinned AgentVersion and a running Box. See the
[Thread design](../plan/pi-durable-thread-workers.md) for transaction boundaries.

## Remaining work

- PostgreSQL Store support for the full Agent publishing and Workspace lifecycle.
- Kubernetes/Cellbox provisioning and exclusive storage wiring.
- OCI fetching in Harness/Box; verified Agent Package v2 materialization is shared by
  Platform, Harness, and Box.
- Box stdio MCP streaming bridge and credential broker.
- Live Cellbox scale-to-zero validation, production provisioning and recovery
  for uncertain lifecycle operations, and controlled Harness/Box replacement.
- Public Session history/fork, Workspace deletion, and Interaction execution.
- Retention/GC, production egress policy, quotas and deployment packaging.
- CoCell adapter and legacy Codex migration.

Do not represent the current P0/P1 path as production-ready or claim active Run
recovery. Unexpected runtime loss still requires explicit reconstruction; unknown
inputs and side-effecting tools are never automatically replayed.
