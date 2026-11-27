# Pi Platform core (single replica)

This package has no dependency on generated public contracts, Kubernetes, a registry, or model services. The host must authorize the tenant/project and resource, verify and materialize the package, reserve a dedicated Harness and Box, and inject a `Store` and `RuntimeResolver` into `NewService`. Do not expose the Go records as a public API: they include internal binding endpoints. Credentials are used only for the internal call, not stored.

## Assembly

1. Call `PublishAgent` with verified package and manifest digests, the sandbox declaration and a request key. Each version is immutable. `RollbackAgent` selects an existing version. The store updates all `followLatest` desired pointers atomically; a `fixed` Workspace changes only on an explicit `UpdateWorkspaceVersion`.
2. Call `CreateWorkspace` with stable scoped identity and two trusted, exclusive bindings (initial epoch 1). A host retry must pass the same reservation, not provision a new environment. `RuntimeResolver` routes to the recorded Harness and provides the Box bearer token plus separate content and session roots. The version directory is `<contentRoot>/versions/<manifestDigest>`, using the complete `sha256:…` digest. The host makes it available to both runtimes. A changed sandbox requires replacement, not hot sync.
3. `CreateSession` and `SendMessage` write intent before calling Harness. The request key is scoped to the enclosing Agent or Workspace and operation; send keys are scoped further to Session, cancel keys to Run. Same-key replays do not call Harness again. One unresolved or active Run blocks new input to that Session, not to others. Hot sync waits for in-flight start/create calls but not for known running Runs.
4. Schedule `SyncEvents`/`ReconcileExecution` and `ReconcilePendingVersion` in the host. `GetRun`, `LookupRun` and `QueryEvents` only read storage. `RefreshRun` queries the original Harness by ID; a timeout or 404 is not evidence that it is safe to retry or rebind. `QueryEvents` supports an exclusive, Workspace-local cursor and optional Session or Run filter. The public adapter should encode the scope and stream identity in its opaque cursor, and use `Store.WorkspaceForSession` / `WorkspaceForRun` for ID-based lookup. Do not silently use a cursor from another scope.
5. `SetWorkspaceDesiredState(Offline)` closes admission and drains a quiescent Workspace. It does not claim writer release, delete data, restart processes, or advance any epoch. `FinalizeLostBinding` is for a trusted observer with evidence that the original binding was lost; it quarantines the Workspace and finishes active Runs without redispatch. An ambiguous prepare/sync/drain remains blocked for external investigation.

`platform/harnesshttp` implements the private bearer-authenticated HTTP adapter (including bounded reads and deadlines). `storage.PlatformMemory` implements the CAS contract in a single process; it and the loopback-only `a8s-platform` diagnostic command are for development. `storage/platform.sql` is the proposed durable schema, not a deployed migration or an implemented PostgreSQL backend.

```sh
go test ./platform/... ./storage/... ./cmd/a8s-platform/...
go vet ./platform/... ./storage/... ./cmd/a8s-platform/...
go run ./cmd/a8s-platform -listen 127.0.0.1:8091
```

The debug command only exposes `GET /healthz` and `GET /debug/status` as JSON. Connect wiring, deployment, artifact integration, provisioning, durable production storage, automatic recovery/wake and controlled replacement are outside this package.
