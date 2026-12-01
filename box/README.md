# `a8s-box`: single-Workspace execution proxy (P0/P1)

Linux only. Requires `/bin/bash`, `/proc` with `/proc/self/fd`, and Linux 5.8+
with `openat2`, `faccessat2` and `waitid` allowed by the runtime. This is an
**internal API**, not an internet-facing service or a host sandbox.

## Local start

From the repository root, as a non-root user, with trusted callers and commands:

```sh
boxdir=$(mktemp -d)
mkdir -m 700 "$boxdir/work" "$boxdir/state"
mkdir -p "$boxdir/content/versions"
export A8S_BOX_TOKEN=$(openssl rand -hex 24)
go run ./cmd/a8s-box --workspace-id demo \
  --work-root "$boxdir/work" --state-root "$boxdir/state" \
  --content-root "$boxdir/content"
```

In another shell with the same token, use `Authorization: Bearer $A8S_BOX_TOKEN`
for all endpoints including health. For example:

```sh
curl -fsS -H "Authorization: Bearer $A8S_BOX_TOKEN" http://127.0.0.1:8091/healthz
curl -fsSN -H "Authorization: Bearer $A8S_BOX_TOKEN" \
  -H 'Content-Type: application/json' --data '{"executionId":"demo-1","command":"printf hello","cwd":".","timeoutSeconds":10}' \
  http://127.0.0.1:8091/v1/execute
```

Listen defaults to `127.0.0.1:8091`. For local tests, `--listen 127.0.0.1:0`
selects a free port atomically; the bound address is reported on stdout as
`a8s-box listening on <address>`. `--help` lists size, count and timeout flags.
Roots must exist, be canonical absolute paths and not overlap; state
must be a dedicated private directory (`0700`). Run a single Box per Workspace
and reuse its state root across orderly restarts. An exclusive state-directory
lease prevents two Box processes from opening the same receipt store.

## HTTP response shapes

The request fields are those in the Pi module plan. Failures use
`{"error":{"code":"…","message":"…"}}`. Main responses:

| Route | Response |
| --- | --- |
| `GET /healthz` | `{healthy}` |
| `POST /v1/execute` | NDJSON `accepted`, zero or more `output`, then `completed`; each has `executionId`, `type`, and a monotonic `sequence` |
| `GET /v1/executions/{executionId}`, `POST …/cancel` | `{executionId,status,acceptedAt,completedAt?,exitCode?,truncated,output}`; `output` is `{sequence,stream,contentBase64}[]` |
| `POST /v1/files/read` | `{contentBase64,mimeType,digest}` |
| `POST /v1/files/write` | `{digest}` |
| `POST /v1/files/mkdir`, `POST /v1/files/access` | `{ok:true}` or an error; `access` checks an existing path using the HTTP service identity |
| `POST /v1/files/stat` | `{name,type,size,mode,modifiedAt}`; `type` is `file` or `directory` |
| `POST /v1/files/list` | `{entries,truncated}`; entries use the `stat` shape |
| `POST /v1/files/glob` | `{paths,truncated}`; paths relative to `cwd` |
| `POST /v1/files/grep` | `{matches,truncated}`; matches are `{path,line,text,before?,after?}`, with 1-based line numbers |
| `POST /v1/versions/sync` | `{id,digest,status:"available",path}` |

Relative paths are relative to the Workspace. Absolute paths must be inside the
configured Workspace or a verified version (including under the logical
`/agent/versions/` prefix). File APIs and the initial command cwd reject `..`,
symlinks and nested mounts. File operations reject hard links and special files.
`mkdir` creates parents; `write` requires a parent already exists. `write`
publishes via same-filesystem atomic rename. The optional lowercase SHA-256
`expectedDigest` compares existing bytes under the Box write lock (409 on
absence/mismatch); it does not serialize writes by shell or external programs.
A durability error after rename does not prove the write did not take effect.

`glob` uses Go `path.Match` per component plus a whole `**` component for
recursive matching; a basename-only pattern matches at any depth. `ignore` is
an array of globs, and a matched directory is pruned. `grep` uses Go regular
expressions (or quoted literal text), skips files with NUL bytes, and returns
paths relative to the search directory (or a basename for a single input file).
It does not invoke a subprocess or interpret patterns as shell. Search bounds
include entry, depth, result, input and output budgets; `truncated` signals that
results may be incomplete. No implicit `.gitignore` handling.

## Execution semantics

- Box fsyncs an acceptance receipt before launch. It stores a payload fingerprint
  rather than the command or environment. A repeated ID with the same normalized
  payload subscribes to the original execution and receives retained events from
  the beginning; different payloads conflict. A change to the server's default
  timeout does not change the fingerprint of an omitted `timeoutSeconds`.
- Outputs carry `stream` (`stdout` or `stderr`), `data` (UTF-8 text for display)
  and `contentBase64` (authoritative bytes). Sequence numbers reflect Box's
  capture order; independent pipes cannot reconstruct the original cross-stream
  syscall order. After reaching the byte or chunk cap, Box drains but does not
  retain excess bytes. The terminal event contains `status`, `exitCode` when
  known, and `truncated` when output was discarded.
- Statuses are `accepted`, `running`, `completed` (zero exit), `failed`,
  `cancelled`, `timed_out`, and `outcome_unknown`. Cancel is asynchronous; poll
  GET for the terminal snapshot. Disconnect does not cancel. Box persists the
  terminal snapshot with retained output; live output is not crash-durable.
  After restart an unfinished acceptance becomes `outcome_unknown`. No saved
  command is automatically relaunched. A full store returns `503 record_capacity`
  before accepting a new ID.
- Pi uses time-scoped IDs of the form `a8s-pi-v1-<Unix milliseconds>-<UUIDv4>`.
  Box accepts a new time-scoped ID within five minutes of its issue time. At
  capacity it can reclaim a known terminal receipt after the admission window
  and `--receipt-retention` time since completion have both elapsed. Retention
  defaults to 24 hours. Set it to `0` to keep these receipts indefinitely.
  Existing opaque receipts and `outcome_unknown` receipts are retained.
  Box persists the cutoff before removing a receipt. A retired ID returns
  `410 execution_expired` even after restart or a backwards clock adjustment.
  Keep the watermark with the rest of the Box state directory.
- Only allowlisted request env keys pass to the shell, plus fixed `PATH` and
  `HOME`. The bearer and ambient environment are not inherited. Logs and error
  bodies do not include request content. Command output is not a secret filter.
- Cancel, timeout, normal exit and orderly Box shutdown kill remaining members of
  the managed process group. The concurrency cap counts managed groups, not
  descendants. Detached processes, process-tree/PID quotas and crash-wide group
  cleanup require a separate container/cgroup supervisor; the process-group
  API does not provide proof that an old Box's workload has stopped.

**Isolation:** The shell is deliberately a command API. HTTP path restrictions
are not OS restrictions on what that shell can open. For untrusted workloads,
a separate sandbox must supply filesystem, read-only content mounts, PID,
network and resource isolation. A root Box must specify a dedicated non-root
`--child-uid` and `--child-gid`; make the Workspace writable by that identity and
protect all root directories' ancestors. Box clears supplementary groups and
starts children with `no_new_privs`. Root/child separation is not a replacement
for sandboxing. Same-UID mode is only for trusted local use; commands in it can
otherwise compromise the Box process, token, state and content. Do not expose
this listener publicly; inter-Pod transport authentication/encryption is an
integration concern.

## Materialized version contracts

Box accepts both the local `a8s.box.materialized/v1` manifest below and a verified
`a8s-package.json` using `a8s.package/v2`. For Agent Package v2, the version
digest is the SHA-256 of the exact canonical `a8s-package.json` bytes, matching
the package manifest digest. Box still verifies the complete immutable tree.

## Local materialized version contract

`version.sourcePath` must exactly equal `<content-root>/versions/<digest>`.
`version.digest` is `sha256:<lowercase hex>` of the **exact UTF-8 bytes** of
`a8s-box-version.json` at the root of that directory — **not** an OCI package
or image digest. Example manifest (the hash shown is for a zero-byte file):

```json
{
  "schemaVersion": "a8s.box.materialized/v1",
  "files": [
    {"path":"AGENTS.md","size":0,"mode":292,"digest":"sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}
  ]
}
```

Supply a nonempty list of files sorted by canonical relative path, with byte
size, exact SHA-256, and numeric mode `292` (`0444`) or `365` (`0555`). Manifest
mode is `0444`, version directories `0555`. Box checks the complete tree,
including its directory name/manifest digest, hashes, sizes, modes, and absence
of undeclared entries, links, and special files. Explicit credential names and
private-key markers are rejected; this is not general secret detection. The
parent tree must come from a trusted materializer on storage immutable to the
workload; the HTTP API neither copies from arbitrary paths nor mounts them. No
path below an unsynced version is exposed through file APIs or accepted as a
command cwd. Sync pins a verified directory for this Box lifetime; re-sync after
restart. An in-place mutation is not supported. The logical `/agent/…` alias
works for HTTP paths and Execute cwd; a shell using an absolute `/agent/…`
argument needs the actual content mount at `/agent`.

## MCP and remaining integration

`Server.ProcessManager()` is an internal stdio lifecycle API. Trusted code
registers fixed absolute argv and an explicit allowlisted environment per
version/server. `Start`, `Stop`, `StopSession`, and `Close` manage keyed
instances (`session + agentVersion + server`); no implicit restart of an
exited instance. A consumer must drain `Stdout` and must call `Stop` when it
releases the handle; stderr is not relayed. The HTTP `/v1/mcp/stdio` bridge and
credential resolver are intentionally absent. OCI/package-v2 registry fetching,
Binding/epoch fencing, activity/drain, receipt retention/GC, and integration
with Platform provisioning are not implemented here. `pnpm test:local` in
`runtime/pi` exercises this binary with the real Pi SDK Harness and a fake
model stream.

```sh
go test ./box/... ./cmd/a8s-box/...
go test -race ./box/... ./cmd/a8s-box/...
go vet ./box/... ./cmd/a8s-box/...
```
