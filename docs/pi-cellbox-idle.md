# Pi Box scale-to-zero with Cellbox

The a8s Pi Platform can suspend a **pre-provisioned Cellbox** after the entire
Workspace is idle. This is opt-in and scales only the Box between one and zero.
The Platform and Harness stay running. All Sessions keep their original Box
binding and history. Runtime checkpoint/restore and node placement belong to
Cellbox; a8s owns the admission gate and the idle timeout.

## Configure a fixed-binding test installation

The default `scripts/pi-smoke-deploy.sh` path still uses a plain Box Deployment
and **does not enable this feature**. For a separate opt-in installation:

1. Provision a dedicated Box with a Cellbox `resumable-k8s-pod` profile, using a
   revision configured to start `a8s-box` on port 8091 (or your chosen port).
   Give `a8s-box` the same Workspace ID as the Platform, a private execution
   state directory, workspace storage, and a read-only view of the directory
   where the Platform materializes package `versions/`. Inject the existing Box
   bearer credential by your installation's secret mechanism. Do not put it in
   a template run command, revision, image, or package.
2. Provide a **private stable HTTP origin** for that specific Box API, spanning
   checkpoint restore and warm-pool Pod reuse. For example, use an operator-owned
   Service following the Cellbox resource UID and its serving label; do not
   point a8s at a Pod IP, shared service with multiple Box backends, or the
   legacy smoke Box. Keep Box tool access exclusive to this Harness while scale
   to zero is enabled. Do not configure Cellbox's independent `httpService`
   idle policy on the same Box: raw HTTP traffic cannot see an active model turn.
3. In a separate smoke deployment point Platform at that origin and inject its
   Cellbox configuration. Keep the existing Harness, package and token setup;
   `A8S_SMOKE_BOX_IMAGE` must match the image selector in the published package.
   Start the Box before `CreateWorkspace`. No Cellbox provisioning or deletion
   is performed by the smoke binary.

| Environment variable (Platform process) | Purpose |
| --- | --- |
| `A8S_BOX_IDLE_AFTER` | Go duration, e.g. `15m`; empty or `0s` disables automatic suspend. |
| `A8S_CELLBOX_ID`, `A8S_CELLBOX_OWNER_KEY` | Exact pre-provisioned Box ID and its owner key. |
| `CELLBOX_API_URL`, `CELLBOX_CLIENT_ID`, `CELLBOX_CLIENT_TOKEN` | Management origin, owning client namespace, and bearer credential if required by the gateway. Keep the credential server-side. |
| `A8S_BOX_URL`, `A8S_BOX_TOKEN` | Private stable application origin and the Box API's separate bearer credential. |
| `A8S_CELLBOX_WAIT_PORT` | TCP readiness port, defaults to `8091`. |
| `A8S_BOX_CONTENT_ROOT` | Optional Box-only absolute path to the same materialized content, if the Box and Harness mount it at different paths. |

The opt-in Platform gives suspend/wake up to 90 seconds. Set the caller and
any proxy to allow a longer deadline; for Pi Chat set
`A8S_REQUEST_TIMEOUT_MS=100000` on its backend. Typical warm resume is expected
to be faster but there is no application latency guarantee.

## Behavior and limits

- A policy tick checks the idle interval across all Sessions, refuses to suspend
  with an active or outcome-unknown Run, and asks Harness to confirm tool cleanup
  and Session maintenance are idle. A Workspace CAS fences suspension against
  competing admissions and content syncs. The Box must not have out-of-band
  clients submitting tools independently of the Platform.
- A new `CreateSession` or `SendMessage` waits for an in-flight suspend/wake,
  restores if needed, and verifies authenticated health for the same Workspace
  before admission. The Cellbox generation advances, not the a8s binding epoch.
  Read APIs, event replay, request-key replays and version publication do not
  wake the Box. Content queued during sleep is reconciled after waking.
- If a lifecycle result is ambiguous, a8s closes admission for the Box and
  does not resubmit the operation or prompt. An operator must inspect Cellbox
  state and explicitly recover. In the in-memory smoke assembly, recover the
  exact Box to running first, then reconstruct Platform records as required;
  this is not transparent recovery and cannot restore old public cursors.
- This is same-node process checkpointing, not backup, migration, or active
  Run recovery. The option is not a production Kubernetes provisioner or an
  authenticated multi-tenant deployment.
