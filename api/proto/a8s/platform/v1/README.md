# a8s Platform v1 contract

This is the public Connect contract for Pi-hosted Agents. Go types live in
`api/gen/a8s/platform/v1`, Go Connect clients and handlers in
`api/gen/a8s/platform/v1/platformv1connect`, and TypeScript message and service
schemas in `sdk/ts/src/gen/a8s/platform/v1/platform_pb.ts`. This contract does
not expose Pi-native objects, Box endpoints, or credential values.

- **AgentService** publishes a verified package as an immutable AgentVersion,
  reads Agents, lists versions and rolls back to an existing version. The OCI
  manifest digest and Agent Package config digest have distinct fields.
- **WorkspaceService** creates, reads, lists and deletes Workspaces, sets the
  version policy (`FOLLOW_LATEST` or `FIXED`) and sets the desired state
  (`ONLINE` or `OFFLINE`). Observed status, including `IDLE`, is separate.
- **SessionService** creates Sessions in an explicit Workspace or the Agent's
  default Workspace, and reads, lists and forks session history. Reading does
  not wake a Workspace's execution environment.
- **RunService** accepts input, looks up the original Run by Session and request
  key, reads or cancels it, accepts interaction responses and streams typed
  events. `after_event_id` is an exclusive cursor, not an execution retry.

Scope authorization, validation, durable idempotency, event persistence and
rollout are responsibilities of the Platform service implementation, not of
these generated clients or message types.

Regenerate only this package from the repository root:

```sh
buf lint --path api/proto/a8s/platform/v1
buf generate --path api/proto/a8s/platform/v1
buf generate --template sdk/ts/buf.gen.yaml --path api/proto/a8s/platform/v1
```
