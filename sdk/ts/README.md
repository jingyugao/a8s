# a8s TypeScript SDK

`createA8sClient(transport, options)` retains the existing `control` and `execution` clients. Pi Platform types and service descriptors are exported under `platform`; clients are available under `client.platform.agent`, `.workspace`, `.session`, and `.run`.

```ts
import { platform, RequestError } from "@a8s/sdk";
import { createNodeA8sClient } from "@a8s/sdk/node";

const client = createNodeA8sClient("http://127.0.0.1:8091");
const scope: Pick<platform.Scope, "tenantId" | "projectId"> = {
  tenantId: "tenant", projectId: "project",
};
const input = { scope, sessionId: "existing-session", requestKey: "stable-key", text: "Hello" };
try {
  await client.platform.run.sendMessage(input);
} catch (error) {
  if (!(error instanceof RequestError) || !error.outcomeUnknown) throw error;
  // Query the original Session and key; do not redispatch to recover it.
  await client.platform.run.lookupRun({ scope, sessionId: input.sessionId, requestKey: input.requestKey });
}
```

The example requires a host with a configured existing Session; the default loopback server has no package verification or provisioning. Unary calls share the SDK timeout and header handling. Typed Platform errors are available as `RequestError.platformDetail`, separate from the legacy `detail`. The SDK neither generates keys nor retries mutations. For `subscribeEvents`, supply an abort signal or stream timeout, and resume with the last processed `event.id` from the same scope and target.

```sh
pnpm --dir sdk/ts check
pnpm --dir sdk/ts build
node --test sdk/ts/test/platform.test.mjs
```
