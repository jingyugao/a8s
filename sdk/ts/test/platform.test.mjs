import assert from "node:assert/strict";
import test from "node:test";
import { Code, ConnectError } from "@connectrpc/connect";
import { createA8sClient, platform, RequestError } from "../dist/index.js";

const scope = { tenantId: "tenant", projectId: "project" };

test("namespaced clients share bounded unary transport, without retrying", async () => {
  const seen = [];
  const transport = {
    async unary(method, signal, timeoutMs, headers, input) {
      seen.push({ method, signal, timeoutMs, headers, input });
      throw new ConnectError("deadline", Code.DeadlineExceeded);
    },
  };
  const client = createA8sClient(transport, { requestTimeoutMs: 25, headers: { "x-identity": "test" } });
  const opts = { timeoutMs: 100, headers: { "x-context": "override" }, signal: new AbortController().signal };
  for (const [send, method] of [
    [client.platform.agent.publishAgent, platform.AgentService.method.publishAgent],
    [client.platform.workspace.createWorkspace, platform.WorkspaceService.method.createWorkspace],
    [client.platform.session.createSession, platform.SessionService.method.createSession],
    [client.platform.run.sendMessage, platform.RunService.method.sendMessage],
  ]) {
    const before = seen.length;
    await assert.rejects(send({ scope, requestKey: "original" }, opts), (err) =>
      err instanceof RequestError && err.outcomeUnknown && err.requestKey === "original");
    assert.equal(seen.length, before + 1);
    const call = seen.at(-1);
    assert.equal(call.method, method);
    assert.equal(call.timeoutMs, 25);
    assert.equal(call.signal, opts.signal);
    assert.equal(call.headers.get("x-identity"), "test");
    assert.equal(call.headers.get("x-context"), "override");
  }
  await assert.rejects(client.platform.run.lookupRun({ scope, sessionId: "s", requestKey: "original" }), (err) =>
    err instanceof RequestError && !err.outcomeUnknown && err.resourceId === "s");
});

test("explicit outcome_unknown and conflicts keep their category", async () => {
  const fail = (code, category) => createA8sClient({
    async unary() { throw new ConnectError("safe error", code, { "a8s-error-code": category }); },
  });
  await assert.rejects(fail(Code.Unknown, "outcome_unknown").platform.run.cancelRun({ scope, runId: "r", requestKey: "cancel" }), (err) =>
    err instanceof RequestError && err.outcomeUnknown && err.category === "outcome_unknown" && err.resourceId === "r");
  await assert.rejects(fail(Code.Aborted, "conflict").platform.run.sendMessage({ scope, sessionId: "s", requestKey: "original" }), (err) =>
    err instanceof RequestError && !err.outcomeUnknown && err.category === "conflict");
});

test("typed Platform details do not collide with the legacy detail type", async () => {
  const client = createA8sClient({
    async unary() {
      const err = new ConnectError("fallback", Code.Unknown);
      err.details.push({ desc: platform.ErrorDetailSchema, value: { code: "outcome_unknown", message: "check original key" } });
      throw err;
    },
  });
  await assert.rejects(client.platform.run.lookupRun({ scope, sessionId: "s", requestKey: "original" }), (err) =>
    err instanceof RequestError && err.outcomeUnknown && err.message === "check original key" && err.detail === undefined && err.platformDetail.code === "outcome_unknown");
});

test("event stream preserves caller timeout, abort signal and opaque cursor", async () => {
  const controller = new AbortController();
  const client = createA8sClient({
    async stream(method, signal, timeoutMs, headers, input) {
      assert.equal(method, platform.RunService.method.subscribeEvents);
      assert.equal(signal, controller.signal);
      assert.equal(timeoutMs, 300);
      assert.equal(headers.get("x-identity"), "test");
      const [request] = await Array.fromAsync(input);
      assert.equal(request.afterEventId, "opaque");
      assert.deepEqual(request.target, { case: "runId", value: "r" });
      return { message: (async function* () {})(), header: new Headers(), trailer: new Headers() };
    },
  }, { requestTimeoutMs: 25, headers: { "x-identity": "test" } });
  const stream = client.platform.run.subscribeEvents({ scope, target: { case: "runId", value: "r" }, afterEventId: "opaque" }, { signal: controller.signal, timeoutMs: 300 });
  assert.deepEqual(await Array.fromAsync(stream), []);
});
