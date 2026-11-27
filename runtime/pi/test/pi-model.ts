import assert from 'node:assert/strict';
import type { TestContext } from 'node:test';
import { createAssistantMessageEventStream, type AssistantMessage, type Context, type ToolCall } from '@earendil-works/pi-ai';
import { ModelRuntime } from '@earendil-works/pi-coding-agent';
import { offlineModelRuntime, piSessionFactory } from '../src/pi-session.ts';

export const tool = (id: string, name: string, args: ToolCall['arguments']): ToolCall => ({ type: 'toolCall', id, name, arguments: args });

export async function scriptedModel(t: TestContext, reply: (call: number) => ToolCall | string) {
  const modelRuntime = await offlineModelRuntime();
  const model = modelRuntime.getModel('openai', 'gpt-4.1-mini'); // metadata only
  assert(model);
  const contexts: Context[] = [];
  // Substitute only model auth/transport. Pi still creates sessions and dispatches tools.
  t.mock.method(ModelRuntime.prototype, 'hasConfiguredAuth', () => true);
  t.mock.method(modelRuntime, 'streamSimple', (_model: unknown, context: Context) => {
    const response = reply(contexts.push(structuredClone(context)));
    const stream = createAssistantMessageEventStream();
    const message: AssistantMessage = {
      role: 'assistant', api: model.api, provider: model.provider, model: model.id, timestamp: Date.now(),
      usage: { input: 1, output: 1, cacheRead: 0, cacheWrite: 0, totalTokens: 2, cost: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, total: 0 } },
      content: [], stopReason: 'pending',
    };
    queueMicrotask(() => {
      stream.push({ type: 'start', partial: structuredClone(message) });
      if (typeof response === 'string') {
        message.content.push({ type: 'text', text: response });
        stream.push({ type: 'text_start', contentIndex: 0, partial: structuredClone(message) });
        stream.push({ type: 'text_delta', contentIndex: 0, delta: response, partial: structuredClone(message) });
        stream.push({ type: 'text_end', contentIndex: 0, content: response, partial: structuredClone(message) });
        message.stopReason = 'stop';
      } else {
        message.content.push(response);
        stream.push({ type: 'toolcall_start', contentIndex: 0, partial: structuredClone(message) });
        stream.push({ type: 'toolcall_end', contentIndex: 0, toolCall: response, partial: structuredClone(message) });
        message.stopReason = 'toolUse';
      }
      stream.push({ type: 'done', reason: message.stopReason, message });
    });
    return stream;
  });
  return { contexts, sessionFactory: piSessionFactory(async () => ({ modelRuntime, model })) };
}
