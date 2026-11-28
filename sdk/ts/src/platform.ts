import type { DescMethodUnary, DescService } from "@bufbuild/protobuf";
import { createClient, type Transport } from "@connectrpc/connect";
import { AgentService, WorkspaceService, SessionService, RunService } from "./gen/a8s/platform/v1/platform_pb.js";

export function createPlatformClients(transport: Transport) {
  return {
    agent: createClient(AgentService, transport),
    workspace: createClient(WorkspaceService, transport),
    session: createClient(SessionService, transport),
    run: createClient(RunService, transport),
  };
}

const services = new Set<DescService>([AgentService, WorkspaceService, SessionService, RunService]);

export function isPlatformService(service: DescService): boolean {
  return services.has(service);
}

const mutations = new Set<DescMethodUnary>([
  AgentService.method.publishAgent, AgentService.method.rollbackAgent,
  WorkspaceService.method.createWorkspace, WorkspaceService.method.updateWorkspaceAgent,
  WorkspaceService.method.setWorkspaceDesiredState, WorkspaceService.method.deleteWorkspace,
  SessionService.method.createSession, SessionService.method.forkSession,
  RunService.method.sendMessage, RunService.method.cancelRun, RunService.method.respondInteraction,
]);

export function isPlatformMutation(method: DescMethodUnary): boolean {
  return mutations.has(method);
}
