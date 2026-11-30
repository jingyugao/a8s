package platformconnect

import (
	"maps"
	"time"

	pb "github.com/jingyugao/a8s/api/gen/a8s/platform/v1"
	"github.com/jingyugao/a8s/platform"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func timestamp(t time.Time) *timestamppb.Timestamp {
	if t.IsZero() {
		return nil
	}
	out := timestamppb.New(t)
	if !out.IsValid() {
		return nil
	}
	return out
}

func versionMessage(v platform.AgentVersion) *pb.AgentVersion {
	return &pb.AgentVersion{Id: v.ID, AgentId: v.Agent.ID, PackageRef: v.PackageRef, PackageDigest: v.PackageDigest, ManifestDigest: v.ManifestDigest,
		SandboxSpec: &pb.SandboxSpec{ServiceKind: v.Sandbox.ServiceKind, Image: v.Sandbox.Image, Resources: maps.Clone(v.Sandbox.Resources)}, ModelPolicyRef: v.ModelPolicyRef, CreatedAt: timestamp(v.CreatedAt)}
}

func rolloutStatus(s platform.RolloutStatus) pb.RolloutStatus {
	switch s {
	case platform.RolloutPending:
		return pb.RolloutStatus_ROLLOUT_STATUS_PENDING
	case platform.RolloutAvailable:
		return pb.RolloutStatus_ROLLOUT_STATUS_AVAILABLE
	case platform.RolloutBlocked:
		return pb.RolloutStatus_ROLLOUT_STATUS_BLOCKED
	}
	return pb.RolloutStatus_ROLLOUT_STATUS_UNSPECIFIED
}

func workspaceMessage(w platform.Workspace) *pb.Workspace {
	out := &pb.Workspace{Id: w.ID, Name: w.ID, AgentId: w.AgentID, DesiredVersionId: w.DesiredVersionID, AvailableVersionId: w.AvailableVersionID,
		HarnessBindingId: w.Harness.ID, BoxBindingId: w.Box.ID, Epoch: w.Box.Epoch}
	switch w.VersionPolicy {
	case platform.Fixed:
		out.VersionPolicy = pb.VersionPolicy_VERSION_POLICY_FIXED
	case platform.FollowLatest:
		out.VersionPolicy = pb.VersionPolicy_VERSION_POLICY_FOLLOW_LATEST
	}
	switch w.DesiredState {
	case platform.Online:
		out.DesiredState = pb.WorkspaceDesiredState_WORKSPACE_DESIRED_STATE_ONLINE
	case platform.Offline:
		out.DesiredState = pb.WorkspaceDesiredState_WORKSPACE_DESIRED_STATE_OFFLINE
	}
	switch w.Status {
	case platform.WorkspaceCreating:
		out.Status = pb.WorkspaceStatus_WORKSPACE_STATUS_CREATING
	case platform.WorkspaceReady:
		out.Status = pb.WorkspaceStatus_WORKSPACE_STATUS_READY
	case platform.WorkspaceDraining:
		out.Status = pb.WorkspaceStatus_WORKSPACE_STATUS_DRAINING
	case platform.WorkspaceDrained:
		// Drained is not Stopped: there is no proof of writer release.
		out.Status = pb.WorkspaceStatus_WORKSPACE_STATUS_DRAINING
		out.Condition = &pb.ErrorDetail{Code: "drained", Message: "admission closed and drained; writer stop not verified"}
	case platform.WorkspaceBlocked:
		out.Status = pb.WorkspaceStatus_WORKSPACE_STATUS_BLOCKED
		out.Condition = &pb.ErrorDetail{Code: "not_ready", Message: "Workspace requires operator attention"}
	}
	if w.VersionUncertain {
		out.Status = pb.WorkspaceStatus_WORKSPACE_STATUS_BLOCKED
		out.Condition = &pb.ErrorDetail{Code: "outcome_unknown", Message: "version activation outcome unknown"}
	}
	return out
}

func sessionMessage(s platform.Session, running bool) *pb.Session {
	out := &pb.Session{Id: s.ID, WorkspaceId: s.Workspace.ID, AgentVersionId: s.AgentVersionID, CreatedAt: timestamp(s.CreatedAt)}
	// The contract has no creating, failed, or ambiguous status. Do not claim
	// their Sessions are Ready or that the remote Session was closed.
	if s.Status == platform.SessionReady {
		out.Status = pb.SessionStatus_SESSION_STATUS_READY
		if running {
			out.Status = pb.SessionStatus_SESSION_STATUS_RUNNING
		}
	}
	return out
}

func runStatus(status platform.RunStatus) pb.RunStatus {
	switch status {
	case platform.RunAccepted:
		return pb.RunStatus_RUN_STATUS_ACCEPTED
	case platform.RunRunning:
		return pb.RunStatus_RUN_STATUS_RUNNING
	case platform.RunCompleted:
		return pb.RunStatus_RUN_STATUS_COMPLETED
	case platform.RunFailed:
		return pb.RunStatus_RUN_STATUS_FAILED
	case platform.RunCancelled:
		return pb.RunStatus_RUN_STATUS_CANCELLED
	case platform.RunInterrupted:
		return pb.RunStatus_RUN_STATUS_INTERRUPTED
	case platform.RunOutcomeUnknown:
		return pb.RunStatus_RUN_STATUS_OUTCOME_UNKNOWN
	}
	return pb.RunStatus_RUN_STATUS_UNSPECIFIED
}

func outcomeDetail(code string) *pb.ErrorDetail {
	var message string
	switch code {
	case "HARNESS_RESTART":
		message = "runtime restarted during execution"
	case "TOOL_OUTCOME_UNKNOWN":
		message = "tool execution outcome unknown"
	case "CANCEL_REQUESTED":
		message = "execution cancellation requested"
	case "PROMPT_OR_SESSION_FAILED":
		message = "input execution or session failed"
	case "PROMPT_INCOMPLETE", "PROMPT_NOT_SETTLED":
		message = "input execution did not settle successfully"
	case "HARNESS_REJECTED":
		message = "runtime rejected the input"
	case "BINDING_LOST":
		message = "original runtime binding lost"
	case "RUN_TIMEOUT":
		message = "execution deadline exceeded"
	case "WORKER_STOPPED":
		message = "execution stopped during worker shutdown"
	case "PI_RUN_FAILED":
		message = "Pi execution failed"
	case "EVENT_PERSIST_FAILED":
		message = "execution events could not be persisted"
	case "LEASE_EXPIRED":
		message = "execution lease expired"
	default:
		return nil
	}
	return &pb.ErrorDetail{Code: code, Message: message}
}

func runMessage(r platform.Run) *pb.Run {
	out := &pb.Run{Id: r.ID, WorkspaceId: r.Workspace.ID, SessionId: r.SessionID, RequestKey: r.RequestKey, AgentVersionId: r.AgentVersionID,
		BoxBindingId: r.Box.ID, Status: runStatus(r.Status), AcceptedAt: timestamp(r.CreatedAt), StartedAt: timestamp(r.StartedAt), FinishedAt: timestamp(r.FinishedAt)}
	// The core stores neither a Harness release ID nor a final message ID.
	if r.Status.Terminal() {
		out.Outcome = &pb.RunOutcome{}
		if r.Status != platform.RunCompleted {
			out.Outcome.Error = outcomeDetail(r.Outcome.Code)
		}
		if out.Outcome.Error == nil {
			switch r.Status {
			case platform.RunFailed:
				out.Outcome.Error = &pb.ErrorDetail{Code: "run_failed", Message: "execution failed"}
			case platform.RunInterrupted:
				out.Outcome.Error = &pb.ErrorDetail{Code: "run_interrupted", Message: "execution was interrupted"}
			case platform.RunOutcomeUnknown:
				out.Outcome.Error = &pb.ErrorDetail{Code: "outcome_unknown", Message: "execution outcome unknown"}
			}
		}
	}
	return out
}
