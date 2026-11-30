package platform

import (
	"context"
	"errors"
)

type CreateSessionRequest struct {
	Workspace  Key
	SessionID  string // optional, allocated only once per request key
	RequestKey string
}

func (s *Service) GetSession(ctx context.Context, key Key, sessionID string) (Session, error) {
	if err := key.Validate(); err != nil {
		return Session{}, err
	}
	st, err := s.store.LoadWorkspace(ctx, key)
	if err != nil {
		return Session{}, err
	}
	session, ok := st.Sessions[sessionID]
	if !ok {
		return session, ErrNotFound
	}
	return session, nil
}

func sessionError(status SessionStatus) error {
	switch status {
	case SessionFailed:
		return ErrRejected
	case SessionUnknown:
		return ErrOutcomeUnknown
	}
	return nil
}

func (s *Service) CreateSession(ctx context.Context, req CreateSessionRequest) (Session, error) {
	if err := req.Workspace.Validate(); err != nil {
		return Session{}, err
	}
	if err := checkRequestKey(req.RequestKey); err != nil {
		return Session{}, err
	}
	id := req.SessionID
	if id == "" {
		id = newID("sess-")
	}
	if err := checkIDs(id); err != nil {
		return Session{}, err
	}
	hash, err := fingerprint(req)
	if err != nil {
		return Session{}, err
	}
	rid := RequestID{Kind: RequestCreateSession, Key: req.RequestKey}
	afterWake := false
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for range maxCASAttempts {
		st, err := s.store.LoadWorkspace(ctx, req.Workspace)
		if err != nil {
			return Session{}, err
		}
		if prev, found, err := replay(st.Requests, rid, hash); found || err != nil {
			if err != nil {
				return Session{}, err
			}
			session := st.Sessions[prev.ResourceID]
			return session, sessionError(session.Status)
		}
		if _, used := st.Sessions[id]; used {
			return Session{}, ErrConflict
		}
		reload, err := s.wakeForAdmission(ctx, st, afterWake)
		if err != nil {
			return Session{}, err
		}
		if reload {
			afterWake = true
			continue
		}
		w := st.Workspace
		rt, err := s.runtime(ctx, w)
		if err != nil {
			return Session{}, err
		}
		v, err := s.version(ctx, w, w.AvailableVersionID)
		if err != nil {
			return Session{}, err
		}
		content, err := rt.content(v)
		if err != nil {
			return Session{}, err
		}
		session := Session{ID: id, Workspace: w.Key, AgentVersionID: v.ID, Status: SessionCreating, CreatedAt: now()}
		st.Sessions[id] = session
		st.Requests[rid] = RequestRecord{Fingerprint: hash, ResourceID: id}
		if err := s.saveWorkspace(ctx, st); errors.Is(err, ErrConflict) {
			continue
		} else if err != nil {
			return Session{}, err
		}
		result := operationStatus(rt.Harness.CreateSession(ctx, w.ID, id, content))
		writeCtx, done := s.writeContext(ctx)
		defer done()
		state, err := s.update(writeCtx, w.Key, func(st *WorkspaceState) (bool, error) {
			session := st.Sessions[id]
			if session.Status != SessionCreating {
				return false, nil
			}
			switch result {
			case OperationSucceeded:
				session.Status = SessionReady
			case OperationFailed:
				session.Status = SessionFailed
			default:
				session.Status = SessionUnknown
			}
			st.Sessions[id] = session
			return true, nil
		})
		if err != nil {
			return session, ErrOutcomeUnknown
		}
		session = state.Sessions[id]
		return session, sessionError(session.Status)
	}
	return Session{}, ErrConflict
}
