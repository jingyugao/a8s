//go:build linux

package box

import (
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

type executeRequest struct {
	ExecutionID    string            `json:"executionId"`
	Command        string            `json:"command"`
	CWD            string            `json:"cwd"`
	Env            map[string]string `json:"env"`
	TimeoutSeconds int               `json:"timeoutSeconds"`
}

type executionStatus struct {
	ExecutionID string        `json:"executionId"`
	Status      string        `json:"status"`
	AcceptedAt  time.Time     `json:"acceptedAt"`
	CompletedAt *time.Time    `json:"completedAt,omitempty"`
	ExitCode    *int          `json:"exitCode,omitempty"`
	Truncated   bool          `json:"truncated"`
	Output      []outputChunk `json:"output"`
}

type outputChunk struct {
	Sequence int    `json:"sequence"`
	Stream   string `json:"stream"`
	Data     []byte `json:"contentBase64"`
}

type receipt struct {
	WorkspaceID string `json:"workspaceId"`
	Fingerprint string `json:"fingerprint"`
	// IssuedAt is present on time-scoped IDs admitted by Box with expiry support.
	IssuedAt time.Time `json:"issuedAt,omitzero"`
	executionStatus
}

type executions struct {
	s              *Server
	mu             sync.Mutex
	closed         bool
	items          map[string]*execution
	retiredThrough time.Time
	slots          chan struct{}
	workers        sync.WaitGroup
}

type execution struct {
	mu sync.Mutex
	receipt
	changed     chan struct{}
	stop        chan struct{}
	stopOnce    sync.Once
	outputBytes int64
}

func newExecutions(s *Server, slots chan struct{}) (*executions, error) {
	m := &executions{s: s, items: make(map[string]*execution), slots: slots}
	entries, overflow, err := readDirBounded(s.state, s.cfg.MaxRecords*2+1)
	if err != nil || overflow {
		return nil, errors.New("execution state directory unreadable or over capacity")
	}
	for _, name := range entries {
		if name == executionWatermarkFile {
			if err := m.loadWatermark(); err != nil {
				return nil, err
			}
			continue
		}
		if strings.HasPrefix(name, ".a8s-tmp-") {
			if err := unix.Unlinkat(int(s.state.Fd()), name, 0); err != nil {
				return nil, errors.New("could not remove incomplete execution record")
			}
			continue
		}
		if !strings.HasSuffix(name, ".json") {
			return nil, errors.New("state root must be dedicated to execution records")
		}
		id := strings.TrimSuffix(name, ".json")
		if !validID.MatchString(id) || len(m.items) >= s.cfg.MaxRecords {
			return nil, errors.New("invalid execution record name or count")
		}
		// Each output event may contain as little as one byte. The chunk count
		// has its own bound, as does the byte count.
		data, err := readWithin(s.state, name, s.cfg.MaxOutputBytes*2+(maxOutputChunks*128)+(8<<10))
		var saved receipt
		if err != nil || json.Unmarshal(data, &saved) != nil || saved.WorkspaceID != s.cfg.WorkspaceID || saved.ExecutionID != id || !validDigest.MatchString(saved.Fingerprint) || !validReceipt(saved.executionStatus, s.cfg.MaxOutputBytes) {
			return nil, errors.New("invalid execution record or workspace mismatch")
		}
		if !saved.IssuedAt.IsZero() && !saved.IssuedAt.Equal(scopedExecutionTime(id)) {
			return nil, errors.New("execution record issue time does not match its ID")
		}
		if saved.Status == "accepted" {
			// The command may or may not have run. Never re-dispatch it.
			now := time.Now().UTC()
			saved.Status, saved.CompletedAt = "outcome_unknown", &now
			if err := m.save(saved); err != nil {
				return nil, errors.New("could not recover execution record")
			}
		}
		m.items[id] = &execution{receipt: saved, changed: make(chan struct{}), stop: make(chan struct{})}
	}
	return m, nil
}

const maxOutputChunks = 4096

func validReceipt(r executionStatus, maxBytes int64) bool {
	if r.AcceptedAt.IsZero() || len(r.Output) > maxOutputChunks {
		return false
	}
	var size int64
	for i, out := range r.Output {
		if out.Sequence != i+2 || (out.Stream != "stdout" && out.Stream != "stderr") {
			return false
		}
		size += int64(len(out.Data))
	}
	if size > maxBytes {
		return false
	}
	switch r.Status {
	case "accepted":
		return r.CompletedAt == nil && r.ExitCode == nil && len(r.Output) == 0
	case "completed", "failed", "cancelled", "timed_out", "outcome_unknown":
		return r.CompletedAt != nil
	}
	return false
}

func (m *executions) save(r receipt) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	return atomicFile(m.s.state, r.ExecutionID+".json", data, 0600, nil)
}

func fingerprintRequest(req *executeRequest) (string, *apiError) {
	if !validID.MatchString(req.ExecutionID) || strings.TrimSpace(req.Command) == "" || len(req.Command) > 64<<10 || strings.ContainsRune(req.Command, 0) {
		return "", failure(400, "invalid_execution", "valid executionId and command required")
	}
	if req.CWD == "" {
		req.CWD = "."
	}
	var ok bool
	if req.CWD, ok = cleanPath(req.CWD); !ok {
		return "", failure(400, "invalid_path", "invalid cwd")
	}
	if len(req.Env) == 0 {
		req.Env = nil
	}
	data, _ := json.Marshal(req)
	return digest(data), nil
}

func (m *executions) validateLimits(req *executeRequest) *apiError {
	if req.TimeoutSeconds < 0 || req.TimeoutSeconds > int(m.s.cfg.MaxTimeout/time.Second) {
		return failure(400, "invalid_timeout", "timeout is outside the configured range")
	}
	if req.TimeoutSeconds == 0 {
		req.TimeoutSeconds = int(m.s.cfg.MaxTimeout / time.Second)
	}
	if len(req.Env) > 32 {
		return failure(400, "invalid_environment", "too many environment variables")
	}
	for key, value := range req.Env {
		allowed := false
		for _, k := range m.s.cfg.ExecEnv {
			allowed = allowed || key == k
		}
		if !allowed || !validEnvValue(value) {
			return failure(400, "invalid_environment", "environment key or value is not allowed")
		}
	}
	return nil
}

func (m *executions) start(req executeRequest) (*execution, *apiError) {
	fingerprint, e := fingerprintRequest(&req)
	if e != nil {
		return nil, e
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if old := m.items[req.ExecutionID]; old != nil {
		if old.Fingerprint != fingerprint {
			return nil, failure(409, "execution_conflict", "executionId is already bound to another request")
		}
		return old, nil
	}
	if m.closed {
		return nil, failure(503, "unavailable", "Box is closing")
	}
	if err := m.validateLimits(&req); err != nil {
		return nil, err
	}
	now := time.Now().UTC()
	issued := scopedExecutionTime(req.ExecutionID)
	if !issued.IsZero() {
		if !issued.After(m.retiredThrough) || !now.Before(issued.Add(executionIssueWindow)) {
			return nil, executionExpired()
		}
		if issued.After(now.Add(executionIssueWindow)) {
			return nil, failure(http.StatusBadRequest, "invalid_execution_time", "execution ID was issued too far in the future")
		}
	}
	if len(m.items) >= m.s.cfg.MaxRecords {
		if err := m.reclaimReceipts(now); err != nil {
			m.closed = true
			return nil, failure(http.StatusServiceUnavailable, "execution_store_unavailable", "could not reclaim execution receipts")
		}
	}
	if len(m.items) >= m.s.cfg.MaxRecords {
		return nil, failure(http.StatusServiceUnavailable, "record_capacity", "execution record capacity reached before acceptance")
	}
	loc, e := m.s.locate(req.CWD, false)
	if e != nil {
		return nil, e
	}
	dir, err := openWithin(loc.root, loc.rel, unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return nil, fileError(err)
	}
	if !takeSlot(m.slots) {
		dir.Close()
		return nil, failure(429, "process_capacity", "managed process capacity reached")
	}
	x := &execution{
		receipt: receipt{WorkspaceID: m.s.cfg.WorkspaceID, Fingerprint: fingerprint, IssuedAt: issued,
			executionStatus: executionStatus{ExecutionID: req.ExecutionID, Status: "accepted", AcceptedAt: time.Now().UTC(), Output: []outputChunk{}}},
		changed: make(chan struct{}), stop: make(chan struct{}),
	}
	if err := m.save(x.receipt); err != nil {
		<-m.slots
		dir.Close()
		// The rename could have succeeded even if fsync failed. Fail closed
		// rather than allowing the same ID to be assigned again in this process.
		m.closed = true
		return nil, failure(503, "execution_store_unavailable", "could not persist execution acceptance")
	}
	m.items[req.ExecutionID] = x
	m.workers.Add(1)
	go m.run(x, req, dir)
	return x, nil
}

func (m *executions) run(x *execution, req executeRequest, dir *os.File) {
	defer dir.Close()
	finish := func(res processResult) {
		defer m.workers.Done()
		x.mu.Lock()
		defer x.mu.Unlock()
		switch {
		case res.unknown:
			x.Status = "outcome_unknown"
		case res.reason != natural:
			x.Status = string(res.reason)
		case res.exitCode != 0:
			x.Status = "failed"
		default:
			x.Status = "completed"
		}
		if res.exitCode >= 0 {
			x.ExitCode = &res.exitCode
		}
		now := time.Now().UTC()
		x.CompletedAt = &now
		if err := m.save(x.receipt); err != nil {
			x.Status = "outcome_unknown"
			x.ExitCode = nil
		}
		<-m.slots
		x.notify()
	}
	select {
	case <-x.stop:
		finish(processResult{reason: cancelled, exitCode: -1})
		return
	default:
	}
	cmd := m.s.command([]string{"/bin/bash", "--noprofile", "--norc", "-c", req.Command}, dir, req.Env)
	cmd.Stdout = capture{x, "stdout", m.s.cfg.MaxOutputBytes}
	cmd.Stderr = capture{x, "stderr", m.s.cfg.MaxOutputBytes}
	cmd.WaitDelay = time.Second // a detached process may retain an output pipe
	if err := startManaged(cmd, x.stop, time.Duration(req.TimeoutSeconds)*time.Second, finish); err != nil {
		finish(processResult{exitCode: -1})
		return
	}
	x.mu.Lock()
	if x.Status == "accepted" {
		x.Status = "running"
	}
	x.mu.Unlock()
}

func (x *execution) notify() {
	close(x.changed)
	x.changed = make(chan struct{})
}

func (x *execution) cancel() { x.stopOnce.Do(func() { close(x.stop) }) }

type capture struct {
	x      *execution
	stream string
	limit  int64
}

func (c capture) Write(p []byte) (int, error) {
	c.x.mu.Lock()
	defer c.x.mu.Unlock()
	n := min(int64(len(p)), c.limit-c.x.outputBytes)
	if len(c.x.Output) >= maxOutputChunks {
		n = 0
	}
	if n < int64(len(p)) {
		c.x.Truncated = true
	}
	if n > 0 {
		c.x.Output = append(c.x.Output, outputChunk{len(c.x.Output) + 2, c.stream, append([]byte(nil), p[:n]...)})
		c.x.outputBytes += n
		c.x.notify()
	}
	return len(p), nil // drain beyond the retained cap
}

func (m *executions) get(id string) (*execution, *apiError) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if x := m.items[id]; x != nil {
		return x, nil
	}
	if issued := scopedExecutionTime(id); !issued.IsZero() && !issued.After(m.retiredThrough) {
		return nil, executionExpired()
	}
	return nil, failure(http.StatusNotFound, "execution_not_found", "execution not found")
}

func (m *executions) close() {
	m.mu.Lock()
	m.closed = true
	for _, x := range m.items {
		x.cancel()
	}
	m.mu.Unlock()
	m.workers.Wait()
}

func (x *execution) snapshot() executionStatus {
	x.mu.Lock()
	defer x.mu.Unlock()
	r := x.executionStatus
	// Existing chunks are immutable. Restrict capacity to prevent appending
	// into the shared backing array from any future caller.
	r.Output = r.Output[:len(r.Output):len(r.Output)]
	return r
}

func (s *Server) lookupExecution(w http.ResponseWriter, r *http.Request, cancel bool) {
	id := r.PathValue("id")
	if !validID.MatchString(id) {
		respond(w, nil, failure(400, "invalid_execution", "invalid executionId"))
		return
	}
	x, e := s.exec.get(id)
	if e != nil {
		respond(w, nil, e)
		return
	}
	if cancel {
		x.cancel()
	}
	respond(w, x.snapshot(), nil)
}

func (s *Server) executionHTTP(w http.ResponseWriter, r *http.Request) {
	s.lookupExecution(w, r, false)
}
func (s *Server) cancelHTTP(w http.ResponseWriter, r *http.Request) { s.lookupExecution(w, r, true) }

type executionEvent struct {
	Type          string `json:"type"`
	ExecutionID   string `json:"executionId"`
	Sequence      int    `json:"sequence"`
	Stream        string `json:"stream,omitempty"`
	Data          string `json:"data,omitempty"`
	ContentBase64 []byte `json:"contentBase64,omitempty"`
	Status        string `json:"status,omitempty"`
	ExitCode      *int   `json:"exitCode,omitempty"`
	Truncated     bool   `json:"truncated,omitempty"`
}

func (s *Server) executeHTTP(w http.ResponseWriter, r *http.Request) {
	var req executeRequest
	if err := decode(w, r, s.cfg.MaxRequestBytes, &req); err != nil {
		respond(w, nil, err)
		return
	}
	x, e := s.exec.start(req)
	if e != nil {
		respond(w, nil, e)
		return
	}
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	rc := http.NewResponseController(w)
	enc := json.NewEncoder(w)
	send := func(event executionEvent) bool {
		if r.Context().Err() != nil {
			return false
		}
		_ = rc.SetWriteDeadline(time.Now().Add(5 * time.Second))
		if enc.Encode(event) != nil || rc.Flush() != nil {
			return false
		}
		_ = rc.SetWriteDeadline(time.Time{}) // idle gaps aren't failed writes
		return true
	}
	if !send(executionEvent{Type: "accepted", ExecutionID: req.ExecutionID, Sequence: 1, Status: "accepted"}) {
		return
	}
	var sent int
	for {
		x.mu.Lock()
		changed := x.changed
		x.mu.Unlock()
		status := x.snapshot()
		for _, out := range status.Output[sent:] {
			event := executionEvent{Type: "output", ExecutionID: req.ExecutionID, Sequence: out.Sequence, Stream: out.Stream, Data: string(out.Data), ContentBase64: out.Data}
			if !send(event) {
				return
			}
			sent++
		}
		if status.CompletedAt != nil {
			send(executionEvent{Type: "completed", ExecutionID: req.ExecutionID, Sequence: sent + 2, Status: status.Status, ExitCode: status.ExitCode, Truncated: status.Truncated})
			return
		}
		select {
		case <-r.Context().Done():
			return
		case <-changed:
		}
	}
}
