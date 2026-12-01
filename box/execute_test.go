//go:build linux

package box

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

func eventList(t *testing.T, r io.Reader) []executionEvent {
	t.Helper()
	decoder := json.NewDecoder(r)
	var events []executionEvent
	for {
		var event executionEvent
		err := decoder.Decode(&event)
		if err == io.EOF {
			return events
		}
		if err != nil {
			t.Fatal(err)
		}
		events = append(events, event)
	}
}

func waitStatus(t *testing.T, s *Server, id string, ready func(executionStatus) bool) executionStatus {
	t.Helper()
	until := time.Now().Add(5 * time.Second)
	for {
		status := readJSON[executionStatus](t, call(t, s, "GET", "/v1/executions/"+id, nil, 200).Body)
		if ready(status) {
			return status
		}
		if time.Now().After(until) {
			t.Fatalf("execution %s did not reach expected state: %+v", id, status)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func isDone(status executionStatus) bool { return status.CompletedAt != nil }

func TestExecutionIdempotenceConcurrentAndRestart(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxRecords = 1
	s := newTestBox(t, cfg)
	input := executeRequest{ExecutionID: "once", CWD: "./", Command: `printf x >> count; printf '\000\377'; printf err >&2`, Env: map[string]string{"CI": "1"}}
	var wg sync.WaitGroup
	responses := make(chan *httptest.ResponseRecorder, 6)
	for range cap(responses) {
		r := request(t, context.Background(), "POST", "/v1/execute", input)
		wg.Go(func() {
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			responses <- w
		})
	}
	wg.Wait()
	close(responses)
	var original []executionEvent
	for w := range responses {
		if w.Code != 200 || w.Header().Get("Content-Type") != "application/x-ndjson" {
			t.Fatalf("unexpected execute response: %d %s", w.Code, w.Body)
		}
		events := eventList(t, w.Body)
		if original == nil {
			original = events
		}
		if !reflect.DeepEqual(original, events) {
			t.Fatalf("duplicate stream differed: %+v vs %+v", events, original)
		}
	}
	if len(original) < 4 || original[0].Type != "accepted" || original[len(original)-1].Status != "completed" || original[len(original)-1].ExitCode == nil || *original[len(original)-1].ExitCode != 0 {
		t.Fatalf("unexpected stream: %+v", original)
	}
	var out, stderr []byte
	for i, event := range original {
		if event.Sequence != i+1 || event.ExecutionID != input.ExecutionID {
			t.Fatalf("wrong event order or identity: %+v", original)
		}
		switch event.Stream {
		case "stdout":
			out = append(out, event.ContentBase64...)
		case "stderr":
			stderr = append(stderr, event.ContentBase64...)
		}
	}
	if string(out) != "\x00\xff" || string(stderr) != "err" {
		t.Fatalf("wrong output: %q %q", out, stderr)
	}
	assertCount := func() {
		t.Helper()
		if got, err := os.ReadFile(filepath.Join(cfg.WorkRoot, "count")); err != nil || string(got) != "x" {
			t.Fatalf("request was executed more than once or failed: %q %v", got, err)
		}
	}
	assertCount()
	call(t, s, "POST", "/v1/execute", executeRequest{ExecutionID: "once", Command: "false"}, 409)
	call(t, s, "POST", "/v1/execute", executeRequest{ExecutionID: "full", Command: "true"}, 503)
	s.Close()
	// Previously accepted identities still resolve after startup policy changes.
	cfg.MaxTimeout, cfg.ExecEnv = time.Second, nil
	s = newTestBox(t, cfg)
	if replay := eventList(t, call(t, s, "POST", "/v1/execute", input, 200).Body); !reflect.DeepEqual(replay, original) {
		t.Fatalf("restart lost execution: %+v", replay)
	}
	assertCount()
	s.Close()
	cfg.WorkspaceID = "other"
	if bad, err := New(cfg); err == nil {
		bad.Close()
		t.Fatal("opened receipts under wrong workspace identity")
	}
}

func TestInterruptedReceiptNeverRelaunched(t *testing.T) {
	cfg := testConfig(t)
	input := executeRequest{ExecutionID: "interrupted", Command: "touch reran"}
	fingerprint, err := fingerprintRequest(&input)
	if err != nil {
		t.Fatal(err)
	}
	saved := receipt{WorkspaceID: cfg.WorkspaceID, Fingerprint: fingerprint,
		executionStatus: executionStatus{ExecutionID: input.ExecutionID, Status: "accepted", AcceptedAt: time.Now().UTC(), Output: []outputChunk{}}}
	data, err2 := json.Marshal(saved)
	if err2 != nil {
		t.Fatal(err2)
	}
	put(t, filepath.Join(cfg.StateRoot, "interrupted.json"), string(data))
	s := newTestBox(t, cfg)
	status := readJSON[executionStatus](t, call(t, s, "GET", "/v1/executions/interrupted", nil, 200).Body)
	if status.Status != "outcome_unknown" || status.CompletedAt == nil || status.ExitCode != nil {
		t.Fatalf("bad recovered status: %+v", status)
	}
	events := eventList(t, call(t, s, "POST", "/v1/execute", input, 200).Body)
	if len(events) != 2 || events[1].Status != "outcome_unknown" {
		t.Fatalf("unexpected replay: %+v", events)
	}
	if _, err := os.Stat(filepath.Join(cfg.WorkRoot, "reran")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("interrupted request was executed: %v", err)
	}
}

func TestReclaimTimeScopedReceiptsAtCapacity(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxRecords = 4
	now := time.Now().UTC().Truncate(time.Millisecond)
	issued := now.Add(-2 * cfg.ReceiptRetention)
	completed := issued.Add(time.Second)
	timedID := func(at time.Time, n int) string {
		return fmt.Sprintf("a8s-pi-v1-%d-00000000-0000-4000-8000-%012d", at.UnixMilli(), n)
	}
	old := executeRequest{ExecutionID: timedID(issued, 1), Command: "printf old >> count"}
	legacyID, unknownID, recentID := timedID(issued, 2), timedID(issued, 3), timedID(issued, 4)
	for _, fixture := range []struct {
		id, status           string
		issuedAt, finishedAt time.Time
	}{
		{old.ExecutionID, "completed", issued, completed},
		{legacyID, "completed", time.Time{}, completed},
		{unknownID, "outcome_unknown", issued, completed},
		{recentID, "completed", issued, now},
	} {
		input := executeRequest{ExecutionID: fixture.id, Command: old.Command}
		fingerprint, e := fingerprintRequest(&input)
		if e != nil {
			t.Fatal(e)
		}
		r := receipt{WorkspaceID: cfg.WorkspaceID, Fingerprint: fingerprint, IssuedAt: fixture.issuedAt,
			executionStatus: executionStatus{ExecutionID: fixture.id, Status: fixture.status, AcceptedAt: issued, CompletedAt: &fixture.finishedAt}}
		data, err := json.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		put(t, filepath.Join(cfg.StateRoot, fixture.id+".json"), string(data))
	}

	s := newTestBox(t, cfg)
	call(t, s, "POST", "/v1/execute", old, http.StatusOK) // retained IDs still replay after their admission window
	fresh := executeRequest{ExecutionID: timedID(now, 5), Command: "printf new >> count"}
	call(t, s, "POST", "/v1/execute", fresh, http.StatusOK)
	if _, err := os.Stat(filepath.Join(cfg.StateRoot, old.ExecutionID+".json")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("old receipt still on disk: %v", err)
	}
	s.Close()
	s = newTestBox(t, cfg)
	if !s.exec.retiredThrough.Equal(issued) {
		t.Fatalf("restart lost retirement watermark: %s", s.exec.retiredThrough)
	}
	call(t, s, "GET", "/v1/executions/"+old.ExecutionID, nil, http.StatusGone)
	call(t, s, "POST", "/v1/execute", old, http.StatusGone)
	call(t, s, "GET", "/v1/executions/"+legacyID, nil, http.StatusOK)
	call(t, s, "GET", "/v1/executions/"+unknownID, nil, http.StatusOK)
	call(t, s, "GET", "/v1/executions/"+recentID, nil, http.StatusOK)
	call(t, s, "POST", "/v1/execute", fresh, http.StatusOK)
	if got, err := os.ReadFile(filepath.Join(cfg.WorkRoot, "count")); err != nil || string(got) != "new" {
		t.Fatalf("unexpected command executions: %q %v", got, err)
	}
}

func TestExecutionWatermarkRejectsIDsWithinClockWindow(t *testing.T) {
	cfg := testConfig(t)
	issued := time.Now().UTC().Truncate(time.Millisecond)
	// Simulate starting after the wall clock moved back into a retired ID's admission window.
	data, err := json.Marshal(executionWatermark{WorkspaceID: cfg.WorkspaceID, RetiredThrough: issued})
	if err != nil {
		t.Fatal(err)
	}
	put(t, filepath.Join(cfg.StateRoot, executionWatermarkFile), string(data))
	s := newTestBox(t, cfg)
	id := fmt.Sprintf("a8s-pi-v1-%d-00000000-0000-4000-8000-000000000001", issued.UnixMilli())
	call(t, s, "POST", "/v1/execute", executeRequest{ExecutionID: id, Command: "true"}, http.StatusGone)
}

func beginStream(t *testing.T, s *Server, ctx context.Context, input executeRequest) *http.Response {
	t.Helper()
	server := httptest.NewServer(s)
	t.Cleanup(server.Close)
	response, err := server.Client().Do(request(t, ctx, "POST", server.URL+"/v1/execute", input))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { response.Body.Close() })
	var event executionEvent
	line, err := bufio.NewReader(response.Body).ReadBytes('\n')
	if err != nil || response.StatusCode != 200 || json.Unmarshal(line, &event) != nil || event.Type != "accepted" {
		t.Fatalf("bad stream acceptance: %d %q %v", response.StatusCode, line, err)
	}
	return response
}

func TestExecuteDisconnectKeepsExecutionAndCapsOutput(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxOutputBytes = 5
	s := newTestBox(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	response := beginStream(t, s, ctx, executeRequest{ExecutionID: "drop", Command: `sleep .1; printf 'abcdefgh'; touch happened`})
	cancel()
	_ = response.Body.Close()
	status := waitStatus(t, s, "drop", isDone)
	if status.Status != "completed" || !status.Truncated || len(status.Output) != 1 || string(status.Output[0].Data) != "abcde" {
		t.Fatalf("bad final status after disconnect: %+v", status)
	}
	if _, err := os.Stat(filepath.Join(cfg.WorkRoot, "happened")); err != nil {
		t.Fatal(err)
	}
}

func assertStopped(t *testing.T, pid int) {
	t.Helper()
	until := time.Now().Add(3 * time.Second)
	for {
		// A grandchild can remain as a zombie under the external PID 1. That
		// isn't a live workload and isn't a child the Box can reap itself.
		data, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		_, rest, _ := strings.Cut(string(data), ") ")
		if strings.HasPrefix(rest, "Z ") || strings.HasPrefix(rest, "X ") {
			return
		}
		if time.Now().After(until) {
			t.Fatalf("process %d still alive", pid)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestExecuteCancelTimeoutAndBackgroundCleanup(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxProcesses = 2
	s := newTestBox(t, cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	cmd := `sleep 30 & printf '%s\n' "$!"; wait`
	beginStream(t, s, ctx, executeRequest{ExecutionID: "cancel", Command: cmd})
	beginStream(t, s, ctx, executeRequest{ExecutionID: "timeout", Command: cmd, TimeoutSeconds: 1})
	status := waitStatus(t, s, "cancel", func(x executionStatus) bool { return len(x.Output) > 0 })
	pid, err := strconv.Atoi(strings.TrimSpace(string(status.Output[0].Data)))
	if err != nil {
		t.Fatal(err)
	}
	call(t, s, "POST", "/v1/execute", executeRequest{ExecutionID: "cap", Command: "true"}, 429)
	call(t, s, "POST", "/v1/executions/cancel/cancel", nil, 200)
	if status = waitStatus(t, s, "cancel", isDone); status.Status != "cancelled" {
		t.Fatalf("cancel ineffective: %+v", status)
	}
	assertStopped(t, pid)
	call(t, s, "POST", "/v1/executions/cancel/cancel", nil, 200)
	if status = waitStatus(t, s, "timeout", isDone); status.Status != "timed_out" || len(status.Output) == 0 {
		t.Fatalf("timeout ineffective or wrong group cancelled: %+v", status)
	}
	pid, err = strconv.Atoi(strings.TrimSpace(string(status.Output[0].Data)))
	if err != nil {
		t.Fatal(err)
	}
	assertStopped(t, pid)
	events := eventList(t, call(t, s, "POST", "/v1/execute", executeRequest{ExecutionID: "background", Command: `sleep 30 & printf '%s\n' "$!"; exit 0`}, 200).Body)
	if len(events) != 3 || events[2].Status != "completed" {
		t.Fatalf("unexpected background completion: %+v", events)
	}
	pid, err = strconv.Atoi(strings.TrimSpace(events[1].Data))
	if err != nil {
		t.Fatal(err)
	}
	assertStopped(t, pid)
	call(t, s, "GET", "/v1/executions/cap", nil, 404)
	call(t, s, "POST", "/v1/execute", executeRequest{ExecutionID: "env", Command: "true", Env: map[string]string{TokenEnv: "no"}}, 400)
	events = eventList(t, call(t, s, "POST", "/v1/execute", executeRequest{ExecutionID: "env", Command: `[[ ! -v A8S_BOX_TOKEN ]] && printf %s "$CI" || exit 3`, Env: map[string]string{"CI": "test"}}, 200).Body)
	if len(events) != 3 || events[1].Data != "test" || events[2].Status != "completed" {
		t.Fatalf("bad environment: %+v", events)
	}
}

func TestExecuteStreamSurvivesIdleGap(t *testing.T) {
	s := newTestBox(t, testConfig(t))
	server := httptest.NewServer(s)
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	r := request(t, ctx, "POST", server.URL+"/v1/execute", executeRequest{ExecutionID: "quiet", Command: `sleep 5.2; printf ok`})
	response, err := server.Client().Do(r)
	if err != nil {
		t.Fatal(err)
	}
	defer response.Body.Close()
	events := eventList(t, response.Body)
	if response.StatusCode != 200 || len(events) != 3 || events[1].Data != "ok" || events[2].Status != "completed" {
		t.Fatalf("quiet stream lost its terminal event: %+v", events)
	}
}

func TestAcceptanceExistsBeforeProcessCanRun(t *testing.T) {
	cfg := testConfig(t)
	s := newTestBox(t, cfg)
	// Hold a FIFO after launch so the first durable record can be inspected
	// while the process is still running. No program payload is persisted.
	input := executeRequest{ExecutionID: "intent", Command: `mkfifo blocking; printf launched; read -r x < blocking`}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp := beginStream(t, s, ctx, input)
	t.Cleanup(func() { resp.Body.Close() })
	waitStatus(t, s, "intent", func(x executionStatus) bool { return len(x.Output) > 0 })
	saved, err := os.ReadFile(filepath.Join(cfg.StateRoot, "intent.json"))
	if err != nil {
		t.Fatal(err)
	}
	var durable receipt
	if err := json.Unmarshal(saved, &durable); err != nil || durable.Status != "accepted" || strings.Contains(string(saved), "mkfifo") {
		t.Fatalf("bad durable acceptance: %s %v", saved, err)
	}
	call(t, s, "POST", "/v1/executions/intent/cancel", nil, 200)
	waitStatus(t, s, "intent", isDone)
}
