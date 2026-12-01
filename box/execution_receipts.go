//go:build linux

package box

import (
	"encoding/json"
	"errors"
	"net/http"
	"regexp"
	"strconv"
	"time"

	"golang.org/x/sys/unix"
)

const (
	executionIssueWindow   = 5 * time.Minute
	executionWatermarkFile = ".a8s-execution-watermark.json"
)

var scopedExecutionID = regexp.MustCompile(`^a8s-pi-v1-([0-9]{13})-[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

type executionWatermark struct {
	WorkspaceID    string    `json:"workspaceId"`
	RetiredThrough time.Time `json:"retiredThrough"`
}

func scopedExecutionTime(id string) time.Time {
	parts := scopedExecutionID.FindStringSubmatch(id)
	if parts == nil {
		return time.Time{}
	}
	millis, _ := strconv.ParseInt(parts[1], 10, 64) // bounded to 13 decimal digits
	return time.UnixMilli(millis).UTC()
}

func executionExpired() *apiError {
	return failure(http.StatusGone, "execution_expired", "execution ID has expired")
}

func (m *executions) loadWatermark() error {
	var mark executionWatermark
	data, err := readWithin(m.s.state, executionWatermarkFile, 4096)
	if err != nil || json.Unmarshal(data, &mark) != nil || mark.WorkspaceID != m.s.cfg.WorkspaceID || mark.RetiredThrough.IsZero() {
		return errors.New("invalid execution watermark or workspace mismatch")
	}
	m.retiredThrough = mark.RetiredThrough
	return nil
}

// reclaimReceipts runs under m.mu before admitting a new execution at capacity.
func (m *executions) reclaimReceipts(now time.Time) error {
	retention := m.s.cfg.ReceiptRetention
	if retention == 0 {
		return nil
	}
	var expired []string
	cutoff := m.retiredThrough
	for id, x := range m.items {
		issued := x.IssuedAt
		if issued.IsZero() || now.Before(issued.Add(executionIssueWindow)) {
			continue
		}
		status := x.snapshot()
		if status.CompletedAt == nil || status.Status == "outcome_unknown" || now.Before(status.CompletedAt.Add(retention)) {
			continue
		}
		expired = append(expired, id)
		if issued.After(cutoff) {
			cutoff = issued
		}
	}
	if len(expired) == 0 {
		return nil
	}
	if cutoff.After(m.retiredThrough) {
		// Persist the rejection boundary before unlinking any receipt, including across clock changes.
		data, err := json.Marshal(executionWatermark{WorkspaceID: m.s.cfg.WorkspaceID, RetiredThrough: cutoff})
		if err != nil {
			return err
		}
		if err := atomicFile(m.s.state, executionWatermarkFile, data, 0600, nil); err != nil {
			return err
		}
		m.retiredThrough = cutoff
	}
	for _, id := range expired {
		if err := unix.Unlinkat(int(m.s.state.Fd()), id+".json", 0); err != nil {
			return err
		}
		delete(m.items, id)
	}
	return m.s.state.Sync()
}
