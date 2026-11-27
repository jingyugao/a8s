package platformconnect

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"slices"

	"github.com/jingyugao/a8s/platform"
)

// Separate audiences for each list and event target (including target kind).
// Tokens are opaque wire values, not an authorization mechanism.
type audience struct {
	scope       platform.Scope
	kind, id    string
	workspaceID string // resolved parent for a Session or Run event stream
}

type cursorCodec [32]byte

func (c cursorCodec) signature(a audience, position string) []byte {
	fields, _ := json.Marshal([]string{"a8s-platform-cursor-v1", a.scope.TenantID, a.scope.ProjectID, a.kind, a.id, a.workspaceID, position})
	h := hmac.New(sha256.New, c[:])
	_, _ = h.Write(fields)
	return h.Sum(nil)
}

func (c cursorCodec) encode(a audience, position string) string {
	data := append([]byte(position), c.signature(a, position)...)
	return base64.RawURLEncoding.EncodeToString(data)
}

func (c cursorCodec) decode(a audience, token string) (string, error) {
	if token == "" {
		return "", nil
	}
	if len(token) > 256 {
		return "", platform.ErrInvalid
	}
	data, err := base64.RawURLEncoding.Strict().DecodeString(token)
	if err != nil || len(data) <= sha256.Size || base64.RawURLEncoding.EncodeToString(data) != token {
		return "", platform.ErrInvalid
	}
	position := string(data[:len(data)-sha256.Size])
	if !hmac.Equal(c.signature(a, position), data[len(position):]) {
		return "", platform.ErrInvalid
	}
	return position, nil
}

type page struct {
	limit int
	after string
}

func (h *Handler) page(a audience, size int32, token string) (page, error) {
	if size < 0 || size > 500 {
		return page{}, platform.ErrInvalid
	}
	if size == 0 {
		size = 100
	}
	after, err := h.cursors.decode(a, token)
	return page{int(size), after}, err
}

// List order is lexical ID order. Keyset pagination prevents insertions before
// the cursor from shifting later pages; it is not a transactional snapshot.
func (h *Handler) pageIDs(a audience, p page, ids []string) ([]string, string) {
	slices.Sort(ids)
	ids = slices.Compact(ids)
	start, found := slices.BinarySearch(ids, p.after)
	if found {
		start++
	}
	ids = ids[start:]
	if len(ids) <= p.limit {
		return ids, ""
	}
	return ids[:p.limit], h.cursors.encode(a, ids[p.limit-1])
}
