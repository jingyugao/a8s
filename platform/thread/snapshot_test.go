package thread

import (
	"bytes"
	"strings"
	"testing"
	"unicode/utf8"
)

const nativeHeader = "{\"type\":\"session\",\"version\":3,\"id\":\"session-one\"}\n"

func TestNativeDiff(t *testing.T) {
	entries := " {\"type\":\"message\",\"id\":\"tool\",\"message\":{\"role\":\"toolResult\",\"toolCallId\":\"call\",\"content\":[{\"type\":\"text\",\"text\":\"输出\"}]}}\r\n" +
		"{\"type\":\"compaction\",\"id\":\"summary\",\"parentId\":\"tool\",\"firstKeptEntryId\":\"tool\",\"summary\":\"保留工具结果\"}\n"
	next := nativeHeader + entries
	updatedHeader := strings.Replace(nativeHeader, `"version":3`, `"version":4`, 1)
	for _, tc := range []struct {
		name, previous, next, want string
		rewrite                    bool
	}{
		{"initial snapshot", "", next, next, true},
		{"native entries appended", nativeHeader, next, entries, false},
		{"changed prefix", updatedHeader, next, next, true},
		{"shorter snapshot", next, nativeHeader, nativeHeader, true},
		{"identical snapshot", next, next, "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rewrite, records, err := NativeDiff([]byte(tc.previous), []byte(tc.next))
			if err != nil {
				t.Fatal(err)
			}
			if rewrite != tc.rewrite || string(bytes.Join(records, nil)) != tc.want {
				t.Fatalf("rewrite = %v, records = %q", rewrite, records)
			}
		})
	}
}

func TestNativeDiffSplitLongLine(t *testing.T) {
	const prefix = `{"type":"message","message":{"role":"toolResult","content":"`
	longLine := prefix + strings.Repeat("x", MaxNativeRecordBytes-len(prefix)-1) +
		"界" + strings.Repeat("x", 20) + "\"}}\n"
	tail := "{\"type\":\"compaction\"}\n"
	next := []byte(nativeHeader + longLine + tail)
	rewrite, records, err := NativeDiff(nil, next)
	if err != nil || !rewrite {
		t.Fatalf("rewrite = %v, err = %v", rewrite, err)
	}
	if len(records) != 3 || string(records[0]) != nativeHeader {
		t.Fatalf("wanted the short header on its own before the fragmented line, got %d records", len(records))
	}
	for _, record := range records {
		if len(record) > MaxNativeRecordBytes || !utf8.Valid(record) {
			t.Fatalf("invalid fragment of length %d", len(record))
		}
	}
	if !bytes.Equal(bytes.Join(records, nil), next) {
		t.Fatal("joining fragments did not restore the native snapshot")
	}
}

func TestNativeDiffRejectsIncompleteOrInvalidSnapshots(t *testing.T) {
	for _, tc := range []struct {
		name string
		next []byte
	}{
		{"missing snapshot", nil},
		{"complete entry without newline", []byte(nativeHeader + `{"type":"message"}`)},
		{"incomplete entry", []byte(nativeHeader + "{\"type\":\n")},
		{"blank entry", []byte(nativeHeader + "\n")},
		{"array entry", []byte(nativeHeader + "[{}]\n")},
		{"invalid UTF-8", []byte(nativeHeader + "{\"type\":\"\xff\"}\n")},
		{"oversized snapshot", make([]byte, MaxSnapshotBytes+1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, records, err := NativeDiff([]byte(nativeHeader), tc.next)
			if err == nil || len(records) != 0 {
				t.Fatal("accepted invalid native snapshot")
			}
		})
	}
}
