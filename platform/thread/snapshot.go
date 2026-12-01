package thread

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"unicode/utf8"
)

// MaxNativeRecordBytes bounds one persisted native context record.
const MaxNativeRecordBytes = 256 << 10

// NativeDiff validates next and returns the bytes appended to the previously
// validated snapshot. An absent or rewritten prefix requires a full replacement.
// The records alias next and can be joined in order without a delimiter.
func NativeDiff(previous, next []byte) (rewrite bool, records [][]byte, err error) {
	if len(next) > MaxSnapshotBytes {
		return false, nil, errors.New("Pi snapshot exceeds size limit")
	}
	if len(next) == 0 || next[len(next)-1] != '\n' {
		return false, nil, errors.New("Pi snapshot must end with a newline")
	}
	if !utf8.Valid(next) {
		return false, nil, errors.New("Pi snapshot must be UTF-8")
	}
	for rest, lineNumber := next, 1; len(rest) > 0; lineNumber++ {
		end := bytes.IndexByte(rest, '\n')
		line := rest[:end]
		object := bytes.TrimLeft(line, " \t\r")
		if len(object) == 0 || object[0] != '{' || !json.Valid(line) {
			return false, nil, fmt.Errorf("Pi snapshot line %d must be a JSON object", lineNumber)
		}
		rest = rest[end+1:]
	}

	rewrite = len(previous) == 0 || !bytes.HasPrefix(next, previous)
	if !rewrite {
		next = next[len(previous):]
	}
	for len(next) > MaxNativeRecordBytes {
		end := bytes.LastIndexByte(next[:MaxNativeRecordBytes], '\n') + 1
		if end == 0 {
			end = MaxNativeRecordBytes
			for !utf8.RuneStart(next[end]) {
				end--
			}
		}
		records = append(records, next[:end:end])
		next = next[end:]
	}
	if len(next) > 0 {
		records = append(records, next[:len(next):len(next)])
	}
	return rewrite, records, nil
}
