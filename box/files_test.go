//go:build linux

package box

import (
	"context"
	"encoding/base64"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestAtomicWriteAndDigestCompare(t *testing.T) {
	cfg := testConfig(t)
	s := newTestBox(t, cfg)
	call(t, s, "POST", "/v1/files/mkdir", pathRequest{"dir/sub"}, 200)
	call(t, s, "POST", "/v1/files/mkdir", pathRequest{"dir/sub"}, 200)
	const rel = "dir/sub/a.txt"
	p := filepath.Join(cfg.WorkRoot, rel)
	old := []byte("original")
	oldBase64 := base64.StdEncoding.EncodeToString(old)
	call(t, s, "POST", "/v1/files/write", writeRequest{rel, &oldBase64, nil}, 200)
	call(t, s, "POST", "/v1/files/access", accessRequest{rel, true}, 200)
	oldFD, err := os.Open(p)
	if err != nil {
		t.Fatal(err)
	}
	defer oldFD.Close()
	oldInfo, err := oldFD.Stat()
	if err != nil {
		t.Fatal(err)
	}
	expected := digest(old)
	var wg sync.WaitGroup
	statuses := make(chan int, 2)
	for _, value := range []string{"bmV3MQ==", "bmV3Mg=="} {
		r := request(t, context.Background(), "POST", "/v1/files/write", writeRequest{rel, &value, &expected})
		wg.Go(func() {
			w := httptest.NewRecorder()
			s.ServeHTTP(w, r)
			statuses <- w.Code
		})
	}
	wg.Wait()
	a, b := <-statuses, <-statuses
	if !(a == 200 && b == 409 || a == 409 && b == 200) {
		t.Fatalf("expected one winner and one conflict: %d %d", a, b)
	}
	got, err := io.ReadAll(oldFD)
	if err != nil || string(got) != string(old) {
		t.Fatalf("old fd mutated: %q %v", got, err)
	}
	info, err := os.Stat(p)
	if err != nil || os.SameFile(info, oldInfo) {
		t.Fatalf("write did not replace the inode: %v", err)
	}
	res := readJSON[readResult](t, call(t, s, "POST", "/v1/files/read", pathRequest{rel}, 200).Body)
	data, err := base64.StdEncoding.DecodeString(res.ContentBase64)
	if err != nil || !strings.HasPrefix(string(data), "new") || res.Digest != digest(data) {
		t.Fatalf("wrong persisted content: %+v %v", res, err)
	}
	entries := readJSON[listResult](t, call(t, s, "POST", "/v1/files/list", listRequest{"dir/sub", 10}, 200).Body)
	stat := readJSON[fileInfo](t, call(t, s, "POST", "/v1/files/stat", pathRequest{rel}, 200).Body)
	if len(entries.Entries) != 1 || !reflect.DeepEqual(entries.Entries[0], stat) || stat.Type != "file" || stat.Size != 4 {
		t.Fatalf("wrong entries=%+v or stat=%+v", entries, stat)
	}
	call(t, s, "POST", "/v1/files/write", writeRequest{"missing", &oldBase64, &expected}, 409)
	call(t, s, "POST", "/v1/files/write", writeRequest{"dir", &oldBase64, nil}, 409)
	invalid := "not base64"
	call(t, s, "POST", "/v1/files/write", writeRequest{rel, &invalid, nil}, 400)
	actual, err := os.ReadDir(filepath.Dir(p))
	if err != nil || len(actual) != 1 {
		t.Fatalf("scratch files left behind: %+v %v", actual, err)
	}
}

func TestFileSizeLimits(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxFileBytes = 4
	s := newTestBox(t, cfg)
	put(t, filepath.Join(cfg.WorkRoot, "big"), "12345")
	call(t, s, "POST", "/v1/files/read", pathRequest{"big"}, 413)
	encoded := base64.StdEncoding.EncodeToString([]byte("12345"))
	call(t, s, "POST", "/v1/files/write", writeRequest{"new", &encoded, nil}, 413)
	call(t, s, "POST", "/v1/files/stat", pathRequest{"new"}, 404)
}

func TestControlledSearch(t *testing.T) {
	cfg := testConfig(t)
	s := newTestBox(t, cfg)
	for _, dir := range []string{"src/sub", "vendor/pkg"} {
		if err := os.MkdirAll(filepath.Join(cfg.WorkRoot, dir), 0755); err != nil {
			t.Fatal(err)
		}
	}
	for name, data := range map[string]string{
		"src/a.txt": "before\nHELLO.\nafter\n", "src/sub/b.txt": "hello.\nhello!\n", "src/c.bin": "\x00hello.\n",
		"vendor/pkg/a.txt": "hello.\n", "root.txt": "ignored\n", "$(echo injected).txt": "literal filename\n",
	} {
		put(t, filepath.Join(cfg.WorkRoot, name), data)
	}
	if err := os.Symlink("vendor", filepath.Join(cfg.WorkRoot, "link")); err != nil {
		t.Fatal(err)
	}
	glob := readJSON[globResult](t, call(t, s, "POST", "/v1/files/glob", globRequest{"**/*.txt", ".", []string{"vendor"}, 0}, 200).Body)
	if glob.Truncated || !reflect.DeepEqual(glob.Paths, []string{"$(echo injected).txt", "root.txt", "src/a.txt", "src/sub/b.txt"}) {
		t.Fatalf("unexpected glob: %+v", glob)
	}
	glob = readJSON[globResult](t, call(t, s, "POST", "/v1/files/glob", globRequest{"*.txt", "src", nil, 1}, 200).Body)
	if !glob.Truncated || !reflect.DeepEqual(glob.Paths, []string{"a.txt"}) {
		t.Fatalf("unexpected limited glob: %+v", glob)
	}
	call(t, s, "POST", "/v1/files/glob", globRequest{Pattern: "../*"}, 400)
	call(t, s, "POST", "/v1/files/glob", globRequest{Pattern: "[bad", CWD: "."}, 400)
	grep := readJSON[grepResult](t, call(t, s, "POST", "/v1/files/grep", grepRequest{Pattern: "hello.", Path: "src", Glob: "*.txt", IgnoreCase: true, Literal: true, Context: 1}, 200).Body)
	want := []grepMatch{{"a.txt", 2, "HELLO.", []string{"before"}, []string{"after"}}, {"sub/b.txt", 1, "hello.", nil, []string{"hello!"}}}
	if grep.Truncated || !reflect.DeepEqual(grep.Matches, want) {
		t.Fatalf("unexpected grep: %+v", grep)
	}
	grep = readJSON[grepResult](t, call(t, s, "POST", "/v1/files/grep", grepRequest{Pattern: "^hello", Path: "src/sub/b.txt", Limit: 1}, 200).Body)
	if !grep.Truncated || len(grep.Matches) != 1 || grep.Matches[0].Path != "b.txt" {
		t.Fatalf("unexpected limited grep: %+v", grep)
	}
	grep = readJSON[grepResult](t, call(t, s, "POST", "/v1/files/grep", grepRequest{Pattern: "hello", Path: "src/c.bin"}, 200).Body)
	if len(grep.Matches) != 0 {
		t.Fatal("binary input was searched")
	}
	call(t, s, "POST", "/v1/files/grep", grepRequest{Pattern: "[", Path: "."}, 400)
	call(t, s, "POST", "/v1/files/grep", grepRequest{Pattern: "hello", Context: 11}, 400)
}

func TestSearchBudgets(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxEntries, cfg.MaxSearchBytes = 2, 4
	s := newTestBox(t, cfg)
	for _, name := range []string{"a.txt", "b.txt", "c.txt"} {
		put(t, filepath.Join(cfg.WorkRoot, name), "hit\n")
	}
	glob := readJSON[globResult](t, call(t, s, "POST", "/v1/files/glob", globRequest{Pattern: "*.txt"}, 200).Body)
	if !glob.Truncated || len(glob.Paths) != 2 {
		t.Fatalf("unexpected entry cap: %+v", glob)
	}
	grep := readJSON[grepResult](t, call(t, s, "POST", "/v1/files/grep", grepRequest{Pattern: "hit"}, 200).Body)
	if !grep.Truncated || len(grep.Matches) != 1 {
		t.Fatalf("unexpected grep byte cap: %+v", grep)
	}
}
