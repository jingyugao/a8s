//go:build linux

package main

import (
	"errors"
	"flag"
	"strings"
	"testing"

	"github.com/jingyugao/a8s/box"
)

func TestCLIRejectsInvalidStartup(t *testing.T) {
	if err := run([]string{"--help"}); !errors.Is(err, flag.ErrHelp) {
		t.Fatalf("unexpected help result: %v", err)
	}
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--token", "not-a-real-token"}, "flag provided but not defined"},
		{[]string{"extra"}, "unexpected positional argument"},
		{[]string{"--child-uid=4294967295"}, "UID/GID out of range"},
		{nil, box.TokenEnv},
	} {
		t.Setenv(box.TokenEnv, "")
		if err := run(tc.args); err == nil || !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("run(%v) = %v, want error containing %q", tc.args, err, tc.want)
		}
	}
}
