//go:build !linux && !darwin

package agentpkg

import (
	"errors"
	"os"
)

var errUnsupported = errors.New("safe Agent Package filesystem operations require Linux or macOS")

func openDirectory(string) (*os.File, error)                { return nil, errUnsupported }
func openAt(*os.File, string, bool) (*os.File, error)       { return nil, errUnsupported }
func openRelative(*os.File, string) (*os.File, error)       { return nil, errUnsupported }
func readAt(*os.File, string, int64) ([]byte, int64, error) { return nil, 0, errUnsupported }
func renameNoReplace(string, string) error                  { return errUnsupported }
