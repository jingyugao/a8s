package agentpkg

import (
	"os"

	"golang.org/x/sys/unix"
)

func renameNoReplace(source, destination string) error {
	if err := unix.RenameatxNp(unix.AT_FDCWD, source, unix.AT_FDCWD, destination, unix.RENAME_EXCL); err != nil {
		return &os.LinkError{Op: "rename (no replace)", Old: source, New: destination, Err: err}
	}
	return nil
}
