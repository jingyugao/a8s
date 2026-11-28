//go:build linux || darwin

package agentpkg

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

func openDirectory(directory string) (*os.File, error) {
	if directory == "" {
		return nil, errors.New("directory is required")
	}
	return openFileAt(unix.AT_FDCWD, filepath.Clean(directory), true)
}

func openAt(dir *os.File, name string, directory bool) (*os.File, error) {
	return openFileAt(int(dir.Fd()), name, directory)
}

func openFileAt(dir int, name string, directory bool) (*os.File, error) {
	// Do not follow even in-tree symlinks. Nonblocking prevents hanging on a
	// FIFO swapped in concurrently; fstat verifies the opened inode itself.
	flags := unix.O_RDONLY | unix.O_NOFOLLOW | unix.O_NONBLOCK | unix.O_CLOEXEC
	if directory {
		flags |= unix.O_DIRECTORY
	} else {
		// Reject known special files before opening (e.g. devices can have
		// side effects on open), and repeat on the actual file descriptor.
		var st unix.Stat_t
		if err := unix.Fstatat(dir, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return nil, &os.PathError{Op: "lstat", Path: name, Err: err}
		}
		if st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 {
			return nil, fmt.Errorf("not a single-link regular file: %q", name)
		}
	}
	fd, err := unix.Openat(dir, name, flags, 0)
	if err != nil {
		return nil, &os.PathError{Op: "open", Path: name, Err: err}
	}
	if !directory {
		var st unix.Stat_t
		if err := unix.Fstat(fd, &st); err != nil || st.Mode&unix.S_IFMT != unix.S_IFREG || st.Nlink != 1 {
			unix.Close(fd)
			return nil, fmt.Errorf("not a single-link regular file: %q", name)
		}
	}
	return os.NewFile(uintptr(fd), name), nil
}

// openRelative follows no symlink in any component below the anchored root.
// Callers supply a verified slash-separated path.
func openRelative(root *os.File, p string) (*os.File, error) {
	parent := root
	for {
		name, rest, hasMore := strings.Cut(p, "/")
		child, err := openAt(parent, name, hasMore)
		if parent != root {
			parent.Close()
		}
		if err != nil || !hasMore {
			return child, err
		}
		parent, p = child, rest
	}
}

func readAt(root *os.File, p string, limit int64) ([]byte, int64, error) {
	file, err := openRelative(root, p)
	if err != nil {
		return nil, 0, fmt.Errorf("%q: %w", p, err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, 0, err
	}
	if info.Size() > limit {
		return nil, 0, fmt.Errorf("%q exceeds size limit", p)
	}
	data, err := io.ReadAll(io.LimitReader(file, limit+1))
	if err != nil {
		return nil, 0, err
	}
	if int64(len(data)) != info.Size() || int64(len(data)) > limit {
		return nil, 0, fmt.Errorf("%q changed while reading or exceeds size limit", p)
	}
	mode := int64(0444)
	if info.Mode().Perm()&0111 != 0 {
		mode = 0555
	}
	return data, mode, nil
}
