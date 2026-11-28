//go:build linux

package box

import (
	"errors"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"

	"golang.org/x/sys/unix"
)

func permittedEnvKey(key string) bool {
	return validEnv.MatchString(key) && key != TokenEnv && key != "PATH" && key != "HOME" && key != "PWD"
}

func childEnv(dir string, values map[string]string) []string {
	env := []string{"PATH=/usr/local/bin:/usr/bin:/bin", "HOME=" + dir}
	var keys []string
	for key := range values {
		keys = append(keys, key)
	}
	slices.Sort(keys)
	for _, key := range keys {
		env = append(env, key+"="+values[key])
	}
	return env
}

func (s *Server) command(argv []string, dir *os.File, env map[string]string) *exec.Cmd {
	cmd := exec.Command(argv[0], argv[1:]...)
	// The child chdirs before exec closes its inherited CLOEXEC descriptors.
	// Use the pinned fd, not a path which can be swapped after checking.
	cmd.Dir = fdPath(dir)
	cmd.Env = childEnv(s.cfg.WorkRoot, env)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pdeathsig: syscall.SIGKILL}
	if id := s.cfg.ChildIdentity; id != nil {
		cmd.SysProcAttr.Credential = &syscall.Credential{Uid: id.UID, Gid: id.GID, Groups: []uint32{}}
	}
	return cmd
}

type stopReason string

const (
	natural   stopReason = ""
	cancelled stopReason = "cancelled"
	timedOut  stopReason = "timed_out"
)

type processResult struct {
	reason   stopReason
	exitCode int
	unknown  bool
}

// startManaged owns Wait and all group signals. waitid observes exit without
// reaping the leader (which pins its PID/PGID); even normal exit cleans up
// background group members before calling Wait. No caller signals a saved PID.
func startManaged(cmd *exec.Cmd, stop <-chan struct{}, timeout time.Duration, finish func(processResult)) error {
	started := make(chan error, 1)
	go func() {
		// Linux parent-death signals are tied to the starting thread. Set
		// no_new_privs there before fork, and retire this OS thread on return
		// (do not return a modified thread to the Go scheduler).
		runtime.LockOSThread()
		if err := unix.Prctl(unix.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0); err != nil {
			runtime.UnlockOSThread()
			started <- err
			return
		}
		err := cmd.Start()
		// Keep the error internal: exec errors can carry command arguments.
		started <- err
		if err != nil {
			return
		}
		pid := cmd.Process.Pid
		exited := make(chan error, 1)
		go func() {
			var info unix.Siginfo
			for {
				err := unix.Waitid(unix.P_PID, pid, &info, unix.WEXITED|unix.WNOWAIT, nil)
				if !errors.Is(err, unix.EINTR) {
					exited <- err
					return
				}
			}
		}()
		var deadline <-chan time.Time
		if timeout > 0 {
			timer := time.NewTimer(timeout)
			defer timer.Stop()
			deadline = timer.C
		}
		var result processResult
		var observed bool
		select {
		case err = <-exited:
			observed = true
		case <-stop:
			result.reason = cancelled
		case <-deadline:
			result.reason = timedOut
		}
		// ECHILD is unexpected: don't signal a numeric group if the leader
		// cannot be proven to still be pinned by this supervisor.
		if !observed || err == nil {
			if killErr := unix.Kill(-pid, unix.SIGKILL); killErr != nil && !errors.Is(killErr, unix.ESRCH) {
				result.unknown = true
				_ = cmd.Process.Kill()
			}
		} else {
			result.unknown = true
			_ = cmd.Process.Kill()
		}
		if !observed && <-exited != nil {
			result.unknown = true
		}
		if err := cmd.Wait(); err != nil && cmd.ProcessState == nil {
			result.unknown = true
		}
		result.exitCode = -1
		if cmd.ProcessState != nil {
			result.exitCode = cmd.ProcessState.ExitCode()
			if status, ok := cmd.ProcessState.Sys().(syscall.WaitStatus); ok && status.Signaled() {
				result.exitCode = 128 + int(status.Signal())
			}
		}
		finish(result)
	}()
	return <-started
}

func validEnvValue(s string) bool { return len(s) <= 4096 && !strings.ContainsRune(s, 0) }

func takeSlot(slots chan struct{}) bool {
	select {
	case slots <- struct{}{}:
		return true
	default:
		return false
	}
}
