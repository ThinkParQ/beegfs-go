// Package setgid limits the group a Go program gets from the setgid bit on its executable.
//
// A setgid executable runs with the file's group as its effective gid, whoever starts it. A program
// usually needs that group for a few reads only. Everywhere else the group is a risk. A path the
// caller names, opened with the group, could expose a file the caller cannot read. A child process
// that kept the group could read every file the group can. So the program lowers the group early
// with Drop, and raises it only for single reads with ReadFile. The caller decides which reads are
// safe to make with the group. See ReadFile.
//
// The design rests on these Linux facts:
//   - Exec of a setgid file sets the effective gid and the saved gid to the file's group. The real
//     gid stays the caller's.
//   - An unprivileged process may set its effective gid or fs gid to its real, effective or saved
//     gid. So a lowered group can be raised again while the saved gid holds it.
//   - The kernel checks file access with the fs gid. Setting the effective gid also sets the fs
//     gid. Setting the fs gid changes nothing else.
//   - Credentials belong to each thread, not to the process. Go runs syscall.Setegid on every
//     thread, so it changes all of them. unix.SetfsgidRetGid changes only the calling thread.
//   - Exec of a file without the setgid bit copies the effective gid into the saved gid. A child
//     started after Drop gets neither the group nor a way to raise it.
//
// It also rests on these Go runtime facts:
//   - runtime.LockOSThread ties a goroutine to its thread. No other goroutine runs on that thread
//     until the goroutine unlocks it or exits.
//   - The runtime never makes a new thread by cloning a locked one. It asks a clean thread to
//     make it instead.
//   - When a goroutine exits still locked, the runtime ends its thread. The main thread is the
//     exception. The runtime parks it for good instead, with whatever credentials it had.
//
// Which threads hold the group at each step:
//
//	| Step                          | Threads with the group                           |
//	|-------------------------------|--------------------------------------------------|
//	| exec of the setgid binary     | all                                              |
//	| Drop, early in main           | none, but the saved gid keeps it                 |
//	| during a ReadFile call        | only the locked thread doing the read            |
//	| after ReadFile returns        | none that can run a goroutine, see readWithFsgid |
//	| a child process               | none, and it cannot raise it                     |
//
// Terms used here:
//   - "The group" is the group that owns the setgid executable.
//   - "fs gid" is the gid the kernel uses for file access checks. See setfsgid(2).
package setgid

import (
	"fmt"
	"os"
	"runtime"
	"syscall"

	"golang.org/x/sys/unix"
)

// Drop lowers the effective gid of every thread to the real gid and leaves the saved gid alone.
// Consumers of this package typically want to call it early on in main, which then forces them to
// deliberately raise the group only when intended, for example to read certain files. In a process
// whose effective gid is already the real gid, Drop does nothing.
//
// Other functions in this file like ReadFile can still raise the group on one thread later, because
// the saved gid keeps it.
//
// IMPORTANT: Libraries should not use Drop() because it changes every thread of the process.
func Drop() error {
	rgid := os.Getgid()
	if os.Getegid() == rgid {
		return nil
	}
	// Go runs setresgid(-1, rgid, -1) on every thread, so the saved gid is unchanged.
	if err := syscall.Setegid(rgid); err != nil {
		return fmt.Errorf("changing the effective gid to %d: %w", rgid, err)
	}
	return nil
}

// ReadFile reads a file with the group raised only for the read. Use it only where the caller never
// shows the contents to the user, such as a secret the program only hashes or sends to a server.
// Otherwise the group could expose a file the user cannot read.
//
// What it does depends on the process:
//   - Saved gid equals effective gid: a plain os.ReadFile. This covers a program without the setgid
//     bit. It also covers a setgid process that never called Drop, which already has the group on
//     every thread.
//   - Saved gid differs from effective gid (a setgid program after Drop): ReadFile raises the fs gid
//     to the saved gid on one locked thread for the read. See readWithFsgid.
//
// Errors from the read come back unwrapped, so errors.Is(err, os.ErrNotExist) still works.
func ReadFile(path string) ([]byte, error) {
	_, egid, sgid := unix.Getresgid()
	if sgid == egid {
		return os.ReadFile(path)
	}
	return readWithFsgid(path, sgid)
}

// readWithFsgid reads path on a new goroutine locked to its OS thread. It sets that thread's fs gid
// to raise for the read, then restores the fs gid it found. ReadFile passes the saved gid. No other
// thread's credentials change.
//
// Rules:
//   - It unlocks the thread only after the read-back confirms the restore. The thread then matches
//     every other thread and can rejoin the pool.
//   - If the raise or the restore fails, it returns an error and no data, and exits without
//     unlocking. The runtime then ends the thread, or parks it for good if it is the main thread.
//     Either way no goroutine runs on it again. So the caller can handle the error as it sees fit,
//     and need not exit the process.
func readWithFsgid(path string, raise int) ([]byte, error) {
	type result struct {
		data []byte
		err  error
	}
	done := make(chan result, 1)
	go func() {
		runtime.LockOSThread()
		before, err := setFsgid(raise)
		if err != nil {
			done <- result{err: err}
			return
		}
		data, readErr := os.ReadFile(path)
		if _, err := setFsgid(before); err != nil {
			done <- result{err: err}
			return
		}
		runtime.UnlockOSThread()
		done <- result{data: data, err: readErr}
	}()
	r := <-done
	return r.data, r.err
}

// setFsgid sets the fs gid of the calling thread, checks that the change took effect, and returns
// the fs gid it replaced. setfsgid(2) returns the previous fs gid and reports no error when it
// refuses a change. So the second call returns the value the first call set, and that is the check.
func setFsgid(gid int) (int, error) {
	before, err := unix.SetfsgidRetGid(gid)
	if err != nil {
		return 0, fmt.Errorf("setting the fs gid to %d: %w", gid, err)
	}
	now, err := unix.SetfsgidRetGid(gid)
	if err != nil {
		return 0, fmt.Errorf("checking the fs gid: %w", err)
	}
	if now != gid {
		return 0, fmt.Errorf("setting the fs gid to %d: the kernel kept %d", gid, now)
	}
	return before, nil
}
