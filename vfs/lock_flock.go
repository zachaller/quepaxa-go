//go:build darwin || dragonfly || freebsd || linux || netbsd || openbsd

package vfs

import (
	"errors"
	"fmt"
	"io"
	"os"
	"sync"
	"syscall"
)

// fileLock holds an flock(2) lock on an open file descriptor.
type fileLock struct {
	once sync.Once
	f    *os.File
	err  error
}

func (l *fileLock) Close() error {
	l.once.Do(func() {
		// Closing the descriptor releases the flock; unlock explicitly first
		// so the release does not depend on other descriptors to the same
		// open file description.
		uerr := syscall.Flock(int(l.f.Fd()), syscall.LOCK_UN)
		cerr := l.f.Close()
		l.err = errors.Join(uerr, cerr)
	})
	return l.err
}

// lockFile acquires an exclusive, non-blocking flock on name. flock locks
// belong to the open file description, so a second lockFile call on the same
// path from the same process also fails, which protects against opening the
// same database twice in one process.
func lockFile(name string) (io.Closer, error) {
	f, err := os.OpenFile(name, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return nil, err
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("lock %s: %w", name, ErrLocked)
		}
		return nil, &os.PathError{Op: "flock", Path: name, Err: err}
	}
	return &fileLock{f: f}, nil
}
