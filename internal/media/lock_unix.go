//go:build !windows

package media

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func tryCacheLock(file *os.File) (func(), error) {
	err := unix.Flock(int(file.Fd()), unix.LOCK_EX|unix.LOCK_NB)
	if err == nil {
		return func() { _ = unix.Flock(int(file.Fd()), unix.LOCK_UN) }, nil
	}
	if !errors.Is(err, unix.EWOULDBLOCK) && !errors.Is(err, unix.EAGAIN) {
		return nil, err
	}
	return nil, nil
}
