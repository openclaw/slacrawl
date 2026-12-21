//go:build windows

package media

import (
	"errors"
	"os"

	"golang.org/x/sys/windows"
)

func tryCacheLock(file *os.File) (func(), error) {
	overlapped := new(windows.Overlapped)
	err := windows.LockFileEx(
		windows.Handle(file.Fd()),
		windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY,
		0,
		1,
		0,
		overlapped,
	)
	if err == nil {
		return func() {
			_ = windows.UnlockFileEx(windows.Handle(file.Fd()), 0, 1, 0, overlapped)
		}, nil
	}
	if !errors.Is(err, windows.ERROR_LOCK_VIOLATION) {
		return nil, err
	}
	return nil, nil
}
