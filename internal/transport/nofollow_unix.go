//go:build unix

package transport

import (
	"errors"
	"io"
	"os"
	"syscall"
)

func readLimitedFileNoFollow(path string, maxBytes int64) ([]byte, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, ErrSymlinkNotAllowed
	}
	if !info.Mode().IsRegular() {
		return nil, ErrInvalidPath
	}

	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		if errors.Is(err, syscall.ELOOP) {
			return nil, ErrSymlinkNotAllowed
		}
		return nil, err
	}
	defer f.Close()

	finfo, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !finfo.Mode().IsRegular() {
		return nil, ErrInvalidPath
	}

	return io.ReadAll(io.LimitReader(f, maxBytes))
}
