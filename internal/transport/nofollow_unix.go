//go:build unix

package transport

import (
	"errors"
	"io"
	"os"
	"syscall"
)

// ReadLimitedFileNoFollow reads up to maxBytes from path without following symlinks.
func ReadLimitedFileNoFollow(path string, maxBytes int64) ([]byte, error) {
	return readLimitedFileNoFollow(path, maxBytes)
}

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

func readDirNoFollow(dir string) ([]os.DirEntry, error) {
	info, err := os.Lstat(dir)
	if err != nil {
		return nil, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, ErrSymlinkNotAllowed
	}
	if !info.IsDir() {
		return nil, ErrInvalidPath
	}

	f, err := os.OpenFile(dir, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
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
	if !finfo.IsDir() {
		return nil, ErrInvalidPath
	}

	return f.ReadDir(-1)
}
