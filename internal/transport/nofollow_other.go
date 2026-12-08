//go:build !unix

package transport

import (
	"io"
	"os"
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

	f, err := os.Open(path)
	if err != nil {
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

	f, err := os.Open(dir)
	if err != nil {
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
