//go:build !unix

package guardrail

import (
	"errors"
	"io"
	"os"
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
		return nil, errors.New("guardrail: non-regular file")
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
		return nil, errors.New("guardrail: non-regular file")
	}

	return io.ReadAll(io.LimitReader(f, maxBytes))
}
