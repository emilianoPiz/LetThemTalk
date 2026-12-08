package transport

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/emilianopizzuti/letThemTalk/internal/message"
)

// WriteFileAtomic writes data to a unique temporary file in tmpDir (same filesystem
// as targetPath), syncs and closes it, atomically renames it to targetPath, and
// best-effort syncs the target directory.
func WriteFileAtomic(tmpDir, targetPath string, data []byte, perm os.FileMode) error {
	tmpPath, err := writeTempFile(tmpDir, ".atomic-*.tmp", data, perm)
	if err != nil {
		return err
	}

	if err := os.Rename(tmpPath, targetPath); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}

	syncDir(filepath.Dir(targetPath))
	return nil
}

// WriteFileAtomicNoClobber writes data to a unique temporary file in tmpDir,
// syncs and closes it, then links it atomically to targetPath with os.Link and
// removes tmpPath. If targetPath already exists, it returns ErrAlreadyExists.
func WriteFileAtomicNoClobber(tmpDir, targetPath string, data []byte, perm os.FileMode) error {
	tmpPath, err := writeTempFile(tmpDir, ".stage-*.tmp", data, perm)
	if err != nil {
		return err
	}
	defer func() {
		_ = os.Remove(tmpPath)
	}()

	if err := os.Link(tmpPath, targetPath); err != nil {
		if errors.Is(err, os.ErrExist) {
			return ErrAlreadyExists
		}
		return err
	}

	syncDir(filepath.Dir(targetPath))
	return nil
}

func writeTempFile(tmpDir, pattern string, data []byte, perm os.FileMode) (string, error) {
	f, err := os.CreateTemp(tmpDir, pattern)
	if err != nil {
		return "", err
	}
	tmpPath := f.Name()

	cleanup := func(cause error) error {
		_ = f.Close()
		_ = os.Remove(tmpPath)
		return cause
	}

	if err := f.Chmod(perm); err != nil {
		return "", cleanup(err)
	}
	if _, err := f.Write(data); err != nil {
		return "", cleanup(err)
	}
	if err := f.Sync(); err != nil {
		return "", cleanup(err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	return tmpPath, nil
}

func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
}

// SafeBusFilename validates id with message.ValidateIdentifier and returns "<id>.md".
func SafeBusFilename(id string) (string, error) {
	if err := message.ValidateIdentifier(id); err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	return id + ".md", nil
}

// ResolveSafeChild verifies that name is a single safe filename component and that
// the resolved path remains strictly contained within parentDir.
func ResolveSafeChild(parentDir, name string) (string, error) {
	if name == "" || name == "." || name == ".." ||
		strings.HasPrefix(name, ".") ||
		strings.ContainsAny(name, `/\`) ||
		filepath.Base(name) != name {
		return "", fmt.Errorf("%w: unsafe filename %q", ErrInvalidPath, name)
	}

	parentAbs, err := filepath.Abs(filepath.Clean(parentDir))
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}

	childAbs, err := filepath.Abs(filepath.Join(parentAbs, name))
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}

	rel, err := filepath.Rel(parentAbs, childAbs)
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	if rel == "." || rel == ".." || filepath.IsAbs(rel) ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%w: path escapes parent directory", ErrInvalidPath)
	}

	return childAbs, nil
}
