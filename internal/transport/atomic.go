package transport

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/emilianoPiz/LetThemTalk/internal/message"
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

// ValidateSubdirNoSymlink verifies that rootDir (and optional relPath inside it)
// exists as a real, non-symlink directory without any symlink components inside
// the bus subtree, while permitting symlinked OS ancestors above rootDir (e.g.
// /var -> /private/var on macOS).
func ValidateSubdirNoSymlink(rootDir, relPath string) error {
	absRoot, err := filepath.Abs(filepath.Clean(rootDir))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}

	rootInfo, err := os.Lstat(absRoot)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return os.ErrNotExist
		}
		return err
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 {
		return ErrSymlinkNotAllowed
	}
	if !rootInfo.IsDir() {
		return ErrInvalidPath
	}

	if relPath == "" {
		return nil
	}
	cleanRel := filepath.Clean(relPath)
	if cleanRel == "." {
		return nil
	}
	if filepath.IsAbs(relPath) || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(filepath.Separator)) {
		return ErrInvalidPath
	}

	cur := absRoot
	for _, comp := range strings.Split(cleanRel, string(filepath.Separator)) {
		if comp == "" || comp == "." {
			continue
		}
		cur = filepath.Join(cur, comp)
		info, err := os.Lstat(cur)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return os.ErrNotExist
			}
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return ErrSymlinkNotAllowed
		}
		if !info.IsDir() {
			return ErrInvalidPath
		}
	}

	canonRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return err
	}
	canonTarget, err := filepath.EvalSymlinks(filepath.Join(absRoot, cleanRel))
	if err != nil {
		return err
	}
	rel, err := filepath.Rel(canonRoot, canonTarget)
	if err != nil || rel != cleanRel {
		return ErrSymlinkNotAllowed
	}

	return nil
}

func ensureSafeSubdir(rootDir, relPath string, perm os.FileMode) error {
	absRoot, err := filepath.Abs(filepath.Clean(rootDir))
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}

	rootInfo, err := os.Lstat(absRoot)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if mkErr := os.MkdirAll(absRoot, perm); mkErr != nil {
			return mkErr
		}
		rootInfo, err = os.Lstat(absRoot)
		if err != nil {
			return err
		}
	}
	if rootInfo.Mode()&os.ModeSymlink != 0 {
		return ErrSymlinkNotAllowed
	}
	if !rootInfo.IsDir() {
		return ErrInvalidPath
	}

	if relPath == "" {
		return ValidateSubdirNoSymlink(rootDir, "")
	}
	cleanRel := filepath.Clean(relPath)
	if filepath.IsAbs(relPath) || cleanRel == ".." || strings.HasPrefix(cleanRel, ".."+string(filepath.Separator)) {
		return ErrInvalidPath
	}
	if cleanRel != "." {
		cur := absRoot
		for _, comp := range strings.Split(cleanRel, string(filepath.Separator)) {
			if comp == "" || comp == "." {
				continue
			}
			cur = filepath.Join(cur, comp)
			info, lErr := os.Lstat(cur)
			if lErr != nil {
				if !errors.Is(lErr, os.ErrNotExist) {
					return lErr
				}
				if mkErr := os.Mkdir(cur, perm); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
					return mkErr
				}
				info, lErr = os.Lstat(cur)
				if lErr != nil {
					return lErr
				}
			}
			if info.Mode()&os.ModeSymlink != 0 {
				return ErrSymlinkNotAllowed
			}
			if !info.IsDir() {
				return ErrInvalidPath
			}
		}
	}

	return ValidateSubdirNoSymlink(rootDir, relPath)
}
