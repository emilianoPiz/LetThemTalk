package guardrail

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/emilianoPiz/LetThemTalk/internal/message"
)

const (
	defaultLockTTL = DefaultLockTTL
	dedupDirPerm   = 0o750
	dedupFilePerm  = 0o640
)

// DedupRecord stores metadata for a committed message ID in .seen.
type DedupRecord struct {
	MessageID  string    `json:"message_id"`
	ThreadID   string    `json:"thread_id,omitempty"`
	FromAgent  string    `json:"from_agent,omitempty"`
	ToAgent    string    `json:"to_agent,omitempty"`
	Outcome    string    `json:"outcome"` // "processed" | "dead_letter"
	RecordedAt time.Time `json:"recorded_at"`
}

// DedupStore guarantees at-most-once processing per MessageID even across concurrent processes.
type DedupStore interface {
	Claim(ctx context.Context, id string) (ClaimStatus, error)
	Commit(ctx context.Context, rec DedupRecord) error
	Release(ctx context.Context, id string) error
	Has(ctx context.Context, id string) (bool, error)
	Seed(ctx context.Context, dirs ...string) (int, error)
}

// LeaseRenewer is optionally implemented by DedupStores that support refreshing
// an active claim lease while a slow hook is still running.
type LeaseRenewer interface {
	Renew(ctx context.Context, id string) error
}

type lockMetadata struct {
	PID        int       `json:"pid"`
	MessageID  string    `json:"message_id"`
	AcquiredAt time.Time `json:"acquired_at"`
}

// FileDedupStore implements DedupStore on the local filesystem without TOCTOU windows by combining:
// 1) sync.Mutex + inFlight map for intra-process mutual exclusion;
// 2) atomic lock file (<dedupDir>/<sha256(id)>.lock) written to a temp file (Sync + Close) then os.Link + os.Remove;
// 3) post-lock re-check of <hash>.seen against Claim vs Commit races;
// 4) serialized stale-lock recovery via <hash>.reclaim using os.Link + LockTTL check;
// 5) persistent marker (<dedupDir>/<sha256(id)>.seen) written via temp file + atomic os.Rename.
type FileDedupStore struct {
	dir      string
	lockTTL  time.Duration
	now      func() time.Time
	mu       sync.Mutex
	inFlight map[string]struct{}
}

// NewFileDedupStore initializes dedupDir (e.g. "<busRoot>/.state/dedup/") with os.MkdirAll.
// If lockTTL <= 0, it defaults to 5 * time.Minute. If now == nil, it defaults to time.Now.
func NewFileDedupStore(dedupDir string, lockTTL time.Duration, now func() time.Time) (*FileDedupStore, error) {
	if strings.TrimSpace(dedupDir) == "" {
		return nil, errors.New("guardrail: dedup directory must not be empty")
	}
	if err := os.MkdirAll(dedupDir, dedupDirPerm); err != nil {
		return nil, fmt.Errorf("guardrail: create dedup directory: %w", err)
	}
	if lockTTL <= 0 {
		lockTTL = defaultLockTTL
	}
	if now == nil {
		now = time.Now
	}
	return &FileDedupStore{
		dir:      dedupDir,
		lockTTL:  lockTTL,
		now:      now,
		inFlight: make(map[string]struct{}),
	}, nil
}

func hashMessageID(id string) string {
	sum := sha256.Sum256([]byte(id))
	return hex.EncodeToString(sum[:])
}

func (s *FileDedupStore) lockPath(id string) string {
	return filepath.Join(s.dir, hashMessageID(id)+".lock")
}

func (s *FileDedupStore) reclaimPath(id string) string {
	return filepath.Join(s.dir, hashMessageID(id)+".reclaim")
}

func (s *FileDedupStore) seenPath(id string) string {
	return filepath.Join(s.dir, hashMessageID(id)+".seen")
}

func (s *FileDedupStore) releaseInFlight(id string) {
	s.mu.Lock()
	delete(s.inFlight, id)
	s.mu.Unlock()
}

// Claim attempts to acquire an exclusive processing claim for id.
func (s *FileDedupStore) Claim(ctx context.Context, id string) (ClaimStatus, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if id == "" {
		return "", errors.New("guardrail: empty message id")
	}

	s.mu.Lock()
	if _, active := s.inFlight[id]; active {
		s.mu.Unlock()
		return ClaimInFlight, nil
	}
	s.inFlight[id] = struct{}{}
	s.mu.Unlock()

	seenPath := s.seenPath(id)
	if _, err := os.Stat(seenPath); err == nil {
		s.releaseInFlight(id)
		return ClaimAlreadySeen, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		s.releaseInFlight(id)
		return "", fmt.Errorf("guardrail: stat seen marker: %w", err)
	}

	lockPath := s.lockPath(id)
	err := s.tryLinkLock(id, lockPath)
	if err == nil {
		return s.verifyPostLock(id, lockPath, seenPath)
	}
	if !errors.Is(err, os.ErrExist) {
		s.releaseInFlight(id)
		return "", err
	}

	// Lock already exists: check whether it is active or stale.
	lockTime, readErr := s.readLockTime(lockPath)
	if errors.Is(readErr, os.ErrNotExist) {
		// Lock vanished concurrently (likely committed or released).
		if _, statErr := os.Stat(seenPath); statErr == nil {
			s.releaseInFlight(id)
			return ClaimAlreadySeen, nil
		}
		s.releaseInFlight(id)
		return ClaimInFlight, nil
	}
	if readErr != nil {
		s.releaseInFlight(id)
		return "", readErr
	}

	if s.now().Sub(lockTime) <= s.lockTTL {
		s.releaseInFlight(id)
		return ClaimInFlight, nil
	}

	// Stale lock recovery serialized via <hash>.reclaim.
	reclaimPath := s.reclaimPath(id)
	acquiredReclaim, reclaimErr := s.acquireReclaim(id, reclaimPath)
	if reclaimErr != nil {
		s.releaseInFlight(id)
		return "", reclaimErr
	}
	if !acquiredReclaim {
		// Lost .reclaim to another worker: never touch .lock.
		s.releaseInFlight(id)
		return ClaimInFlight, nil
	}
	defer func() {
		_ = os.Remove(reclaimPath)
	}()

	// Re-check .lock after winning .reclaim in case another worker refreshed it.
	lockTime2, readErr2 := s.readLockTime(lockPath)
	if errors.Is(readErr2, os.ErrNotExist) {
		if _, statErr := os.Stat(seenPath); statErr == nil {
			s.releaseInFlight(id)
			return ClaimAlreadySeen, nil
		}
		s.releaseInFlight(id)
		return ClaimInFlight, nil
	}
	if readErr2 != nil {
		s.releaseInFlight(id)
		return "", readErr2
	}
	if s.now().Sub(lockTime2) <= s.lockTTL {
		s.releaseInFlight(id)
		return ClaimInFlight, nil
	}

	if rmErr := os.Remove(lockPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		s.releaseInFlight(id)
		return "", fmt.Errorf("guardrail: remove stale lock: %w", rmErr)
	}

	if linkErr := s.tryLinkLock(id, lockPath); linkErr != nil {
		if errors.Is(linkErr, os.ErrExist) {
			s.releaseInFlight(id)
			return ClaimInFlight, nil
		}
		s.releaseInFlight(id)
		return "", linkErr
	}

	return s.verifyPostLock(id, lockPath, seenPath)
}

func (s *FileDedupStore) verifyPostLock(id, lockPath, seenPath string) (ClaimStatus, error) {
	if _, err := os.Stat(seenPath); err == nil {
		_ = os.Remove(lockPath)
		s.releaseInFlight(id)
		return ClaimAlreadySeen, nil
	} else if !errors.Is(err, os.ErrNotExist) {
		_ = os.Remove(lockPath)
		s.releaseInFlight(id)
		return "", fmt.Errorf("guardrail: post-lock stat seen marker: %w", err)
	}
	return ClaimAcquired, nil
}

func (s *FileDedupStore) tryLinkLock(id, lockPath string) error {
	meta := lockMetadata{
		PID:        os.Getpid(),
		MessageID:  id,
		AcquiredAt: s.now().UTC(),
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("guardrail: marshal lock metadata: %w", err)
	}
	return s.linkTempFile(".lock-*.tmp", lockPath, data)
}

func (s *FileDedupStore) acquireReclaim(id, reclaimPath string) (bool, error) {
	meta := lockMetadata{
		PID:        os.Getpid(),
		MessageID:  id,
		AcquiredAt: s.now().UTC(),
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return false, fmt.Errorf("guardrail: marshal reclaim metadata: %w", err)
	}

	err = s.linkTempFile(".reclaim-*.tmp", reclaimPath, data)
	if err == nil {
		return true, nil
	}
	if !errors.Is(err, os.ErrExist) {
		return false, err
	}

	// Check if existing .reclaim is orphaned and expired beyond LockTTL.
	reclaimTime, readErr := s.readLockTime(reclaimPath)
	if errors.Is(readErr, os.ErrNotExist) {
		// Gone, try once more.
		err2 := s.linkTempFile(".reclaim-*.tmp", reclaimPath, data)
		if err2 == nil {
			return true, nil
		}
		if errors.Is(err2, os.ErrExist) {
			return false, nil
		}
		return false, err2
	}
	if readErr != nil {
		return false, readErr
	}

	if s.now().Sub(reclaimTime) <= s.lockTTL {
		return false, nil
	}

	// Orphaned .reclaim expired: remove and attempt to acquire once.
	if rmErr := os.Remove(reclaimPath); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return false, fmt.Errorf("guardrail: remove expired reclaim: %w", rmErr)
	}
	err2 := s.linkTempFile(".reclaim-*.tmp", reclaimPath, data)
	if err2 == nil {
		return true, nil
	}
	if errors.Is(err2, os.ErrExist) {
		return false, nil
	}
	return false, err2
}

func (s *FileDedupStore) readLockTime(path string) (time.Time, error) {
	data, err := readLimitedFileNoFollow(path, 64<<10)
	if err != nil {
		return time.Time{}, err
	}
	var meta lockMetadata
	if len(data) > 0 {
		if jsonErr := json.Unmarshal(data, &meta); jsonErr == nil && !meta.AcquiredAt.IsZero() {
			return meta.AcquiredAt, nil
		}
	}
	info, statErr := os.Lstat(path)
	if statErr != nil {
		return time.Time{}, statErr
	}
	return info.ModTime(), nil
}

func (s *FileDedupStore) linkTempFile(pattern, targetPath string, data []byte) error {
	tmpPath, err := s.writeSyncedTemp(pattern, data)
	if err != nil {
		return err
	}
	linkErr := os.Link(tmpPath, targetPath)
	_ = os.Remove(tmpPath)
	return linkErr
}

func (s *FileDedupStore) writeSyncedTemp(pattern string, data []byte) (string, error) {
	f, err := os.CreateTemp(s.dir, pattern)
	if err != nil {
		return "", fmt.Errorf("guardrail: create temp file: %w", err)
	}
	tmpPath := f.Name()
	cleanup := func() {
		_ = f.Close()
		_ = os.Remove(tmpPath)
	}

	if chmodErr := f.Chmod(dedupFilePerm); chmodErr != nil {
		cleanup()
		return "", fmt.Errorf("guardrail: chmod temp file: %w", chmodErr)
	}
	if _, writeErr := f.Write(data); writeErr != nil {
		cleanup()
		return "", fmt.Errorf("guardrail: write temp file: %w", writeErr)
	}
	if syncErr := f.Sync(); syncErr != nil {
		cleanup()
		return "", fmt.Errorf("guardrail: sync temp file: %w", syncErr)
	}
	if closeErr := f.Close(); closeErr != nil {
		_ = os.Remove(tmpPath)
		return "", fmt.Errorf("guardrail: close temp file: %w", closeErr)
	}
	return tmpPath, nil
}

func (s *FileDedupStore) writeSeenAtomic(rec DedupRecord) error {
	if rec.RecordedAt.IsZero() {
		rec.RecordedAt = s.now().UTC()
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return fmt.Errorf("guardrail: marshal dedup record: %w", err)
	}
	tmpPath, err := s.writeSyncedTemp(".seen-*.tmp", data)
	if err != nil {
		return err
	}
	seenPath := s.seenPath(rec.MessageID)
	if renameErr := os.Rename(tmpPath, seenPath); renameErr != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("guardrail: rename seen marker: %w", renameErr)
	}
	return nil
}

// Commit persists the .seen marker atomically, removes .lock, and clears the in-flight entry.
func (s *FileDedupStore) Commit(ctx context.Context, rec DedupRecord) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if rec.MessageID == "" {
		return errors.New("guardrail: empty message id in commit")
	}

	if err := s.writeSeenAtomic(rec); err != nil {
		return err
	}

	if rmErr := os.Remove(s.lockPath(rec.MessageID)); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		s.releaseInFlight(rec.MessageID)
		return fmt.Errorf("guardrail: remove lock on commit: %w", rmErr)
	}
	s.releaseInFlight(rec.MessageID)
	return nil
}

// LockTTL returns the configured lock TTL for this store.
func (s *FileDedupStore) LockTTL() time.Duration {
	return s.lockTTL
}

// Renew refreshes the timestamp on an active .lock file held by the current process
// so stale-lock recovery will not reclaim it while a slow hook is still executing.
func (s *FileDedupStore) Renew(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == "" {
		return errors.New("guardrail: empty message id in renew")
	}

	s.mu.Lock()
	_, active := s.inFlight[id]
	s.mu.Unlock()
	if !active {
		return ErrLockNotHeld
	}

	lockPath := s.lockPath(id)
	data, err := readLimitedFileNoFollow(lockPath, 64<<10)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ErrLockNotHeld
		}
		return fmt.Errorf("guardrail: read lock on renew: %w", err)
	}

	var existing lockMetadata
	if len(data) > 0 && json.Unmarshal(data, &existing) == nil {
		if existing.PID != 0 && existing.PID != os.Getpid() {
			return ErrLockNotHeld
		}
	}

	refreshed := lockMetadata{
		PID:        os.Getpid(),
		MessageID:  id,
		AcquiredAt: s.now().UTC(),
	}
	payload, err := json.Marshal(refreshed)
	if err != nil {
		return fmt.Errorf("guardrail: marshal lock metadata on renew: %w", err)
	}
	tmpPath, err := s.writeSyncedTemp(".lock-*.tmp", payload)
	if err != nil {
		return err
	}
	if renameErr := os.Rename(tmpPath, lockPath); renameErr != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("guardrail: renew lock: %w", renameErr)
	}

	s.mu.Lock()
	_, stillActive := s.inFlight[id]
	s.mu.Unlock()
	if !stillActive {
		_ = os.Remove(lockPath)
		return ErrLockNotHeld
	}
	return nil
}

// Release removes the .lock file and clears the in-flight entry so the message can be retried.
func (s *FileDedupStore) Release(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == "" {
		return errors.New("guardrail: empty message id in release")
	}

	if rmErr := os.Remove(s.lockPath(id)); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		s.releaseInFlight(id)
		return fmt.Errorf("guardrail: remove lock on release: %w", rmErr)
	}
	s.releaseInFlight(id)
	return nil
}

// Has reports whether id already has a committed .seen marker.
func (s *FileDedupStore) Has(ctx context.Context, id string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if id == "" {
		return false, errors.New("guardrail: empty message id in has")
	}

	_, err := os.Stat(s.seenPath(id))
	if err == nil {
		return true, nil
	}
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	return false, fmt.Errorf("guardrail: stat seen marker: %w", err)
}

// Seed scans .md files in dirs and atomically creates missing .seen markers for valid messages.
// Malformed files without a valid message are ignored.
func (s *FileDedupStore) Seed(ctx context.Context, dirs ...string) (int, error) {
	seeded := 0
	for _, dir := range dirs {
		if err := ctx.Err(); err != nil {
			return seeded, err
		}
		if strings.TrimSpace(dir) == "" {
			continue
		}
		entries, err := os.ReadDir(dir)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return seeded, fmt.Errorf("guardrail: read seed dir %s: %w", dir, err)
		}

		defaultOutcome := "processed"
		if filepath.Base(filepath.Clean(dir)) == "dead-letter" {
			defaultOutcome = "dead_letter"
		}

		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return seeded, err
			}
			name := entry.Name()
			if entry.IsDir() || strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".md") {
				continue
			}

			fullPath := filepath.Join(dir, name)
			info, lstatErr := os.Lstat(fullPath)
			if lstatErr != nil {
				if errors.Is(lstatErr, os.ErrNotExist) {
					continue
				}
				return seeded, fmt.Errorf("guardrail: lstat seed file %s: %w", name, lstatErr)
			}
			if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
				// Never follow symlinks or read non-regular entries.
				continue
			}

			raw, readErr := readLimitedFileNoFollow(fullPath, message.MaxRawMessageBytes+1)
			if readErr != nil {
				if errors.Is(readErr, os.ErrNotExist) || errors.Is(readErr, ErrSymlinkNotAllowed) {
					continue
				}
				return seeded, fmt.Errorf("guardrail: read seed file %s: %w", name, readErr)
			}

			msg, parseErr := message.Parse(raw)
			if parseErr != nil {
				// Ignore malformed files without a valid ID.
				continue
			}

			seenPath := s.seenPath(msg.ID)
			if _, statErr := os.Stat(seenPath); statErr == nil {
				continue
			} else if !errors.Is(statErr, os.ErrNotExist) {
				return seeded, fmt.Errorf("guardrail: stat seen marker during seed: %w", statErr)
			}

			outcome := defaultOutcome
			if msg.Status == message.StatusDeadLetter {
				outcome = "dead_letter"
			}
			rec := DedupRecord{
				MessageID:  msg.ID,
				ThreadID:   msg.ThreadID,
				FromAgent:  msg.FromAgent,
				ToAgent:    msg.ToAgent,
				Outcome:    outcome,
				RecordedAt: s.now().UTC(),
			}
			if writeErr := s.writeSeenAtomic(rec); writeErr != nil {
				return seeded, writeErr
			}
			seeded++
		}
	}
	return seeded, nil
}
