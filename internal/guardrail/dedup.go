package guardrail

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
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
	OwnerToken string    `json:"owner_token,omitempty"`
	AcquiredAt time.Time `json:"acquired_at"`
}

type lockSnapshot struct {
	meta       lockMetadata
	hasMeta    bool
	acquiredAt time.Time
	info       os.FileInfo
}

// FileDedupStore implements DedupStore on the local filesystem without TOCTOU windows by combining:
// 1) sync.Mutex + inFlight map (id -> ownerToken) for intra-process mutual exclusion;
// 2) atomic lock file (<dedupDir>/<sha256(id)>.lock) written to a temp file (Sync + Close) then os.Link + os.Remove;
// 3) post-lock re-check of <hash>.seen against Claim vs Commit races;
// 4) serialized stale-lock recovery via <hash>.reclaim using os.Link + LockTTL check;
// 5) persistent marker (<dedupDir>/<sha256(id)>.seen) written via temp file + atomic os.Rename + syncDir.
//
// Multi-machine clock-skew note: lease expiration relies on reasonably synchronized wall clocks
// across hosts (skew << HookLockTTLMargin). Even if severe clock skew triggers early reclamation,
// per-claim OwnerToken ownership checks plus fail-closed Renew serialization guarantee mutual
// exclusion against split-brain Ack/Commit from the superseded worker.
type FileDedupStore struct {
	dir      string
	lockTTL  time.Duration
	now      func() time.Time
	mu       sync.Mutex
	inFlight map[string]string
}

// NewFileDedupStore initializes dedupDir (e.g. "<busRoot>/.state/dedup/") safely without following symlinks.
// If lockTTL <= 0, it defaults to 5 * time.Minute. If now == nil, it defaults to time.Now.
func NewFileDedupStore(dedupDir string, lockTTL time.Duration, now func() time.Time) (*FileDedupStore, error) {
	if strings.TrimSpace(dedupDir) == "" {
		return nil, errors.New("guardrail: dedup directory must not be empty")
	}
	cleanDir := filepath.Clean(dedupDir)

	if info, err := os.Lstat(cleanDir); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return nil, ErrSymlinkNotAllowed
		}
		if !info.IsDir() {
			return nil, errors.New("guardrail: dedup path is not a directory")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fmt.Errorf("guardrail: stat dedup directory: %w", err)
	}

	parentDir := filepath.Dir(cleanDir)
	if filepath.Base(parentDir) == ".state" {
		if stateInfo, err := os.Lstat(parentDir); err == nil {
			if stateInfo.Mode()&os.ModeSymlink != 0 {
				return nil, ErrSymlinkNotAllowed
			}
			if !stateInfo.IsDir() {
				return nil, errors.New("guardrail: .state path is not a directory")
			}
		} else if !errors.Is(err, os.ErrNotExist) {
			return nil, fmt.Errorf("guardrail: stat state directory: %w", err)
		}
	}

	if err := os.MkdirAll(cleanDir, dedupDirPerm); err != nil {
		return nil, fmt.Errorf("guardrail: create dedup directory: %w", err)
	}

	info, err := os.Lstat(cleanDir)
	if err != nil {
		return nil, fmt.Errorf("guardrail: stat dedup directory: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, ErrSymlinkNotAllowed
	}
	if !info.IsDir() {
		return nil, errors.New("guardrail: dedup path is not a directory")
	}

	if lockTTL <= 0 {
		lockTTL = defaultLockTTL
	}
	if now == nil {
		now = time.Now
	}
	return &FileDedupStore{
		dir:      cleanDir,
		lockTTL:  lockTTL,
		now:      now,
		inFlight: make(map[string]string),
	}, nil
}

func generateOwnerToken() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("guardrail: generate owner token: %w", err)
	}
	return hex.EncodeToString(buf[:]), nil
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

func checkSeenMarker(seenPath string) (bool, error) {
	info, err := os.Lstat(seenPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
		return false, err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return false, ErrSymlinkNotAllowed
	}
	if !info.Mode().IsRegular() {
		return false, errors.New("guardrail: non-regular seen marker")
	}
	return true, nil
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
	token, tokErr := generateOwnerToken()
	if tokErr != nil {
		s.mu.Unlock()
		return "", tokErr
	}
	s.inFlight[id] = token
	s.mu.Unlock()

	seenPath := s.seenPath(id)
	if seen, err := checkSeenMarker(seenPath); err != nil {
		s.releaseInFlight(id)
		return "", fmt.Errorf("guardrail: stat seen marker: %w", err)
	} else if seen {
		s.releaseInFlight(id)
		return ClaimAlreadySeen, nil
	}

	lockPath := s.lockPath(id)
	err := s.tryLinkLockWithToken(id, lockPath, token)
	if err == nil {
		return s.verifyPostLock(id, lockPath, seenPath)
	}
	if !errors.Is(err, os.ErrExist) {
		s.releaseInFlight(id)
		return "", err
	}

	// Lock already exists: check whether it is active or stale.
	snap, readErr := s.readLockSnapshot(lockPath)
	if errors.Is(readErr, os.ErrNotExist) {
		// Lock vanished concurrently (likely committed or released).
		if seen, statErr := checkSeenMarker(seenPath); statErr != nil {
			s.releaseInFlight(id)
			return "", fmt.Errorf("guardrail: stat seen marker: %w", statErr)
		} else if seen {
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

	if s.now().Sub(snap.acquiredAt) <= s.lockTTL {
		s.releaseInFlight(id)
		return ClaimInFlight, nil
	}

	// Stale lock recovery serialized via <hash>.reclaim.
	reclaimPath := s.reclaimPath(id)
	reclaimToken, acquiredReclaim, reclaimErr := s.acquireReclaim(id, reclaimPath)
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
		_ = removeFileByToken(reclaimPath, id, reclaimToken)
	}()

	// Re-check .lock after winning .reclaim in case another worker refreshed it.
	staleSnap, readErr2 := s.readLockSnapshot(lockPath)
	if errors.Is(readErr2, os.ErrNotExist) {
		if seen, statErr := checkSeenMarker(seenPath); statErr != nil {
			s.releaseInFlight(id)
			return "", fmt.Errorf("guardrail: stat seen marker: %w", statErr)
		} else if seen {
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
	if s.now().Sub(staleSnap.acquiredAt) <= s.lockTTL {
		s.releaseInFlight(id)
		return ClaimInFlight, nil
	}

	if rmErr := removeIfSnapshotMatches(lockPath, staleSnap); rmErr != nil {
		s.releaseInFlight(id)
		return "", fmt.Errorf("guardrail: remove stale lock: %w", rmErr)
	}

	if linkErr := s.tryLinkLockWithToken(id, lockPath, token); linkErr != nil {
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
	seen, err := checkSeenMarker(seenPath)
	if err != nil {
		_ = s.removeOwnedLock(id, lockPath)
		s.releaseInFlight(id)
		return "", fmt.Errorf("guardrail: post-lock stat seen marker: %w", err)
	}
	if seen {
		_ = s.removeOwnedLock(id, lockPath)
		s.releaseInFlight(id)
		return ClaimAlreadySeen, nil
	}
	return ClaimAcquired, nil
}

func (s *FileDedupStore) tryLinkLock(id, lockPath string) error {
	token, err := generateOwnerToken()
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.inFlight[id] = token
	s.mu.Unlock()
	if err := s.tryLinkLockWithToken(id, lockPath, token); err != nil {
		s.releaseInFlight(id)
		return err
	}
	return nil
}

func (s *FileDedupStore) tryLinkLockWithToken(id, lockPath, token string) error {
	meta := lockMetadata{
		PID:        os.Getpid(),
		MessageID:  id,
		OwnerToken: token,
		AcquiredAt: s.now().UTC(),
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return fmt.Errorf("guardrail: marshal lock metadata: %w", err)
	}
	return s.linkTempFile(".lock-*.tmp", lockPath, data)
}

func (s *FileDedupStore) acquireReclaim(id, reclaimPath string) (string, bool, error) {
	reclaimToken, err := generateOwnerToken()
	if err != nil {
		return "", false, err
	}
	meta := lockMetadata{
		PID:        os.Getpid(),
		MessageID:  id,
		OwnerToken: reclaimToken,
		AcquiredAt: s.now().UTC(),
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return "", false, fmt.Errorf("guardrail: marshal reclaim metadata: %w", err)
	}

	err = s.linkTempFile(".reclaim-*.tmp", reclaimPath, data)
	if err == nil {
		return reclaimToken, true, nil
	}
	if !errors.Is(err, os.ErrExist) {
		return "", false, err
	}

	// Check if existing .reclaim is orphaned and expired beyond LockTTL.
	snap, readErr := s.readLockSnapshot(reclaimPath)
	if errors.Is(readErr, os.ErrNotExist) {
		// Gone, try once more.
		err2 := s.linkTempFile(".reclaim-*.tmp", reclaimPath, data)
		if err2 == nil {
			return reclaimToken, true, nil
		}
		if errors.Is(err2, os.ErrExist) {
			return "", false, nil
		}
		return "", false, err2
	}
	if readErr != nil {
		return "", false, readErr
	}

	if s.now().Sub(snap.acquiredAt) <= s.lockTTL {
		return "", false, nil
	}

	// Orphaned .reclaim expired: remove only if identity still matches snapshot, then retry once.
	if rmErr := removeIfSnapshotMatches(reclaimPath, snap); rmErr != nil {
		return "", false, fmt.Errorf("guardrail: remove expired reclaim: %w", rmErr)
	}
	err2 := s.linkTempFile(".reclaim-*.tmp", reclaimPath, data)
	if err2 == nil {
		return reclaimToken, true, nil
	}
	if errors.Is(err2, os.ErrExist) {
		return "", false, nil
	}
	return "", false, err2
}

func (s *FileDedupStore) readLockSnapshot(path string) (lockSnapshot, error) {
	info, statErr := os.Lstat(path)
	if statErr != nil {
		return lockSnapshot{}, statErr
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return lockSnapshot{}, ErrSymlinkNotAllowed
	}
	data, err := readLimitedFileNoFollow(path, 64<<10)
	if err != nil {
		return lockSnapshot{}, err
	}
	snap := lockSnapshot{
		info:       info,
		acquiredAt: info.ModTime(),
	}
	if len(data) > 0 {
		var meta lockMetadata
		if jsonErr := json.Unmarshal(data, &meta); jsonErr == nil {
			snap.meta = meta
			snap.hasMeta = true
			if !meta.AcquiredAt.IsZero() {
				snap.acquiredAt = meta.AcquiredAt
			}
		}
	}
	return snap, nil
}

func removeIfSnapshotMatches(path string, snap lockSnapshot) error {
	curInfo, err := os.Lstat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if curInfo.Mode()&os.ModeSymlink != 0 {
		return ErrSymlinkNotAllowed
	}

	if snap.hasMeta && snap.meta.OwnerToken != "" {
		data, readErr := readLimitedFileNoFollow(path, 64<<10)
		if readErr != nil {
			if errors.Is(readErr, os.ErrNotExist) {
				return nil
			}
			return readErr
		}
		var curMeta lockMetadata
		if json.Unmarshal(data, &curMeta) != nil {
			return nil
		}
		if curMeta.OwnerToken == "" || subtle.ConstantTimeCompare([]byte(curMeta.OwnerToken), []byte(snap.meta.OwnerToken)) != 1 {
			return nil
		}
	} else if !os.SameFile(snap.info, curInfo) {
		return nil
	}

	if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return rmErr
	}
	return nil
}

func removeFileByToken(path, id, token string) error {
	if token == "" {
		return nil
	}
	data, err := readLimitedFileNoFollow(path, 64<<10)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	var meta lockMetadata
	if json.Unmarshal(data, &meta) != nil {
		return nil
	}
	if meta.MessageID != id || meta.OwnerToken == "" || subtle.ConstantTimeCompare([]byte(meta.OwnerToken), []byte(token)) != 1 {
		return nil
	}
	if rmErr := os.Remove(path); rmErr != nil && !errors.Is(rmErr, os.ErrNotExist) {
		return rmErr
	}
	return nil
}

func (s *FileDedupStore) removeOwnedLock(id, lockPath string) error {
	s.mu.Lock()
	token := s.inFlight[id]
	s.mu.Unlock()
	if token == "" {
		return nil
	}
	return removeFileByToken(lockPath, id, token)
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

func syncDir(dir string) {
	d, err := os.Open(dir)
	if err != nil {
		return
	}
	_ = d.Sync()
	_ = d.Close()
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
	syncDir(s.dir)
	return nil
}

// Commit persists the .seen marker atomically, removes the owned .lock, and clears the in-flight entry.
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

	if rmErr := s.removeOwnedLock(rec.MessageID, s.lockPath(rec.MessageID)); rmErr != nil {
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

// Renew refreshes the timestamp on an active .lock file held by the current worker
// so stale-lock recovery will not reclaim it while a slow hook is still executing.
// Renew serializes against stale-lock recovery via .reclaim and fails closed with
// ErrLockNotHeld if ownership cannot be verified.
func (s *FileDedupStore) Renew(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == "" {
		return errors.New("guardrail: empty message id in renew")
	}

	s.mu.Lock()
	token, active := s.inFlight[id]
	s.mu.Unlock()
	if !active || token == "" {
		return ErrLockNotHeld
	}

	reclaimPath := s.reclaimPath(id)
	reclaimToken, acquired, reclaimErr := s.acquireReclaim(id, reclaimPath)
	if reclaimErr != nil {
		return reclaimErr
	}
	if !acquired {
		return ErrLockNotHeld
	}
	defer func() {
		_ = removeFileByToken(reclaimPath, id, reclaimToken)
	}()

	lockPath := s.lockPath(id)
	lockInfo, err := os.Lstat(lockPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ErrLockNotHeld
		}
		return fmt.Errorf("guardrail: stat lock on renew: %w", err)
	}
	if lockInfo.Mode()&os.ModeSymlink != 0 {
		return ErrSymlinkNotAllowed
	}
	if !lockInfo.Mode().IsRegular() {
		return ErrLockNotHeld
	}

	data, err := readLimitedFileNoFollow(lockPath, 64<<10)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ErrLockNotHeld
		}
		return fmt.Errorf("guardrail: read lock on renew: %w", err)
	}

	var existing lockMetadata
	if err := json.Unmarshal(data, &existing); err != nil {
		return ErrLockNotHeld
	}
	if existing.MessageID != id ||
		existing.PID != os.Getpid() ||
		existing.OwnerToken == "" ||
		subtle.ConstantTimeCompare([]byte(existing.OwnerToken), []byte(token)) != 1 {
		return ErrLockNotHeld
	}

	s.mu.Lock()
	curToken, stillActive := s.inFlight[id]
	s.mu.Unlock()
	if !stillActive || curToken != token {
		return ErrLockNotHeld
	}

	refreshed := lockMetadata{
		PID:        os.Getpid(),
		MessageID:  id,
		OwnerToken: token,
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

	curInfo, statErr := os.Lstat(lockPath)
	s.mu.Lock()
	curToken, stillActive = s.inFlight[id]
	s.mu.Unlock()
	if statErr != nil || !stillActive || curToken != token || !os.SameFile(lockInfo, curInfo) {
		_ = os.Remove(tmpPath)
		return ErrLockNotHeld
	}

	if renameErr := os.Rename(tmpPath, lockPath); renameErr != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("guardrail: renew lock: %w", renameErr)
	}

	s.mu.Lock()
	curToken, stillActive = s.inFlight[id]
	s.mu.Unlock()
	if !stillActive || curToken != token {
		_ = removeFileByToken(lockPath, id, token)
		return ErrLockNotHeld
	}
	return nil
}

// Release removes the owned .lock file and clears the in-flight entry so the message can be retried.
func (s *FileDedupStore) Release(ctx context.Context, id string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if id == "" {
		return errors.New("guardrail: empty message id in release")
	}

	if rmErr := s.removeOwnedLock(id, s.lockPath(id)); rmErr != nil {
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

	seen, err := checkSeenMarker(s.seenPath(id))
	if err != nil {
		return false, fmt.Errorf("guardrail: stat seen marker: %w", err)
	}
	return seen, nil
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
		entries, err := readDirNoFollow(dir)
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

			if errBytes, err := readLimitedFileNoFollow(fullPath+".err", 64<<10); err == nil {
				var sidecar struct {
					Code string `json:"code"`
				}
				if json.Unmarshal(errBytes, &sidecar) == nil && sidecar.Code == "INVALID_SIGNATURE" {
					continue
				}
			} else if errors.Is(err, ErrSymlinkNotAllowed) {
				continue
			} else if !errors.Is(err, os.ErrNotExist) {
				return seeded, fmt.Errorf("guardrail: read seed sidecar %s.err: %w", name, err)
			}

			seenPath := s.seenPath(msg.ID)
			if seen, statErr := checkSeenMarker(seenPath); statErr != nil {
				return seeded, fmt.Errorf("guardrail: stat seen marker during seed: %w", statErr)
			} else if seen {
				continue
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
