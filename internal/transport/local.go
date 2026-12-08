package transport

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/emilianopizzuti/letThemTalk/internal/message"
)

const (
	defaultDirPerm  os.FileMode = 0o750
	defaultFilePerm os.FileMode = 0o640
)

type LocalConfig struct {
	RootDir         string
	DirPerm         os.FileMode // default 0o750 if 0
	FilePerm        os.FileMode // default 0o640 if 0
	OutboxStageOnly bool        // default false: Send stages in outbox/ and delivers atomically to inbox/
}

type LocalTransport struct {
	cfg LocalConfig
	mu  sync.Mutex
}

// NewLocalTransport validates cfg and constructs a LocalTransport.
func NewLocalTransport(cfg LocalConfig) (*LocalTransport, error) {
	root := strings.TrimSpace(cfg.RootDir)
	if root == "" {
		return nil, fmt.Errorf("%w: empty RootDir", ErrInvalidPath)
	}
	absRoot, err := filepath.Abs(filepath.Clean(root))
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidPath, err)
	}
	cfg.RootDir = absRoot
	if cfg.DirPerm == 0 {
		cfg.DirPerm = defaultDirPerm
	}
	if cfg.FilePerm == 0 {
		cfg.FilePerm = defaultFilePerm
	}
	return &LocalTransport{cfg: cfg}, nil
}

func (t *LocalTransport) folderDir(folder Folder) string {
	return filepath.Join(t.cfg.RootDir, string(folder))
}

func (t *LocalTransport) tmpDir() string {
	return filepath.Join(t.cfg.RootDir, DirTemp)
}

func (t *LocalTransport) stateDir() string {
	return filepath.Join(t.cfg.RootDir, DirInternalState)
}

func (t *LocalTransport) ensureInitialized() error {
	required := []string{
		t.tmpDir(),
		t.stateDir(),
		t.folderDir(FolderInbox),
		t.folderDir(FolderOutbox),
		t.folderDir(FolderProcessed),
		t.folderDir(FolderDeadLetter),
	}
	for _, dir := range required {
		info, err := os.Stat(dir)
		if err != nil || !info.IsDir() {
			return ErrNotInitialized
		}
	}
	return nil
}

// Init creates all bus directories idempotently.
func (t *LocalTransport) Init(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	dirs := []string{
		t.cfg.RootDir,
		t.tmpDir(),
		t.stateDir(),
		t.folderDir(FolderOutbox),
		t.folderDir(FolderInbox),
		t.folderDir(FolderProcessed),
		t.folderDir(FolderDeadLetter),
	}
	for _, dir := range dirs {
		if err := os.MkdirAll(dir, t.cfg.DirPerm); err != nil {
			return err
		}
	}
	return nil
}

// Send validates, marshals, and commits msg atomically without clobbering existing files.
func (t *LocalTransport) Send(ctx context.Context, msg message.Message) (EnvelopeRef, error) {
	if err := ctx.Err(); err != nil {
		return EnvelopeRef{}, err
	}
	if err := t.ensureInitialized(); err != nil {
		return EnvelopeRef{}, err
	}
	if err := msg.Validate(); err != nil {
		return EnvelopeRef{}, err
	}

	filename, err := SafeBusFilename(msg.ID)
	if err != nil {
		return EnvelopeRef{}, err
	}
	payload, err := message.Marshal(msg)
	if err != nil {
		return EnvelopeRef{}, err
	}

	outboxPath, err := ResolveSafeChild(t.folderDir(FolderOutbox), filename)
	if err != nil {
		return EnvelopeRef{}, err
	}
	if err := WriteFileAtomicNoClobber(t.tmpDir(), outboxPath, payload, t.cfg.FilePerm); err != nil {
		return EnvelopeRef{}, err
	}

	now := time.Now().UTC()
	if t.cfg.OutboxStageOnly {
		return EnvelopeRef{
			ID:         msg.ID,
			Filename:   filename,
			Folder:     FolderOutbox,
			Path:       outboxPath,
			ReceivedAt: now,
		}, nil
	}

	inboxPath, err := ResolveSafeChild(t.folderDir(FolderInbox), filename)
	if err != nil {
		_ = os.Remove(outboxPath)
		return EnvelopeRef{}, err
	}
	if err := os.Link(outboxPath, inboxPath); err != nil {
		_ = os.Remove(outboxPath)
		if errors.Is(err, os.ErrExist) {
			return EnvelopeRef{}, ErrAlreadyExists
		}
		return EnvelopeRef{}, err
	}
	_ = os.Remove(outboxPath)
	syncDir(t.folderDir(FolderInbox))

	return EnvelopeRef{
		ID:         msg.ID,
		Filename:   filename,
		Folder:     FolderInbox,
		Path:       inboxPath,
		ReceivedAt: now,
	}, nil
}

type pollCandidate struct {
	name    string
	path    string
	modTime time.Time
}

// Poll returns inbound envelopes from inbox/ ordered deterministically by (ModTime, Filename).
func (t *LocalTransport) Poll(ctx context.Context, toAgent string) ([]InboundEnvelope, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := t.ensureInitialized(); err != nil {
		return nil, err
	}

	inboxDir := t.folderDir(FolderInbox)
	entries, err := os.ReadDir(inboxDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, ErrNotInitialized
		}
		return nil, err
	}

	candidates := make([]pollCandidate, 0, len(entries))
	for _, entry := range entries {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := entry.Name()
		if entry.IsDir() || strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".md") {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}
		fullPath, err := ResolveSafeChild(inboxDir, name)
		if err != nil {
			continue
		}
		candidates = append(candidates, pollCandidate{
			name:    name,
			path:    fullPath,
			modTime: info.ModTime().UTC(),
		})
	}

	sort.Slice(candidates, func(i, j int) bool {
		if !candidates[i].modTime.Equal(candidates[j].modTime) {
			return candidates[i].modTime.Before(candidates[j].modTime)
		}
		return candidates[i].name < candidates[j].name
	})

	envelopes := make([]InboundEnvelope, 0, len(candidates))
	for _, c := range candidates {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		raw, err := readLimitedFile(c.path, message.MaxRawMessageBytes+1)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return nil, err
		}

		if toAgent != "" {
			hintAgent, hintOK := message.ExtractAgentHint(raw)
			if hintOK && hintAgent != toAgent {
				continue
			}
		}

		envelopes = append(envelopes, InboundEnvelope{
			Ref: EnvelopeRef{
				ID:         strings.TrimSuffix(c.name, ".md"),
				Filename:   c.name,
				Folder:     FolderInbox,
				Path:       c.path,
				ReceivedAt: c.modTime,
			},
			RawBytes: raw,
		})
	}

	return envelopes, nil
}

// Ack atomically moves an inbox envelope to processed/.
func (t *LocalTransport) Ack(ctx context.Context, ref EnvelopeRef) (EnvelopeRef, error) {
	if err := ctx.Err(); err != nil {
		return EnvelopeRef{}, err
	}
	if err := t.ensureInitialized(); err != nil {
		return EnvelopeRef{}, err
	}

	inboxPath, err := ResolveSafeChild(t.folderDir(FolderInbox), ref.Filename)
	if err != nil {
		return EnvelopeRef{}, err
	}
	if filepath.Clean(ref.Path) != inboxPath {
		return EnvelopeRef{}, ErrInvalidPath
	}

	processedPath, err := ResolveSafeChild(t.folderDir(FolderProcessed), ref.Filename)
	if err != nil {
		return EnvelopeRef{}, err
	}

	if err := os.Rename(inboxPath, processedPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return EnvelopeRef{}, ErrNotFound
		}
		return EnvelopeRef{}, err
	}
	syncDir(t.folderDir(FolderProcessed))

	return EnvelopeRef{
		ID:         ref.ID,
		Filename:   ref.Filename,
		Folder:     FolderProcessed,
		Path:       processedPath,
		ReceivedAt: ref.ReceivedAt,
	}, nil
}

// DeadLetter preserves the raw message bytes in dead-letter/ (adding a unique suffix on
// collision) and writes a JSON sidecar <file>.err.
func (t *LocalTransport) DeadLetter(ctx context.Context, ref EnvelopeRef, rec DeadLetterRecord) (EnvelopeRef, error) {
	if err := ctx.Err(); err != nil {
		return EnvelopeRef{}, err
	}
	if err := t.ensureInitialized(); err != nil {
		return EnvelopeRef{}, err
	}

	srcFolder := FolderInbox
	if ref.Folder == FolderOutbox {
		srcFolder = FolderOutbox
	} else if ref.Folder != "" && ref.Folder != FolderInbox {
		return EnvelopeRef{}, ErrInvalidPath
	}

	srcPath, err := ResolveSafeChild(t.folderDir(srcFolder), ref.Filename)
	if err != nil {
		return EnvelopeRef{}, err
	}
	if filepath.Clean(ref.Path) != srcPath {
		return EnvelopeRef{}, ErrInvalidPath
	}

	deadDir := t.folderDir(FolderDeadLetter)
	targetPath, err := ResolveSafeChild(deadDir, ref.Filename)
	if err != nil {
		return EnvelopeRef{}, err
	}

	tmpPath, err := t.claimFile(srcPath, "deadletter")
	if err != nil {
		return EnvelopeRef{}, err
	}

	finalPath := targetPath
	err = os.Link(tmpPath, finalPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return EnvelopeRef{}, ErrNotFound
		}
		if !errors.Is(err, os.ErrExist) {
			return EnvelopeRef{}, err
		}

		// Collision in dead-letter/: retry with unique timestamp+random suffix.
		linked := false
		for attempt := 0; attempt < 8; attempt++ {
			suffixedName, sErr := deadLetterCollisionName(ref.Filename)
			if sErr != nil {
				return EnvelopeRef{}, sErr
			}
			candPath, rErr := ResolveSafeChild(deadDir, suffixedName)
			if rErr != nil {
				return EnvelopeRef{}, rErr
			}
			linkErr := os.Link(tmpPath, candPath)
			if linkErr == nil {
				finalPath = candPath
				linked = true
				break
			}
			if errors.Is(linkErr, os.ErrNotExist) {
				return EnvelopeRef{}, ErrNotFound
			}
			if !errors.Is(linkErr, os.ErrExist) {
				return EnvelopeRef{}, linkErr
			}
		}
		if !linked {
			return EnvelopeRef{}, ErrAlreadyExists
		}
	}

	if err := os.Remove(tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return EnvelopeRef{}, err
	}

	if rec.RecordedAt.IsZero() {
		rec.RecordedAt = time.Now().UTC()
	}
	if rec.SourceFile == "" {
		rec.SourceFile = ref.Filename
	}
	recBytes, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return EnvelopeRef{}, err
	}
	if err := WriteFileAtomic(t.tmpDir(), finalPath+".err", recBytes, t.cfg.FilePerm); err != nil {
		return EnvelopeRef{}, err
	}
	syncDir(deadDir)

	return EnvelopeRef{
		ID:         ref.ID,
		Filename:   filepath.Base(finalPath),
		Folder:     FolderDeadLetter,
		Path:       finalPath,
		ReceivedAt: ref.ReceivedAt,
	}, nil
}

// Drop removes an inbox envelope (used when DuplicateToDeadLetter == false).
func (t *LocalTransport) Drop(ctx context.Context, ref EnvelopeRef) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := t.ensureInitialized(); err != nil {
		return err
	}

	inboxPath, err := ResolveSafeChild(t.folderDir(FolderInbox), ref.Filename)
	if err != nil {
		return err
	}
	if filepath.Clean(ref.Path) != inboxPath {
		return ErrInvalidPath
	}

	tmpPath, err := t.claimFile(inboxPath, "drop")
	if err != nil {
		return err
	}
	if err := os.Remove(tmpPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// claimFile atomically acquires exclusive ownership of srcPath by renaming it to a
// unique temporary path in .tmp/. Returns ErrNotFound if srcPath no longer exists.
func (t *LocalTransport) claimFile(srcPath, prefix string) (string, error) {
	var randBytes [8]byte
	if _, err := rand.Read(randBytes[:]); err != nil {
		return "", err
	}
	tmpName := fmt.Sprintf(".%s-%d-%s.tmp", prefix, time.Now().UnixNano(), hex.EncodeToString(randBytes[:]))
	tmpPath := filepath.Join(t.tmpDir(), tmpName)
	if err := os.Rename(srcPath, tmpPath); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return "", ErrNotFound
		}
		return "", err
	}
	return tmpPath, nil
}

// List inspects messages across requested folders and applies filter criteria.
func (t *LocalTransport) List(ctx context.Context, filter ListFilter) ([]StoredMessage, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := t.ensureInitialized(); err != nil {
		return nil, err
	}

	folders, err := normalizeFolders(filter.Folders)
	if err != nil {
		return nil, err
	}

	var results []StoredMessage
	for _, folder := range folders {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		dir := t.folderDir(folder)
		entries, err := os.ReadDir(dir)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return nil, ErrNotInitialized
			}
			return nil, err
		}

		for _, entry := range entries {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			name := entry.Name()
			if entry.IsDir() || strings.HasPrefix(name, ".") || !strings.HasSuffix(name, ".md") {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				return nil, err
			}
			fullPath, err := ResolveSafeChild(dir, name)
			if err != nil {
				continue
			}
			raw, err := readLimitedFile(fullPath, message.MaxRawMessageBytes+1)
			if err != nil {
				if errors.Is(err, os.ErrNotExist) {
					continue
				}
				return nil, err
			}

			sm := StoredMessage{
				Ref: EnvelopeRef{
					ID:         strings.TrimSuffix(name, ".md"),
					Filename:   name,
					Folder:     folder,
					Path:       fullPath,
					ReceivedAt: info.ModTime().UTC(),
				},
			}

			msg, parseErr := message.Parse(raw)
			if parseErr != nil {
				sm.ParseError = parseErr.Error()
			} else {
				sm.Message = &msg
				sm.Ref.ID = msg.ID
			}

			if folder == FolderDeadLetter {
				if errBytes, err := os.ReadFile(fullPath + ".err"); err == nil {
					var rec DeadLetterRecord
					if json.Unmarshal(errBytes, &rec) == nil {
						sm.DeadLetter = &rec
					}
				}
			}

			if !matchesFilter(sm, filter) {
				continue
			}
			results = append(results, sm)
		}
	}

	sort.Slice(results, func(i, j int) bool {
		ti := storedTimestamp(results[i])
		tj := storedTimestamp(results[j])
		if !ti.Equal(tj) {
			return ti.Before(tj)
		}
		return results[i].Ref.Filename < results[j].Ref.Filename
	})

	return results, nil
}

func storedTimestamp(sm StoredMessage) time.Time {
	if sm.Message != nil {
		return sm.Message.Timestamp
	}
	return sm.Ref.ReceivedAt
}

func matchesFilter(sm StoredMessage, filter ListFilter) bool {
	if filter.ThreadID != "" {
		if sm.Message == nil || sm.Message.ThreadID != filter.ThreadID {
			return false
		}
	}
	if filter.Agent != "" {
		if sm.Message == nil || (sm.Message.FromAgent != filter.Agent && sm.Message.ToAgent != filter.Agent) {
			return false
		}
	}
	if filter.Status != "" {
		if sm.Message == nil || sm.Message.Status != filter.Status {
			return false
		}
	}
	return true
}

func normalizeFolders(in []Folder) ([]Folder, error) {
	if len(in) == 0 {
		return []Folder{FolderInbox, FolderOutbox, FolderProcessed, FolderDeadLetter}, nil
	}
	seen := make(map[Folder]struct{}, len(in))
	out := make([]Folder, 0, len(in))
	for _, f := range in {
		switch f {
		case FolderInbox, FolderOutbox, FolderProcessed, FolderDeadLetter:
		default:
			return nil, fmt.Errorf("%w: unknown folder %q", ErrInvalidPath, f)
		}
		if _, ok := seen[f]; ok {
			continue
		}
		seen[f] = struct{}{}
		out = append(out, f)
	}
	return out, nil
}

func readLimitedFile(path string, maxBytes int64) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(io.LimitReader(f, maxBytes))
}

func deadLetterCollisionName(filename string) (string, error) {
	var randBytes [2]byte
	if _, err := rand.Read(randBytes[:]); err != nil {
		return "", err
	}
	base := strings.TrimSuffix(filename, ".md")
	ts := time.Now().UTC().Format("20060102T150405.000000000Z")
	return fmt.Sprintf("%s.%s-%s.md", base, ts, hex.EncodeToString(randBytes[:])), nil
}
