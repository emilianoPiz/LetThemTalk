package transport

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/emilianoPiz/LetThemTalk/internal/message"
)

func sampleMessage(id, from, to, thread string) message.Message {
	return message.Message{
		ID:        id,
		Timestamp: time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC),
		FromAgent: from,
		ToAgent:   to,
		ThreadID:  thread,
		HopCount:  0,
		MaxHops:   5,
		Status:    message.StatusPending,
		Body:      "hello world\n",
	}
}

func newTestTransport(t *testing.T, outboxStageOnly bool) (*LocalTransport, string) {
	t.Helper()
	root := filepath.Join(t.TempDir(), "bus")
	tr, err := NewLocalTransport(LocalConfig{
		RootDir:         root,
		OutboxStageOnly: outboxStageOnly,
	})
	if err != nil {
		t.Fatalf("NewLocalTransport failed: %v", err)
	}
	if err := tr.Init(context.Background()); err != nil {
		t.Fatalf("Init failed: %v", err)
	}
	return tr, root
}

func TestSafeBusFilenameAndResolveSafeChild(t *testing.T) {
	// Valid identifier ending in '.' generates "foo..md" and must be accepted.
	fn, err := SafeBusFilename("foo.")
	if err != nil {
		t.Fatalf("SafeBusFilename(foo.) failed: %v", err)
	}
	if fn != "foo..md" {
		t.Fatalf("got %q, want foo..md", fn)
	}

	parent := t.TempDir()
	resolved, err := ResolveSafeChild(parent, fn)
	if err != nil {
		t.Fatalf("ResolveSafeChild(%q) failed: %v", fn, err)
	}
	if resolved != filepath.Join(parent, "foo..md") {
		t.Fatalf("unexpected resolved path: %q", resolved)
	}

	badIDs := []string{"../escape", "/abs/path", `dir\file`, ".hidden", "a..b", ""}
	for _, id := range badIDs {
		if _, err := SafeBusFilename(id); !errors.Is(err, ErrInvalidPath) {
			t.Fatalf("SafeBusFilename(%q) err = %v, want ErrInvalidPath", id, err)
		}
	}

	badNames := []string{"", ".", "..", ".hidden", "../escape", "/etc/passwd", `sub\file.md`, "sub/file.md"}
	for _, name := range badNames {
		if _, err := ResolveSafeChild(parent, name); !errors.Is(err, ErrInvalidPath) {
			t.Fatalf("ResolveSafeChild(%q) err = %v, want ErrInvalidPath", name, err)
		}
	}
}

func TestNotInitializedError(t *testing.T) {
	root := filepath.Join(t.TempDir(), "uninit-bus")
	tr, err := NewLocalTransport(LocalConfig{RootDir: root})
	if err != nil {
		t.Fatalf("NewLocalTransport failed: %v", err)
	}
	ctx := context.Background()

	if _, err := tr.Poll(ctx, "agent-a"); !errors.Is(err, ErrNotInitialized) {
		t.Fatalf("Poll err = %v, want ErrNotInitialized", err)
	}
	if _, err := tr.Send(ctx, sampleMessage("msg-1", "a", "b", "thr-1")); !errors.Is(err, ErrNotInitialized) {
		t.Fatalf("Send err = %v, want ErrNotInitialized", err)
	}
	if _, err := tr.List(ctx, ListFilter{}); !errors.Is(err, ErrNotInitialized) {
		t.Fatalf("List err = %v, want ErrNotInitialized", err)
	}
}

func TestWriteFileAtomicNoClobberAndDuplicateSend(t *testing.T) {
	tmpDir := t.TempDir()
	target := filepath.Join(tmpDir, "msg-1.md")

	if err := WriteFileAtomicNoClobber(tmpDir, target, []byte("first"), 0o640); err != nil {
		t.Fatalf("first WriteFileAtomicNoClobber failed: %v", err)
	}
	if err := WriteFileAtomicNoClobber(tmpDir, target, []byte("second"), 0o640); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("second WriteFileAtomicNoClobber err = %v, want ErrAlreadyExists", err)
	}
	got, err := os.ReadFile(target)
	if err != nil {
		t.Fatalf("ReadFile failed: %v", err)
	}
	if string(got) != "first" {
		t.Fatalf("file was overwritten: got %q, want first", string(got))
	}

	tr, _ := newTestTransport(t, false)
	ctx := context.Background()
	msg := sampleMessage("msg-dup", "alpha", "beta", "thr-1")
	if _, err := tr.Send(ctx, msg); err != nil {
		t.Fatalf("first Send failed: %v", err)
	}
	if _, err := tr.Send(ctx, msg); !errors.Is(err, ErrAlreadyExists) {
		t.Fatalf("duplicate Send err = %v, want ErrAlreadyExists", err)
	}
}

func TestOutboxStageOnly(t *testing.T) {
	tr, _ := newTestTransport(t, true)
	ctx := context.Background()
	ref, err := tr.Send(ctx, sampleMessage("msg-stage", "alpha", "beta", "thr-1"))
	if err != nil {
		t.Fatalf("Send failed: %v", err)
	}
	if ref.Folder != FolderOutbox {
		t.Fatalf("got folder %q, want outbox", ref.Folder)
	}
	envs, err := tr.Poll(ctx, "beta")
	if err != nil {
		t.Fatalf("Poll failed: %v", err)
	}
	if len(envs) != 0 {
		t.Fatalf("expected 0 inbox envelopes when OutboxStageOnly=true, got %d", len(envs))
	}
}

func TestPollFilteringAndMalformedVisibility(t *testing.T) {
	tr, root := newTestTransport(t, false)
	ctx := context.Background()

	if _, err := tr.Send(ctx, sampleMessage("msg-for-beta", "alpha", "beta", "thr-1")); err != nil {
		t.Fatalf("Send beta failed: %v", err)
	}
	if _, err := tr.Send(ctx, sampleMessage("msg-for-gamma", "alpha", "gamma", "thr-1")); err != nil {
		t.Fatalf("Send gamma failed: %v", err)
	}

	// Place a malformed .md file in inbox/; Poll for beta must still surface it.
	malformedPath := filepath.Join(root, string(FolderInbox), "malformed.md")
	if err := os.WriteFile(malformedPath, []byte("not frontmatter"), 0o640); err != nil {
		t.Fatalf("WriteFile malformed failed: %v", err)
	}

	envs, err := tr.Poll(ctx, "beta")
	if err != nil {
		t.Fatalf("Poll failed: %v", err)
	}
	if len(envs) != 2 {
		t.Fatalf("expected 2 envelopes (msg-for-beta + malformed), got %d", len(envs))
	}
	if envs[0].Ref.Filename == "msg-for-gamma.md" || envs[1].Ref.Filename == "msg-for-gamma.md" {
		t.Fatalf("gamma message should not be returned for beta")
	}
}

func TestConcurrentMultiWatcherAckAndDeadLetterAndDrop(t *testing.T) {
	ctx := context.Background()

	// 1. Concurrent Ack: only 1 winner, others get ErrNotFound.
	t.Run("concurrent_ack", func(t *testing.T) {
		tr, _ := newTestTransport(t, false)
		ref, err := tr.Send(ctx, sampleMessage("msg-race-ack", "alpha", "beta", "thr-1"))
		if err != nil {
			t.Fatalf("Send failed: %v", err)
		}

		const workers = 8
		var wins atomic.Int32
		var notFound atomic.Int32
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				_, err := tr.Ack(ctx, ref)
				if err == nil {
					wins.Add(1)
				} else if errors.Is(err, ErrNotFound) {
					notFound.Add(1)
				} else {
					t.Errorf("unexpected Ack error: %v", err)
				}
			}()
		}
		wg.Wait()

		if wins.Load() != 1 || notFound.Load() != workers-1 {
			t.Fatalf("wins=%d notFound=%d, want 1 and %d", wins.Load(), notFound.Load(), workers-1)
		}
	})

	// 2. Concurrent DeadLetter: only 1 winner, others get ErrNotFound.
	t.Run("concurrent_dead_letter", func(t *testing.T) {
		tr, _ := newTestTransport(t, false)
		ref, err := tr.Send(ctx, sampleMessage("msg-race-dl", "alpha", "beta", "thr-1"))
		if err != nil {
			t.Fatalf("Send failed: %v", err)
		}

		const workers = 8
		var wins atomic.Int32
		var notFound atomic.Int32
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				_, err := tr.DeadLetter(ctx, ref, DeadLetterRecord{
					Code:   "LOOP",
					Reason: "hop limit",
					Agent:  "beta",
				})
				if err == nil {
					wins.Add(1)
				} else if errors.Is(err, ErrNotFound) {
					notFound.Add(1)
				} else {
					t.Errorf("unexpected DeadLetter error: %v", err)
				}
			}()
		}
		wg.Wait()

		if wins.Load() != 1 || notFound.Load() != workers-1 {
			t.Fatalf("wins=%d notFound=%d, want 1 and %d", wins.Load(), notFound.Load(), workers-1)
		}
	})

	// 3. Concurrent Drop: only 1 winner, others get ErrNotFound.
	t.Run("concurrent_drop", func(t *testing.T) {
		tr, _ := newTestTransport(t, false)
		ref, err := tr.Send(ctx, sampleMessage("msg-race-drop", "alpha", "beta", "thr-1"))
		if err != nil {
			t.Fatalf("Send failed: %v", err)
		}

		const workers = 8
		var wins atomic.Int32
		var notFound atomic.Int32
		var wg sync.WaitGroup
		wg.Add(workers)
		for i := 0; i < workers; i++ {
			go func() {
				defer wg.Done()
				err := tr.Drop(ctx, ref)
				if err == nil {
					wins.Add(1)
				} else if errors.Is(err, ErrNotFound) {
					notFound.Add(1)
				} else {
					t.Errorf("unexpected Drop error: %v", err)
				}
			}()
		}
		wg.Wait()

		if wins.Load() != 1 || notFound.Load() != workers-1 {
			t.Fatalf("wins=%d notFound=%d, want 1 and %d", wins.Load(), notFound.Load(), workers-1)
		}
	})
}

func TestDeadLetterCollisionSuffixAndSidecar(t *testing.T) {
	tr, root := newTestTransport(t, false)
	ctx := context.Background()

	// Pre-populate dead-letter/msg-coll.md
	existingPath := filepath.Join(root, string(FolderDeadLetter), "msg-coll.md")
	if err := os.WriteFile(existingPath, []byte("original evidence"), 0o640); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	ref, err := tr.Send(ctx, sampleMessage("msg-coll", "alpha", "beta", "thr-1"))
	if err != nil {
		t.Fatalf("Send failed: %v", err)
	}

	dlRef, err := tr.DeadLetter(ctx, ref, DeadLetterRecord{
		Code:       "DUPLICATE_MESSAGE_ID",
		Reason:     "duplicate",
		Agent:      "beta",
		OriginalID: "msg-coll",
	})
	if err != nil {
		t.Fatalf("DeadLetter failed: %v", err)
	}

	if dlRef.Filename == "msg-coll.md" {
		t.Fatalf("expected collision suffix in filename, got %q", dlRef.Filename)
	}
	if !strings.HasPrefix(dlRef.Filename, "msg-coll.") || !strings.HasSuffix(dlRef.Filename, ".md") {
		t.Fatalf("unexpected collision filename format: %q", dlRef.Filename)
	}

	// Verify original evidence untouched.
	orig, err := os.ReadFile(existingPath)
	if err != nil || string(orig) != "original evidence" {
		t.Fatalf("original dead-letter file was altered: %q, err=%v", string(orig), err)
	}

	// Verify .err sidecar exists.
	if _, err := os.Stat(dlRef.Path + ".err"); err != nil {
		t.Fatalf("expected .err sidecar at %s: %v", dlRef.Path+".err", err)
	}
}

func TestListFolderDeduplicationAndFilters(t *testing.T) {
	tr, _ := newTestTransport(t, false)
	ctx := context.Background()

	m1 := sampleMessage("msg-1", "alpha", "beta", "thr-1")
	m2 := sampleMessage("msg-2", "beta", "gamma", "thr-2")
	m2.Timestamp = m1.Timestamp.Add(time.Minute)

	ref1, err := tr.Send(ctx, m1)
	if err != nil {
		t.Fatalf("Send m1 failed: %v", err)
	}
	if _, err := tr.Ack(ctx, ref1); err != nil {
		t.Fatalf("Ack m1 failed: %v", err)
	}
	if _, err := tr.Send(ctx, m2); err != nil {
		t.Fatalf("Send m2 failed: %v", err)
	}

	// Duplicate folders in ListFilter must not duplicate entries.
	items, err := tr.List(ctx, ListFilter{
		Folders: []Folder{FolderInbox, FolderInbox, FolderProcessed, FolderProcessed},
	})
	if err != nil {
		t.Fatalf("List failed: %v", err)
	}
	if len(items) != 2 {
		t.Fatalf("expected 2 deduplicated items, got %d", len(items))
	}
	if items[0].Ref.ID != "msg-1" || items[1].Ref.ID != "msg-2" {
		t.Fatalf("unexpected chronological order: %s, %s", items[0].Ref.ID, items[1].Ref.ID)
	}

	filtered, err := tr.List(ctx, ListFilter{
		ThreadID: "thr-2",
		Agent:    "gamma",
		Status:   message.StatusPending,
	})
	if err != nil {
		t.Fatalf("List filtered failed: %v", err)
	}
	if len(filtered) != 1 || filtered[0].Ref.ID != "msg-2" {
		t.Fatalf("unexpected filtered result: %+v", filtered)
	}
}

func TestSymlinkRejectedInInboxAndList(t *testing.T) {
	tr, root := newTestTransport(t, false)
	ctx := context.Background()

	// Create an external secret file outside the bus.
	outsideDir := t.TempDir()
	secretPath := filepath.Join(outsideDir, "secret.md")
	secretContent := "SECRET_TOKEN_DO_NOT_LEAK"
	if err := os.WriteFile(secretPath, []byte(secretContent), 0o600); err != nil {
		t.Fatalf("WriteFile secret: %v", err)
	}

	// Place a symlink inside inbox/ pointing to the external file, plus a dangling symlink.
	inboxSym := filepath.Join(root, string(FolderInbox), "evil-link.md")
	if err := os.Symlink(secretPath, inboxSym); err != nil {
		t.Fatalf("Symlink inboxSym: %v", err)
	}
	danglingSym := filepath.Join(root, string(FolderInbox), "dangling.md")
	if err := os.Symlink(filepath.Join(outsideDir, "does-not-exist.md"), danglingSym); err != nil {
		t.Fatalf("Symlink danglingSym: %v", err)
	}

	// Place a valid message too to confirm normal polling still delivers it.
	if _, err := tr.Send(ctx, sampleMessage("msg-good", "alpha", "beta", "thr-1")); err != nil {
		t.Fatalf("Send good: %v", err)
	}

	// Direct Ack/DeadLetter/Drop on a symlink must reject with ErrSymlinkNotAllowed.
	procSym := filepath.Join(root, string(FolderInbox), "direct-sym.md")
	if err := os.Symlink(secretPath, procSym); err != nil {
		t.Fatalf("Symlink direct-sym: %v", err)
	}
	symRef := EnvelopeRef{
		ID:       "direct-sym",
		Filename: "direct-sym.md",
		Folder:   FolderInbox,
		Path:     procSym,
	}
	if _, err := tr.Ack(ctx, symRef); !errors.Is(err, ErrSymlinkNotAllowed) {
		t.Fatalf("Ack on symlink err = %v, want ErrSymlinkNotAllowed", err)
	}
	if _, err := tr.DeadLetter(ctx, symRef, DeadLetterRecord{Code: "X"}); !errors.Is(err, ErrSymlinkNotAllowed) {
		t.Fatalf("DeadLetter on symlink err = %v, want ErrSymlinkNotAllowed", err)
	}
	if err := tr.Drop(ctx, symRef); !errors.Is(err, ErrSymlinkNotAllowed) {
		t.Fatalf("Drop on symlink err = %v, want ErrSymlinkNotAllowed", err)
	}

	// Poll must quarantine all symlinks without following them and only return msg-good.
	envs, err := tr.Poll(ctx, "beta")
	if err != nil {
		t.Fatalf("Poll failed: %v", err)
	}
	if len(envs) != 1 || envs[0].Ref.ID != "msg-good" {
		t.Fatalf("expected only msg-good, got %+v", envs)
	}

	// Symlinks must no longer exist in inbox/.
	for _, name := range []string{"evil-link.md", "dangling.md", "direct-sym.md"} {
		if _, err := os.Lstat(filepath.Join(root, string(FolderInbox), name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %s removed from inbox/, err=%v", name, err)
		}
	}

	// Quarantined files in dead-letter/ must be regular files (not symlinks), have .err sidecars,
	// and must never contain the external secret content.
	deadEntries, err := os.ReadDir(filepath.Join(root, string(FolderDeadLetter)))
	if err != nil {
		t.Fatalf("ReadDir dead-letter: %v", err)
	}
	var mdCount, errCount int
	for _, entry := range deadEntries {
		p := filepath.Join(root, string(FolderDeadLetter), entry.Name())
		info, lErr := os.Lstat(p)
		if lErr != nil {
			t.Fatalf("Lstat %s: %v", entry.Name(), lErr)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			t.Fatalf("dead-letter entry %s must not be a symlink", entry.Name())
		}
		b, rErr := os.ReadFile(p)
		if rErr != nil {
			t.Fatalf("ReadFile %s: %v", entry.Name(), rErr)
		}
		if strings.Contains(string(b), secretContent) {
			t.Fatalf("external secret leaked into dead-letter/%s", entry.Name())
		}
		if strings.HasSuffix(entry.Name(), ".md") {
			mdCount++
		} else if strings.HasSuffix(entry.Name(), ".err") {
			errCount++
			if !strings.Contains(string(b), `"SYMLINK_REJECTED"`) {
				t.Fatalf("expected SYMLINK_REJECTED in %s, got %s", entry.Name(), string(b))
			}
		}
	}
	if mdCount != 3 || errCount != 3 {
		t.Fatalf("expected 3 quarantined .md and 3 .err files, got md=%d err=%d", mdCount, errCount)
	}

	// List must not follow a symlink placed in outbox/ either.
	outSym := filepath.Join(root, string(FolderOutbox), "out-sym.md")
	if err := os.Symlink(secretPath, outSym); err != nil {
		t.Fatalf("Symlink outbox: %v", err)
	}
	items, err := tr.List(ctx, ListFilter{Folders: []Folder{FolderOutbox}})
	if err != nil {
		t.Fatalf("List outbox failed: %v", err)
	}
	if len(items) != 1 || items[0].Message != nil || !strings.Contains(items[0].ParseError, "symlink") {
		t.Fatalf("expected ParseError for outbox symlink without following, got %+v", items)
	}
}

func TestGitCloneMissingSubdirectoriesAutoCreated(t *testing.T) {
	ctx := context.Background()

	t.Run("bus_json_only_like_git_clone", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "cloned-bus")
		if err := os.MkdirAll(filepath.Join(root, DirInternalState), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(root, DirInternalState, "bus.json"), []byte(`{"schema_version":1}`), 0o640); err != nil {
			t.Fatal(err)
		}

		tr, err := NewLocalTransport(LocalConfig{RootDir: root})
		if err != nil {
			t.Fatalf("NewLocalTransport failed: %v", err)
		}
		ref, err := tr.Send(ctx, sampleMessage("msg-git-1", "alpha", "beta", "thr-git"))
		if err != nil {
			t.Fatalf("Send failed on bus missing empty subdirs: %v", err)
		}
		if ref.Folder != FolderInbox {
			t.Fatalf("expected inbox ref, got %s", ref.Folder)
		}

		for _, dir := range []string{
			filepath.Join(root, DirTemp),
			filepath.Join(root, DirInternalState),
			filepath.Join(root, DirInternalState, "dedup"),
			filepath.Join(root, string(FolderInbox)),
			filepath.Join(root, string(FolderOutbox)),
			filepath.Join(root, string(FolderProcessed)),
			filepath.Join(root, string(FolderDeadLetter)),
		} {
			info, sErr := os.Stat(dir)
			if sErr != nil || !info.IsDir() {
				t.Fatalf("expected %s to be auto-created as directory, err=%v", dir, sErr)
			}
		}

		envs, err := tr.Poll(ctx, "beta")
		if err != nil || len(envs) != 1 || envs[0].Ref.ID != "msg-git-1" {
			t.Fatalf("Poll failed: envs=%d err=%v", len(envs), err)
		}
	})

	t.Run("partial_folder_without_bus_json", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "partial-bus")
		if err := os.MkdirAll(filepath.Join(root, string(FolderProcessed)), 0o750); err != nil {
			t.Fatal(err)
		}
		tr, err := NewLocalTransport(LocalConfig{RootDir: root})
		if err != nil {
			t.Fatalf("NewLocalTransport failed: %v", err)
		}
		if _, err := tr.Send(ctx, sampleMessage("msg-git-2", "alpha", "beta", "thr-git")); err != nil {
			t.Fatalf("Send failed with partial folder: %v", err)
		}
	})

	t.Run("empty_uninitialized_dir_still_rejected", func(t *testing.T) {
		root := t.TempDir()
		tr, err := NewLocalTransport(LocalConfig{RootDir: root})
		if err != nil {
			t.Fatalf("NewLocalTransport failed: %v", err)
		}
		if _, err := tr.Send(ctx, sampleMessage("msg-uninit", "alpha", "beta", "thr-1")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("Send err = %v, want ErrNotInitialized", err)
		}
	})
}
