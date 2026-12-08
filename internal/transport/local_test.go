package transport

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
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
		if err := ValidateBusDir(root); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("ValidateBusDir err = %v, want ErrNotInitialized", err)
		}
		tr, err := NewLocalTransport(LocalConfig{RootDir: root})
		if err != nil {
			t.Fatalf("NewLocalTransport failed: %v", err)
		}
		if _, err := tr.Send(ctx, sampleMessage("msg-git-2", "alpha", "beta", "thr-git")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("Send err = %v, want ErrNotInitialized", err)
		}
		for _, dir := range []string{
			filepath.Join(root, DirTemp),
			filepath.Join(root, DirInternalState),
			filepath.Join(root, string(FolderInbox)),
			filepath.Join(root, string(FolderOutbox)),
			filepath.Join(root, string(FolderDeadLetter)),
		} {
			if _, sErr := os.Lstat(dir); !errors.Is(sErr, os.ErrNotExist) {
				t.Fatalf("expected %s NOT to be created, Lstat err=%v", dir, sErr)
			}
		}
	})

	t.Run("only_inbox_without_bus_json_rejected", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "only-inbox")
		if err := os.MkdirAll(filepath.Join(root, string(FolderInbox)), 0o750); err != nil {
			t.Fatal(err)
		}
		if err := ValidateBusDir(root); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("ValidateBusDir err = %v, want ErrNotInitialized", err)
		}
		tr, err := NewLocalTransport(LocalConfig{RootDir: root})
		if err != nil {
			t.Fatalf("NewLocalTransport failed: %v", err)
		}
		if _, err := tr.Send(ctx, sampleMessage("msg-git-inbox-only", "alpha", "beta", "thr-git")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("Send err = %v, want ErrNotInitialized", err)
		}
		if _, err := tr.Poll(ctx, "beta"); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("Poll err = %v, want ErrNotInitialized", err)
		}
		for _, dir := range []string{
			filepath.Join(root, DirTemp),
			filepath.Join(root, DirInternalState),
			filepath.Join(root, string(FolderOutbox)),
			filepath.Join(root, string(FolderProcessed)),
			filepath.Join(root, string(FolderDeadLetter)),
		} {
			if _, sErr := os.Lstat(dir); !errors.Is(sErr, os.ErrNotExist) {
				t.Fatalf("expected %s NOT to be created, Lstat err=%v", dir, sErr)
			}
		}
	})

	t.Run("all_required_dirs_without_bus_json_valid", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "all-dirs-no-bus-json")
		for _, rel := range requiredBusSubdirs {
			if err := os.MkdirAll(filepath.Join(root, rel), 0o750); err != nil {
				t.Fatal(err)
			}
		}
		if err := ValidateBusDir(root); err != nil {
			t.Fatalf("ValidateBusDir failed: %v", err)
		}
		tr, err := NewLocalTransport(LocalConfig{RootDir: root})
		if err != nil {
			t.Fatalf("NewLocalTransport failed: %v", err)
		}
		if _, err := tr.Send(ctx, sampleMessage("msg-all-dirs", "alpha", "beta", "thr-git")); err != nil {
			t.Fatalf("Send failed: %v", err)
		}
		envs, err := tr.Poll(ctx, "beta")
		if err != nil || len(envs) != 1 || envs[0].Ref.ID != "msg-all-dirs" {
			t.Fatalf("Poll failed: envs=%d err=%v", len(envs), err)
		}
	})

	t.Run("bus_json_symlink_without_all_dirs_rejected", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "symlink-bus-json")
		if err := os.MkdirAll(filepath.Join(root, DirInternalState), 0o750); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(t.TempDir(), "real-bus.json")
		if err := os.WriteFile(target, []byte(`{"schema_version":1}`), 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(root, DirInternalState, "bus.json")); err != nil {
			t.Fatal(err)
		}
		if err := ValidateBusDir(root); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("ValidateBusDir err = %v, want ErrNotInitialized", err)
		}
		tr, err := NewLocalTransport(LocalConfig{RootDir: root})
		if err != nil {
			t.Fatalf("NewLocalTransport failed: %v", err)
		}
		if _, err := tr.Send(ctx, sampleMessage("msg-sym-bus-json", "alpha", "beta", "thr-git")); !errors.Is(err, ErrNotInitialized) {
			t.Fatalf("Send err = %v, want ErrNotInitialized", err)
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

func TestSymlinkedBusRootAndSubdirsRejected(t *testing.T) {
	ctx := context.Background()

	t.Run("symlinked_bus_root", func(t *testing.T) {
		base := t.TempDir()
		realRoot := filepath.Join(base, "real-bus")
		if err := os.MkdirAll(realRoot, 0o750); err != nil {
			t.Fatal(err)
		}
		realTr, err := NewLocalTransport(LocalConfig{RootDir: realRoot})
		if err != nil {
			t.Fatal(err)
		}
		if err := realTr.Init(ctx); err != nil {
			t.Fatal(err)
		}
		ref, err := realTr.Send(ctx, sampleMessage("msg-root-sym", "alpha", "beta", "thr-1"))
		if err != nil {
			t.Fatal(err)
		}

		symRoot := filepath.Join(base, "sym-bus")
		if err := os.Symlink(realRoot, symRoot); err != nil {
			t.Fatal(err)
		}
		symTr, err := NewLocalTransport(LocalConfig{RootDir: symRoot})
		if err != nil {
			t.Fatal(err)
		}

		if err := symTr.Init(ctx); !errors.Is(err, ErrSymlinkNotAllowed) {
			t.Fatalf("Init(symlink root) err = %v, want ErrSymlinkNotAllowed", err)
		}
		if _, err := symTr.Send(ctx, sampleMessage("msg-root-sym-2", "alpha", "beta", "thr-1")); !errors.Is(err, ErrSymlinkNotAllowed) {
			t.Fatalf("Send(symlink root) err = %v, want ErrSymlinkNotAllowed", err)
		}
		if _, err := symTr.Poll(ctx, "beta"); !errors.Is(err, ErrSymlinkNotAllowed) {
			t.Fatalf("Poll(symlink root) err = %v, want ErrSymlinkNotAllowed", err)
		}
		if _, err := symTr.List(ctx, ListFilter{}); !errors.Is(err, ErrSymlinkNotAllowed) {
			t.Fatalf("List(symlink root) err = %v, want ErrSymlinkNotAllowed", err)
		}

		symRef := ref
		symRef.Path = filepath.Join(symRoot, string(FolderInbox), ref.Filename)
		if _, err := symTr.Ack(ctx, symRef); !errors.Is(err, ErrSymlinkNotAllowed) {
			t.Fatalf("Ack(symlink root) err = %v, want ErrSymlinkNotAllowed", err)
		}
		if _, err := symTr.DeadLetter(ctx, symRef, DeadLetterRecord{Code: "X"}); !errors.Is(err, ErrSymlinkNotAllowed) {
			t.Fatalf("DeadLetter(symlink root) err = %v, want ErrSymlinkNotAllowed", err)
		}
		if err := symTr.Drop(ctx, symRef); !errors.Is(err, ErrSymlinkNotAllowed) {
			t.Fatalf("Drop(symlink root) err = %v, want ErrSymlinkNotAllowed", err)
		}
	})

	subdirs := []string{
		string(FolderInbox),
		string(FolderOutbox),
		string(FolderProcessed),
		string(FolderDeadLetter),
		DirTemp,
		DirInternalState,
		filepath.Join(DirInternalState, "dedup"),
	}

	for _, rel := range subdirs {
		rel := rel
		t.Run("symlinked_subdir_"+strings.ReplaceAll(rel, string(filepath.Separator), "_"), func(t *testing.T) {
			// 1. Pre-Init symlink rejection.
			preRoot := filepath.Join(t.TempDir(), "pre-init-bus")
			targetDir := filepath.Join(t.TempDir(), "outside-dir")
			if err := os.MkdirAll(targetDir, 0o750); err != nil {
				t.Fatal(err)
			}
			subPath := filepath.Join(preRoot, rel)
			if err := os.MkdirAll(filepath.Dir(subPath), 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(targetDir, subPath); err != nil {
				t.Fatal(err)
			}
			preTr, err := NewLocalTransport(LocalConfig{RootDir: preRoot})
			if err != nil {
				t.Fatal(err)
			}
			if err := preTr.Init(ctx); !errors.Is(err, ErrSymlinkNotAllowed) {
				t.Fatalf("Init with symlinked %s err = %v, want ErrSymlinkNotAllowed", rel, err)
			}

			// 2. Post-Init symlink rejection across Send, Poll, List, Ack, DeadLetter, Drop, and re-Init.
			tr, root := newTestTransport(t, false)
			ref, err := tr.Send(ctx, sampleMessage("msg-sub-sym", "alpha", "beta", "thr-1"))
			if err != nil {
				t.Fatal(err)
			}

			victim := filepath.Join(root, rel)
			moved := filepath.Join(t.TempDir(), "moved-subdir")
			if err := os.Rename(victim, moved); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(moved, victim); err != nil {
				t.Fatal(err)
			}

			if err := tr.Init(ctx); !errors.Is(err, ErrSymlinkNotAllowed) {
				t.Fatalf("Init(%s symlink) err = %v, want ErrSymlinkNotAllowed", rel, err)
			}
			if _, err := tr.Send(ctx, sampleMessage("msg-sub-sym-2", "alpha", "beta", "thr-1")); !errors.Is(err, ErrSymlinkNotAllowed) {
				t.Fatalf("Send(%s symlink) err = %v, want ErrSymlinkNotAllowed", rel, err)
			}
			if _, err := tr.Poll(ctx, "beta"); !errors.Is(err, ErrSymlinkNotAllowed) {
				t.Fatalf("Poll(%s symlink) err = %v, want ErrSymlinkNotAllowed", rel, err)
			}
			if _, err := tr.List(ctx, ListFilter{}); !errors.Is(err, ErrSymlinkNotAllowed) {
				t.Fatalf("List(%s symlink) err = %v, want ErrSymlinkNotAllowed", rel, err)
			}
			if _, err := tr.Ack(ctx, ref); !errors.Is(err, ErrSymlinkNotAllowed) {
				t.Fatalf("Ack(%s symlink) err = %v, want ErrSymlinkNotAllowed", rel, err)
			}
			if _, err := tr.DeadLetter(ctx, ref, DeadLetterRecord{Code: "X"}); !errors.Is(err, ErrSymlinkNotAllowed) {
				t.Fatalf("DeadLetter(%s symlink) err = %v, want ErrSymlinkNotAllowed", rel, err)
			}
			if err := tr.Drop(ctx, ref); !errors.Is(err, ErrSymlinkNotAllowed) {
				t.Fatalf("Drop(%s symlink) err = %v, want ErrSymlinkNotAllowed", rel, err)
			}
		})
	}
}

func TestSymlinkedAncestorAboveRootDirSucceeds(t *testing.T) {
	ctx := context.Background()
	base := t.TempDir()
	realParent := filepath.Join(base, "real-parent")
	if err := os.MkdirAll(realParent, 0o750); err != nil {
		t.Fatal(err)
	}
	symlinkParent := filepath.Join(base, "link-parent")
	if err := os.Symlink(realParent, symlinkParent); err != nil {
		t.Fatal(err)
	}

	root := filepath.Join(symlinkParent, "bus")
	tr, err := NewLocalTransport(LocalConfig{RootDir: root})
	if err != nil {
		t.Fatalf("NewLocalTransport failed: %v", err)
	}
	if err := tr.Init(ctx); err != nil {
		t.Fatalf("Init under symlinked ancestor failed: %v", err)
	}

	ref1, err := tr.Send(ctx, sampleMessage("msg-anc-1", "alpha", "beta", "thr-1"))
	if err != nil {
		t.Fatalf("Send 1 under symlinked ancestor failed: %v", err)
	}
	ref2, err := tr.Send(ctx, sampleMessage("msg-anc-2", "alpha", "beta", "thr-1"))
	if err != nil {
		t.Fatalf("Send 2 under symlinked ancestor failed: %v", err)
	}

	envs, err := tr.Poll(ctx, "beta")
	if err != nil || len(envs) != 2 {
		t.Fatalf("Poll under symlinked ancestor failed: len=%d err=%v", len(envs), err)
	}
	items, err := tr.List(ctx, ListFilter{})
	if err != nil || len(items) != 2 {
		t.Fatalf("List under symlinked ancestor failed: len=%d err=%v", len(items), err)
	}
	if _, err := tr.Ack(ctx, ref1); err != nil {
		t.Fatalf("Ack under symlinked ancestor failed: %v", err)
	}
	if _, err := tr.DeadLetter(ctx, ref2, DeadLetterRecord{Code: "TEST", Reason: "ancestor check", Agent: "beta"}); err != nil {
		t.Fatalf("DeadLetter under symlinked ancestor failed: %v", err)
	}
}

func TestDeadLetterRollbackAndSidecarConsistency(t *testing.T) {
	ctx := context.Background()

	t.Run("link_failure_restores_inbox_and_cleans_tmp", func(t *testing.T) {
		if os.Geteuid() == 0 {
			t.Skip("chmod 0o555 does not block root")
		}
		tr, root := newTestTransport(t, false)
		msg := sampleMessage("msg-dl-link-fail", "alpha", "beta", "thr-1")
		ref, err := tr.Send(ctx, msg)
		if err != nil {
			t.Fatalf("Send failed: %v", err)
		}
		origBytes, err := os.ReadFile(ref.Path)
		if err != nil {
			t.Fatalf("ReadFile inbox failed: %v", err)
		}

		deadDir := filepath.Join(root, string(FolderDeadLetter))
		if err := os.Chmod(deadDir, 0o555); err != nil {
			t.Fatalf("Chmod dead-letter failed: %v", err)
		}
		t.Cleanup(func() { _ = os.Chmod(deadDir, 0o750) })

		if _, err := tr.DeadLetter(ctx, ref, DeadLetterRecord{Code: "FAIL", Reason: "link fail", Agent: "beta"}); err == nil {
			t.Fatalf("expected DeadLetter to fail when dead-letter/ is read-only")
		}

		// Restore permissions for inspection.
		if err := os.Chmod(deadDir, 0o750); err != nil {
			t.Fatal(err)
		}

		// Message must be restored to inbox/ with original contents.
		restoredBytes, err := os.ReadFile(ref.Path)
		if err != nil {
			t.Fatalf("expected message restored to inbox/, ReadFile err=%v", err)
		}
		if string(restoredBytes) != string(origBytes) {
			t.Fatalf("restored inbox content mismatch")
		}

		// Nothing should remain stranded in .tmp/ or dead-letter/.
		tmpEntries, err := os.ReadDir(filepath.Join(root, DirTemp))
		if err != nil {
			t.Fatal(err)
		}
		if len(tmpEntries) != 0 {
			t.Fatalf("expected .tmp/ empty after rollback, got %d entries", len(tmpEntries))
		}
		deadEntries, err := os.ReadDir(deadDir)
		if err != nil {
			t.Fatal(err)
		}
		if len(deadEntries) != 0 {
			t.Fatalf("expected dead-letter/ empty after rollback, got %d entries", len(deadEntries))
		}
	})

	t.Run("sidecar_failure_rolls_back_link_and_restores_inbox", func(t *testing.T) {
		tr, root := newTestTransport(t, false)
		msg := sampleMessage("msg-dl-sidecar-fail", "alpha", "beta", "thr-1")
		ref, err := tr.Send(ctx, msg)
		if err != nil {
			t.Fatalf("Send failed: %v", err)
		}
		origBytes, err := os.ReadFile(ref.Path)
		if err != nil {
			t.Fatalf("ReadFile inbox failed: %v", err)
		}

		// Pre-create a directory at dead-letter/msg-dl-sidecar-fail.md.err so WriteFileAtomic
		// fails when renaming the sidecar after os.Link into dead-letter/ has succeeded.
		deadDir := filepath.Join(root, string(FolderDeadLetter))
		blockingErrDir := filepath.Join(deadDir, ref.Filename+".err")
		if err := os.Mkdir(blockingErrDir, 0o750); err != nil {
			t.Fatal(err)
		}

		if _, err := tr.DeadLetter(ctx, ref, DeadLetterRecord{Code: "FAIL", Reason: "sidecar fail", Agent: "beta"}); err == nil {
			t.Fatalf("expected DeadLetter to fail when .err sidecar target is a directory")
		}

		// Message must be restored to inbox/.
		restoredBytes, err := os.ReadFile(ref.Path)
		if err != nil {
			t.Fatalf("expected message restored to inbox/, ReadFile err=%v", err)
		}
		if string(restoredBytes) != string(origBytes) {
			t.Fatalf("restored inbox content mismatch")
		}

		// Linked dead-letter .md must have been rolled back (removed).
		if _, err := os.Lstat(filepath.Join(deadDir, ref.Filename)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected dead-letter .md rolled back, Lstat err=%v", err)
		}

		// Nothing stranded in .tmp/.
		tmpEntries, err := os.ReadDir(filepath.Join(root, DirTemp))
		if err != nil {
			t.Fatal(err)
		}
		if len(tmpEntries) != 0 {
			t.Fatalf("expected .tmp/ empty after sidecar rollback, got %d entries", len(tmpEntries))
		}
	})

	t.Run("sidecar_consistency_on_success", func(t *testing.T) {
		tr, root := newTestTransport(t, false)
		ref, err := tr.Send(ctx, sampleMessage("msg-dl-ok", "alpha", "beta", "thr-1"))
		if err != nil {
			t.Fatal(err)
		}
		dlRef, err := tr.DeadLetter(ctx, ref, DeadLetterRecord{
			Code:       "POLICY",
			Reason:     "policy violation",
			Agent:      "beta",
			OriginalID: "msg-dl-ok",
		})
		if err != nil {
			t.Fatalf("DeadLetter failed: %v", err)
		}

		// Source removed from inbox/, .tmp/ clean, both .md and .err present in dead-letter/.
		if _, err := os.Lstat(ref.Path); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected inbox source removed, err=%v", err)
		}
		tmpEntries, err := os.ReadDir(filepath.Join(root, DirTemp))
		if err != nil || len(tmpEntries) != 0 {
			t.Fatalf("expected .tmp/ empty, len=%d err=%v", len(tmpEntries), err)
		}
		items, err := tr.List(ctx, ListFilter{Folders: []Folder{FolderDeadLetter}})
		if err != nil || len(items) != 1 {
			t.Fatalf("List dead-letter failed: len=%d err=%v", len(items), err)
		}
		if items[0].DeadLetter == nil || items[0].DeadLetter.Code != "POLICY" || items[0].DeadLetter.SourceFile != ref.Filename || items[0].DeadLetter.RecordedAt.IsZero() {
			t.Fatalf("unexpected DeadLetter sidecar metadata: %+v", items[0].DeadLetter)
		}
		if items[0].Ref.Path != dlRef.Path {
			t.Fatalf("path mismatch: %s vs %s", items[0].Ref.Path, dlRef.Path)
		}
	})
}

func TestPollSkipsUnreadableFile(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("chmod 0o000 does not block reads on windows or as root")
	}
	ctx := context.Background()
	tr, root := newTestTransport(t, false)

	if _, err := tr.Send(ctx, sampleMessage("msg-readable", "alpha", "beta", "thr-poll")); err != nil {
		t.Fatalf("Send failed: %v", err)
	}

	unreadablePath := filepath.Join(root, string(FolderInbox), "msg-unreadable.md")
	if err := os.WriteFile(unreadablePath, []byte("secret"), 0o640); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}
	if err := os.Chmod(unreadablePath, 0o000); err != nil {
		t.Fatalf("Chmod failed: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(unreadablePath, 0o640) })

	envs, err := tr.Poll(ctx, "beta")
	if err != nil {
		t.Fatalf("Poll failed: %v", err)
	}
	if len(envs) != 1 || envs[0].Ref.ID != "msg-readable" {
		t.Fatalf("unexpected envelopes: %+v", envs)
	}
}
