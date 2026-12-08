package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/emilianoPiz/LetThemTalk/internal/guardrail"
	"github.com/emilianoPiz/LetThemTalk/internal/message"
	"github.com/emilianoPiz/LetThemTalk/internal/transport"
)

type capturedHookPayload struct {
	Input HookInput         `json:"input"`
	Env   map[string]string `json:"env"`
}

func TestHelperHookProcess(t *testing.T) {
	if os.Getenv("MDBUS_TEST_HOOK") != "1" {
		return
	}
	mode := os.Getenv("MDBUS_TEST_HOOK_MODE")
	if mode == "fail" {
		_, _ = os.Stderr.WriteString("simulated hook failure\n")
		os.Exit(1)
	}
	if mode == "sleep" {
		ms, _ := strconv.Atoi(os.Getenv("MDBUS_TEST_HOOK_SLEEP_MS"))
		if ms <= 0 {
			ms = 100
		}
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
	if mode == "fail-once" {
		countFile := os.Getenv("MDBUS_TEST_HOOK_COUNT_FILE")
		if countFile != "" {
			rawCount, _ := os.ReadFile(countFile)
			n, _ := strconv.Atoi(strings.TrimSpace(string(rawCount)))
			n++
			_ = os.WriteFile(countFile, []byte(strconv.Itoa(n)), 0o600)
			if n == 1 {
				_, _ = os.Stderr.WriteString("transient hook failure\n")
				os.Exit(1)
			}
		}
	}

	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		os.Exit(2)
	}
	var in HookInput
	if err := json.Unmarshal(raw, &in); err != nil {
		os.Exit(3)
	}

	envMap := map[string]string{
		"MDBUS_MSG_ID":      os.Getenv("MDBUS_MSG_ID"),
		"MDBUS_THREAD_ID":   os.Getenv("MDBUS_THREAD_ID"),
		"MDBUS_FROM_AGENT":  os.Getenv("MDBUS_FROM_AGENT"),
		"MDBUS_TO_AGENT":    os.Getenv("MDBUS_TO_AGENT"),
		"MDBUS_HOP_COUNT":   os.Getenv("MDBUS_HOP_COUNT"),
		"MDBUS_MAX_HOPS":    os.Getenv("MDBUS_MAX_HOPS"),
		"MDBUS_STATUS":      os.Getenv("MDBUS_STATUS"),
		"MDBUS_BODY_SHA256": os.Getenv("MDBUS_BODY_SHA256"),
	}

	outPath := os.Getenv("MDBUS_TEST_HOOK_OUT")
	if outPath != "" {
		b, _ := json.Marshal(capturedHookPayload{Input: in, Env: envMap})
		if wErr := os.WriteFile(outPath, b, 0o600); wErr != nil {
			os.Exit(4)
		}
	}
	os.Exit(0)
}

func TestDispatcherExitCodes(t *testing.T) {
	var stdout, stderr bytes.Buffer

	if code := Run(context.Background(), nil, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit 2 with no args, got %d", code)
	}

	stdout.Reset()
	stderr.Reset()
	if code := Run(context.Background(), []string{"--help"}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("expected exit 0 for --help, got %d", code)
	}

	stdout.Reset()
	stderr.Reset()
	if code := Run(context.Background(), []string{"unknown-cmd"}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit 2 for unknown subcommand, got %d", code)
	}
}

func TestInitIdempotentAndJSON(t *testing.T) {
	busDir := filepath.Join(t.TempDir(), "bus")
	var stdout, stderr bytes.Buffer

	code := Run(context.Background(), []string{"init", "--bus", busDir, "--json"}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("init failed (exit %d): %s", code, stderr.String())
	}

	var first BusState
	if err := json.Unmarshal(stdout.Bytes(), &first); err != nil {
		t.Fatalf("unmarshal init json: %v", err)
	}
	if first.SchemaVersion != 1 || first.CreatedAt.IsZero() {
		t.Fatalf("unexpected BusState: %+v", first)
	}

	dedupDir := filepath.Join(busDir, transport.DirInternalState, "dedup")
	if info, err := os.Stat(dedupDir); err != nil || !info.IsDir() {
		t.Fatalf("expected %s to exist as directory, err=%v", dedupDir, err)
	}

	time.Sleep(10 * time.Millisecond)
	stdout.Reset()
	stderr.Reset()

	code = Run(context.Background(), []string{"init", "--bus", busDir, "--json"}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("second init failed (exit %d): %s", code, stderr.String())
	}

	var second BusState
	if err := json.Unmarshal(stdout.Bytes(), &second); err != nil {
		t.Fatalf("unmarshal second init json: %v", err)
	}
	if !second.CreatedAt.Equal(first.CreatedAt) {
		t.Fatalf("expected idempotent CreatedAt %v, got %v", first.CreatedAt, second.CreatedAt)
	}

	stdout.Reset()
	stderr.Reset()
	if code := Run(context.Background(), []string{"init", "--bad-flag"}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit 2 for bad flag, got %d", code)
	}
}

func TestSendValidationAndPrecheck(t *testing.T) {
	uninitDir := filepath.Join(t.TempDir(), "uninitialized")
	var stdout, stderr bytes.Buffer

	// Pre-check must fail with exit 1 and NOT create .state/dedup/
	code := Run(context.Background(), []string{
		"send", "--bus", uninitDir, "--from", "alice", "--to", "bob", "--body", "hi",
	}, nil, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("expected exit 1 on uninitialized bus, got %d (stderr=%s)", code, stderr.String())
	}
	if _, err := os.Stat(filepath.Join(uninitDir, transport.DirInternalState, "dedup")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected .state/dedup not to be created on uninitialized bus, err=%v", err)
	}

	busDir := filepath.Join(t.TempDir(), "bus")
	if c := Run(context.Background(), []string{"init", "--bus", busDir}, nil, &stdout, &stderr); c != 0 {
		t.Fatalf("init failed: %s", stderr.String())
	}

	// Missing required flags -> exit 2
	stdout.Reset()
	stderr.Reset()
	if c := Run(context.Background(), []string{"send", "--bus", busDir, "--from", "alice"}, nil, &stdout, &stderr); c != 2 {
		t.Fatalf("expected exit 2 for missing --to, got %d", c)
	}

	// Conflicting --body and --body-file -> exit 2
	stdout.Reset()
	stderr.Reset()
	if c := Run(context.Background(), []string{
		"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--body", "a", "--body-file", "-",
	}, strings.NewReader("b"), &stdout, &stderr); c != 2 {
		t.Fatalf("expected exit 2 for --body + --body-file conflict, got %d", c)
	}

	// hop_count >= max_hops -> exit 1 (LoopGuard)
	stdout.Reset()
	stderr.Reset()
	if c := Run(context.Background(), []string{
		"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--hop-count", "5", "--max-hops", "5", "--body", "loop",
	}, nil, &stdout, &stderr); c != 1 {
		t.Fatalf("expected exit 1 for hop_count >= max_hops, got %d", c)
	}

	// Valid send via --body-file - and --forward + --json
	stdout.Reset()
	stderr.Reset()
	code = Run(context.Background(), []string{
		"send", "--bus", busDir,
		"--from", "alice", "--to", "bob",
		"--id", "msg-forward-1", "--thread", "thr-1",
		"--hop-count", "0", "--max-hops", "3", "--forward",
		"--body-file", "-", "--json",
	}, strings.NewReader("hello from stdin\n"), &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0 for send --forward, got %d: %s", code, stderr.String())
	}

	var res sendResult
	if err := json.Unmarshal(stdout.Bytes(), &res); err != nil {
		t.Fatalf("unmarshal send json: %v", err)
	}
	if res.Message.HopCount != 1 || res.Message.Body != "hello from stdin\n" {
		t.Fatalf("unexpected sent message: %+v", res.Message)
	}
}

func TestWatchEndToEnd(t *testing.T) {
	busDir := filepath.Join(t.TempDir(), "bus")
	var stdout, stderr bytes.Buffer

	if code := Run(context.Background(), []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("init failed: %s", stderr.String())
	}

	// Send valid message containing shell metacharacters in body
	stdout.Reset()
	stderr.Reset()
	shellBody := "hello; rm -rf / && $(whoami)\n"
	if code := Run(context.Background(), []string{
		"send", "--bus", busDir,
		"--from", "alice", "--to", "bob",
		"--id", "msg-valid-1", "--thread", "thr-valid",
		"--body", shellBody,
	}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("send valid failed: %s", stderr.String())
	}

	// Write a malformed message directly to inbox/
	malformedPath := filepath.Join(busDir, string(transport.FolderInbox), "bad-msg.md")
	if err := os.WriteFile(malformedPath, []byte("not valid frontmatter\n"), 0o640); err != nil {
		t.Fatalf("write malformed: %v", err)
	}

	// Write a loop-exceeded message directly to inbox/
	loopMsg := message.Message{
		ID:        "msg-loop-1",
		Timestamp: time.Now().UTC(),
		FromAgent: "alice",
		ToAgent:   "bob",
		ThreadID:  "thr-loop",
		HopCount:  3,
		MaxHops:   3,
		Status:    message.StatusPending,
		Body:      "looping",
	}
	loopBytes, err := message.Marshal(loopMsg)
	if err != nil {
		t.Fatalf("marshal loop msg: %v", err)
	}
	if err := os.WriteFile(filepath.Join(busDir, string(transport.FolderInbox), "msg-loop-1.md"), loopBytes, 0o640); err != nil {
		t.Fatalf("write loop msg: %v", err)
	}

	outFile := filepath.Join(t.TempDir(), "hook-out.json")
	t.Setenv("MDBUS_TEST_HOOK", "1")
	t.Setenv("MDBUS_TEST_HOOK_MODE", "capture")
	t.Setenv("MDBUS_TEST_HOOK_OUT", outFile)

	stdout.Reset()
	stderr.Reset()
	code := Run(context.Background(), []string{
		"watch", "--bus", busDir,
		"--agent", "bob",
		"--hook", os.Args[0],
		"--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--once", "--json",
	}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("watch --once failed (exit %d): %s", code, stderr.String())
	}

	capturedRaw, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("read hook output: %v", err)
	}
	var captured capturedHookPayload
	if err := json.Unmarshal(capturedRaw, &captured); err != nil {
		t.Fatalf("unmarshal hook output: %v", err)
	}
	if captured.Input.Metadata.ID != "msg-valid-1" || captured.Env["MDBUS_MSG_ID"] != "msg-valid-1" {
		t.Fatalf("unexpected hook input/env: %+v", captured)
	}
	if !strings.Contains(captured.Input.IsolatedEnvelope, "<<<MDBUS_UNTRUSTED_PAYLOAD_"+captured.Input.BoundaryNonce+">>>") {
		t.Fatalf("missing boundary nonce in IsolatedEnvelope: %q", captured.Input.IsolatedEnvelope)
	}
	if !strings.Contains(captured.Input.IsolatedEnvelope, "$(whoami)") {
		t.Fatalf("expected shell metacharacters preserved in IsolatedEnvelope, got %q", captured.Input.IsolatedEnvelope)
	}

	// Verify processed/ and dead-letter/
	if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderProcessed), "msg-valid-1.md")); err != nil {
		t.Fatalf("expected msg-valid-1.md in processed/: %v", err)
	}
	if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderDeadLetter), "bad-msg.md.err")); err != nil {
		t.Fatalf("expected bad-msg.md.err in dead-letter/: %v", err)
	}
	if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderDeadLetter), "msg-loop-1.md.err")); err != nil {
		t.Fatalf("expected msg-loop-1.md.err in dead-letter/: %v", err)
	}

	// Inspect with repeated --folder and verify valid + malformed
	stdout.Reset()
	stderr.Reset()
	code = Run(context.Background(), []string{
		"inspect", "--bus", busDir,
		"--folder", "processed", "--folder", "processed", "--folder", "dead-letter",
		"--json",
	}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("inspect failed (exit %d): %s", code, stderr.String())
	}

	var report InspectReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("unmarshal inspect report: %v", err)
	}
	if len(report.Threads) != 2 || len(report.Malformed) != 1 {
		t.Fatalf("expected 2 threads and 1 malformed, got threads=%d malformed=%d", len(report.Threads), len(report.Malformed))
	}
}

func TestWatchHookErrorAndInFlightAndRace(t *testing.T) {
	t.Run("hook error retry vs dead-letter", func(t *testing.T) {
		busDir := filepath.Join(t.TempDir(), "bus")
		var stdout, stderr bytes.Buffer
		if code := Run(context.Background(), []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("init failed: %s", stderr.String())
		}
		if code := Run(context.Background(), []string{
			"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--id", "msg-retry-1", "--body", "retry me",
		}, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("send failed: %s", stderr.String())
		}

		t.Setenv("MDBUS_TEST_HOOK", "1")
		t.Setenv("MDBUS_TEST_HOOK_MODE", "fail")

		// --dead-letter-on-hook-error=false -> releases claim, stays in inbox/
		stdout.Reset()
		stderr.Reset()
		code := Run(context.Background(), []string{
			"watch", "--bus", busDir, "--agent", "bob",
			"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
			"--once",
		}, nil, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("watch failed: %s", stderr.String())
		}
		if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderInbox), "msg-retry-1.md")); err != nil {
			t.Fatalf("expected msg-retry-1.md to remain in inbox/ for retry: %v", err)
		}

		// --dead-letter-on-hook-error=true -> moves to dead-letter/
		stdout.Reset()
		stderr.Reset()
		code = Run(context.Background(), []string{
			"watch", "--bus", busDir, "--agent", "bob",
			"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
			"--once", "--dead-letter-on-hook-error",
		}, nil, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("watch failed: %s", stderr.String())
		}
		if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderDeadLetter), "msg-retry-1.md")); err != nil {
			t.Fatalf("expected msg-retry-1.md in dead-letter/: %v", err)
		}
	})

	t.Run("in-flight message left untouched", func(t *testing.T) {
		busDir := filepath.Join(t.TempDir(), "bus")
		var stdout, stderr bytes.Buffer
		if code := Run(context.Background(), []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("init failed: %s", stderr.String())
		}
		if code := Run(context.Background(), []string{
			"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--id", "msg-inflight-1", "--body", "busy",
		}, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("send failed: %s", stderr.String())
		}

		dedup, err := guardrail.NewFileDedupStore(filepath.Join(busDir, transport.DirInternalState, "dedup"), 5*time.Minute, time.Now)
		if err != nil {
			t.Fatalf("new dedup: %v", err)
		}
		status, err := dedup.Claim(context.Background(), "msg-inflight-1")
		if err != nil || status != guardrail.ClaimAcquired {
			t.Fatalf("expected ClaimAcquired, got %v err=%v", status, err)
		}

		t.Setenv("MDBUS_TEST_HOOK", "1")
		t.Setenv("MDBUS_TEST_HOOK_MODE", "capture")

		code := Run(context.Background(), []string{
			"watch", "--bus", busDir, "--agent", "bob",
			"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
			"--once", "--json",
		}, nil, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("watch failed: %s", stderr.String())
		}
		if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderInbox), "msg-inflight-1.md")); err != nil {
			t.Fatalf("expected in-flight message to remain in inbox/: %v", err)
		}
	})

	t.Run("benign ErrNotFound race releases claim", func(t *testing.T) {
		var stdout, stderr bytes.Buffer
		fakeTr := &raceTransport{
			env: transport.InboundEnvelope{
				Ref: transport.EnvelopeRef{
					ID:       "msg-race-1",
					Filename: "msg-race-1.md",
					Folder:   transport.FolderInbox,
					Path:     "inbox/msg-race-1.md",
				},
				RawBytes: func() []byte {
					b, _ := message.Marshal(message.Message{
						ID:        "msg-race-1",
						Timestamp: time.Now().UTC(),
						FromAgent: "alice",
						ToAgent:   "bob",
						ThreadID:  "thr-race",
						HopCount:  0,
						MaxHops:   5,
						Status:    message.StatusPending,
						Body:      "hello",
					})
					return b
				}(),
			},
		}
		fakeDedup := newMemoryDedup()

		app := NewApp(nil, &stdout, &stderr)
		app.newTransport = func(string) (transport.Transport, error) { return fakeTr, nil }
		app.newDedup = func(string, time.Duration) (guardrail.DedupStore, error) { return fakeDedup, nil }

		t.Setenv("MDBUS_TEST_HOOK", "1")
		t.Setenv("MDBUS_TEST_HOOK_MODE", "capture")

		code := app.Execute(context.Background(), []string{
			"watch", "--bus", t.TempDir(), "--agent", "bob",
			"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
			"--once",
		})
		if code != 0 {
			t.Fatalf("expected exit 0 on benign ErrNotFound race, got %d: %s", code, stderr.String())
		}
		if fakeDedup.released["msg-race-1"] != 1 || fakeDedup.committed["msg-race-1"] != 0 {
			t.Fatalf("expected claim released and not committed, released=%v committed=%v",
				fakeDedup.released, fakeDedup.committed)
		}
	})
}

func TestWatchAndInspectFlagValidation(t *testing.T) {
	var stdout, stderr bytes.Buffer

	if code := Run(context.Background(), []string{"watch", "--agent", "bad/agent", "--hook", "echo"}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit 2 for invalid --agent, got %d", code)
	}
	if code := Run(context.Background(), []string{"watch", "--agent", "bob", "--hook", "echo", "--interval", "0s"}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit 2 for --interval <= 0, got %d", code)
	}
	if code := Run(context.Background(), []string{"watch", "--agent", "bob", "--hook", "echo", "--max-hook-retries", "0"}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit 2 for --max-hook-retries <= 0, got %d", code)
	}
	if code := Run(context.Background(), []string{"watch", "--agent", "bob", "--hook", "echo", "--retry-backoff", "-1s"}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit 2 for --retry-backoff < 0, got %d", code)
	}
	if code := Run(context.Background(), []string{"inspect", "--status", "bogus"}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit 2 for invalid --status, got %d", code)
	}
	if code := Run(context.Background(), []string{"inspect", "--folder", "unknown"}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit 2 for invalid --folder, got %d", code)
	}
}

func TestWatchLockTTLAlignmentAndLeaseRenewal(t *testing.T) {
	busDir := filepath.Join(t.TempDir(), "bus")
	var stdout, stderr bytes.Buffer
	if code := Run(context.Background(), []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("init failed: %s", stderr.String())
	}
	if code := Run(context.Background(), []string{
		"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--id", "msg-lease-1", "--body", "slow work",
	}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("send failed: %s", stderr.String())
	}

	var observedTTL time.Duration
	var storeRef *guardrail.FileDedupStore
	app := NewApp(nil, &stdout, &stderr)
	app.newDedup = func(dir string, lockTTL time.Duration) (guardrail.DedupStore, error) {
		observedTTL = lockTTL
		s, err := guardrail.NewFileDedupStore(filepath.Join(dir, transport.DirInternalState, "dedup"), lockTTL, time.Now)
		storeRef = s
		return s, err
	}

	outFile := filepath.Join(t.TempDir(), "lease-hook-out.json")
	t.Setenv("MDBUS_TEST_HOOK", "1")
	t.Setenv("MDBUS_TEST_HOOK_MODE", "sleep")
	t.Setenv("MDBUS_TEST_HOOK_SLEEP_MS", "60")
	t.Setenv("MDBUS_TEST_HOOK_OUT", outFile)

	stdout.Reset()
	stderr.Reset()
	code := app.Execute(context.Background(), []string{
		"watch", "--bus", busDir, "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--hook-timeout", "10m",
		"--once", "--json",
	})
	if code != 0 {
		t.Fatalf("watch failed (exit %d): %s", code, stderr.String())
	}

	wantTTL := 10*time.Minute + guardrail.HookLockTTLMargin
	if observedTTL != wantTTL {
		t.Fatalf("observed lockTTL = %v, want %v", observedTTL, wantTTL)
	}
	if storeRef == nil || storeRef.LockTTL() != wantTTL {
		t.Fatalf("store LockTTL mismatch: %v", storeRef)
	}
	if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderProcessed), "msg-lease-1.md")); err != nil {
		t.Fatalf("expected msg-lease-1.md in processed/: %v", err)
	}

	// Verify lease renewal helper keeps a short TTL lock alive during slow hook execution.
	shortStore, err := guardrail.NewFileDedupStore(t.TempDir(), 90*time.Millisecond, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	st, err := shortStore.Claim(context.Background(), "msg-renew-hook")
	if err != nil || st != guardrail.ClaimAcquired {
		t.Fatalf("Claim: (%v, %v)", st, err)
	}
	t.Setenv("MDBUS_TEST_HOOK_SLEEP_MS", "180")
	if err := executeHookWithLease(
		context.Background(),
		shortStore,
		90*time.Millisecond,
		"msg-renew-hook",
		os.Args[0],
		[]string{"-test.run=^TestHelperHookProcess$"},
		HookInput{
			Metadata: guardrail.TrustedMetadata{
				ID:        "msg-renew-hook",
				FromAgent: "alice",
				ToAgent:   "bob",
				ThreadID:  "thr-1",
				MaxHops:   3,
				Status:    message.StatusPending,
			},
		},
		2*time.Second,
	); err != nil {
		t.Fatalf("executeHookWithLease failed: %v", err)
	}
	// Release must succeed cleanly after renewal stops.
	if err := shortStore.Release(context.Background(), "msg-renew-hook"); err != nil {
		t.Fatalf("Release after executeHookWithLease: %v", err)
	}
}

func TestWatchBoundedRetriesAndTransientRecovery(t *testing.T) {
	t.Run("max_retries_across_once_runs", func(t *testing.T) {
		busDir := filepath.Join(t.TempDir(), "bus")
		var stdout, stderr bytes.Buffer
		if code := Run(context.Background(), []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("init failed: %s", stderr.String())
		}
		if code := Run(context.Background(), []string{
			"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--id", "msg-maxretry-once", "--body", "always fail",
		}, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("send failed: %s", stderr.String())
		}

		t.Setenv("MDBUS_TEST_HOOK", "1")
		t.Setenv("MDBUS_TEST_HOOK_MODE", "fail")

		// Attempt 1 -> hook_error_retry (remains in inbox)
		stdout.Reset()
		stderr.Reset()
		code := Run(context.Background(), []string{
			"watch", "--bus", busDir, "--agent", "bob",
			"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
			"--max-hook-retries", "2", "--retry-backoff", "10ms",
			"--once", "--json",
		}, nil, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("watch attempt 1 failed (exit %d): %s", code, stderr.String())
		}
		var ev1 watchEvent
		if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &ev1); err != nil {
			t.Fatalf("unmarshal attempt 1 event (%q): %v", stdout.String(), err)
		}
		if ev1.Event != "hook_error_retry" || ev1.Attempt != 1 || ev1.MaxRetries != 2 {
			t.Fatalf("unexpected attempt 1 event: %+v", ev1)
		}
		if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderInbox), "msg-maxretry-once.md")); err != nil {
			t.Fatalf("expected message in inbox after attempt 1: %v", err)
		}

		// Attempt 2 -> hits max-hook-retries=2 -> dead-lettered with HOOK_MAX_RETRIES_EXCEEDED
		stdout.Reset()
		stderr.Reset()
		code = Run(context.Background(), []string{
			"watch", "--bus", busDir, "--agent", "bob",
			"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
			"--max-hook-retries", "2", "--retry-backoff", "10ms",
			"--once", "--json",
		}, nil, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("watch attempt 2 failed (exit %d): %s", code, stderr.String())
		}
		var ev2 watchEvent
		if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &ev2); err != nil {
			t.Fatalf("unmarshal attempt 2 event (%q): %v", stdout.String(), err)
		}
		if ev2.Event != "dead_letter" || ev2.Code != "HOOK_MAX_RETRIES_EXCEEDED" || ev2.Attempt != 2 || ev2.MaxRetries != 2 {
			t.Fatalf("unexpected attempt 2 event: %+v", ev2)
		}
		errSidecar := filepath.Join(busDir, string(transport.FolderDeadLetter), "msg-maxretry-once.md.err")
		errBytes, err := os.ReadFile(errSidecar)
		if err != nil {
			t.Fatalf("expected .err sidecar at %s: %v", errSidecar, err)
		}
		if !strings.Contains(string(errBytes), `"HOOK_MAX_RETRIES_EXCEEDED"`) {
			t.Fatalf("unexpected dead-letter sidecar: %s", string(errBytes))
		}
	})

	t.Run("continuous_watch_backoff_and_max_retries", func(t *testing.T) {
		busDir := filepath.Join(t.TempDir(), "bus")
		var initOut, initErr bytes.Buffer
		if code := Run(context.Background(), []string{"init", "--bus", busDir}, nil, &initOut, &initErr); code != 0 {
			t.Fatalf("init failed: %s", initErr.String())
		}
		if code := Run(context.Background(), []string{
			"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--id", "msg-maxretry-cont", "--body", "always fail",
		}, nil, &initOut, &initErr); code != 0 {
			t.Fatalf("send failed: %s", initErr.String())
		}

		t.Setenv("MDBUS_TEST_HOOK", "1")
		t.Setenv("MDBUS_TEST_HOOK_MODE", "fail")

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var stdout, stderr bytes.Buffer
		done := make(chan int, 1)
		go func() {
			done <- Run(ctx, []string{
				"watch", "--bus", busDir, "--agent", "bob",
				"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
				"--interval", "15ms",
				"--retry-backoff", "20ms",
				"--max-hook-retries", "3",
				"--json",
			}, nil, &stdout, &stderr)
		}()

		errSidecar := filepath.Join(busDir, string(transport.FolderDeadLetter), "msg-maxretry-cont.md.err")
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(errSidecar); err == nil {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		cancel()
		code := <-done
		if code != 0 {
			t.Fatalf("watch exited %d: %s", code, stderr.String())
		}
		errBytes, err := os.ReadFile(errSidecar)
		if err != nil {
			t.Fatalf("expected %s to exist after retries: %v (stdout=%s)", errSidecar, err, stdout.String())
		}
		if !strings.Contains(string(errBytes), `"HOOK_MAX_RETRIES_EXCEEDED"`) {
			t.Fatalf("unexpected sidecar content: %s", string(errBytes))
		}
	})

	t.Run("transient_failure_recovers_on_retry", func(t *testing.T) {
		busDir := filepath.Join(t.TempDir(), "bus")
		var initOut, initErr bytes.Buffer
		if code := Run(context.Background(), []string{"init", "--bus", busDir}, nil, &initOut, &initErr); code != 0 {
			t.Fatalf("init failed: %s", initErr.String())
		}
		if code := Run(context.Background(), []string{
			"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--id", "msg-transient-1", "--body", "recover me",
		}, nil, &initOut, &initErr); code != 0 {
			t.Fatalf("send failed: %s", initErr.String())
		}

		countFile := filepath.Join(t.TempDir(), "hook-count.txt")
		t.Setenv("MDBUS_TEST_HOOK", "1")
		t.Setenv("MDBUS_TEST_HOOK_MODE", "fail-once")
		t.Setenv("MDBUS_TEST_HOOK_COUNT_FILE", countFile)

		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()

		var stdout, stderr bytes.Buffer
		done := make(chan int, 1)
		go func() {
			done <- Run(ctx, []string{
				"watch", "--bus", busDir, "--agent", "bob",
				"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
				"--interval", "15ms",
				"--retry-backoff", "20ms",
				"--max-hook-retries", "3",
				"--json",
			}, nil, &stdout, &stderr)
		}()

		processedPath := filepath.Join(busDir, string(transport.FolderProcessed), "msg-transient-1.md")
		deadline := time.Now().Add(5 * time.Second)
		for time.Now().Before(deadline) {
			if _, err := os.Stat(processedPath); err == nil {
				break
			}
			time.Sleep(15 * time.Millisecond)
		}
		cancel()
		code := <-done
		if code != 0 {
			t.Fatalf("watch exited %d: %s", code, stderr.String())
		}
		if _, err := os.Stat(processedPath); err != nil {
			t.Fatalf("expected %s to exist after recovery: %v (stdout=%s)", processedPath, err, stdout.String())
		}
		rawCount, err := os.ReadFile(countFile)
		if err != nil || strings.TrimSpace(string(rawCount)) != "2" {
			t.Fatalf("expected 2 hook invocations, got %q (err=%v)", string(rawCount), err)
		}
	})
}

type raceTransport struct {
	env transport.InboundEnvelope
}

func (r *raceTransport) Init(context.Context) error { return nil }
func (r *raceTransport) Send(context.Context, message.Message) (transport.EnvelopeRef, error) {
	return transport.EnvelopeRef{}, nil
}
func (r *raceTransport) Poll(context.Context, string) ([]transport.InboundEnvelope, error) {
	return []transport.InboundEnvelope{r.env}, nil
}
func (r *raceTransport) Ack(context.Context, transport.EnvelopeRef) (transport.EnvelopeRef, error) {
	return transport.EnvelopeRef{}, transport.ErrNotFound
}
func (r *raceTransport) DeadLetter(context.Context, transport.EnvelopeRef, transport.DeadLetterRecord) (transport.EnvelopeRef, error) {
	return transport.EnvelopeRef{}, transport.ErrNotFound
}
func (r *raceTransport) Drop(context.Context, transport.EnvelopeRef) error {
	return transport.ErrNotFound
}
func (r *raceTransport) List(context.Context, transport.ListFilter) ([]transport.StoredMessage, error) {
	return nil, nil
}

type memoryDedup struct {
	mu        sync.Mutex
	inFlight  map[string]bool
	seen      map[string]bool
	released  map[string]int
	committed map[string]int
}

func newMemoryDedup() *memoryDedup {
	return &memoryDedup{
		inFlight:  make(map[string]bool),
		seen:      make(map[string]bool),
		released:  make(map[string]int),
		committed: make(map[string]int),
	}
}

func (m *memoryDedup) Claim(_ context.Context, id string) (guardrail.ClaimStatus, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.seen[id] {
		return guardrail.ClaimAlreadySeen, nil
	}
	if m.inFlight[id] {
		return guardrail.ClaimInFlight, nil
	}
	m.inFlight[id] = true
	return guardrail.ClaimAcquired, nil
}

func (m *memoryDedup) Commit(_ context.Context, rec guardrail.DedupRecord) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.inFlight, rec.MessageID)
	m.seen[rec.MessageID] = true
	m.committed[rec.MessageID]++
	return nil
}

func (m *memoryDedup) Release(_ context.Context, id string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.inFlight, id)
	m.released[id]++
	return nil
}

func (m *memoryDedup) Has(_ context.Context, id string) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.seen[id], nil
}

func (m *memoryDedup) Seed(context.Context, ...string) (int, error) {
	return 0, nil
}
