package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"runtime"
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
	Input             HookInput         `json:"input"`
	Env               map[string]string `json:"env"`
	HasHMACKeyEnv     bool              `json:"has_hmac_key_env"`
	HasHMACKeyFileEnv bool              `json:"has_hmac_key_file_env"`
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
		if readyFile := os.Getenv("MDBUS_TEST_HOOK_READY_FILE"); readyFile != "" {
			if err := os.WriteFile(readyFile, []byte("ready\n"), 0o600); err != nil {
				os.Exit(5)
			}
		}
		ms, _ := strconv.Atoi(os.Getenv("MDBUS_TEST_HOOK_SLEEP_MS"))
		if ms <= 0 {
			ms = 100
		}
		time.Sleep(time.Duration(ms) * time.Millisecond)
	}
	if mode == "count" {
		countFile := os.Getenv("MDBUS_TEST_HOOK_COUNT_FILE")
		if countFile != "" {
			rawCount, _ := os.ReadFile(countFile)
			n, _ := strconv.Atoi(strings.TrimSpace(string(rawCount)))
			n++
			if err := os.WriteFile(countFile, []byte(strconv.Itoa(n)), 0o600); err != nil {
				os.Exit(6)
			}
		}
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
		"MDBUS_BUS_DIR":     os.Getenv("MDBUS_BUS_DIR"),
	}

	_, hasHMACKey := os.LookupEnv("MDBUS_HMAC_KEY")
	_, hasHMACKeyFile := os.LookupEnv("MDBUS_HMAC_KEY_FILE")

	outPath := os.Getenv("MDBUS_TEST_HOOK_OUT")
	if outPath != "" {
		b, _ := json.Marshal(capturedHookPayload{
			Input:             in,
			Env:               envMap,
			HasHMACKeyEnv:     hasHMACKey,
			HasHMACKeyFileEnv: hasHMACKeyFile,
		})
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

func TestWatchUninitializedBusFailsWithoutCreatingDedup(t *testing.T) {
	uninitDir := filepath.Join(t.TempDir(), "uninitialized-watch")
	var stdout, stderr bytes.Buffer

	code := Run(context.Background(), []string{
		"watch", "--bus", uninitDir,
		"--agent", "bob",
		"--hook", os.Args[0],
		"--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--once",
	}, nil, &stdout, &stderr)
	if code != 1 {
		t.Fatalf("expected exit 1 on uninitialized bus, got %d (stderr=%s)", code, stderr.String())
	}
	if _, err := os.Lstat(filepath.Join(uninitDir, transport.DirInternalState, "dedup")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected .state/dedup not to be created on uninitialized bus, err=%v", err)
	}
}

func TestCLISymlinkRejectionsInitSendWatch(t *testing.T) {
	ctx := context.Background()

	t.Run("init_rejects_symlinked_root_inbox_and_state", func(t *testing.T) {
		// Symlinked bus root
		base := t.TempDir()
		realRoot := filepath.Join(base, "real-bus")
		if err := os.MkdirAll(realRoot, 0o750); err != nil {
			t.Fatal(err)
		}
		symRoot := filepath.Join(base, "sym-bus")
		if err := os.Symlink(realRoot, symRoot); err != nil {
			t.Fatal(err)
		}
		var stdout, stderr bytes.Buffer
		if code := Run(ctx, []string{"init", "--bus", symRoot}, nil, &stdout, &stderr); code != 1 {
			t.Fatalf("init(symlink root) expected exit 1, got %d", code)
		}

		// Symlinked inbox and .state
		for _, sub := range []string{string(transport.FolderInbox), transport.DirInternalState} {
			busDir := filepath.Join(t.TempDir(), "bus-"+sub)
			outside := filepath.Join(t.TempDir(), "outside")
			if err := os.MkdirAll(busDir, 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(outside, 0o750); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(outside, filepath.Join(busDir, sub)); err != nil {
				t.Fatal(err)
			}
			stdout.Reset()
			stderr.Reset()
			if code := Run(ctx, []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 1 {
				t.Fatalf("init(symlink %s) expected exit 1, got %d (stderr=%s)", sub, code, stderr.String())
			}
		}
	})

	t.Run("send_and_watch_reject_symlinked_dirs", func(t *testing.T) {
		for _, sub := range []string{
			string(transport.FolderInbox),
			transport.DirInternalState,
			filepath.Join(transport.DirInternalState, "retries"),
		} {
			sub := sub
			t.Run("subdir_"+strings.ReplaceAll(sub, string(filepath.Separator), "_"), func(t *testing.T) {
				busDir := filepath.Join(t.TempDir(), "bus")
				var stdout, stderr bytes.Buffer
				if code := Run(ctx, []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
					t.Fatalf("init failed: %s", stderr.String())
				}
				// Ensure .state/retries exists before swapping if testing retries
				target := filepath.Join(busDir, sub)
				if err := os.MkdirAll(target, 0o750); err != nil {
					t.Fatal(err)
				}
				moved := filepath.Join(t.TempDir(), "moved")
				if err := os.Rename(target, moved); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(moved, target); err != nil {
					t.Fatal(err)
				}

				if sub != filepath.Join(transport.DirInternalState, "retries") {
					stdout.Reset()
					stderr.Reset()
					if code := Run(ctx, []string{
						"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--body", "hi",
					}, nil, &stdout, &stderr); code != 1 {
						t.Fatalf("send(symlink %s) expected exit 1, got %d (stderr=%s)", sub, code, stderr.String())
					}
				}

				stdout.Reset()
				stderr.Reset()
				if code := Run(ctx, []string{
					"watch", "--bus", busDir, "--agent", "bob",
					"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
					"--once",
				}, nil, &stdout, &stderr); code != 1 {
					t.Fatalf("watch(symlink %s) expected exit 1, got %d (stderr=%s)", sub, code, stderr.String())
				}
			})
		}
	})
}

type spyRenewDedup struct {
	guardrail.DedupStore
	renewFn func(ctx context.Context, id string) error
}

func (s *spyRenewDedup) Renew(ctx context.Context, id string) error {
	return s.renewFn(ctx, id)
}

func TestExecuteHookWithLease_SimulatedLeaseLossCancelsHook(t *testing.T) {
	dir := t.TempDir()
	var clockMu sync.Mutex
	curTime := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return curTime
	}
	advance := func(d time.Duration) {
		clockMu.Lock()
		curTime = curTime.Add(d)
		clockMu.Unlock()
	}

	ttl := 40 * time.Millisecond
	store1, err := guardrail.NewFileDedupStore(dir, ttl, clock)
	if err != nil {
		t.Fatal(err)
	}
	store2, err := guardrail.NewFileDedupStore(dir, ttl, clock)
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	msgID := "msg-lease-loss-1"
	st, err := store1.Claim(ctx, msgID)
	if err != nil || st != guardrail.ClaimAcquired {
		t.Fatalf("store1.Claim: (%v, %v)", st, err)
	}

	var renewCalls int
	var renewMu sync.Mutex
	reclaimed := make(chan struct{})
	var onceReclaim sync.Once

	spy := &spyRenewDedup{
		DedupStore: store1,
		renewFn: func(rCtx context.Context, id string) error {
			renewMu.Lock()
			renewCalls++
			callNum := renewCalls
			renewMu.Unlock()

			// On the 2nd renewal tick, simulate TTL expiry + another worker reclaiming the lock.
			if callNum == 2 {
				advance(ttl + 20*time.Millisecond)
				st2, claimErr := store2.Claim(rCtx, id)
				if claimErr != nil || st2 != guardrail.ClaimAcquired {
					t.Errorf("store2.Claim during simulated lease loss: (%v, %v)", st2, claimErr)
				}
				onceReclaim.Do(func() { close(reclaimed) })
			}
			return store1.Renew(rCtx, id)
		},
	}

	t.Setenv("MDBUS_TEST_HOOK", "1")
	t.Setenv("MDBUS_TEST_HOOK_MODE", "sleep")
	t.Setenv("MDBUS_TEST_HOOK_SLEEP_MS", "5000")

	start := time.Now()
	hookErr := executeHookWithLease(
		ctx,
		spy,
		ttl,
		msgID,
		os.Args[0],
		[]string{"-test.run=^TestHelperHookProcess$"},
		HookInput{
			Metadata: guardrail.TrustedMetadata{
				ID:        msgID,
				FromAgent: "alice",
				ToAgent:   "bob",
				ThreadID:  "thr-lease-loss",
				MaxHops:   5,
				Status:    message.StatusPending,
			},
		},
		10*time.Second,
	)
	elapsed := time.Since(start)

	if !errors.Is(hookErr, guardrail.ErrLockNotHeld) {
		t.Fatalf("expected ErrLockNotHeld from executeHookWithLease, got %v", hookErr)
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected hook to be cancelled quickly on lease loss, took %v", elapsed)
	}
	select {
	case <-reclaimed:
	default:
		t.Fatalf("expected store2 reclaim to have occurred")
	}

	// Releasing store1 after lease loss must leave store2's active lease intact.
	releaseClaim(store1, ctx, msgID)
	if err := store2.Renew(ctx, msgID); err != nil {
		t.Fatalf("store2.Renew failed after store1 release: %v", err)
	}
}

func TestHookRetryTrackerPruneAndMultiWatcherPersistence(t *testing.T) {
	busDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(busDir, transport.DirInternalState), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(busDir, transport.DirTemp), 0o750); err != nil {
		t.Fatal(err)
	}

	var stderrA, stderrB bytes.Buffer
	trackerA := newHookRetryTracker(busDir, &stderrA)
	trackerB := newHookRetryTracker(busDir, &stderrB)
	now := time.Now().UTC()

	// 1. Multi-watcher persistence: A records attempt 1, B sees it and increments to 2.
	a1 := trackerA.RecordFailure("msg-mw.md", "msg-mw", "err1", 10*time.Millisecond, now)
	if a1 != 1 {
		t.Fatalf("trackerA attempt = %d, want 1", a1)
	}
	a2 := trackerB.RecordFailure("msg-mw.md", "msg-mw", "err2", 10*time.Millisecond, now)
	if a2 != 2 {
		t.Fatalf("trackerB attempt = %d, want 2", a2)
	}

	// 2. B clears retry state on disk -> A must immediately see 0 (not stale cached 1).
	trackerB.Clear("msg-mw.md", "msg-mw")
	if got := trackerA.loadAttempts("msg-mw"); got != 0 {
		t.Fatalf("trackerA.loadAttempts after trackerB.Clear = %d, want 0", got)
	}

	// 3. Prune clears attempts, idByFile, and backoffUntil when message disappears from inbox/.
	trackerA.RecordFailure("msg-gone.md", "msg-gone", "err", time.Minute, now)
	trackerA.RecordFailure("msg-keep.md", "msg-keep", "err", time.Minute, now)
	trackerA.Prune([]transport.InboundEnvelope{
		{Ref: transport.EnvelopeRef{ID: "msg-keep", Filename: "msg-keep.md"}},
	})
	if _, ok := trackerA.attempts["msg-gone"]; ok {
		t.Fatalf("expected msg-gone pruned from attempts")
	}
	if _, ok := trackerA.backoffUntil["msg-gone.md"]; ok {
		t.Fatalf("expected msg-gone.md pruned from backoffUntil")
	}
	if trackerA.attempts["msg-keep"] != 1 {
		t.Fatalf("expected msg-keep attempts preserved, got %d", trackerA.attempts["msg-keep"])
	}

	// 4. Runtime symlink swap on .state/retries logs ErrSymlinkNotAllowed and skips writing.
	retriesDir := filepath.Join(busDir, transport.DirInternalState, "retries")
	outside := filepath.Join(t.TempDir(), "outside-retries")
	if err := os.MkdirAll(outside, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(retriesDir); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, retriesDir); err != nil {
		t.Fatal(err)
	}
	trackerA.RecordFailure("msg-sym.md", "msg-sym", "err", 10*time.Millisecond, now)
	if !strings.Contains(stderrA.String(), "symlink") {
		t.Fatalf("expected symlink error logged to stderr, got %q", stderrA.String())
	}
}

func TestCLI_HMACSendWatchAndKeySecrecy(t *testing.T) {
	ctx := context.Background()

	t.Run("end_to_end_signed_tampered_unsigned_and_env_stripping", func(t *testing.T) {
		busDir := filepath.Join(t.TempDir(), "bus")
		var stdout, stderr bytes.Buffer
		if code := Run(ctx, []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("init failed: %s", stderr.String())
		}

		keyFile := filepath.Join(t.TempDir(), "hmac.key")
		key := "top-secret-e2e-hmac-key"
		if err := os.WriteFile(keyFile, []byte(key+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		// Send valid signed message via --hmac-key-file.
		stdout.Reset()
		stderr.Reset()
		if code := Run(ctx, []string{
			"send", "--bus", busDir,
			"--from", "alice", "--to", "bob",
			"--id", "msg-signed-ok", "--thread", "thr-hmac",
			"--hmac-key-file", keyFile,
			"--body", "authenticated payload",
		}, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("send with --hmac-key-file failed (exit %d): %s", code, stderr.String())
		}

		// Place an unsigned message directly in inbox/.
		unsignedRaw, err := message.Marshal(message.Message{
			ID:        "msg-unsigned-bad",
			Timestamp: time.Now().UTC(),
			FromAgent: "alice",
			ToAgent:   "bob",
			ThreadID:  "thr-hmac",
			HopCount:  0,
			MaxHops:   5,
			Status:    message.StatusPending,
			Body:      "unsigned",
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(busDir, string(transport.FolderInbox), "msg-unsigned-bad.md"), unsignedRaw, 0o640); err != nil {
			t.Fatal(err)
		}

		// Place a tampered signed message directly in inbox/.
		signedForTamper, err := message.Sign(message.Message{
			ID:        "msg-tampered-bad",
			Timestamp: time.Now().UTC(),
			FromAgent: "alice",
			ToAgent:   "bob",
			ThreadID:  "thr-hmac",
			HopCount:  0,
			MaxHops:   5,
			Status:    message.StatusPending,
			Body:      "original",
		}, []byte(key))
		if err != nil {
			t.Fatal(err)
		}
		signedForTamper.Body = "tampered!"
		tamperedRaw, err := message.Marshal(signedForTamper)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(busDir, string(transport.FolderInbox), "msg-tampered-bad.md"), tamperedRaw, 0o640); err != nil {
			t.Fatal(err)
		}

		// Set BOTH MDBUS_HMAC_KEY and MDBUS_HMAC_KEY_FILE in process env and verify they are stripped from hook subprocess.
		t.Setenv("MDBUS_HMAC_KEY", key)
		t.Setenv("MDBUS_HMAC_KEY_FILE", keyFile)

		outFile := filepath.Join(t.TempDir(), "hmac-hook-out.json")
		t.Setenv("MDBUS_TEST_HOOK", "1")
		t.Setenv("MDBUS_TEST_HOOK_MODE", "capture")
		t.Setenv("MDBUS_TEST_HOOK_OUT", outFile)

		stdout.Reset()
		stderr.Reset()
		code := Run(ctx, []string{
			"watch", "--bus", busDir, "--agent", "bob",
			"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
			"--require-signature",
			"--once", "--json",
		}, nil, &stdout, &stderr)
		if code != 0 {
			t.Fatalf("watch --require-signature failed (exit %d): %s", code, stderr.String())
		}

		// Valid message processed and hook did NOT receive MDBUS_HMAC_KEY or MDBUS_HMAC_KEY_FILE.
		if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderProcessed), "msg-signed-ok.md")); err != nil {
			t.Fatalf("expected msg-signed-ok.md in processed/: %v", err)
		}
		capturedRaw, err := os.ReadFile(outFile)
		if err != nil {
			t.Fatalf("read hook output: %v", err)
		}
		var captured capturedHookPayload
		if err := json.Unmarshal(capturedRaw, &captured); err != nil {
			t.Fatalf("unmarshal hook output: %v", err)
		}
		if captured.HasHMACKeyEnv || captured.HasHMACKeyFileEnv {
			t.Fatalf("HMAC env vars leaked into hook subprocess: HasHMACKeyEnv=%v HasHMACKeyFileEnv=%v",
				captured.HasHMACKeyEnv, captured.HasHMACKeyFileEnv)
		}

		// Unsigned and tampered messages must both be dead-lettered with INVALID_SIGNATURE.
		for _, id := range []string{"msg-unsigned-bad", "msg-tampered-bad"} {
			sidecar := filepath.Join(busDir, string(transport.FolderDeadLetter), id+".md.err")
			b, rErr := os.ReadFile(sidecar)
			if rErr != nil {
				t.Fatalf("expected dead-letter sidecar %s: %v", sidecar, rErr)
			}
			if !strings.Contains(string(b), `"INVALID_SIGNATURE"`) {
				t.Fatalf("expected INVALID_SIGNATURE in %s, got %s", sidecar, string(b))
			}
		}
	})

	t.Run("hmac_config_and_io_exit_codes", func(t *testing.T) {
		busDir := filepath.Join(t.TempDir(), "bus")
		var stdout, stderr bytes.Buffer
		if code := Run(ctx, []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
			t.Fatalf("init failed: %s", stderr.String())
		}

		// Clear env vars so only explicit flags/subtest env apply.
		t.Setenv("MDBUS_HMAC_KEY", "")
		t.Setenv("MDBUS_HMAC_KEY_FILE", "")
		_ = os.Unsetenv("MDBUS_HMAC_KEY")
		_ = os.Unsetenv("MDBUS_HMAC_KEY_FILE")

		// --require-signature without key -> exit 2
		stdout.Reset()
		stderr.Reset()
		if code := Run(ctx, []string{
			"watch", "--bus", busDir, "--agent", "bob", "--hook", "echo", "--require-signature", "--once",
		}, nil, &stdout, &stderr); code != 2 {
			t.Fatalf("expected exit 2 for --require-signature without key, got %d", code)
		}

		// Explicit --hmac-key-file "" -> exit 2
		stdout.Reset()
		stderr.Reset()
		if code := Run(ctx, []string{
			"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--hmac-key-file", "", "--body", "hi",
		}, nil, &stdout, &stderr); code != 2 {
			t.Fatalf("expected exit 2 for empty --hmac-key-file, got %d", code)
		}

		// Missing --hmac-key-file -> exit 1 (I/O error)
		stdout.Reset()
		stderr.Reset()
		if code := Run(ctx, []string{
			"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--hmac-key-file", filepath.Join(t.TempDir(), "missing.key"), "--body", "hi",
		}, nil, &stdout, &stderr); code != 1 {
			t.Fatalf("expected exit 1 for missing --hmac-key-file, got %d", code)
		}

		// Empty key file (newlines only) -> exit 2
		emptyKeyFile := filepath.Join(t.TempDir(), "empty.key")
		if err := os.WriteFile(emptyKeyFile, []byte("\r\n\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		stdout.Reset()
		stderr.Reset()
		if code := Run(ctx, []string{
			"watch", "--bus", busDir, "--agent", "bob", "--hook", "echo", "--hmac-key-file", emptyKeyFile, "--once",
		}, nil, &stdout, &stderr); code != 2 {
			t.Fatalf("expected exit 2 for empty key file, got %d", code)
		}

		// Oversized key file (> 64 KiB) -> exit 2
		bigKeyFile := filepath.Join(t.TempDir(), "big.key")
		if err := os.WriteFile(bigKeyFile, bytes.Repeat([]byte("k"), maxHMACKeyBytes+1), 0o600); err != nil {
			t.Fatal(err)
		}
		stdout.Reset()
		stderr.Reset()
		if code := Run(ctx, []string{
			"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--hmac-key-file", bigKeyFile, "--body", "hi",
		}, nil, &stdout, &stderr); code != 2 {
			t.Fatalf("expected exit 2 for oversized key file, got %d", code)
		}

		// Explicit empty MDBUS_HMAC_KEY="" -> exit 2
		t.Setenv("MDBUS_HMAC_KEY", "")
		stdout.Reset()
		stderr.Reset()
		if code := Run(ctx, []string{
			"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--body", "hi",
		}, nil, &stdout, &stderr); code != 2 {
			t.Fatalf("expected exit 2 for empty MDBUS_HMAC_KEY, got %d", code)
		}
	})
}

func TestSendBoundedBodyFileAndStdinRejection(t *testing.T) {
	ctx := context.Background()
	busDir := filepath.Join(t.TempDir(), "bus")
	var stdout, stderr bytes.Buffer
	if code := Run(ctx, []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("init failed: %s", stderr.String())
	}

	maxBody := guardrail.DefaultConfig().MaxBodyBytes
	oversizedBody := strings.Repeat("a", maxBody+1)

	// 1. Oversized stdin via --body-file -
	stdout.Reset()
	stderr.Reset()
	if code := Run(ctx, []string{
		"send", "--bus", busDir,
		"--from", "alice", "--to", "bob", "--id", "msg-oversized-stdin",
		"--body-file", "-",
	}, strings.NewReader(oversizedBody), &stdout, &stderr); code != 1 {
		t.Fatalf("expected exit 1 for oversized stdin, got %d", code)
	}
	if _, err := os.Lstat(filepath.Join(busDir, string(transport.FolderInbox), "msg-oversized-stdin.md")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oversized stdin message should not be written to inbox/, err=%v", err)
	}

	// 2. Oversized file via --body-file <path>
	bodyPath := filepath.Join(t.TempDir(), "oversized.md")
	if err := os.WriteFile(bodyPath, []byte(oversizedBody), 0o600); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	if code := Run(ctx, []string{
		"send", "--bus", busDir,
		"--from", "alice", "--to", "bob", "--id", "msg-oversized-file",
		"--body-file", bodyPath,
	}, nil, &stdout, &stderr); code != 1 {
		t.Fatalf("expected exit 1 for oversized body file, got %d", code)
	}
	if _, err := os.Lstat(filepath.Join(busDir, string(transport.FolderInbox), "msg-oversized-file.md")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("oversized file message should not be written to inbox/, err=%v", err)
	}
}

func TestCLI_InvalidSignatureDoesNotPoisonDedupOrClearRetryState(t *testing.T) {
	ctx := context.Background()
	busDir := filepath.Join(t.TempDir(), "bus")
	var stdout, stderr bytes.Buffer
	if code := Run(ctx, []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("init failed: %s", stderr.String())
	}

	const id = "msg-no-poison"
	t.Setenv("MDBUS_HMAC_KEY", "probe-4c-secret-key")
	t.Setenv("MDBUS_HMAC_KEY_FILE", "")
	_ = os.Unsetenv("MDBUS_HMAC_KEY_FILE")

	// Pre-populate retry state for id to verify INVALID_SIGNATURE does not clear it.
	tracker := newHookRetryTracker(busDir, &stderr)
	if attempts := tracker.RecordFailure(id+".md", id, "prior transient error", 10*time.Millisecond, time.Now().UTC()); attempts != 1 {
		t.Fatalf("expected initial retry attempt 1, got %d", attempts)
	}

	// Place a forged/unsigned message with id in inbox/.
	forgedRaw, err := message.Marshal(message.Message{
		ID:        id,
		Timestamp: time.Now().UTC(),
		FromAgent: "alice",
		ToAgent:   "bob",
		ThreadID:  "thr-no-poison",
		HopCount:  0,
		MaxHops:   5,
		Status:    message.StatusPending,
		Body:      "forged unsigned payload",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(busDir, string(transport.FolderInbox), id+".md"), forgedRaw, 0o640); err != nil {
		t.Fatal(err)
	}

	outFile := filepath.Join(t.TempDir(), "no-poison-hook-out.json")
	t.Setenv("MDBUS_TEST_HOOK", "1")
	t.Setenv("MDBUS_TEST_HOOK_MODE", "capture")
	t.Setenv("MDBUS_TEST_HOOK_OUT", outFile)

	// 1st watch: forged message dead-lettered with INVALID_SIGNATURE.
	stdout.Reset()
	stderr.Reset()
	if code := Run(ctx, []string{
		"watch", "--bus", busDir, "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--require-signature", "--once", "--json",
	}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("first watch failed (exit %d): %s", code, stderr.String())
	}

	var ev1 watchEvent
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &ev1); err != nil {
		t.Fatalf("unmarshal first watch event (%q): %v", stdout.String(), err)
	}
	if ev1.Event != "dead_letter" || ev1.Code != "INVALID_SIGNATURE" || ev1.MessageID != id {
		t.Fatalf("expected INVALID_SIGNATURE dead_letter for %s, got %+v", id, ev1)
	}

	// Verify .seen is NOT created and retry state is NOT cleared.
	dedup, err := guardrail.NewFileDedupStore(filepath.Join(busDir, transport.DirInternalState, "dedup"), time.Minute, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	if has, err := dedup.Has(ctx, id); err != nil || has {
		t.Fatalf("expected .seen NOT poisoned for %s, has=%v err=%v", id, has, err)
	}
	if gotAttempts := newHookRetryTracker(busDir, &stderr).loadAttempts(id); gotAttempts != 1 {
		t.Fatalf("expected retry state preserved (1) after INVALID_SIGNATURE, got %d", gotAttempts)
	}

	// Now send the authentic signed message with the SAME id.
	stdout.Reset()
	stderr.Reset()
	if code := Run(ctx, []string{
		"send", "--bus", busDir,
		"--from", "alice", "--to", "bob",
		"--id", id, "--thread", "thr-no-poison",
		"--body", "authentic payload",
	}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("authentic send failed (exit %d): %s", code, stderr.String())
	}

	// 2nd watch: re-seeds from dead-letter/ and MUST process authentic message cleanly (NOT DUPLICATE_MESSAGE_ID).
	stdout.Reset()
	stderr.Reset()
	if code := Run(ctx, []string{
		"watch", "--bus", busDir, "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--require-signature", "--once", "--json",
	}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("second watch failed (exit %d): %s", code, stderr.String())
	}

	var ev2 watchEvent
	if err := json.Unmarshal(bytes.TrimSpace(stdout.Bytes()), &ev2); err != nil {
		t.Fatalf("unmarshal second watch event (%q): %v", stdout.String(), err)
	}
	if ev2.Event != "processed" || ev2.Code != "OK" || ev2.MessageID != id {
		t.Fatalf("expected authentic message %s to be processed, got %+v", id, ev2)
	}
	if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderProcessed), id+".md")); err != nil {
		t.Fatalf("expected %s.md in processed/: %v", id, err)
	}
}

type ackFailTransport struct {
	*transport.LocalTransport
	ackErr error
}

func (a *ackFailTransport) Ack(context.Context, transport.EnvelopeRef) (transport.EnvelopeRef, error) {
	return transport.EnvelopeRef{}, a.ackErr
}

func TestWatchBusValidityPreCheck(t *testing.T) {
	ctx := context.Background()
	var stdout, stderr bytes.Buffer

	// 1. --bus "" -> exit 2
	if code := Run(ctx, []string{
		"watch", "--bus", "", "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--once",
	}, nil, &stdout, &stderr); code != 2 {
		t.Fatalf("expected exit 2 for empty --bus, got %d (stderr=%s)", code, stderr.String())
	}

	// 2. Non-existent --bus -> exit 1, directory does NOT exist afterward
	nonExistent := filepath.Join(t.TempDir(), "does-not-exist")
	stdout.Reset()
	stderr.Reset()
	if code := Run(ctx, []string{
		"watch", "--bus", nonExistent, "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--once",
	}, nil, &stdout, &stderr); code != 1 {
		t.Fatalf("expected exit 1 for non-existent --bus, got %d (stderr=%s)", code, stderr.String())
	}
	if _, err := os.Lstat(nonExistent); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected non-existent --bus dir not to be created, err=%v", err)
	}

	// 3. Partial directory containing ONLY inbox/ -> exit 1, no other dirs created
	partialDir := filepath.Join(t.TempDir(), "partial-inbox-only")
	if err := os.MkdirAll(filepath.Join(partialDir, string(transport.FolderInbox)), 0o750); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	if code := Run(ctx, []string{
		"watch", "--bus", partialDir, "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--once",
	}, nil, &stdout, &stderr); code != 1 {
		t.Fatalf("expected exit 1 for partial bus with only inbox/, got %d (stderr=%s)", code, stderr.String())
	}
	for _, rel := range []string{
		transport.DirInternalState,
		filepath.Join(transport.DirInternalState, "dedup"),
		filepath.Join(transport.DirInternalState, "retries"),
		transport.DirTemp,
		string(transport.FolderOutbox),
		string(transport.FolderProcessed),
		string(transport.FolderDeadLetter),
	} {
		if _, err := os.Lstat(filepath.Join(partialDir, rel)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("expected %s not to be created on partial bus, err=%v", rel, err)
		}
	}

	// 4. Directory with ALL 7 required subdirs and NO bus.json -> exit 0 (--once)
	allDirsBus := filepath.Join(t.TempDir(), "all-dirs-no-busjson")
	for _, rel := range []string{
		transport.DirTemp,
		transport.DirInternalState,
		filepath.Join(transport.DirInternalState, "dedup"),
		string(transport.FolderInbox),
		string(transport.FolderOutbox),
		string(transport.FolderProcessed),
		string(transport.FolderDeadLetter),
	} {
		if err := os.MkdirAll(filepath.Join(allDirsBus, rel), 0o750); err != nil {
			t.Fatal(err)
		}
	}
	stdout.Reset()
	stderr.Reset()
	if code := Run(ctx, []string{
		"watch", "--bus", allDirsBus, "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--once",
	}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("expected exit 0 for bus with all 7 subdirs and no bus.json, got %d (stderr=%s)", code, stderr.String())
	}

	// 5. Directory with ONLY .state/bus.json (regular file) -> exit 0 (--once)
	busJSONOnly := filepath.Join(t.TempDir(), "busjson-only")
	if err := os.MkdirAll(filepath.Join(busJSONOnly, transport.DirInternalState), 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(busJSONOnly, transport.DirInternalState, "bus.json"), []byte(`{"schema_version":1}`), 0o640); err != nil {
		t.Fatal(err)
	}
	stdout.Reset()
	stderr.Reset()
	if code := Run(ctx, []string{
		"watch", "--bus", busJSONOnly, "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--once",
	}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("expected exit 0 for bus with only .state/bus.json, got %d (stderr=%s)", code, stderr.String())
	}
}

func TestWatchContextCancelDoesNotCountRetry(t *testing.T) {
	busDir := filepath.Join(t.TempDir(), "bus")
	var stdout, stderr bytes.Buffer
	if code := Run(context.Background(), []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("init failed: %s", stderr.String())
	}
	const msgID = "msg-cancel-no-retry"
	if code := Run(context.Background(), []string{
		"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--id", msgID, "--body", "cancel during hook",
	}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("send failed: %s", stderr.String())
	}

	readyFile := filepath.Join(t.TempDir(), "hook.ready")
	t.Setenv("MDBUS_TEST_HOOK", "1")
	t.Setenv("MDBUS_TEST_HOOK_MODE", "sleep")
	t.Setenv("MDBUS_TEST_HOOK_SLEEP_MS", "3000")
	t.Setenv("MDBUS_TEST_HOOK_READY_FILE", readyFile)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	stdout.Reset()
	stderr.Reset()
	done := make(chan int, 1)
	go func() {
		done <- Run(ctx, []string{
			"watch", "--bus", busDir, "--agent", "bob",
			"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
			"--max-hook-retries", "1",
			"--retry-backoff", "0s",
			"--hook-timeout", "5s",
			"--interval", "20ms",
			"--json",
		}, nil, &stdout, &stderr)
	}()

	deadline := time.Now().Add(5 * time.Second)
	ready := false
	for time.Now().Before(deadline) {
		if _, err := os.Stat(readyFile); err == nil {
			ready = true
			break
		}
		select {
		case code := <-done:
			t.Fatalf("watch exited early with code %d before hook became ready (stderr=%s)", code, stderr.String())
		default:
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !ready {
		t.Fatalf("timed out waiting for hook ready file %s", readyFile)
	}

	cancel()

	var code int
	select {
	case code = <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for watch to exit after context cancellation")
	}
	if code != 0 {
		t.Fatalf("expected watch exit 0 on context cancel, got %d (stderr=%s)", code, stderr.String())
	}

	if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderInbox), msgID+".md")); err != nil {
		t.Fatalf("expected %s.md to remain in inbox/: %v", msgID, err)
	}
	if _, err := os.Lstat(filepath.Join(busDir, string(transport.FolderDeadLetter), msgID+".md")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected %s.md NOT to be in dead-letter/, err=%v", msgID, err)
	}
	retriesDir := filepath.Join(busDir, transport.DirInternalState, "retries")
	if entries, err := os.ReadDir(retriesDir); err == nil && len(entries) != 0 {
		t.Fatalf("expected 0 retry state files in %s, got %d", retriesDir, len(entries))
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("unexpected error reading %s: %v", retriesDir, err)
	}
}

func TestWatchAckFailureCommitsDedupAndDoesNotRerunHook(t *testing.T) {
	ctx := context.Background()
	busDir := filepath.Join(t.TempDir(), "bus")
	var initOut, initErr bytes.Buffer
	if code := Run(ctx, []string{"init", "--bus", busDir}, nil, &initOut, &initErr); code != 0 {
		t.Fatalf("init failed: %s", initErr.String())
	}
	const msgID = "msg-ack-fail-1"
	if code := Run(ctx, []string{
		"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--id", msgID, "--body", "ack error payload",
	}, nil, &initOut, &initErr); code != 0 {
		t.Fatalf("send failed: %s", initErr.String())
	}

	countFile := filepath.Join(t.TempDir(), "hook-count.txt")
	t.Setenv("MDBUS_TEST_HOOK", "1")
	t.Setenv("MDBUS_TEST_HOOK_MODE", "count")
	t.Setenv("MDBUS_TEST_HOOK_COUNT_FILE", countFile)

	var stdout, stderr bytes.Buffer
	app := NewApp(nil, &stdout, &stderr)
	app.newTransport = func(dir string) (transport.Transport, error) {
		lt, err := transport.NewLocalTransport(transport.LocalConfig{RootDir: dir})
		if err != nil {
			return nil, err
		}
		return &ackFailTransport{
			LocalTransport: lt,
			ackErr:         errors.New("simulated ack disk error"),
		}, nil
	}

	// First run: hook runs once, Ack fails, dedup is committed, ack_error emitted.
	code := app.Execute(ctx, []string{
		"watch", "--bus", busDir, "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--once", "--json",
	})
	if code != 0 {
		t.Fatalf("first watch failed (exit %d): %s", code, stderr.String())
	}
	if !strings.Contains(stderr.String(), "simulated ack disk error") {
		t.Fatalf("expected stderr to contain simulated ack disk error, got %q", stderr.String())
	}
	out1 := stdout.String()
	if !strings.Contains(out1, `"event":"ack_error"`) || !strings.Contains(out1, `"code":"ACK_ERROR"`) {
		t.Fatalf("expected stdout JSON to contain ack_error and ACK_ERROR, got %q", out1)
	}

	dedup, err := guardrail.NewFileDedupStore(filepath.Join(busDir, transport.DirInternalState, "dedup"), time.Minute, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	has, err := dedup.Has(ctx, msgID)
	if err != nil || !has {
		t.Fatalf("expected dedup to mark %s as seen, has=%v err=%v", msgID, has, err)
	}

	// Second run: message is seen in dedup, so hook MUST NOT rerun.
	stdout.Reset()
	stderr.Reset()
	code = app.Execute(ctx, []string{
		"watch", "--bus", busDir, "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--once", "--json",
	})
	if code != 0 {
		t.Fatalf("second watch failed (exit %d): %s", code, stderr.String())
	}

	rawCount, err := os.ReadFile(countFile)
	if err != nil {
		t.Fatalf("read count file: %v", err)
	}
	if got := strings.TrimSpace(string(rawCount)); got != "1" {
		t.Fatalf("expected hook to run exactly once (count=1), got %q", got)
	}
}

func TestWatchSkipsUnreadableInboxFile(t *testing.T) {
	if runtime.GOOS == "windows" || os.Geteuid() == 0 {
		t.Skip("skipping unreadable file test on windows or when running as root")
	}
	ctx := context.Background()
	busDir := filepath.Join(t.TempDir(), "bus")
	var stdout, stderr bytes.Buffer
	if code := Run(ctx, []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("init failed: %s", stderr.String())
	}
	if code := Run(ctx, []string{
		"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--id", "msg-good", "--body", "good message",
	}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("send failed: %s", stderr.String())
	}

	badPath := filepath.Join(busDir, string(transport.FolderInbox), "msg-bad.md")
	if err := os.WriteFile(badPath, []byte("unreadable\n"), 0o640); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(badPath, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.Chmod(badPath, 0o640)
	})

	outFile := filepath.Join(t.TempDir(), "unreadable-hook-out.json")
	t.Setenv("MDBUS_TEST_HOOK", "1")
	t.Setenv("MDBUS_TEST_HOOK_MODE", "capture")
	t.Setenv("MDBUS_TEST_HOOK_OUT", outFile)

	stdout.Reset()
	stderr.Reset()
	code := Run(ctx, []string{
		"watch", "--bus", busDir, "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--once",
	}, nil, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("watch --once failed (exit %d): %s", code, stderr.String())
	}
	if _, err := os.Stat(filepath.Join(busDir, string(transport.FolderProcessed), "msg-good.md")); err != nil {
		t.Fatalf("expected msg-good.md in processed/: %v", err)
	}
	capturedRaw, err := os.ReadFile(outFile)
	if err != nil {
		t.Fatalf("read hook output: %v", err)
	}
	var captured capturedHookPayload
	if err := json.Unmarshal(capturedRaw, &captured); err != nil {
		t.Fatalf("unmarshal hook output: %v", err)
	}
	if captured.Input.Metadata.ID != "msg-good" {
		t.Fatalf("expected msg-good processed by hook, got %q", captured.Input.Metadata.ID)
	}
}

func TestWatchHookEnvIncludesBusDir(t *testing.T) {
	ctx := context.Background()
	busDir := filepath.Join(t.TempDir(), "bus")
	absBusDir, err := filepath.Abs(busDir)
	if err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	if code := Run(ctx, []string{"init", "--bus", busDir}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("init failed: %s", stderr.String())
	}
	if code := Run(ctx, []string{
		"send", "--bus", busDir, "--from", "alice", "--to", "bob", "--id", "msg-busdir-env", "--body", "check bus dir env",
	}, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("send failed: %s", stderr.String())
	}

	outFile := filepath.Join(t.TempDir(), "busdir-hook-out.json")
	t.Setenv("MDBUS_BUS_DIR", "/wrong/path")
	t.Setenv("MDBUS_TEST_HOOK", "1")
	t.Setenv("MDBUS_TEST_HOOK_MODE", "capture")
	t.Setenv("MDBUS_TEST_HOOK_OUT", outFile)

	stdout.Reset()
	stderr.Reset()
	code := Run(ctx, []string{
		"watch", "--bus", busDir, "--agent", "bob",
		"--hook", os.Args[0], "--hook-arg", "-test.run=^TestHelperHookProcess$",
		"--once",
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
	if captured.Env["MDBUS_BUS_DIR"] != absBusDir {
		t.Fatalf("expected MDBUS_BUS_DIR=%q, got %q", absBusDir, captured.Env["MDBUS_BUS_DIR"])
	}
	if captured.Env["MDBUS_BUS_DIR"] != captured.Input.BusDir {
		t.Fatalf("expected MDBUS_BUS_DIR (%q) == Input.BusDir (%q)", captured.Env["MDBUS_BUS_DIR"], captured.Input.BusDir)
	}
}
