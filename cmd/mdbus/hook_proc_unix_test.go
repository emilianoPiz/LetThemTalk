//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/emilianoPiz/LetThemTalk/internal/guardrail"
	"github.com/emilianoPiz/LetThemTalk/internal/message"
)

func TestExecuteHookKillsProcessGroupOnTimeout(t *testing.T) {
	tmpDir := t.TempDir()
	pidFile := filepath.Join(tmpDir, "grandchild.pid")
	scriptPath := filepath.Join(tmpDir, "spawn-sleep.sh")

	script := fmt.Sprintf("#!/bin/sh\nsleep 60 &\necho $! > '%s'\nwait\n", pidFile)
	if err := os.WriteFile(scriptPath, []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}

	input := HookInput{
		Metadata: guardrail.TrustedMetadata{
			ID:        "msg-pgid-timeout",
			FromAgent: "alice",
			ToAgent:   "bob",
			ThreadID:  "thr-pgid",
			MaxHops:   3,
			Status:    message.StatusPending,
		},
	}

	start := time.Now()
	err := executeHook(context.Background(), scriptPath, nil, input, 400*time.Millisecond)
	elapsed := time.Since(start)

	if err == nil {
		t.Fatalf("expected executeHook to fail on timeout")
	}
	if elapsed >= 5*time.Second {
		t.Fatalf("expected executeHook timeout to return promptly (< 5s), took %v", elapsed)
	}

	rawPID, readErr := os.ReadFile(pidFile)
	if readErr != nil {
		t.Fatalf("read grandchild pid file %s: %v", pidFile, readErr)
	}
	childPID, convErr := strconv.Atoi(strings.TrimSpace(string(rawPID)))
	if convErr != nil || childPID <= 0 {
		t.Fatalf("invalid grandchild PID %q: %v", string(rawPID), convErr)
	}

	deadline := time.Now().Add(500 * time.Millisecond)
	var killErr error
	for {
		killErr = syscall.Kill(childPID, 0)
		if errors.Is(killErr, syscall.ESRCH) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected grandchild PID %d to be terminated (ESRCH), got err=%v", childPID, killErr)
		}
		time.Sleep(10 * time.Millisecond)
	}
}
