package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"github.com/emilianoPiz/LetThemTalk/internal/guardrail"
	"github.com/emilianoPiz/LetThemTalk/internal/message"
	"github.com/emilianoPiz/LetThemTalk/internal/transport"
)

const (
	defaultMaxHookRetries = 3
	defaultRetryBackoff   = 5 * time.Second
	maxRetryBackoffCap    = 5 * time.Minute
	maxRenewalInterval    = time.Minute
	minRenewalInterval    = 10 * time.Millisecond
)

type HookInput struct {
	Metadata         guardrail.TrustedMetadata `json:"trusted_metadata"`
	BoundaryNonce    string                    `json:"boundary_nonce"`
	IsolatedEnvelope string                    `json:"isolated_envelope"`
	BodySHA256       string                    `json:"body_sha256"`
	BusDir           string                    `json:"bus_dir"`
	SourceFile       string                    `json:"source_file"`
}

type watchEvent struct {
	Event      string `json:"event"`
	MessageID  string `json:"message_id,omitempty"`
	ThreadID   string `json:"thread_id,omitempty"`
	SourceFile string `json:"source_file,omitempty"`
	Code       string `json:"code,omitempty"`
	Reason     string `json:"reason,omitempty"`
	Attempt    int    `json:"attempt,omitempty"`
	MaxRetries int    `json:"max_retries,omitempty"`
	Timestamp  string `json:"timestamp"`
}

type hookRetryState struct {
	MessageID  string    `json:"message_id"`
	Attempts   int       `json:"attempts"`
	LastError  string    `json:"last_error,omitempty"`
	LastFailed time.Time `json:"last_failed"`
}

type hookRetryTracker struct {
	busDir       string
	backoffUntil map[string]time.Time
	attempts     map[string]int
}

func newHookRetryTracker(busDir string) *hookRetryTracker {
	return &hookRetryTracker{
		busDir:       busDir,
		backoffUntil: make(map[string]time.Time),
		attempts:     make(map[string]int),
	}
}

func (t *hookRetryTracker) retriesDir() string {
	return filepath.Join(t.busDir, transport.DirInternalState, "retries")
}

func (t *hookRetryTracker) stateFilePath(msgID string) string {
	sum := sha256.Sum256([]byte(msgID))
	return filepath.Join(t.retriesDir(), hex.EncodeToString(sum[:])+".json")
}

func (t *hookRetryTracker) InBackoff(filename string, now time.Time) bool {
	until, ok := t.backoffUntil[filename]
	return ok && now.Before(until)
}

func (t *hookRetryTracker) Prune(envelopes []transport.InboundEnvelope) {
	if len(t.backoffUntil) == 0 {
		return
	}
	present := make(map[string]struct{}, len(envelopes))
	for _, env := range envelopes {
		present[env.Ref.Filename] = struct{}{}
	}
	for name := range t.backoffUntil {
		if _, ok := present[name]; !ok {
			delete(t.backoffUntil, name)
		}
	}
}

func (t *hookRetryTracker) loadAttempts(msgID string) int {
	if count, ok := t.attempts[msgID]; ok {
		return count
	}
	path := t.stateFilePath(msgID)
	info, err := os.Lstat(path)
	if err != nil || info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return 0
	}
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, 64<<10))
	if err != nil {
		return 0
	}
	var st hookRetryState
	if json.Unmarshal(raw, &st) == nil && st.Attempts > 0 {
		t.attempts[msgID] = st.Attempts
		return st.Attempts
	}
	return 0
}

func (t *hookRetryTracker) RecordFailure(filename, msgID, errMsg string, baseBackoff time.Duration, now time.Time) int {
	attempts := t.loadAttempts(msgID) + 1
	t.attempts[msgID] = attempts

	// Persist retry count only if the bus .state directory exists.
	stateDir := filepath.Join(t.busDir, transport.DirInternalState)
	if info, err := os.Stat(stateDir); err == nil && info.IsDir() {
		retriesDir := t.retriesDir()
		tmpDir := filepath.Join(t.busDir, transport.DirTemp)
		if os.MkdirAll(retriesDir, 0o750) == nil && os.MkdirAll(tmpDir, 0o750) == nil {
			payload, mErr := json.Marshal(hookRetryState{
				MessageID:  msgID,
				Attempts:   attempts,
				LastError:  errMsg,
				LastFailed: now.UTC(),
			})
			if mErr == nil {
				_ = transport.WriteFileAtomic(tmpDir, t.stateFilePath(msgID), payload, 0o640)
			}
		}
	}

	if baseBackoff > 0 {
		capBackoff := maxRetryBackoffCap
		if baseBackoff > capBackoff {
			capBackoff = baseBackoff
		}
		delay := baseBackoff
		for i := 1; i < attempts && delay < capBackoff; i++ {
			if delay > capBackoff/2 {
				delay = capBackoff
				break
			}
			delay *= 2
		}
		t.backoffUntil[filename] = now.Add(delay)
	}

	return attempts
}

func (t *hookRetryTracker) Clear(filename, msgID string) {
	delete(t.backoffUntil, filename)
	delete(t.attempts, msgID)
	_ = os.Remove(t.stateFilePath(msgID))
}

func leaseRenewalInterval(lockTTL time.Duration) time.Duration {
	if lockTTL <= 0 {
		return maxRenewalInterval
	}
	interval := lockTTL / 3
	if interval > maxRenewalInterval {
		interval = maxRenewalInterval
	}
	if interval < minRenewalInterval {
		interval = minRenewalInterval
	}
	return interval
}

func releaseClaim(dedup guardrail.DedupStore, parentCtx context.Context, id string) {
	if id == "" {
		return
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(parentCtx), 5*time.Second)
	defer cancel()
	_ = dedup.Release(cleanupCtx, id)
}

func executeHook(ctx context.Context, hookBin string, hookArgs []string, input HookInput, timeout time.Duration) error {
	hookCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	payload, err := json.Marshal(input)
	if err != nil {
		return fmt.Errorf("marshal hook input: %w", err)
	}

	cmd := exec.CommandContext(hookCtx, hookBin, hookArgs...)
	cmd.Stdin = bytes.NewReader(payload)

	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	// Esporta esclusivamente i metadati già validati dal parser;
	// il body grezzo o sanitizzato non viene mai passato tramite env var.
	cmd.Env = append(os.Environ(),
		"MDBUS_MSG_ID="+input.Metadata.ID,
		"MDBUS_THREAD_ID="+input.Metadata.ThreadID,
		"MDBUS_FROM_AGENT="+input.Metadata.FromAgent,
		"MDBUS_TO_AGENT="+input.Metadata.ToAgent,
		"MDBUS_HOP_COUNT="+strconv.Itoa(input.Metadata.HopCount),
		"MDBUS_MAX_HOPS="+strconv.Itoa(input.Metadata.MaxHops),
		"MDBUS_STATUS="+string(input.Metadata.Status),
		"MDBUS_BODY_SHA256="+input.BodySHA256,
	)

	if err := cmd.Run(); err != nil {
		if msg := bytes.TrimSpace(stderrBuf.Bytes()); len(msg) > 0 {
			return fmt.Errorf("hook %s failed: %w: %s", hookBin, err, string(msg))
		}
		return fmt.Errorf("hook %s failed: %w", hookBin, err)
	}
	return nil
}

func executeHookWithLease(
	ctx context.Context,
	dedup guardrail.DedupStore,
	lockTTL time.Duration,
	msgID string,
	hookBin string,
	hookArgs []string,
	input HookInput,
	timeout time.Duration,
) error {
	var renewCancel context.CancelFunc
	var renewDone chan struct{}

	if renewer, ok := dedup.(guardrail.LeaseRenewer); ok && msgID != "" {
		var renewCtx context.Context
		renewCtx, renewCancel = context.WithCancel(ctx)
		renewDone = make(chan struct{})
		tickInterval := leaseRenewalInterval(lockTTL)
		go func() {
			defer close(renewDone)
			ticker := time.NewTicker(tickInterval)
			defer ticker.Stop()
			for {
				select {
				case <-renewCtx.Done():
					return
				case <-ticker.C:
					_ = renewer.Renew(renewCtx, msgID)
				}
			}
		}()
	}

	hookErr := executeHook(ctx, hookBin, hookArgs, input, timeout)

	if renewCancel != nil {
		renewCancel()
		<-renewDone
	}
	return hookErr
}

func (a *App) runWatch(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("watch", flag.ContinueOnError)
	var (
		busDir                string
		agent                 string
		hookBin               string
		hookArgs              stringSliceFlag
		interval              time.Duration
		hookTimeout           time.Duration
		maxHookRetries        int
		retryBackoff          time.Duration
		once                  bool
		deadLetterOnHookError bool
		jsonOut               bool
	)

	fs.StringVar(&busDir, "bus", ".mdbus", "path to the mdbus root directory")
	fs.StringVar(&agent, "agent", "", "recipient agent identifier to watch for (required)")
	fs.StringVar(&hookBin, "hook", "", "executable path to invoke for valid inbound messages (required)")
	fs.Var(&hookArgs, "hook-arg", "static argument passed to hook executable (repeatable)")
	fs.DurationVar(&interval, "interval", time.Second, "polling interval")
	fs.DurationVar(&hookTimeout, "hook-timeout", 30*time.Second, "hook execution timeout")
	fs.IntVar(&maxHookRetries, "max-hook-retries", defaultMaxHookRetries, "maximum consecutive failed hook attempts before dead-lettering")
	fs.DurationVar(&retryBackoff, "retry-backoff", defaultRetryBackoff, "base exponential backoff duration between hook retries")
	fs.BoolVar(&once, "once", false, "run a single poll cycle and exit")
	fs.BoolVar(&deadLetterOnHookError, "dead-letter-on-hook-error", false, "move message immediately to dead-letter if hook fails")
	fs.BoolVar(&jsonOut, "json", false, "emit NDJSON events on stdout")

	if code, ok := a.parseFlags(fs, args); !ok {
		return code
	}

	if busDir == "" {
		fmt.Fprintln(a.stderr, "mdbus watch: --bus must not be empty")
		return 2
	}
	if agent == "" {
		fmt.Fprintln(a.stderr, "mdbus watch: --agent is required")
		return 2
	}
	if err := message.ValidateIdentifier(agent); err != nil {
		fmt.Fprintf(a.stderr, "mdbus watch: invalid --agent: %v\n", err)
		return 2
	}
	if hookBin == "" {
		fmt.Fprintln(a.stderr, "mdbus watch: --hook is required")
		return 2
	}
	if interval <= 0 {
		fmt.Fprintln(a.stderr, "mdbus watch: --interval must be > 0")
		return 2
	}
	if hookTimeout <= 0 {
		fmt.Fprintln(a.stderr, "mdbus watch: --hook-timeout must be > 0")
		return 2
	}
	if maxHookRetries <= 0 {
		fmt.Fprintln(a.stderr, "mdbus watch: --max-hook-retries must be >= 1")
		return 2
	}
	if retryBackoff < 0 {
		fmt.Fprintln(a.stderr, "mdbus watch: --retry-backoff must be >= 0")
		return 2
	}

	absBusDir, err := filepath.Abs(busDir)
	if err != nil {
		absBusDir = busDir
	}

	tr, err := a.newTransport(busDir)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus watch: %v\n", err)
		return 1
	}

	pipelineCfg := guardrail.DefaultConfig()
	lockTTL := guardrail.EffectiveLockTTL(pipelineCfg.LockTTL, hookTimeout)
	pipelineCfg.LockTTL = lockTTL

	dedup, err := a.newDedup(busDir, lockTTL)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus watch: %v\n", err)
		return 1
	}
	pipeline, err := guardrail.NewPipeline(pipelineCfg, dedup)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus watch: %v\n", err)
		return 1
	}

	processedDir := filepath.Join(busDir, string(transport.FolderProcessed))
	deadLetterDir := filepath.Join(busDir, string(transport.FolderDeadLetter))
	if _, err := dedup.Seed(ctx, processedDir, deadLetterDir); err != nil {
		if ctx.Err() != nil {
			return 0
		}
		fmt.Fprintf(a.stderr, "mdbus watch: seed dedup store: %v\n", err)
		return 1
	}

	emit := func(ev watchEvent) {
		ev.Timestamp = time.Now().UTC().Format(time.RFC3339Nano)
		if jsonOut {
			if b, mErr := json.Marshal(ev); mErr == nil {
				fmt.Fprintln(a.stdout, string(b))
			}
			return
		}
		fmt.Fprintf(a.stdout, "[%s] event=%s file=%s id=%s code=%s\n",
			ev.Timestamp, ev.Event, ev.SourceFile, ev.MessageID, ev.Code)
	}

	retries := newHookRetryTracker(absBusDir)

	pollCycle := func() error {
		envelopes, pollErr := tr.Poll(ctx, agent)
		if pollErr != nil {
			return pollErr
		}
		retries.Prune(envelopes)

		for _, env := range envelopes {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if !deadLetterOnHookError && retries.InBackoff(env.Ref.Filename, time.Now().UTC()) {
				continue
			}

			res := pipeline.EvaluateInbound(ctx, env.RawBytes, env.Ref.Filename)
			switch res.Decision {
			case guardrail.DecisionSkipInFlight:
				ev := watchEvent{
					Event:      "skip_in_flight",
					SourceFile: env.Ref.Filename,
					Code:       res.Code,
					Reason:     res.Reason,
				}
				if res.Message != nil {
					ev.MessageID = res.Message.ID
					ev.ThreadID = res.Message.ThreadID
				}
				emit(ev)

			case guardrail.DecisionDeadLetter:
				rec := transport.DeadLetterRecord{
					Code:       res.Code,
					Reason:     res.Reason,
					Agent:      agent,
					SourceFile: env.Ref.Filename,
					RecordedAt: time.Now().UTC(),
				}
				if res.Message != nil {
					rec.OriginalID = res.Message.ID
				}
				_, dlErr := tr.DeadLetter(ctx, env.Ref, rec)
				if errors.Is(dlErr, transport.ErrNotFound) {
					releaseClaim(dedup, ctx, res.ClaimedID)
					emit(watchEvent{
						Event:      "race_not_found",
						MessageID:  rec.OriginalID,
						SourceFile: env.Ref.Filename,
						Code:       res.Code,
					})
					continue
				}
				if dlErr != nil {
					releaseClaim(dedup, ctx, res.ClaimedID)
					fmt.Fprintf(a.stderr, "mdbus watch: dead-letter %s: %v\n", env.Ref.Filename, dlErr)
					continue
				}
				if res.ClaimedID != "" {
					drec := guardrail.DedupRecord{
						MessageID:  res.ClaimedID,
						Outcome:    "dead_letter",
						RecordedAt: time.Now().UTC(),
					}
					if res.Message != nil {
						drec.ThreadID = res.Message.ThreadID
						drec.FromAgent = res.Message.FromAgent
						drec.ToAgent = res.Message.ToAgent
					}
					if cErr := dedup.Commit(ctx, drec); cErr != nil {
						fmt.Fprintf(a.stderr, "mdbus watch: commit dedup %s: %v\n", res.ClaimedID, cErr)
					}
				}
				if res.Message != nil {
					retries.Clear(env.Ref.Filename, res.Message.ID)
				}
				ev := watchEvent{
					Event:      "dead_letter",
					MessageID:  rec.OriginalID,
					SourceFile: env.Ref.Filename,
					Code:       res.Code,
					Reason:     res.Reason,
				}
				if res.Message != nil {
					ev.ThreadID = res.Message.ThreadID
				}
				emit(ev)

			case guardrail.DecisionDropDuplicate:
				dropErr := tr.Drop(ctx, env.Ref)
				if dropErr != nil && !errors.Is(dropErr, transport.ErrNotFound) {
					fmt.Fprintf(a.stderr, "mdbus watch: drop duplicate %s: %v\n", env.Ref.Filename, dropErr)
					continue
				}
				if res.Message != nil {
					retries.Clear(env.Ref.Filename, res.Message.ID)
				}
				ev := watchEvent{
					Event:      "drop_duplicate",
					SourceFile: env.Ref.Filename,
					Code:       res.Code,
					Reason:     res.Reason,
				}
				if res.Message != nil {
					ev.MessageID = res.Message.ID
					ev.ThreadID = res.Message.ThreadID
				}
				emit(ev)

			case guardrail.DecisionAllow:
				input := HookInput{
					Metadata:         res.Sanitized.Metadata,
					BoundaryNonce:    res.Sanitized.BoundaryNonce,
					IsolatedEnvelope: res.Sanitized.IsolatedEnvelope,
					BodySHA256:       res.Sanitized.BodySHA256,
					BusDir:           absBusDir,
					SourceFile:       env.Ref.Filename,
				}
				hookErr := executeHookWithLease(ctx, dedup, lockTTL, res.ClaimedID, hookBin, hookArgs, input, hookTimeout)
				if hookErr == nil {
					_, ackErr := tr.Ack(ctx, env.Ref)
					if errors.Is(ackErr, transport.ErrNotFound) {
						releaseClaim(dedup, ctx, res.ClaimedID)
						retries.Clear(env.Ref.Filename, res.Message.ID)
						emit(watchEvent{
							Event:      "race_not_found",
							MessageID:  res.Message.ID,
							ThreadID:   res.Message.ThreadID,
							SourceFile: env.Ref.Filename,
						})
						continue
					}
					if ackErr != nil {
						releaseClaim(dedup, ctx, res.ClaimedID)
						fmt.Fprintf(a.stderr, "mdbus watch: ack %s: %v\n", env.Ref.Filename, ackErr)
						continue
					}
					if cErr := dedup.Commit(ctx, guardrail.DedupRecord{
						MessageID:  res.ClaimedID,
						ThreadID:   res.Message.ThreadID,
						FromAgent:  res.Message.FromAgent,
						ToAgent:    res.Message.ToAgent,
						Outcome:    "processed",
						RecordedAt: time.Now().UTC(),
					}); cErr != nil {
						fmt.Fprintf(a.stderr, "mdbus watch: commit dedup %s: %v\n", res.ClaimedID, cErr)
					}
					retries.Clear(env.Ref.Filename, res.Message.ID)
					emit(watchEvent{
						Event:      "processed",
						MessageID:  res.Message.ID,
						ThreadID:   res.Message.ThreadID,
						SourceFile: env.Ref.Filename,
						Code:       "OK",
					})
					continue
				}

				if ctx.Err() != nil {
					releaseClaim(dedup, ctx, res.ClaimedID)
					return ctx.Err()
				}

				if deadLetterOnHookError {
					hookRec := transport.DeadLetterRecord{
						Code:       "HOOK_ERROR",
						Reason:     hookErr.Error(),
						Agent:      agent,
						OriginalID: res.Message.ID,
						SourceFile: env.Ref.Filename,
						RecordedAt: time.Now().UTC(),
					}
					_, dlErr := tr.DeadLetter(ctx, env.Ref, hookRec)
					if errors.Is(dlErr, transport.ErrNotFound) {
						releaseClaim(dedup, ctx, res.ClaimedID)
						retries.Clear(env.Ref.Filename, res.Message.ID)
						emit(watchEvent{
							Event:      "race_not_found",
							MessageID:  res.Message.ID,
							ThreadID:   res.Message.ThreadID,
							SourceFile: env.Ref.Filename,
							Code:       "HOOK_ERROR",
						})
						continue
					}
					if dlErr != nil {
						releaseClaim(dedup, ctx, res.ClaimedID)
						fmt.Fprintf(a.stderr, "mdbus watch: dead-letter hook error %s: %v\n", env.Ref.Filename, dlErr)
						continue
					}
					if cErr := dedup.Commit(ctx, guardrail.DedupRecord{
						MessageID:  res.ClaimedID,
						ThreadID:   res.Message.ThreadID,
						FromAgent:  res.Message.FromAgent,
						ToAgent:    res.Message.ToAgent,
						Outcome:    "dead_letter",
						RecordedAt: time.Now().UTC(),
					}); cErr != nil {
						fmt.Fprintf(a.stderr, "mdbus watch: commit dedup %s: %v\n", res.ClaimedID, cErr)
					}
					retries.Clear(env.Ref.Filename, res.Message.ID)
					emit(watchEvent{
						Event:      "dead_letter",
						MessageID:  res.Message.ID,
						ThreadID:   res.Message.ThreadID,
						SourceFile: env.Ref.Filename,
						Code:       "HOOK_ERROR",
						Reason:     hookErr.Error(),
					})
					continue
				}

				attempts := retries.RecordFailure(env.Ref.Filename, res.Message.ID, hookErr.Error(), retryBackoff, time.Now().UTC())
				if attempts >= maxHookRetries {
					reason := fmt.Sprintf("hook failed after %d/%d attempts: %v", attempts, maxHookRetries, hookErr)
					hookRec := transport.DeadLetterRecord{
						Code:       "HOOK_MAX_RETRIES_EXCEEDED",
						Reason:     reason,
						Agent:      agent,
						OriginalID: res.Message.ID,
						SourceFile: env.Ref.Filename,
						RecordedAt: time.Now().UTC(),
					}
					_, dlErr := tr.DeadLetter(ctx, env.Ref, hookRec)
					if errors.Is(dlErr, transport.ErrNotFound) {
						releaseClaim(dedup, ctx, res.ClaimedID)
						retries.Clear(env.Ref.Filename, res.Message.ID)
						emit(watchEvent{
							Event:      "race_not_found",
							MessageID:  res.Message.ID,
							ThreadID:   res.Message.ThreadID,
							SourceFile: env.Ref.Filename,
							Code:       "HOOK_MAX_RETRIES_EXCEEDED",
						})
						continue
					}
					if dlErr != nil {
						releaseClaim(dedup, ctx, res.ClaimedID)
						fmt.Fprintf(a.stderr, "mdbus watch: dead-letter max retries %s: %v\n", env.Ref.Filename, dlErr)
						continue
					}
					if cErr := dedup.Commit(ctx, guardrail.DedupRecord{
						MessageID:  res.ClaimedID,
						ThreadID:   res.Message.ThreadID,
						FromAgent:  res.Message.FromAgent,
						ToAgent:    res.Message.ToAgent,
						Outcome:    "dead_letter",
						RecordedAt: time.Now().UTC(),
					}); cErr != nil {
						fmt.Fprintf(a.stderr, "mdbus watch: commit dedup %s: %v\n", res.ClaimedID, cErr)
					}
					retries.Clear(env.Ref.Filename, res.Message.ID)
					emit(watchEvent{
						Event:      "dead_letter",
						MessageID:  res.Message.ID,
						ThreadID:   res.Message.ThreadID,
						SourceFile: env.Ref.Filename,
						Code:       "HOOK_MAX_RETRIES_EXCEEDED",
						Reason:     reason,
						Attempt:    attempts,
						MaxRetries: maxHookRetries,
					})
					continue
				}

				releaseClaim(dedup, ctx, res.ClaimedID)
				emit(watchEvent{
					Event:      "hook_error_retry",
					MessageID:  res.Message.ID,
					ThreadID:   res.Message.ThreadID,
					SourceFile: env.Ref.Filename,
					Code:       "HOOK_ERROR",
					Reason:     hookErr.Error(),
					Attempt:    attempts,
					MaxRetries: maxHookRetries,
				})
			}
		}
		return nil
	}

	if err := pollCycle(); err != nil {
		if ctx.Err() != nil {
			return 0
		}
		fmt.Fprintf(a.stderr, "mdbus watch: %v\n", err)
		return 1
	}
	if once {
		return 0
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return 0
		case <-ticker.C:
			if err := pollCycle(); err != nil {
				if ctx.Err() != nil {
					return 0
				}
				fmt.Fprintf(a.stderr, "mdbus watch: %v\n", err)
				return 1
			}
		}
	}
}
