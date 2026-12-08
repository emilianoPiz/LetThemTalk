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
	"strings"
	"sync"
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
	hookWaitDelay         = 2 * time.Second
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
	stderr       io.Writer
	backoffUntil map[string]time.Time
	attempts     map[string]int
	idByFile     map[string]string
}

func newHookRetryTracker(busDir string, stderr io.Writer) *hookRetryTracker {
	if stderr == nil {
		stderr = io.Discard
	}
	return &hookRetryTracker{
		busDir:       busDir,
		stderr:       stderr,
		backoffUntil: make(map[string]time.Time),
		attempts:     make(map[string]int),
		idByFile:     make(map[string]string),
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
	presentFiles := make(map[string]struct{}, len(envelopes))
	presentIDs := make(map[string]struct{}, len(envelopes))
	for _, env := range envelopes {
		presentFiles[env.Ref.Filename] = struct{}{}
		if env.Ref.ID != "" {
			presentIDs[env.Ref.ID] = struct{}{}
		}
	}
	for name := range t.backoffUntil {
		if _, ok := presentFiles[name]; !ok {
			delete(t.backoffUntil, name)
		}
	}
	for name, id := range t.idByFile {
		if _, ok := presentFiles[name]; !ok {
			delete(t.idByFile, name)
			delete(t.attempts, id)
		}
	}
	mappedIDs := make(map[string]struct{}, len(t.idByFile))
	for _, id := range t.idByFile {
		mappedIDs[id] = struct{}{}
	}
	for id := range t.attempts {
		if _, inEnvs := presentIDs[id]; !inEnvs {
			if _, mapped := mappedIDs[id]; !mapped {
				delete(t.attempts, id)
			}
		}
	}
}

func (t *hookRetryTracker) loadAttempts(msgID string) int {
	stateErr := transport.ValidateSubdirNoSymlink(t.busDir, transport.DirInternalState)
	if stateErr != nil {
		if !errors.Is(stateErr, os.ErrNotExist) {
			fmt.Fprintf(t.stderr, "mdbus watch: retry state dir: %v\n", stateErr)
		}
		return t.attempts[msgID]
	}

	retriesRel := filepath.Join(transport.DirInternalState, "retries")
	retriesErr := transport.ValidateSubdirNoSymlink(t.busDir, retriesRel)
	if retriesErr != nil {
		if errors.Is(retriesErr, os.ErrNotExist) {
			delete(t.attempts, msgID)
			return 0
		}
		fmt.Fprintf(t.stderr, "mdbus watch: retry state dir: %v\n", retriesErr)
		return t.attempts[msgID]
	}

	raw, err := transport.ReadLimitedFileNoFollow(t.stateFilePath(msgID), 64<<10)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			delete(t.attempts, msgID)
			return 0
		}
		fmt.Fprintf(t.stderr, "mdbus watch: read retry state %s: %v\n", msgID, err)
		return t.attempts[msgID]
	}

	var st hookRetryState
	if json.Unmarshal(raw, &st) == nil && st.Attempts > 0 {
		t.attempts[msgID] = st.Attempts
		return st.Attempts
	}
	delete(t.attempts, msgID)
	return 0
}

func (t *hookRetryTracker) ensureRetriesAndTmp() error {
	tmpErr := transport.ValidateSubdirNoSymlink(t.busDir, transport.DirTemp)
	if errors.Is(tmpErr, os.ErrNotExist) {
		if mkErr := os.Mkdir(filepath.Join(t.busDir, transport.DirTemp), 0o750); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
			return mkErr
		}
		tmpErr = transport.ValidateSubdirNoSymlink(t.busDir, transport.DirTemp)
	}
	if tmpErr != nil {
		return tmpErr
	}

	retriesRel := filepath.Join(transport.DirInternalState, "retries")
	retriesErr := transport.ValidateSubdirNoSymlink(t.busDir, retriesRel)
	if errors.Is(retriesErr, os.ErrNotExist) {
		if mkErr := os.Mkdir(t.retriesDir(), 0o750); mkErr != nil && !errors.Is(mkErr, os.ErrExist) {
			return mkErr
		}
		retriesErr = transport.ValidateSubdirNoSymlink(t.busDir, retriesRel)
	}
	return retriesErr
}

func (t *hookRetryTracker) RecordFailure(filename, msgID, errMsg string, baseBackoff time.Duration, now time.Time) int {
	attempts := t.loadAttempts(msgID) + 1
	t.attempts[msgID] = attempts
	t.idByFile[filename] = msgID

	// Persist retry count only if the bus .state directory exists and is symlink-safe.
	if stateErr := transport.ValidateSubdirNoSymlink(t.busDir, transport.DirInternalState); stateErr == nil {
		if dirErr := t.ensureRetriesAndTmp(); dirErr != nil {
			fmt.Fprintf(t.stderr, "mdbus watch: retry state dir: %v\n", dirErr)
		} else {
			payload, mErr := json.Marshal(hookRetryState{
				MessageID:  msgID,
				Attempts:   attempts,
				LastError:  errMsg,
				LastFailed: now.UTC(),
			})
			if mErr != nil {
				fmt.Fprintf(t.stderr, "mdbus watch: marshal retry state: %v\n", mErr)
			} else if wErr := transport.WriteFileAtomic(filepath.Join(t.busDir, transport.DirTemp), t.stateFilePath(msgID), payload, 0o640); wErr != nil {
				fmt.Fprintf(t.stderr, "mdbus watch: persist retry state %s: %v\n", msgID, wErr)
			}
		}
	} else if !errors.Is(stateErr, os.ErrNotExist) {
		fmt.Fprintf(t.stderr, "mdbus watch: retry state dir: %v\n", stateErr)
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
	delete(t.idByFile, filename)

	retriesRel := filepath.Join(transport.DirInternalState, "retries")
	if err := transport.ValidateSubdirNoSymlink(t.busDir, retriesRel); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			fmt.Fprintf(t.stderr, "mdbus watch: clear retry state dir: %v\n", err)
		}
		return
	}
	if err := os.Remove(t.stateFilePath(msgID)); err != nil && !errors.Is(err, os.ErrNotExist) {
		fmt.Fprintf(t.stderr, "mdbus watch: remove retry state %s: %v\n", msgID, err)
	}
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

func commitClaim(dedup guardrail.DedupStore, parentCtx context.Context, rec guardrail.DedupRecord) error {
	commitCtx, cancel := context.WithTimeout(context.WithoutCancel(parentCtx), 5*time.Second)
	defer cancel()
	return dedup.Commit(commitCtx, rec)
}

func executeHook(ctx context.Context, hookBin string, hookArgs []string, input HookInput, timeout time.Duration) error {
	hookCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	payload, err := json.Marshal(input)
	if err != nil {
		return fmt.Errorf("marshal hook input: %w", err)
	}

	cmd := exec.CommandContext(hookCtx, hookBin, hookArgs...)
	configureHookProcessGroup(cmd)
	cmd.Stdin = bytes.NewReader(payload)

	var stderrBuf bytes.Buffer
	cmd.Stderr = &stderrBuf

	// Esporta esclusivamente i metadati già validati dal parser;
	// il body grezzo o sanitizzato e le chiavi HMAC non vengono mai passati tramite env var.
	baseEnv := os.Environ()
	filteredEnv := make([]string, 0, len(baseEnv)+9)
	for _, kv := range baseEnv {
		if strings.HasPrefix(kv, "MDBUS_HMAC_KEY=") || strings.HasPrefix(kv, "MDBUS_HMAC_KEY_FILE=") || strings.HasPrefix(kv, "MDBUS_BUS_DIR=") {
			continue
		}
		filteredEnv = append(filteredEnv, kv)
	}
	cmd.Env = append(filteredEnv,
		"MDBUS_MSG_ID="+input.Metadata.ID,
		"MDBUS_THREAD_ID="+input.Metadata.ThreadID,
		"MDBUS_FROM_AGENT="+input.Metadata.FromAgent,
		"MDBUS_TO_AGENT="+input.Metadata.ToAgent,
		"MDBUS_HOP_COUNT="+strconv.Itoa(input.Metadata.HopCount),
		"MDBUS_MAX_HOPS="+strconv.Itoa(input.Metadata.MaxHops),
		"MDBUS_STATUS="+string(input.Metadata.Status),
		"MDBUS_BODY_SHA256="+input.BodySHA256,
		"MDBUS_BUS_DIR="+input.BusDir,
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
	hookCtx, hookCancel := context.WithCancel(ctx)
	defer hookCancel()

	var renewCancel context.CancelFunc
	var renewDone chan struct{}
	var renewMu sync.Mutex
	var renewErr error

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
					if rErr := renewer.Renew(renewCtx, msgID); errors.Is(rErr, guardrail.ErrLockNotHeld) {
						renewMu.Lock()
						renewErr = guardrail.ErrLockNotHeld
						renewMu.Unlock()
						hookCancel()
						return
					}
				}
			}
		}()
	}

	hookErr := executeHook(hookCtx, hookBin, hookArgs, input, timeout)

	if renewCancel != nil {
		renewCancel()
		<-renewDone
	}

	renewMu.Lock()
	rErr := renewErr
	renewMu.Unlock()
	if rErr != nil {
		if hookErr == nil {
			return guardrail.ErrLockNotHeld
		}
		return fmt.Errorf("%w: %v", guardrail.ErrLockNotHeld, hookErr)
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
		hmacKeyFile           string
		requireSignature      bool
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
	fs.StringVar(&hmacKeyFile, "hmac-key-file", "", "path to shared HMAC-SHA256 key file")
	fs.BoolVar(&requireSignature, "require-signature", false, "reject unsigned inbound messages")

	if code, ok := a.parseFlags(fs, args); !ok {
		return code
	}

	var hmacKeyFileSet bool
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "hmac-key-file" {
			hmacKeyFileSet = true
		}
	})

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

	hmacKey, keyExit, keyErr := resolveHMACKey(hmacKeyFile, hmacKeyFileSet)
	if keyErr != nil {
		fmt.Fprintf(a.stderr, "mdbus watch: %v\n", keyErr)
		return keyExit
	}
	if requireSignature && len(hmacKey) == 0 {
		fmt.Fprintln(a.stderr, "mdbus watch: --require-signature requires an HMAC key (--hmac-key-file, MDBUS_HMAC_KEY_FILE, or MDBUS_HMAC_KEY)")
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

	if _, isLocal := tr.(*transport.LocalTransport); isLocal {
		if vErr := transport.ValidateBusDir(busDir); vErr != nil {
			fmt.Fprintf(a.stderr, "mdbus watch: %v\n", vErr)
			return 1
		}
		if rErr := transport.ValidateSubdirNoSymlink(absBusDir, filepath.Join(transport.DirInternalState, "retries")); rErr != nil && !errors.Is(rErr, os.ErrNotExist) {
			fmt.Fprintf(a.stderr, "mdbus watch: %v\n", rErr)
			return 1
		}
	}

	pipelineCfg := guardrail.DefaultConfig()
	lockTTL := guardrail.EffectiveLockTTL(pipelineCfg.LockTTL, hookTimeout)
	pipelineCfg.LockTTL = lockTTL
	pipelineCfg.HMACKey = hmacKey
	pipelineCfg.RequireSignature = requireSignature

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

	retries := newHookRetryTracker(absBusDir, a.stderr)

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
					if cErr := commitClaim(dedup, ctx, drec); cErr != nil {
						fmt.Fprintf(a.stderr, "mdbus watch: commit dedup %s: %v\n", res.ClaimedID, cErr)
					}
				}
				if res.Message != nil && res.Code != "INVALID_SIGNATURE" {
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
						if cErr := commitClaim(dedup, ctx, guardrail.DedupRecord{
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
						fmt.Fprintf(a.stderr, "mdbus watch: ack %s: %v\n", env.Ref.Filename, ackErr)
						emit(watchEvent{
							Event:      "ack_error",
							MessageID:  res.Message.ID,
							ThreadID:   res.Message.ThreadID,
							SourceFile: env.Ref.Filename,
							Code:       "ACK_ERROR",
							Reason:     ackErr.Error(),
						})
						continue
					}
					if cErr := commitClaim(dedup, ctx, guardrail.DedupRecord{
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

				if errors.Is(hookErr, guardrail.ErrLockNotHeld) {
					releaseClaim(dedup, ctx, res.ClaimedID)
					emit(watchEvent{
						Event:      "lock_lost",
						MessageID:  res.Message.ID,
						ThreadID:   res.Message.ThreadID,
						SourceFile: env.Ref.Filename,
						Code:       "LOCK_NOT_HELD",
						Reason:     hookErr.Error(),
					})
					continue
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
					if cErr := commitClaim(dedup, ctx, guardrail.DedupRecord{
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
					if cErr := commitClaim(dedup, ctx, guardrail.DedupRecord{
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
