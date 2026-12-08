package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"time"

	"github.com/emilianopizzuti/letThemTalk/internal/guardrail"
	"github.com/emilianopizzuti/letThemTalk/internal/message"
	"github.com/emilianopizzuti/letThemTalk/internal/transport"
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
	Timestamp  string `json:"timestamp"`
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

func (a *App) runWatch(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("watch", flag.ContinueOnError)
	var (
		busDir                string
		agent                 string
		hookBin               string
		hookArgs              stringSliceFlag
		interval              time.Duration
		hookTimeout           time.Duration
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
	fs.BoolVar(&once, "once", false, "run a single poll cycle and exit")
	fs.BoolVar(&deadLetterOnHookError, "dead-letter-on-hook-error", false, "move message to dead-letter if hook fails")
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

	absBusDir, err := filepath.Abs(busDir)
	if err != nil {
		absBusDir = busDir
	}

	tr, err := a.newTransport(busDir)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus watch: %v\n", err)
		return 1
	}
	dedup, err := a.newDedup(busDir)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus watch: %v\n", err)
		return 1
	}
	pipeline, err := guardrail.NewPipeline(guardrail.DefaultConfig(), dedup)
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

	pollCycle := func() error {
		envelopes, pollErr := tr.Poll(ctx, agent)
		if pollErr != nil {
			return pollErr
		}

		for _, env := range envelopes {
			if ctx.Err() != nil {
				return ctx.Err()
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
					if res.ClaimedID != "" {
						_ = dedup.Release(ctx, res.ClaimedID)
					}
					emit(watchEvent{
						Event:      "race_not_found",
						MessageID:  rec.OriginalID,
						SourceFile: env.Ref.Filename,
						Code:       res.Code,
					})
					continue
				}
				if dlErr != nil {
					if res.ClaimedID != "" {
						_ = dedup.Release(ctx, res.ClaimedID)
					}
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
				hookErr := executeHook(ctx, hookBin, hookArgs, input, hookTimeout)
				if hookErr == nil {
					_, ackErr := tr.Ack(ctx, env.Ref)
					if errors.Is(ackErr, transport.ErrNotFound) {
						_ = dedup.Release(ctx, res.ClaimedID)
						emit(watchEvent{
							Event:      "race_not_found",
							MessageID:  res.Message.ID,
							ThreadID:   res.Message.ThreadID,
							SourceFile: env.Ref.Filename,
						})
						continue
					}
					if ackErr != nil {
						_ = dedup.Release(ctx, res.ClaimedID)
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
					emit(watchEvent{
						Event:      "processed",
						MessageID:  res.Message.ID,
						ThreadID:   res.Message.ThreadID,
						SourceFile: env.Ref.Filename,
						Code:       "OK",
					})
					continue
				}

				if !deadLetterOnHookError {
					_ = dedup.Release(ctx, res.ClaimedID)
					emit(watchEvent{
						Event:      "hook_error_retry",
						MessageID:  res.Message.ID,
						ThreadID:   res.Message.ThreadID,
						SourceFile: env.Ref.Filename,
						Code:       "HOOK_ERROR",
						Reason:     hookErr.Error(),
					})
					continue
				}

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
					_ = dedup.Release(ctx, res.ClaimedID)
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
					_ = dedup.Release(ctx, res.ClaimedID)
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
				emit(watchEvent{
					Event:      "dead_letter",
					MessageID:  res.Message.ID,
					ThreadID:   res.Message.ThreadID,
					SourceFile: env.Ref.Filename,
					Code:       "HOOK_ERROR",
					Reason:     hookErr.Error(),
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
