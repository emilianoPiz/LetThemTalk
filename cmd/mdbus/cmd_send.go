package main

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/emilianoPiz/LetThemTalk/internal/guardrail"
	"github.com/emilianoPiz/LetThemTalk/internal/message"
	"github.com/emilianoPiz/LetThemTalk/internal/transport"
)

type sendResult struct {
	Message message.Message       `json:"message"`
	Ref     transport.EnvelopeRef `json:"ref"`
}

func (a *App) runSend(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("send", flag.ContinueOnError)
	var (
		busDir      string
		fromAgent   string
		toAgent     string
		threadID    string
		msgID       string
		hopCount    int
		maxHops     int
		forward     bool
		statusRaw   string
		body        string
		bodyFile    string
		hmacKeyFile string
		jsonOut     bool
	)

	fs.StringVar(&busDir, "bus", ".mdbus", "path to the mdbus root directory")
	fs.StringVar(&fromAgent, "from", "", "sender agent identifier (required)")
	fs.StringVar(&toAgent, "to", "", "recipient agent identifier (required)")
	fs.StringVar(&threadID, "thread", "", "conversation thread identifier (auto-generated if omitted)")
	fs.StringVar(&msgID, "id", "", "message identifier (auto-generated if omitted)")
	fs.IntVar(&hopCount, "hop-count", 0, "current hop count")
	fs.IntVar(&maxHops, "max-hops", 5, "maximum allowed hops")
	fs.BoolVar(&forward, "forward", false, "increment hop_count via LoopGuard.NextHop")
	fs.StringVar(&statusRaw, "status", string(message.StatusPending), "message lifecycle status")
	fs.StringVar(&body, "body", "", "inline markdown body")
	fs.StringVar(&bodyFile, "body-file", "", "path to markdown body file ('-' for stdin)")
	fs.StringVar(&hmacKeyFile, "hmac-key-file", "", "path to shared HMAC-SHA256 key file")
	fs.BoolVar(&jsonOut, "json", false, "output result as JSON")

	if code, ok := a.parseFlags(fs, args); !ok {
		return code
	}

	var bodySet, bodyFileSet, hmacKeyFileSet bool
	fs.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "body":
			bodySet = true
		case "body-file":
			bodyFileSet = true
		case "hmac-key-file":
			hmacKeyFileSet = true
		}
	})

	if bodySet && bodyFileSet {
		fmt.Fprintln(a.stderr, "mdbus send: --body and --body-file are mutually exclusive")
		return 2
	}
	if busDir == "" {
		fmt.Fprintln(a.stderr, "mdbus send: --bus must not be empty")
		return 2
	}
	if fromAgent == "" || toAgent == "" {
		fmt.Fprintln(a.stderr, "mdbus send: --from and --to are required")
		return 2
	}
	if err := message.ValidateIdentifier(fromAgent); err != nil {
		fmt.Fprintf(a.stderr, "mdbus send: invalid --from: %v\n", err)
		return 2
	}
	if err := message.ValidateIdentifier(toAgent); err != nil {
		fmt.Fprintf(a.stderr, "mdbus send: invalid --to: %v\n", err)
		return 2
	}
	if threadID != "" {
		if err := message.ValidateIdentifier(threadID); err != nil {
			fmt.Fprintf(a.stderr, "mdbus send: invalid --thread: %v\n", err)
			return 2
		}
	}
	if msgID != "" {
		if err := message.ValidateIdentifier(msgID); err != nil {
			fmt.Fprintf(a.stderr, "mdbus send: invalid --id: %v\n", err)
			return 2
		}
	}
	status, err := message.ParseStatus(statusRaw)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus send: invalid --status: %v\n", err)
		return 2
	}
	if hopCount < 0 || maxHops <= 0 {
		fmt.Fprintln(a.stderr, "mdbus send: --hop-count must be >= 0 and --max-hops must be > 0")
		return 2
	}

	hmacKey, keyExit, keyErr := resolveHMACKey(hmacKeyFile, hmacKeyFileSet)
	if keyErr != nil {
		fmt.Fprintf(a.stderr, "mdbus send: %v\n", keyErr)
		return keyExit
	}

	if bodyFileSet {
		maxBodyBytes := guardrail.DefaultConfig().MaxBodyBytes
		var r io.Reader
		if bodyFile == "-" {
			r = a.stdin
		} else {
			f, openErr := os.Open(bodyFile)
			if openErr != nil {
				fmt.Fprintf(a.stderr, "mdbus send: read body: %v\n", openErr)
				return 1
			}
			defer f.Close()
			r = f
		}
		raw, readErr := io.ReadAll(io.LimitReader(r, int64(maxBodyBytes)+1))
		if readErr != nil {
			fmt.Fprintf(a.stderr, "mdbus send: read body: %v\n", readErr)
			return 1
		}
		if len(raw) > maxBodyBytes {
			fmt.Fprintf(a.stderr, "mdbus send: body exceeds maximum allowed size (%d bytes)\n", maxBodyBytes)
			return 1
		}
		body = string(raw)
	}

	if threadID == "" {
		threadID, err = generatePrefixedID("thr-", 6)
		if err != nil {
			fmt.Fprintf(a.stderr, "mdbus send: generate thread id: %v\n", err)
			return 1
		}
	}
	if msgID == "" {
		msgID, err = generatePrefixedID("msg-", 8)
		if err != nil {
			fmt.Fprintf(a.stderr, "mdbus send: generate message id: %v\n", err)
			return 1
		}
	}

	// Verifica preliminare di inizializzazione prima di invocare newDedup,
	// evitando di creare .state/dedup/ come side-effect su un bus non inizializzato.
	if !isBusInitialized(busDir) {
		if symErr := transport.ValidateSubdirNoSymlink(busDir, ""); errors.Is(symErr, transport.ErrSymlinkNotAllowed) {
			fmt.Fprintf(a.stderr, "mdbus send: %v\n", symErr)
			return 1
		}
		fmt.Fprintf(a.stderr, "mdbus send: %v\n", transport.ErrNotInitialized)
		return 1
	}

	tr, err := a.newTransport(busDir)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus send: %v\n", err)
		return 1
	}
	dedup, err := a.newDedup(busDir, guardrail.DefaultLockTTL)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus send: %v\n", err)
		return 1
	}
	pipelineCfg := guardrail.DefaultConfig()
	pipelineCfg.HMACKey = hmacKey
	pipeline, err := guardrail.NewPipeline(pipelineCfg, dedup)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus send: %v\n", err)
		return 1
	}

	msg := message.Message{
		ID:        msgID,
		Timestamp: time.Now().UTC(),
		FromAgent: fromAgent,
		ToAgent:   toAgent,
		ThreadID:  threadID,
		HopCount:  hopCount,
		MaxHops:   maxHops,
		Status:    status,
		Body:      body,
	}

	prepared, err := pipeline.PrepareOutbound(ctx, msg, forward)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus send: %v\n", err)
		return 1
	}

	ref, err := tr.Send(ctx, prepared)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus send: %v\n", err)
		return 1
	}

	if jsonOut {
		out, err := json.MarshalIndent(sendResult{Message: prepared, Ref: ref}, "", "  ")
		if err != nil {
			fmt.Fprintf(a.stderr, "mdbus send: marshal output: %v\n", err)
			return 1
		}
		fmt.Fprintln(a.stdout, string(out))
		return 0
	}

	fmt.Fprintf(a.stdout, "Sent message %s (thread=%s, from=%s, to=%s, hop=%d/%d) -> %s\n",
		prepared.ID, prepared.ThreadID, prepared.FromAgent, prepared.ToAgent,
		prepared.HopCount, prepared.MaxHops, ref.Path)
	return 0
}

func generatePrefixedID(prefix string, numBytes int) (string, error) {
	buf := make([]byte, numBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return prefix + hex.EncodeToString(buf), nil
}
