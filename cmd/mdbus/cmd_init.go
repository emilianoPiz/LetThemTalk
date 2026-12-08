package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/emilianoPiz/LetThemTalk/internal/guardrail"
	"github.com/emilianoPiz/LetThemTalk/internal/transport"
)

// BusState viene persistito atomicamente in <busDir>/.state/bus.json da `mdbus init`.
type BusState struct {
	SchemaVersion int       `json:"schema_version"`
	CreatedAt     time.Time `json:"created_at"`
	BusDir        string    `json:"bus_dir"`
}

func (a *App) runInit(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("init", flag.ContinueOnError)
	var busDir string
	var jsonOut bool

	fs.StringVar(&busDir, "bus", ".mdbus", "path to the mdbus root directory")
	fs.BoolVar(&jsonOut, "json", false, "output result as JSON")

	if code, ok := a.parseFlags(fs, args); !ok {
		return code
	}
	if busDir == "" {
		fmt.Fprintln(a.stderr, "mdbus init: --bus must not be empty")
		return 2
	}

	tr, err := a.newTransport(busDir)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus init: %v\n", err)
		return 1
	}
	if err := tr.Init(ctx); err != nil {
		fmt.Fprintf(a.stderr, "mdbus init: %v\n", err)
		return 1
	}

	if _, err := a.newDedup(busDir, guardrail.DefaultLockTTL); err != nil {
		fmt.Fprintf(a.stderr, "mdbus init: %v\n", err)
		return 1
	}

	absBusDir, err := filepath.Abs(busDir)
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus init: resolve bus path: %v\n", err)
		return 1
	}

	tmpDir := filepath.Join(busDir, transport.DirTemp)
	stateDir := filepath.Join(busDir, transport.DirInternalState)
	if err := transport.ValidateSubdirNoSymlink(busDir, transport.DirTemp); err != nil {
		fmt.Fprintf(a.stderr, "mdbus init: validate tmp dir: %v\n", err)
		return 1
	}
	if err := transport.ValidateSubdirNoSymlink(busDir, transport.DirInternalState); err != nil {
		fmt.Fprintf(a.stderr, "mdbus init: validate state dir: %v\n", err)
		return 1
	}

	statePath := filepath.Join(stateDir, "bus.json")
	createdAt := time.Now().UTC()
	if existingRaw, readErr := transport.ReadLimitedFileNoFollow(statePath, 64<<10); readErr == nil {
		var existing BusState
		if json.Unmarshal(existingRaw, &existing) == nil && !existing.CreatedAt.IsZero() {
			createdAt = existing.CreatedAt.UTC()
		}
	} else if !errors.Is(readErr, os.ErrNotExist) {
		fmt.Fprintf(a.stderr, "mdbus init: read bus state: %v\n", readErr)
		return 1
	}

	state := BusState{
		SchemaVersion: 1,
		CreatedAt:     createdAt,
		BusDir:        absBusDir,
	}

	payload, err := json.MarshalIndent(state, "", "  ")
	if err != nil {
		fmt.Fprintf(a.stderr, "mdbus init: marshal state: %v\n", err)
		return 1
	}
	payload = append(payload, '\n')

	if err := transport.WriteFileAtomic(tmpDir, statePath, payload, 0o640); err != nil {
		fmt.Fprintf(a.stderr, "mdbus init: write bus state: %v\n", err)
		return 1
	}

	if jsonOut {
		fmt.Fprint(a.stdout, string(payload))
		return 0
	}

	fmt.Fprintf(a.stdout, "Initialized mdbus at %s\n", absBusDir)
	return 0
}
