package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/emilianoPiz/LetThemTalk/internal/guardrail"
	"github.com/emilianoPiz/LetThemTalk/internal/transport"
)

// Run è il punto di ingresso testabile della CLI invocato da main() e da cli_test.go.
// Exit code POSIX: 0 = successo, 1 = errore runtime/hook, 2 = errore sintassi/argomenti.
func Run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int {
	return NewApp(stdin, stdout, stderr).Execute(ctx, args)
}

type App struct {
	stdin        io.Reader
	stdout       io.Writer
	stderr       io.Writer
	newTransport func(busDir string) (transport.Transport, error)
	newDedup     func(busDir string, lockTTL time.Duration) (guardrail.DedupStore, error)
}

// NewApp costruisce un'istanza App con le factory predefinite per LocalTransport e FileDedupStore.
func NewApp(stdin io.Reader, stdout, stderr io.Writer) *App {
	if stdin == nil {
		stdin = strings.NewReader("")
	}
	if stdout == nil {
		stdout = io.Discard
	}
	if stderr == nil {
		stderr = io.Discard
	}
	return &App{
		stdin:  stdin,
		stdout: stdout,
		stderr: stderr,
		newTransport: func(busDir string) (transport.Transport, error) {
			return transport.NewLocalTransport(transport.LocalConfig{
				RootDir: busDir,
			})
		},
		newDedup: func(busDir string, lockTTL time.Duration) (guardrail.DedupStore, error) {
			dedupDir := filepath.Join(busDir, transport.DirInternalState, "dedup")
			return guardrail.NewFileDedupStore(dedupDir, lockTTL, time.Now)
		},
	}
}

// Execute instrada il sottocomando CLI e restituisce l'exit code POSIX.
func (a *App) Execute(ctx context.Context, args []string) int {
	if len(args) == 0 {
		a.printUsage(a.stderr)
		return 2
	}

	switch args[0] {
	case "-h", "--help", "help":
		a.printUsage(a.stdout)
		return 0
	case "init":
		return a.runInit(ctx, args[1:])
	case "send":
		return a.runSend(ctx, args[1:])
	case "watch":
		return a.runWatch(ctx, args[1:])
	case "inspect":
		return a.runInspect(ctx, args[1:])
	default:
		fmt.Fprintf(a.stderr, "mdbus: unknown subcommand %q\n\n", args[0])
		a.printUsage(a.stderr)
		return 2
	}
}

func (a *App) printUsage(w io.Writer) {
	fmt.Fprintln(w, "Usage: mdbus <subcommand> [flags]")
	fmt.Fprintln(w, "")
	fmt.Fprintln(w, "Subcommands:")
	fmt.Fprintln(w, "  init     Initialize an mdbus directory layout")
	fmt.Fprintln(w, "  send     Validate and send a message onto the bus")
	fmt.Fprintln(w, "  watch    Poll inbox and execute hook for inbound messages")
	fmt.Fprintln(w, "  inspect  Inspect threads, messages, and dead-letters")
}

// stringSliceFlag implementa flag.Value per flag ripetibili (es. --hook-arg, --folder).
type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	if s == nil {
		return ""
	}
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(val string) error {
	*s = append(*s, val)
	return nil
}

// parseFlags esegue il parsing dei flag di un sottocomando gestendo errori di sintassi (exit 2) e help (exit 0).
func (a *App) parseFlags(fs *flag.FlagSet, args []string) (int, bool) {
	fs.SetOutput(a.stderr)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0, false
		}
		return 2, false
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(a.stderr, "mdbus %s: unexpected positional arguments: %s\n", fs.Name(), strings.Join(fs.Args(), " "))
		return 2, false
	}
	return 0, true
}

// isBusInitialized verifica che il bus sia stato inizializzato prima di invocare newDedup,
// evitando la creazione accidentale di .state/dedup/ su un bus non inizializzato,
// ma riconoscendo anche un bus clonato da Git con solo alcune sottocartelle o bus.json.
func isBusInitialized(busDir string) bool {
	if transport.ValidateSubdirNoSymlink(busDir, "") != nil {
		return false
	}
	if transport.ValidateSubdirNoSymlink(busDir, transport.DirInternalState) == nil {
		stateFile := filepath.Join(busDir, transport.DirInternalState, "bus.json")
		if info, err := os.Lstat(stateFile); err == nil && info.Mode()&os.ModeSymlink == 0 && info.Mode().IsRegular() {
			return true
		}
	}
	markers := []string{
		string(transport.FolderInbox),
		string(transport.FolderOutbox),
		string(transport.FolderProcessed),
		string(transport.FolderDeadLetter),
		transport.DirInternalState,
		filepath.Join(transport.DirInternalState, "dedup"),
	}
	for _, rel := range markers {
		if transport.ValidateSubdirNoSymlink(busDir, rel) == nil {
			return true
		}
	}
	return false
}

const maxHMACKeyBytes = 64 << 10

func resolveHMACKey(keyFileFlag string, keyFileSet bool) ([]byte, int, error) {
	if keyFileSet {
		if strings.TrimSpace(keyFileFlag) == "" {
			return nil, 2, errors.New("--hmac-key-file must not be empty")
		}
		return readHMACKeyFile(keyFileFlag)
	}
	if envFile, ok := os.LookupEnv("MDBUS_HMAC_KEY_FILE"); ok {
		if strings.TrimSpace(envFile) == "" {
			return nil, 2, errors.New("MDBUS_HMAC_KEY_FILE must not be empty")
		}
		return readHMACKeyFile(envFile)
	}
	if envKey, ok := os.LookupEnv("MDBUS_HMAC_KEY"); ok {
		if envKey == "" {
			return nil, 2, errors.New("MDBUS_HMAC_KEY must not be empty")
		}
		return []byte(envKey), 0, nil
	}
	return nil, 0, nil
}

func readHMACKeyFile(path string) ([]byte, int, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, 1, fmt.Errorf("open hmac key file %s: %w", path, err)
	}
	defer f.Close()

	raw, err := io.ReadAll(io.LimitReader(f, maxHMACKeyBytes+1))
	if err != nil {
		return nil, 1, fmt.Errorf("read hmac key file %s: %w", path, err)
	}
	if len(raw) > maxHMACKeyBytes {
		return nil, 2, fmt.Errorf("hmac key file %s exceeds maximum %d bytes", path, maxHMACKeyBytes)
	}
	trimmed := bytes.TrimRight(raw, "\r\n")
	if len(trimmed) == 0 {
		return nil, 2, fmt.Errorf("hmac key file %s must not be empty", path)
	}
	return trimmed, 0, nil
}
