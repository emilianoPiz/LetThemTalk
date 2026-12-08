# IMPLEMENTATION_PLAN.md — `mdbus` (Markdown Agent Alignment Bus)

> Piano di implementazione architetturale per **`mdbus`**: CLI open-source in Go 1.22+ che realizza un bus asincrono di messaggi basato su file Markdown con frontmatter YAML stretto per la comunicazione tra agenti AI di sviluppatori diversi, senza copia-incolla manuale, senza GUI e senza dipendenze esterne.
>
> **Stato del documento**: specifica congelata pronta per esecuzione parallela da parte di **3 worker indipendenti** (`Task 1`, `Task 2`, `Task 3`) con proprietà esclusiva dei file (*disjoint file ownership*).

---

## 1. Panoramica, obiettivi e vincoli tecnologici (`mdbus`)

### 1.1 Obiettivo del sistema
`mdbus` fornisce un bus di scambio messaggi asincrono, auditabile e sicuro su filesystem locale (progettato dietro un'interfaccia `Transport` agnostica rispetto al mezzo). Ogni messaggio è un file `.md` leggibile sia da esseri umani sia da agenti/strumenti automatici, protetto da guardrail obbligatori contro loop infiniti, duplicazioni, frontmatter malformati e tentativi di prompt injection.

### 1.2 Vincoli tecnologici non negoziabili
- **Linguaggio e toolchain**: Go **1.22+**, compilabile in un **binario unico** (`mdbus`), **zero GUI**.
- **Zero dipendenze esterne**: `go.mod` contiene esclusivamente la dichiarazione del modulo e la versione Go, con **zero direttive `require`**:
  ```text
  module github.com/letthemtalk/mdbus

  go 1.22
  ```
  *(Nota: il prefisso `github.com/letthemtalk/mdbus` è il module path canonico adottato nelle firme di questo piano; può essere adattato in `go.mod` e negli import interni solo prima dell'avvio dei worker.)*
- **Whitelist esclusiva della libreria standard Go**:
  - `bufio`, `bytes`, `context`, `crypto/rand`, `crypto/sha256`, `encoding/hex`, `encoding/json`, `errors`, `flag`, `fmt`, `io`, `os`, `os/exec`, `os/signal`, `path/filepath`, `sort`, `strconv`, `strings`, `sync`, `syscall`, `time`.
  - **Vietate** librerie YAML esterne, framework CLI di terze parti, librerie di filesystem watching esterne (es. `fsnotify`) o database esterni.
- **Sicurezza POSIX e assenza di shell**:
  - Tutte le scritture/spostamenti avvengono sullo stesso filesystem (`.tmp/` interno alla directory del bus) per evitare errori cross-device `EXDEV`.
  - L'invocazione di hook esterni in `watch` usa esclusivamente `os/exec.CommandContext` senza mai passare da `/bin/sh -c`.

### 1.3 Formato canonico dei messaggi `.md`
Ogni file messaggio sul bus utilizza estensione `.md` (nome file `<safe-id>.md`) ed è composto da:
1. **Frontmatter YAML stretto**, delimitato da una riga iniziale `---` e da una riga di chiusura `---`, contenente **esattamente** gli 8 campi scalari obbligatori:
   - `id`: identificatore univoco sicuro del messaggio
   - `timestamp`: timestamp RFC3339 / RFC3339Nano normalizzato in UTC
   - `from_agent`: identificatore sicuro dell'agente mittente
   - `to_agent`: identificatore sicuro dell'agente destinatario
   - `thread_id`: identificatore sicuro del thread di conversazione
   - `hop_count`: intero non negativo (`>= 0`)
   - `max_hops`: intero strettamente positivo (`> 0`)
   - `status`: enum (`pending`, `delivered`, `processed`, `failed`, `dead_letter`)
2. **Body Markdown**, costituito da tutti i byte successivi al newline della riga di chiusura `---`, letti e serializzati *verbatim* (inclusi eventuali `---` usati come horizontal rule nel Markdown).

Esempio canonico:

```markdown
---
id: msg-9f2c4a1b8e7d6c50
timestamp: 2026-12-08T09:30:00Z
from_agent: planner-alpha
to_agent: coder-beta
thread_id: thr-a1b2c3d4e5f6
hop_count: 0
max_hops: 5
status: pending
---
# Alignment Request

Proposta di modifica all'interfaccia `Transport`.
```

---

## 2. Albero dei package Go e DAG delle dipendenze

### 2.1 Albero completo del repository

```text
mdbus/
├── go.mod
├── cmd/
│   └── mdbus/
│       ├── main.go          # Entrypoint OS, signal.NotifyContext (SIGINT/SIGTERM), exit code
│       ├── cli.go           # Dispatcher subcommand, struct App, Run/Execute, formattazione output
│       ├── cmd_init.go      # Handler sottocomando `init` + BusState (.state/bus.json)
│       ├── cmd_send.go      # Handler sottocomando `send` + generazione ID/thread crypto/rand
│       ├── cmd_watch.go     # Handler sottocomando `watch` (polling, dedup lifecycle, hook os/exec)
│       ├── cmd_inspect.go   # Handler sottocomando `inspect` (ThreadSummary, InspectReport)
│       └── cli_test.go      # Test unitari in memoria e test end-to-end su tempdir
└── internal/
    ├── message/
    │   ├── types.go         # Status enum, struct Message, costanti, sentinel error
    │   ├── validate.go      # Validazione Status, ValidateIdentifier, Message.Validate
    │   ├── parser.go        # Parser YAML stretto (bufio, strings, strconv, time) + ExtractAgentHint
    │   ├── marshal.go       # Serializzazione deterministica Marshal(Message)
    │   └── message_test.go  # Test parser stretto, round-trip Parse(Marshal), `---` nel body
    ├── transport/
    │   ├── transport.go     # Interfaccia agnostica Transport, Folder, EnvelopeRef, Filter, errori
    │   ├── atomic.go        # WriteFileAtomic, WriteFileAtomicNoClobber, SafeBusFilename, ResolveSafeChild
    │   ├── local.go         # LocalConfig, LocalTransport su inbox/outbox/processed/dead-letter
    │   └── local_test.go    # Test atomici, no-clobber, concorrenza multi-watcher, path-safety
    └── guardrail/
        ├── types.go         # Decision, Config, DefaultConfig, TrustedMetadata, SanitizedPayload, errori
        ├── loop.go          # LoopGuard (Check, NextHop)
        ├── dedup.go         # Interfaccia DedupStore (ClaimStatus) + FileDedupStore (mutex + os.Link + .reclaim + LockTTL)
        ├── sanitize.go      # PayloadSanitizer (nonce boundary, escaping tag, control/ANSI strip)
        ├── pipeline.go      # Pipeline (EvaluateInbound, PrepareOutbound)
        └── guardrail_test.go# Test loop, race dedup, stale lock, prompt injection, dead-letter
```

### 2.2 Grafo aciclico delle dipendenze (DAG)

Le dipendenze tra package interni sono rigorosamente unidirezionali (DAG a 3 livelli, zero cicli possibili):

```text
                       ┌──────────────────┐
                       │    cmd/mdbus     │
                       │ (composition     │
                       │  root & CLI)     │
                       └────┬────┬────┬───┘
                            │    │    │
            ┌───────────────┘    │    └───────────────┐
            ▼                    │                    ▼
┌──────────────────────┐         │        ┌──────────────────────┐
│  internal/guardrail  │         │        │  internal/transport  │
│  (loop, dedup,       │         │        │  (Transport,         │
│   sanitize, pipeline)│         │        │   LocalTransport)    │
└──────────┬───────────┘         │        └──────────┬───────────┘
           │                     │                   │
           └──────────────►┌─────▼──────┐◄───────────┘
                           │  internal/ │
                           │  message   │
                           └─────┬──────┘
                                 │
                                 ▼
                         (Solo Go stdlib)
```

### 2.3 Matrice degli import ammessi

| Package | Può importare (interni) | Import interni **vietati** | Package stdlib tipici |
| :--- | :--- | :--- | :--- |
| `internal/message` | *Nessuno* (foglia pura) | `transport`, `guardrail`, `cmd/mdbus` | `bufio`, `bytes`, `errors`, `fmt`, `io`, `strconv`, `strings`, `time` |
| `internal/transport` | `internal/message` | `guardrail`, `cmd/mdbus` | `context`, `crypto/rand`, `encoding/hex`, `encoding/json`, `errors`, `fmt`, `io`, `os`, `path/filepath`, `sort`, `strings`, `sync`, `time` |
| `internal/guardrail` | `internal/message` | `transport`, `cmd/mdbus` | `bytes`, `context`, `crypto/rand`, `crypto/sha256`, `encoding/hex`, `encoding/json`, `errors`, `fmt`, `os`, `path/filepath`, `strconv`, `strings`, `sync`, `time` |
| `cmd/mdbus` | `internal/message`, `internal/transport`, `internal/guardrail` | — (root binaria) | `bytes`, `context`, `crypto/rand`, `encoding/hex`, `encoding/json`, `errors`, `flag`, `fmt`, `io`, `os`, `os/exec`, `os/signal`, `path/filepath`, `sort`, `strconv`, `strings`, `syscall`, `time` |

---

## 3. Specifiche dettagliate: `internal/message/`

### 3.1 Tipi, costanti ed errori sentinella (`internal/message/types.go`)

```go
package message

import (
	"errors"
	"time"
)

const (
	FrontmatterDelimiter = "---"
	MaxIdentifierLength  = 128
	MaxRawMessageBytes   = 2 << 20 // 2 MiB limite rigido per Parse / ParseReader
)

// Status rappresenta lo stato del ciclo di vita di un messaggio sul bus.
type Status string

const (
	StatusPending    Status = "pending"
	StatusDelivered  Status = "delivered"
	StatusProcessed  Status = "processed"
	StatusFailed     Status = "failed"
	StatusDeadLetter Status = "dead_letter"
)

// Message modella un file .md mdbus con gli 8 campi frontmatter obbligatori e il body Markdown.
type Message struct {
	ID        string    `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	FromAgent string    `json:"from_agent"`
	ToAgent   string    `json:"to_agent"`
	ThreadID  string    `json:"thread_id"`
	HopCount  int       `json:"hop_count"`
	MaxHops   int       `json:"max_hops"`
	Status    Status    `json:"status"`
	Body      string    `json:"body"`
}

var (
	ErrMissingFrontmatter  = errors.New("message: missing opening frontmatter delimiter")
	ErrUnclosedFrontmatter = errors.New("message: unclosed frontmatter delimiter")
	ErrInvalidSyntax       = errors.New("message: invalid frontmatter key-value syntax")
	ErrUnsupportedYAML     = errors.New("message: unsupported nested or non-scalar YAML syntax")
	ErrUnknownField        = errors.New("message: unknown frontmatter field")
	ErrDuplicateField      = errors.New("message: duplicate frontmatter field")
	ErrMissingField        = errors.New("message: missing required frontmatter field")
	ErrInvalidFieldValue   = errors.New("message: invalid frontmatter field value")
	ErrInvalidIdentifier   = errors.New("message: invalid safe identifier")
	ErrMessageTooLarge     = errors.New("message: raw message exceeds maximum allowed size")
)
```

### 3.2 Firme pubbliche di validazione, parsing e serializzazione (`validate.go`, `parser.go`, `marshal.go`)

```go
package message

import "io"

// ValidStatuses restituisce una copia ordinata della slice degli stati ammessi.
func ValidStatuses() []Status

// IsValid verifica che lo Status appartenga all'enum ammesso.
func (s Status) IsValid() bool

// ParseStatus converte e valida una stringa nello Status corrispondente (ErrInvalidFieldValue se ignoto).
func ParseStatus(raw string) (Status, error)

// ValidateIdentifier verifica che id, from_agent, to_agent e thread_id rispettino
// la grammatica sicura: non vuoto, lunghezza <= MaxIdentifierLength, solo caratteri
// ASCII [A-Za-z0-9._-], nessun '/', '\', "..", spazio o carattere '.' iniziale.
// In caso di violazione restituisce ErrInvalidIdentifier.
func ValidateIdentifier(value string) error

// Validate verifica tutti gli invarianti strutturali e semantici di Message:
// - ID, FromAgent, ToAgent, ThreadID validi secondo ValidateIdentifier
// - !Timestamp.IsZero()
// - HopCount >= 0
// - MaxHops > 0
// - Status.IsValid()
// Nota: il controllo di policy HopCount >= MaxHops è demandato a internal/guardrail
// affinché il parser possa leggere messaggi legittimi arrivati a soglia e instradarli in dead-letter/.
func (m Message) Validate() error

// Parse effettua il parsing rigoroso di un documento .md mdbus da slice di byte.
func Parse(raw []byte) (Message, error)

// ParseReader legge fino a MaxRawMessageBytes+1 byte da r (usando io.LimitReader) e delega a Parse.
func ParseReader(r io.Reader) (Message, error)

// ExtractAgentHint estrae in modo best-effort il campo to_agent da un frontmatter
// potenzialmente malformato senza invocare il parser completo (usato da LocalTransport.Poll).
// Restituisce ("", false) se il campo manca o non supera ValidateIdentifier.
func ExtractAgentHint(raw []byte) (string, bool)

// Marshal serializza Message nel formato canonico frontmatter + "---\n" + body.
// Esegue m.Validate() prima di serializzare.
func Marshal(msg Message) ([]byte, error)
```

### 3.3 Grammatica dettagliata del parser YAML stretto (`bufio`, `strings`, `strconv`, `time`)

Il parser in `internal/message/parser.go` **non** usa alcuna libreria YAML: implementa una macchina a stati deterministica basata su `bufio.Reader` / `strings` / `strconv` / `time`:

1. **Guardia dimensione massima**:
   - In `Parse(raw)`: se `len(raw) > MaxRawMessageBytes` -> `ErrMessageTooLarge`.
   - In `ParseReader(r)`: legge con `io.LimitReader(r, MaxRawMessageBytes+1)`; se i byte letti superano `MaxRawMessageBytes` -> `ErrMessageTooLarge`.
2. **Gestione EOL e lettura controllata via `bufio.Reader`**:
   - Per preservare esattamente gli offset byte del body Markdown, il frontmatter viene scandito riga per riga con `bufio.Reader.ReadBytes('\n')` tenendo traccia dei byte consumati (`offset += len(lineBytes)`).
   - Su ciascuna riga del frontmatter si rimuove esattamente un `\n` finale (se presente) e un eventuale `\r` immediatamente precedente (supporto simmetrico LF e CRLF).
3. **Apertura frontmatter**:
   - La **prima riga** del documento deve essere esattamente `"---"` (dopo stripping del solo terminatore EOL).
   - Qualsiasi prefisso (BOM UTF-8 `\xef\xbb\xbf`, spazi prima/dopo `---`, testo introduttivo o file vuoto) fallisce con `ErrMissingFrontmatter`.
4. **Chiusura frontmatter e gestione di `---` nel body Markdown**:
   - La scansione delle righe frontmatter termina immediatamente alla **prima** riga successiva uguale esattamente a `"---"`.
   - Se si raggiunge `io.EOF` prima di incontrare la riga di chiusura `"---"` -> `ErrUnclosedFrontmatter`.
   - Tutti i byte rimanenti a partire da `offset` (immediatamente dopo il `\n` o `\r\n` della riga di chiusura `---`, oppure `""` se la chiusura coincide con EOF) costituiscono `msg.Body` **verbatim**.
   - Di conseguenza, eventuali separatori Markdown `---` presenti all'interno del body non vengono mai interpretati dal parser frontmatter.
5. **Regole riga-per-riga dentro il frontmatter**:
   - **Anti-indentazione / anti-annidamento**: se la riga inizia con `' '` o `'\t'` -> `ErrUnsupportedYAML` (blocca mappe annidate e liste indentate).
   - **Righe vuote e commenti**: se `line == ""` o `strings.HasPrefix(line, "#")` -> `ErrInvalidSyntax`.
   - **Marker/costrutti YAML non ammessi**: righe che iniziano con `"- "` (liste block), `"..."` (document end) -> `ErrUnsupportedYAML`.
   - **Split chiave-valore**: `key, rawVal, ok := strings.Cut(line, ":")`. Se `!ok`, `key == ""` oppure `key != strings.TrimSpace(key)` -> `ErrInvalidSyntax`.
   - **Whitelist chiusa e anti-duplicati**:
     - Le uniche chiavi ammesse sono: `id`, `timestamp`, `from_agent`, `to_agent`, `thread_id`, `hop_count`, `max_hops`, `status`.
     - Chiave fuori whitelist -> `ErrUnknownField` (wrapping con nome chiave).
     - Chiave già incontrata in una mappa `seen map[string]struct{}` -> `ErrDuplicateField`.
   - **Validazione e unquoting del valore scalare**:
     - `val := strings.TrimSpace(rawVal)`.
     - Se `val == ""` -> `ErrInvalidFieldValue`.
     - Se `val` inizia con `|`, `>`, `[`, `{`, `&`, `*`, `!` -> `ErrUnsupportedYAML` (blocca block scalar, flow sequence/map, anchor/alias, YAML tag).
     - Se `val` inizia con `"` oppure `'` :
       - Per `"..."`: richiede almeno 2 caratteri e terminazione con `"`, decodifica con `strconv.Unquote(val)` (errore -> `ErrInvalidSyntax`).
       - Per `'...'`: richiede almeno 2 caratteri, terminazione con `'`, e verifica che al suo interno non esistano apici singoli spuri non escapati (in YAML gli apici singoli interni si escapano esclusivamente come `''`; forme come `'foo' 'bar'` vengono rifiutate con `ErrInvalidSyntax` **prima** dei validatori di campo), poi rimuove gli apici esterni convertendo `''` in `'`.
       - Apici sbilanciati o caratteri spuri dopo la chiusura -> `ErrInvalidSyntax`.
     - Se non quotato, eventuali commenti inline o caratteri non validi vengono catturati dai validatori specifici del campo.
6. **Conversione e controllo cifre ASCII**:
   - `id`, `from_agent`, `to_agent`, `thread_id`: validati con `ValidateIdentifier(val)`.
   - `timestamp`: `t, err := time.Parse(time.RFC3339Nano, val)`; se `err != nil` -> `ErrInvalidFieldValue`; memorizzato come `t.UTC()`.
   - `hop_count`, `max_hops`:
     - Controllo preliminare rigoroso `isASCIIDigits(val)`: verifica esplicitamente `len(val) > 0` e che ogni byte `b` di `val` soddisfi `'0' <= b && b <= '9'`. In questo modo vengono rifiutati stringhe vuote, segni (`+1`, `-1`), underscore YAML (`1_0`), formati esadecimali/ottali (`0x10`, `0o10`), float (`1.0`) e spazi -> `ErrInvalidFieldValue`.
     - Conversione con `strconv.Atoi(val)` (overflow -> `ErrInvalidFieldValue`).
     - In `Validate()` si verifica inoltre `HopCount >= 0` e `MaxHops > 0`.
   - `status`: `ParseStatus(val)`.
7. **Completezza post-chiusura**:
   - Dopo la riga di chiusura `---`, verifica che tutti gli 8 campi siano presenti in `seen`; per il primo campo mancante in ordine canonico restituisce `fmt.Errorf("%w: %s", ErrMissingField, fieldName)`.
   - Esegue infine `msg.Validate()`.

### 3.4 Simmetria `Parse(Marshal(m))`

`Marshal(msg)` segue queste regole deterministiche:
1. Esegue `msg.Validate()`.
2. Scrive `---\n` seguito dagli 8 campi in ordine fisso (`id`, `timestamp`, `from_agent`, `to_agent`, `thread_id`, `hop_count`, `max_hops`, `status`), formattando `Timestamp.UTC().Format(time.RFC3339Nano)` e gli interi con `strconv.Itoa`.
3. Scrive la riga di chiusura `---\n`.
4. Appende `msg.Body` **verbatim** senza aggiungere né rimuovere `\n`.

Poiché `Parse` restituisce verbatim tutto ciò che segue il newline della riga di chiusura `---` (e `Body == ""` se non ci sono byte successivi), **`Parse(Marshal(m))` è garantito identico byte-per-byte su `Body`**, anche quando `Body` è vuoto, non termina con `\n` o contiene più righe `---`, con `Timestamp` normalizzato in UTC.

---

## 4. Specifiche dettagliate: `internal/transport/`

### 4.1 Tipi, errori e interfaccia agnostica `Transport` (`internal/transport/transport.go`)

```go
package transport

import (
	"context"
	"errors"
	"time"

	"github.com/letthemtalk/mdbus/internal/message"
)

type Folder string

const (
	FolderInbox      Folder = "inbox"
	FolderOutbox     Folder = "outbox"
	FolderProcessed  Folder = "processed"
	FolderDeadLetter Folder = "dead-letter"
	DirTemp          string = ".tmp"
	DirInternalState string = ".state"
)

var (
	ErrNotInitialized = errors.New("transport: bus directories not initialized")
	ErrAlreadyExists  = errors.New("transport: message already exists")
	ErrNotFound       = errors.New("transport: envelope not found")
	ErrInvalidPath    = errors.New("transport: unsafe path or identifier")
)

// EnvelopeRef identifica univocamente un file messaggio su una cartella del trasporto.
type EnvelopeRef struct {
	ID         string    `json:"id"`
	Filename   string    `json:"filename"`
	Folder     Folder    `json:"folder"`
	Path       string    `json:"path"`
	ReceivedAt time.Time `json:"received_at"`
}

// InboundEnvelope trasporta i byte grezzi non ancora fidati verso la pipeline guardrail.
type InboundEnvelope struct {
	Ref      EnvelopeRef
	RawBytes []byte
}

// DeadLetterRecord descrive il motivo dello scarto salvato nel file sidecar `.err`.
type DeadLetterRecord struct {
	Code       string    `json:"code"`
	Reason     string    `json:"reason"`
	Agent      string    `json:"agent,omitempty"`
	OriginalID string    `json:"original_id,omitempty"`
	SourceFile string    `json:"source_file"`
	RecordedAt time.Time `json:"recorded_at"`
}

// ListFilter definisce i filtri per `inspect` e per la consultazione del bus.
type ListFilter struct {
	Folders  []Folder
	ThreadID string
	Agent    string
	Status   message.Status
}

// StoredMessage rappresenta un messaggio (valido o malformato) ispezionabile sul bus.
type StoredMessage struct {
	Ref        EnvelopeRef       `json:"ref"`
	Message    *message.Message  `json:"message,omitempty"`
	ParseError string            `json:"parse_error,omitempty"`
	DeadLetter *DeadLetterRecord `json:"dead_letter,omitempty"`
}

// Transport è l'interfaccia agnostica rispetto al mezzo (filesystem locale, git, S3, HTTP, ecc.).
type Transport interface {
	Init(ctx context.Context) error
	Send(ctx context.Context, msg message.Message) (EnvelopeRef, error)
	Poll(ctx context.Context, toAgent string) ([]InboundEnvelope, error)
	Ack(ctx context.Context, ref EnvelopeRef) (EnvelopeRef, error)
	DeadLetter(ctx context.Context, ref EnvelopeRef, rec DeadLetterRecord) (EnvelopeRef, error)
	Drop(ctx context.Context, ref EnvelopeRef) error
	List(ctx context.Context, filter ListFilter) ([]StoredMessage, error)
}
```

### 4.2 Configurazione e implementazione `LocalTransport` (`internal/transport/local.go`)

```go
package transport

import (
	"context"
	"os"
	"sync"

	"github.com/letthemtalk/mdbus/internal/message"
)

type LocalConfig struct {
	RootDir         string
	DirPerm         os.FileMode // default 0o750 se 0
	FilePerm        os.FileMode // default 0o640 se 0
	OutboxStageOnly bool        // default false: Send esegue stage in outbox/ e consegna atomica in inbox/
}

type LocalTransport struct {
	cfg LocalConfig
	mu  sync.Mutex // protegge inizializzazione e operazioni di stato intra-processo
}

func NewLocalTransport(cfg LocalConfig) (*LocalTransport, error)

func (t *LocalTransport) Init(ctx context.Context) error
func (t *LocalTransport) Send(ctx context.Context, msg message.Message) (EnvelopeRef, error)
func (t *LocalTransport) Poll(ctx context.Context, toAgent string) ([]InboundEnvelope, error)
func (t *LocalTransport) Ack(ctx context.Context, ref EnvelopeRef) (EnvelopeRef, error)
func (t *LocalTransport) DeadLetter(ctx context.Context, ref EnvelopeRef, rec DeadLetterRecord) (EnvelopeRef, error)
func (t *LocalTransport) Drop(ctx context.Context, ref EnvelopeRef) error
func (t *LocalTransport) List(ctx context.Context, filter ListFilter) ([]StoredMessage, error)
```

### 4.3 Primitive atomiche e path-safety (`internal/transport/atomic.go`)

```go
package transport

import "os"

// WriteFileAtomic scrive data in un file temporaneo univoco dentro tmpDir (stesso filesystem
// di targetPath), esegue file.Sync(), file.Close(), quindi os.Rename(tmpPath, targetPath)
// e best-effort sync della directory target. Usata per file dove la sovrascrittura è attesa
// (es. .state/bus.json, sidecar .err). Rimuove tmpPath in caso di errore.
func WriteFileAtomic(tmpDir, targetPath string, data []byte, perm os.FileMode) error

// WriteFileAtomicNoClobber scrive data in un file temporaneo univoco dentro tmpDir (stesso filesystem
// di targetPath), esegue file.Sync(), file.Close(), quindi crea il collegamento atomico
// tramite os.Link(tmpPath, targetPath) e rimuove tmpPath.
// Se targetPath esiste già (os.ErrExist), restituisce ErrAlreadyExists senza sovrascrivere (zero TOCTOU).
func WriteFileAtomicNoClobber(tmpDir, targetPath string, data []byte, perm os.FileMode) error

// SafeBusFilename valida id con message.ValidateIdentifier(id) e restituisce "<id>.md"
// garantendo assenza di separatori di directory o path traversal (ErrInvalidPath se non sicuro).
func SafeBusFilename(id string) (string, error)

// ResolveSafeChild verifica che name sia un singolo componente di filename sicuro
// (non vuoto, diverso da "." e "..", filepath.Base(name) == name, privo di separatori '/' o '\')
// e che il percorso risolto con filepath.Abs/filepath.Clean resti strettamente contenuto
// entro parentDir verificando che filepath.Rel(parentAbs, childAbs) non inizi con "..".
// Nota: NON usa strings.Contains(name, "..") grezzo perché ValidateIdentifier("foo.") è valido
// e genera legittimamente il filename "foo..md".
func ResolveSafeChild(parentDir, name string) (string, error)
```

### 4.4 Layout delle directory e flusso operativo del trasporto locale

```text
<busRoot>/
├── .tmp/           # Staging temporaneo sullo stesso filesystem (zero EXDEV)
├── .state/         # Metadati di bus (.state/bus.json) e stato dedup (.state/dedup/)
├── outbox/         # Commit iniziale no-clobber di Send (o staging persistente se OutboxStageOnly=true)
├── inbox/          # Coda di consegna osservata da Poll / watch
├── processed/      # Messaggi elaborati con successo (Ack)
└── dead-letter/    # Messaggi scartati (malformati, loop, duplicati, errori hook) + sidecar <file>.err
```

#### Flusso di staging atomico no-clobber (`os.Link` + `os.Remove`) e gestione concorrenza
1. **Perché `os.Link` + `os.Remove` invece di `os.Rename` in `Send` e `DeadLetter`**:
   - Su sistemi POSIX `os.Rename(src, dst)` **sovrascrive silenziosamente** `dst` se `dst` esiste già, creando una finestra TOCTOU anche qualora si controllasse prima `os.Stat`.
   - `WriteFileAtomicNoClobber` crea il file temporaneo univoco in `.tmp/` tramite `os.CreateTemp(tmpDir, ".stage-*.tmp")`, imposta `perm`, scrive i byte completi, esegue `Sync()` + `Close()`, poi chiama `os.Link(tmpPath, targetPath)` e infine `os.Remove(tmpPath)`.
   - `os.Link` è atomico a livello di kernel: fallisce con `os.ErrExist` se `targetPath` esiste già, senza mai sovrascrivere un messaggio esistente.
2. **Flusso `Send(ctx, msg)`**:
   - Valida `msg.Validate()`, calcola `filename, err := SafeBusFilename(msg.ID)` e serializza via `message.Marshal(msg)`.
   - **Fase 1 (Outbox commit)**: `WriteFileAtomicNoClobber(tmpDir, outboxPath, payload, FilePerm)`. Se esiste già -> `ErrAlreadyExists`.
   - **Fase 2 (Consegna Outbox -> Inbox)**:
     - Se `OutboxStageOnly == true`: il file rimane in `outbox/` e viene restituito `EnvelopeRef{Folder: FolderOutbox, ...}`.
     - Se `OutboxStageOnly == false`: esegue `os.Link(outboxPath, inboxPath)`. Se `os.Link` fallisce (es. `os.ErrExist` -> `ErrAlreadyExists`), rimuove `outboxPath` in cleanup e restituisce l'errore. A link riuscito rimuove `outboxPath` (`os.Remove(outboxPath)`), esegue best-effort sync di `inbox/` e restituisce `EnvelopeRef{Folder: FolderInbox, ...}`.
3. **Flusso `Poll(ctx, toAgent)`**:
   - Verifica esistenza di `inbox/` (`ErrNotInitialized` se mancante).
   - Legge le entry con `os.ReadDir`, scartando directory, file che iniziano con `.` e file senza estensione `.md`.
   - Ordina deterministicamente per `(ModTime crescente, Filename crescente)`. Se tra `ReadDir`, `Entry.Info()` e `os.ReadFile` un altro watcher sposta il file (`os.ErrNotExist`), salta l'entry senza errore.
   - Legge fino a `message.MaxRawMessageBytes+1` byte per file.
   - Se `toAgent != ""`: invoca `message.ExtractAgentHint(raw)`:
     - Se `hintOk && hintAgent != toAgent`: il file appartiene a un altro agente e rimane in `inbox/`.
     - Se `hintOk && hintAgent == toAgent` oppure `!hintOk` (header malformato): include l'`InboundEnvelope` affinché la pipeline guardrail di `watch` possa validarlo o spostarlo in `dead-letter/`.
4. **Concorrenza multi-watcher in `Ack(ctx, ref)`**:
   - Verifica `ref.Filename` tramite `ResolveSafeChild(inboxDir, ref.Filename)` e controlla `filepath.Clean(ref.Path) == resolvedPath`.
   - Sposta atomicamente il file in `processed/` tramite `os.Rename(ref.Path, processedPath)` (qui `processed/` contiene messaggi univoci già validati; se `os.Rename` fallisce con `os.ErrNotExist` perché un watcher concorrente ha già spostato il file, mappa l'errore in `ErrNotFound`).
5. **Preservazione prove e collision suffix in `DeadLetter(ctx, ref, rec)`**:
   - Verifica `ref.Filename` tramite `ResolveSafeChild` rispetto a `inbox/` (o `outbox/`) e controlla `filepath.Clean(ref.Path) == resolvedPath`.
   - Non riscrive né altera i byte originali del file `.md`.
   - Tenta `os.Link(ref.Path, targetPath)`. Se `os.ErrNotExist` sul sorgente -> `ErrNotFound`.
   - Se `targetPath` esiste già in `dead-letter/` (`os.ErrExist`), genera un nome con suffisso univoco inserito prima di `.md`:
     `<base>.<UTC-20060102T150405.000000000Z>-<4hex>.md`
     (timestamp UTC ad alta risoluzione + 2 byte `crypto/rand` in hex), riprovando `os.Link` così da non sovrascrivere mai prove di precedenti scarti.
   - Rimuove `ref.Path` dopo il link riuscito e scrive atomicamente il sidecar `<deadLetterMsgPath>.err` in JSON con `WriteFileAtomic`.
6. **Rimozione duplicati in `Drop(ctx, ref)`**:
   - Verifica `ref.Filename` tramite `ResolveSafeChild(inboxDir, ref.Filename)` e controlla `filepath.Clean(ref.Path) == resolvedPath`.
   - Esegue `os.Remove(ref.Path)`, mappando `os.ErrNotExist` a `ErrNotFound`. Utilizzato quando `DuplicateToDeadLetter == false`.
7. **Ispezione in `List(ctx, filter)`**:
   - Scansiona le cartelle richieste (default: tutte e 4: `inbox`, `outbox`, `processed`, `dead-letter`), deduplicando `filter.Folders` qualora contenga voci ripetute.
   - Per ogni `.md`, esegue `message.Parse(raw)`: in caso di errore valorizza `StoredMessage.ParseError` senza interrompere l'elenco; se esiste il sidecar `<path>.err`, lo decodifica in `StoredMessage.DeadLetter`.
   - Applica `ThreadID`, `Agent` (`FromAgent == Agent || ToAgent == Agent`) e `Status`, ordinando cronologicamente per `Message.Timestamp` (o `Ref.ReceivedAt` se `ParseError != ""`).

---

## 5. Specifiche dettagliate: `internal/guardrail/`

### 5.1 Tipi, configurazione, decisione ed errori (`internal/guardrail/types.go`)

```go
package guardrail

import (
	"errors"
	"time"

	"github.com/letthemtalk/mdbus/internal/message"
)

type Decision string

const (
	DecisionAllow         Decision = "allow"
	DecisionDeadLetter    Decision = "dead_letter"
	DecisionDropDuplicate Decision = "drop_duplicate"
	DecisionSkipInFlight  Decision = "skip_in_flight"
)

type ClaimStatus string

const (
	ClaimAcquired    ClaimStatus = "acquired"
	ClaimAlreadySeen ClaimStatus = "already_seen"
	ClaimInFlight    ClaimStatus = "in_flight"
)

var (
	ErrLoopDetected     = errors.New("guardrail: infinite loop detected (hop_count >= max_hops)")
	ErrInvalidHopBounds = errors.New("guardrail: invalid hop_count or max_hops")
	ErrDuplicateID      = errors.New("guardrail: duplicate message id")
	ErrPayloadTooLarge  = errors.New("guardrail: payload body exceeds maximum bytes")
	ErrEmptyHookInput   = errors.New("guardrail: empty raw message")
)

type Config struct {
	MaxBodyBytes          int              // default 1 << 20 (1 MiB)
	DuplicateToDeadLetter bool             // default true
	LockTTL               time.Duration    // default 5 * time.Minute
	StripControlChars     bool             // default true
	NeutralizePromptTags  bool             // default true
	Now                   func() time.Time // default time.Now
}

// DefaultConfig restituisce la configurazione predefinita sicura per tutti i guardrail.
func DefaultConfig() Config

// TrustedMetadata espone esclusivamente i campi frontmatter già validati dal parser stretto.
type TrustedMetadata struct {
	ID        string         `json:"id"`
	Timestamp time.Time      `json:"timestamp"`
	FromAgent string         `json:"from_agent"`
	ToAgent   string         `json:"to_agent"`
	ThreadID  string         `json:"thread_id"`
	HopCount  int            `json:"hop_count"`
	MaxHops   int            `json:"max_hops"`
	Status    message.Status `json:"status"`
}

// SanitizedPayload separa nettamente i metadati fidati dal contenuto untrusted isolato.
type SanitizedPayload struct {
	Metadata         TrustedMetadata `json:"trusted_metadata"`
	BoundaryNonce    string          `json:"boundary_nonce"`
	IsolatedEnvelope string          `json:"isolated_envelope"`
	SanitizedBody    string          `json:"sanitized_body"`
	BodySHA256       string          `json:"body_sha256"`
	ModFlags         []string        `json:"mod_flags,omitempty"`
}

// EvaluationResult rappresenta l'esito deterministico della pipeline guardrail.
type EvaluationResult struct {
	Decision  Decision
	Code      string
	Reason    string
	Message   *message.Message
	Sanitized *SanitizedPayload
	Err       error
	ClaimedID string // valorizzato ogniqualvolta DedupStore.Claim ha restituito ClaimAcquired
}
```

Valori di `DefaultConfig()`:
- `MaxBodyBytes: 1 << 20` (1 MiB)
- `DuplicateToDeadLetter: true`
- `LockTTL: 5 * time.Minute`
- `StripControlChars: true`
- `NeutralizePromptTags: true`
- `Now: time.Now`

### 5.2 Blocco dei loop infiniti (`internal/guardrail/loop.go`)

```go
package guardrail

import "github.com/letthemtalk/mdbus/internal/message"

type LoopGuard struct{}

func NewLoopGuard() *LoopGuard

// Check verifica che MaxHops > 0 e HopCount >= 0 (altrimenti ErrInvalidHopBounds)
// e che HopCount < MaxHops (altrimenti ErrLoopDetected).
func (g *LoopGuard) Check(msg message.Message) error

// NextHop valida msg tramite Check, calcola next.HopCount = msg.HopCount + 1 su una copia
// e verifica nuovamente next.HopCount < next.MaxHops (restituendo ErrLoopDetected altrimenti).
func (g *LoopGuard) NextHop(msg message.Message) (message.Message, error)
```

#### Esempio numerico coerente della semantica `Check` / `NextHop`:
- **Caso `max_hops = 1`**:
  - Invio iniziale con `hop_count = 0`: `Check` passa (`0 < 1`), consentendo esattamente **1 consegna diretta** all'agente destinatario.
  - Tentativo di inoltro tramite `NextHop`: incrementa `0 -> 1`, verifica `1 < 1` -> **fallisce con `ErrLoopDetected`** (impedendo l'emissione di un messaggio con `hop_count = 1 >= 1` che il ricevente scarterebbe).
- **Caso `max_hops = 2`**:
  - Invio iniziale (`hop_count = 0`): `Check` passa (`0 < 2`).
  - Primo inoltro tramite `NextHop`: produce `hop_count = 1`; verifica `1 < 2` -> **ok**.
  - Secondo inoltro tramite `NextHop`: calcolerebbe `hop_count = 2`; verifica `2 < 2` -> **fallisce con `ErrLoopDetected`**.

### 5.3 Deduplicazione per `id` e stale-lock recovery (`internal/guardrail/dedup.go`)

```go
package guardrail

import (
	"context"
	"sync"
	"time"
)

type DedupRecord struct {
	MessageID  string    `json:"message_id"`
	ThreadID   string    `json:"thread_id,omitempty"`
	FromAgent  string    `json:"from_agent,omitempty"`
	ToAgent    string    `json:"to_agent,omitempty"`
	Outcome    string    `json:"outcome"` // "processed" | "dead_letter"
	RecordedAt time.Time `json:"recorded_at"`
}

// DedupStore garantisce elaborazione at-most-once per MessageID anche tra processi concorrenti.
type DedupStore interface {
	Claim(ctx context.Context, id string) (ClaimStatus, error)
	Commit(ctx context.Context, rec DedupRecord) error
	Release(ctx context.Context, id string) error
	Has(ctx context.Context, id string) (bool, error)
	Seed(ctx context.Context, dirs ...string) (int, error)
}

// FileDedupStore implementa DedupStore su filesystem locale senza finestre TOCTOU combinando:
// 1) sync.Mutex + mappa inFlight per mutua esclusione intra-processo;
// 2) lock file atomico (<dedupDir>/<sha256(id)>.lock) scritto prima su temp file in s.dir
//    (JSON con pid + acquired_at, Sync + Close) e poi collegato con os.Link + os.Remove(tmpPath);
// 3) ri-verifica post-lock di <hash>.seen contro race Claim vs Commit;
// 4) stale-lock recovery serializzato tramite <hash>.reclaim via os.Link + controllo LockTTL;
// 5) marker persistente (<dedupDir>/<sha256(id)>.seen) scritto via temp file + os.Rename atomico.
type FileDedupStore struct {
	dir      string
	lockTTL  time.Duration
	now      func() time.Time
	mu       sync.Mutex
	inFlight map[string]struct{}
}

// NewFileDedupStore inizializza dedupDir (es. "<busRoot>/.state/dedup/") con os.MkdirAll.
// Se lockTTL <= 0 usa il default 5 * time.Minute. Se now == nil usa time.Now
// (iniettabile dai test per verificare deterministicamente la scadenza di LockTTL).
func NewFileDedupStore(dedupDir string, lockTTL time.Duration, now func() time.Time) (*FileDedupStore, error)

func (s *FileDedupStore) Claim(ctx context.Context, id string) (ClaimStatus, error)
func (s *FileDedupStore) Commit(ctx context.Context, rec DedupRecord) error
func (s *FileDedupStore) Release(ctx context.Context, id string) error
func (s *FileDedupStore) Has(ctx context.Context, id string) (bool, error)
func (s *FileDedupStore) Seed(ctx context.Context, dirs ...string) (int, error)
```

#### Meccanica dettagliata di `FileDedupStore` (zero finestre TOCTOU):
- **Chiave sicura su filesystem**: ogni `id` viene mappato via `sha256.Sum256([]byte(id))` -> hex 64 caratteri (`<hash>.lock`, `<hash>.reclaim`, `<hash>.seen`), evitando qualsiasi problema di lunghezza o caratteri speciali nel filesystem.
- **Scrittura atomica di `.lock` senza finestra 0-byte**:
  - Invece di aprire direttamente `lockPath` con `O_CREATE|O_EXCL` e scrivere successivamente (che lascerebbe una finestra 0-byte leggibile da processi concorrenti), `FileDedupStore` crea prima un file temporaneo univoco in `s.dir`, scrive il JSON completo `{"pid": <os.Getpid()>, "message_id": "...", "acquired_at": "<RFC3339Nano UTC>"}`, esegue `Sync()` + `Close()` e collega atomicamente `os.Link(tmpPath, lockPath)` rimuovendo poi `tmpPath`.
- **Distinzione netta dei ritorni di `Claim`**:
  - `ClaimAlreadySeen`: **solo** quando esiste `<hash>.seen`.
  - `ClaimInFlight`: quando `id` è già presente in `inFlight`, oppure esiste `<hash>.lock` valido (non scaduto rispetto a `lockTTL`), oppure un altro worker detiene `<hash>.reclaim`.
  - `ClaimAcquired`: quando `<hash>.lock` è stato acquisito e `<hash>.seen` non esiste.
- **Ri-verifica `.seen` post-lock (race `Claim` vs `Commit`)**:
  - Subito dopo aver collegato con successo `<hash>.lock`, `Claim` esegue nuovamente `os.Stat(seenPath)`: se `<hash>.seen` è comparso nel frattempo (perché un processo concorrente ha completato `Commit` e rimosso `.lock` prima del nostro `os.Link`), `Claim` rimuove `<hash>.lock`, cancella `id` da `inFlight` e restituisce `ClaimAlreadySeen`.
- **Stale-lock recovery serializzato tramite `<hash>.reclaim`**:
  - Se `Claim` trova `<hash>.lock` già esistente (`os.ErrExist`), legge `acquired_at` dal JSON (con fallback su `stat.ModTime()` se non leggibile) e confronta con `now()`.
  - Se non è scaduto (`now().Sub(lockTime) <= lockTTL`), cancella `id` da `inFlight` e restituisce `ClaimInFlight`.
  - Se è scaduto (`now().Sub(lockTime) > lockTTL`), tenta di acquisire atomicamente `<hash>.reclaim` tramite temp file + `Sync()` + `Close()` + `os.Link(tmpReclaim, reclaimPath)` (applicando un fallback di scadenza rispetto a `lockTTL` anche se `.reclaim` risultasse orfano).
  - **Chi vince `.reclaim`**: rilegge `<hash>.lock`, verifica che sia **ancora** scaduto (nel caso un altro processo lo abbia appena rinnovato), rimuove `<hash>.lock`, tenta l'acquisizione di `<hash>.lock` via `os.Link` (seguita dalla ri-verifica `os.Stat(seenPath)`) e infine rimuove `<hash>.reclaim`.
  - **Chi perde `.reclaim`**: **non** tocca né rimuove `<hash>.lock` e restituisce immediatamente `ClaimInFlight`.
- **Scrittura atomica `.seen` in `Commit`**:
  - Serializza `DedupRecord` in JSON, scrive su file temporaneo univoco in `s.dir`, esegue `Sync()` + `Close()` e sposta atomicamente su `<hash>.seen` con `os.Rename`.
  - Rimuove `<hash>.lock` e cancella `id` da `inFlight`.
- **`Release(ctx, id)`**:
  - Rimuove `<hash>.lock` (ignorando `os.ErrNotExist`) e cancella `id` da `inFlight`, consentendo il retry al poll successivo in caso di errore transitorio o race benigna.
- **`Seed(ctx, dirs...)`**:
  - Scansiona i file `.md` nelle directory fornite (tipicamente `processed/` e `dead-letter/`). Per ogni file valido (`message.Parse`), se `<hash>.seen` non esiste ancora, lo crea atomicamente e incrementa il contatore restituito. Ignora file malformati privi di `id` valido.

### 5.4 Sanitizzazione e isolamento del payload (`internal/guardrail/sanitize.go`)

```go
package guardrail

import "github.com/letthemtalk/mdbus/internal/message"

type PayloadSanitizer struct {
	maxBodyBytes         int
	stripControlChars    bool
	neutralizePromptTags bool
}

func NewPayloadSanitizer(cfg Config) *PayloadSanitizer

// Sanitize applica l'isolamento anti-prompt-injection:
// 1) Controlla len(msg.Body) <= maxBodyBytes (altrimenti ErrPayloadTooLarge).
// 2) Calcola BodySHA256 sul body originale prima della sanitizzazione.
// 3) Se stripControlChars == true: rimuove sequenze ANSI CSI/OSC (\x1b[..., \x1b]...)
//    e caratteri di controllo ASCII (0x00-0x08, 0x0B, 0x0C, 0x0E-0x1F, 0x7F),
//    preservando \n, \r, \t; registra flag in ModFlags (es. "stripped_ansi", "stripped_control_chars").
// 4) Se neutralizePromptTags == true: applica escaping case-insensitive su marcatori
//    di breakout (`<<<MDBUS_`, `<<<END_MDBUS_`) e prefissi di apertura tag istruzionali comuni
//    (`<system`, `</system`, `<developer`, `</developer`, `<instructions`, `</instructions`
//    seguiti da `>`, spazio, tab o newline) sostituendo `<` con `&lt;` oppure inserendo
//    prefisso escaped; registra "neutralized_prompt_tags" in ModFlags.
// 5) Genera un nonce crittografico per-messaggio (16 byte crypto/rand -> 32 hex char) e costruisce
//    IsolatedEnvelope incapsulando SanitizedBody tra boundary unici, garantendo `\n` prima del
//    delimitatore finale quando SanitizedBody non termina già con `\n`:
//      <<<MDBUS_UNTRUSTED_PAYLOAD_<nonce>>>
//      <SanitizedBody>
//      <<<END_MDBUS_UNTRUSTED_PAYLOAD_<nonce>>>
// 6) Popola TrustedMetadata separatamente dal contenuto untrusted.
func (s *PayloadSanitizer) Sanitize(msg message.Message) (SanitizedPayload, error)
```

### 5.5 Pipeline unificata (`internal/guardrail/pipeline.go`)

```go
package guardrail

import (
	"context"

	"github.com/letthemtalk/mdbus/internal/message"
)

type Pipeline struct {
	cfg       Config
	loop      *LoopGuard
	dedup     DedupStore
	sanitizer *PayloadSanitizer
}

func NewPipeline(cfg Config, dedup DedupStore) (*Pipeline, error)

// EvaluateInbound esegue i guardrail in ordine rigoroso con chiara ownership del lock dedup.
// IMPORTANTE: EvaluateInbound chiama SOLO dedup.Claim (MAI Commit o Release).
func (p *Pipeline) EvaluateInbound(ctx context.Context, raw []byte, sourceName string) EvaluationResult

// PrepareOutbound valida un messaggio prima dell'invio con `send`.
func (p *Pipeline) PrepareOutbound(ctx context.Context, msg message.Message, forward bool) (message.Message, error)
```

#### Ordine rigoroso di `EvaluateInbound` e ownership `Claim` / `Commit` / `Release`
1. **Controllo input e parsing stretto**:
   - Se `len(bytes.TrimSpace(raw)) == 0` o `message.Parse(raw)` fallisce -> `EvaluationResult{Decision: DecisionDeadLetter, Code: "INVALID_FRONTMATTER", Reason: ..., Err: err, ClaimedID: ""}`.
2. **Acquisizione dedup (`dedup.Claim`)**:
   - Chiama `status, err := p.dedup.Claim(ctx, msg.ID)`.
   - Se `err != nil`: restituisce errore strutturato senza `ClaimedID` (`DecisionDeadLetter` o errore operativo propagato in `Err`, `ClaimedID: ""`).
   - Se `status == ClaimInFlight` (lock attivo di altro worker o sessione entro `LockTTL`):
     - Restituisce `EvaluationResult{Decision: DecisionSkipInFlight, Code: "IN_FLIGHT", Reason: "...", Message: &msg, ClaimedID: ""}`. Il chiamante (`cmd_watch`) lascia il file intatto in `inbox/`.
   - Se `status == ClaimAlreadySeen` (marker `.seen` già committato):
     - Se `p.cfg.DuplicateToDeadLetter == true`: `DecisionDeadLetter` (`Code: "DUPLICATE_MESSAGE_ID"`, `Message: &msg`, `Err: ErrDuplicateID`, `ClaimedID: ""`).
     - Se `p.cfg.DuplicateToDeadLetter == false`: `DecisionDropDuplicate` (`Code: "DUPLICATE_MESSAGE_ID"`, `Message: &msg`, `Err: ErrDuplicateID`, `ClaimedID: ""`).
   - Se `status == ClaimAcquired`: da questo punto in poi **`EvaluationResult.ClaimedID` è sempre impostato a `msg.ID`**.
3. **Controllo loop (`loop.Check(msg)`)**:
   - Se fallisce -> `EvaluationResult{Decision: DecisionDeadLetter, Code: "HOP_LIMIT_EXCEEDED", Message: &msg, Err: err, ClaimedID: msg.ID}`.
4. **Sanitizzazione (`sanitizer.Sanitize(msg)`)**:
   - Se fallisce (es. `ErrPayloadTooLarge`) -> `EvaluationResult{Decision: DecisionDeadLetter, Code: "PAYLOAD_REJECTED", Message: &msg, Err: err, ClaimedID: msg.ID}`.
5. **Esito positivo**:
   - `EvaluationResult{Decision: DecisionAllow, Code: "OK", Message: &msg, Sanitized: &sanitized, ClaimedID: msg.ID}`.

**Regola di ownership**: `EvaluateInbound` chiama **solo** `Claim`. Ogniqualvolta `Claim` restituisce `ClaimAcquired`, `ClaimedID` è valorizzato e il chiamante (`cmd_watch`) è l'unico responsabile di chiudere il ciclo chiamando `dedup.Commit(...)` dopo `Ack` / `DeadLetter` riuscito, oppure `dedup.Release(...)` in caso di errore hook ritentabile o race benigna `transport.ErrNotFound`.

#### Flusso `PrepareOutbound(ctx, msg, forward)`
1. `if err := msg.Validate(); err != nil { return message.Message{}, err }`
2. `if len(msg.Body) > p.cfg.MaxBodyBytes { return message.Message{}, ErrPayloadTooLarge }`
3. Se `p.dedup != nil`: verifica `seen, err := p.dedup.Has(ctx, msg.ID)`; se `seen` -> `ErrDuplicateID`.
4. Se `forward == true`: `return p.loop.NextHop(msg)`; altrimenti `if err := p.loop.Check(msg); err != nil { return message.Message{}, err }; return msg, nil`.

---

## 6. Specifiche dettagliate: `cmd/mdbus/`

### 6.1 Entrypoint, dispatcher e struttura `App` (`main.go`, `cli.go`)

```go
package main

import (
	"context"
	"io"

	"github.com/letthemtalk/mdbus/internal/guardrail"
	"github.com/letthemtalk/mdbus/internal/transport"
)

// Run è il punto di ingresso testabile della CLI invocato da main() e da cli_test.go.
// Exit code POSIX: 0 = successo, 1 = errore runtime/hook, 2 = errore sintassi/argomenti.
func Run(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer) int

type App struct {
	stdin        io.Reader
	stdout       io.Writer
	stderr       io.Writer
	newTransport func(busDir string) (transport.Transport, error)
	newDedup     func(busDir string) (guardrail.DedupStore, error) // default: NewFileDedupStore(..., 5*time.Minute, time.Now)
}

func NewApp(stdin io.Reader, stdout, stderr io.Writer) *App
func (a *App) Execute(ctx context.Context, args []string) int

func (a *App) runInit(ctx context.Context, args []string) int
func (a *App) runSend(ctx context.Context, args []string) int
func (a *App) runWatch(ctx context.Context, args []string) int
func (a *App) runInspect(ctx context.Context, args []string) int
```

### 6.2 Sottocomando `init` (`cmd_init.go`)

```go
package main

import (
	"context"
	"time"
)

// BusState viene persistito atomicamente in <busDir>/.state/bus.json da `mdbus init`.
type BusState struct {
	SchemaVersion int       `json:"schema_version"`
	CreatedAt     time.Time `json:"created_at"`
	BusDir        string    `json:"bus_dir"`
}

func (a *App) runInit(ctx context.Context, args []string) int
```

- **Flag**:
  - `--bus <path>` (default `".mdbus"`)
  - `--json` (default `false`)
- **Comportamento**:
  - Istanzia `transport` via `a.newTransport(busDir)` ed esegue `t.Init(ctx)` (creando `inbox/`, `outbox/`, `processed/`, `dead-letter/`, `.tmp/`, `.state/`).
  - Istanzia `dedup` via `a.newDedup(busDir)` (che crea `.state/dedup/`).
  - Scrive atomicamente `<busDir>/.state/bus.json` con `BusState{SchemaVersion: 1, CreatedAt: time.Now().UTC(), BusDir: absBusDir}` tramite `transport.WriteFileAtomic` (usando `<busDir>/.tmp`).
  - Operazione idempotente su directory già inizializzate (se `.state/bus.json` esiste già può preservare `CreatedAt` originale o aggiornare solo se assente).

### 6.3 Sottocomando `send` (`cmd_send.go`)

```go
package main

import "context"

func (a *App) runSend(ctx context.Context, args []string) int
```

- **Flag**:
  - `--bus <path>` (default `".mdbus"`)
  - `--from <agent>` (**obbligatorio**)
  - `--to <agent>` (**obbligatorio**)
  - `--thread <thread_id>` (opzionale; se omesso genera `thr-<12hex>` via `crypto/rand`)
  - `--id <msg_id>` (opzionale; se omesso genera `msg-<16hex>` via `crypto/rand`)
  - `--hop-count <int>` (default `0`)
  - `--max-hops <int>` (default `5`)
  - `--forward` (default `false`: se `true`, `PrepareOutbound` applica `LoopGuard.NextHop` incrementando `hop_count`)
  - `--status <status>` (default `"pending"`)
  - `--body <text>` / `--body-file <path>` (mutualmente esclusivi; `--body-file -` legge da `a.stdin`)
  - `--json` (default `false`)
- **Comportamento**:
  - Valida i flag obbligatori (se mancanti o conflitto `--body` + `--body-file` -> exit code `2`).
  - Verifica preliminarmente che il bus sia già inizializzato (esistenza di `.state/bus.json` oppure delle directory `inbox/` e `outbox/` sotto `busDir`) **prima** di invocare `a.newDedup(busDir)`, evitando di creare `.state/dedup/` come side-effect su un bus non inizializzato (in caso contrario restituisce `transport.ErrNotInitialized` con exit code `1`).
  - Costruisce `message.Message` con `Timestamp = time.Now().UTC()`.
  - Esegue `pipeline.PrepareOutbound(ctx, msg, forward)` e quindi `tr.Send(ctx, preparedMsg)`.
  - Stampa su `a.stdout` riepilogo testuale o JSON con `EnvelopeRef` e metadati.

### 6.4 Sottocomando `watch`, sicurezza hook e lifecycle dedup (`cmd_watch.go`)

```go
package main

import (
	"context"
	"time"

	"github.com/letthemtalk/mdbus/internal/guardrail"
)

type HookInput struct {
	Metadata         guardrail.TrustedMetadata `json:"trusted_metadata"`
	BoundaryNonce    string                    `json:"boundary_nonce"`
	IsolatedEnvelope string                    `json:"isolated_envelope"`
	BodySHA256       string                    `json:"body_sha256"`
	BusDir           string                    `json:"bus_dir"`
	SourceFile       string                    `json:"source_file"`
}

func executeHook(ctx context.Context, hookBin string, hookArgs []string, input HookInput, timeout time.Duration) error

func (a *App) runWatch(ctx context.Context, args []string) int
```

- **Flag**:
  - `--bus <path>` (default `".mdbus"`)
  - `--agent <agent>` (**obbligatorio**, validato con `message.ValidateIdentifier`)
  - `--hook <executable>` (**obbligatorio**)
  - `--hook-arg <value>` (ripetibile: slice statica di argomenti passati a `exec.CommandContext`)
  - `--interval <duration>` (default `1s`, deve essere `> 0`)
  - `--hook-timeout <duration>` (default `30s`, deve essere `> 0`)
  - `--once` (default `false`: esegue un solo ciclo di polling e ritorna)
  - `--dead-letter-on-hook-error` (default `false`)
  - `--json` (default `false`: emette eventi NDJSON su `a.stdout`)
- **Sicurezza esecuzione hook (`executeHook`)**:
  - Applica `hookCtx, cancel := context.WithTimeout(ctx, timeout)` (con `defer cancel()`).
  - Esegue **esclusivamente** `exec.CommandContext(hookCtx, hookBin, hookArgs...)`: **vietato** invocare `sh -c`, **vietato** interpolare `Body`, `ID`, `ThreadID` o altri campi del messaggio nella riga di comando o negli argomenti.
  - Serializza `HookInput` in JSON e lo fornisce su `cmd.Stdin`.
  - Costruisce un ambiente sicuro esportando esclusivamente i metadati già validati dal parser:
    - `MDBUS_MSG_ID`
    - `MDBUS_THREAD_ID`
    - `MDBUS_FROM_AGENT`
    - `MDBUS_TO_AGENT`
    - `MDBUS_HOP_COUNT`
    - `MDBUS_MAX_HOPS`
    - `MDBUS_STATUS`
    - `MDBUS_BODY_SHA256`
  - Il body grezzo o sanitizzato **non** viene mai passato tramite variabili d'ambiente.
- **Flusso completo del loop `watch` e lifecycle dedup**:
  1. **Seed iniziale**: prima di iniziare il polling, invoca `dedup.Seed(ctx, filepath.Join(busDir, string(transport.FolderProcessed)), filepath.Join(busDir, string(transport.FolderDeadLetter)))` per sincronizzare `.state/dedup/` con eventuali file preesistenti.
  2. **Ciclo di polling**: esegue subito un primo ciclo; se `--once == true` termina con `0` (o `1` su errore fatale di trasporto); altrimenti attende con `time.NewTicker(interval)` in `select` con `ctx.Done()` (`SIGINT`/`SIGTERM` gestiti in `main.go` via `signal.NotifyContext`).
  3. **Valutazione di ogni `InboundEnvelope` restituito da `tr.Poll(ctx, agent)`**:
     - Chiama `res := pipeline.EvaluateInbound(ctx, env.RawBytes, env.Ref.Filename)`.
     - **Caso `guardrail.DecisionSkipInFlight`**:
       - Il messaggio ha un `.lock` attivo di un altro worker o di una sessione precedente entro `LockTTL`. Emette eventuale log/evento `skip_in_flight` e **lascia il file intatto in `inbox/`** senza invocare `Ack`, `DeadLetter`, `Drop`, `Commit` o `Release` (preservando il messaggio per il completamento o per il recovery dopo `LockTTL`).
     - **Caso `guardrail.DecisionDeadLetter`**:
       - Costruisce `DeadLetterRecord` (`Code: res.Code`, `Reason: res.Reason`, `Agent: agent`, `SourceFile: env.Ref.Filename`, `RecordedAt: time.Now().UTC()`), valorizzando `OriginalID: res.Message.ID` solo previa guardia `if res.Message != nil` (i messaggi con `INVALID_FRONTMATTER` hanno `res.Message == nil`).
       - Chiama `_, err := tr.DeadLetter(ctx, env.Ref, rec)`.
       - Se `errors.Is(err, transport.ErrNotFound)` (race benigna tra watcher concorrenti): se `res.ClaimedID != ""` chiama `_ = dedup.Release(ctx, res.ClaimedID)` e prosegue.
       - Se `err == nil` e `res.ClaimedID != ""`: chiama `dedup.Commit(ctx, guardrail.DedupRecord{MessageID: res.ClaimedID, Outcome: "dead_letter", ...})`.
     - **Caso `guardrail.DecisionDropDuplicate`** (quando `DuplicateToDeadLetter == false`):
       - Chiama `err := tr.Drop(ctx, env.Ref)` per rimuovere il file duplicato da `inbox/` ed evitare loop infiniti di polling.
       - Se `errors.Is(err, transport.ErrNotFound)`: race benigna, prosegue senza errore. (`res.ClaimedID` è vuoto, quindi non serve `Commit`/`Release`).
     - **Caso `guardrail.DecisionAllow`**:
       - Invoca `hookErr := executeHook(ctx, hookBin, hookArgs, input, hookTimeout)`.
       - **Se `hookErr == nil`**:
         - Chiama `_, ackErr := tr.Ack(ctx, env.Ref)`.
         - Se `errors.Is(ackErr, transport.ErrNotFound)`: race benigna con altro watcher -> chiama `_ = dedup.Release(ctx, res.ClaimedID)` e prosegue.
         - Se `ackErr == nil`: chiama `dedup.Commit(ctx, guardrail.DedupRecord{MessageID: res.ClaimedID, ThreadID: res.Message.ThreadID, FromAgent: res.Message.FromAgent, ToAgent: res.Message.ToAgent, Outcome: "processed", RecordedAt: time.Now().UTC()})`.
       - **Se `hookErr != nil`**:
         - Con `--dead-letter-on-hook-error == false`: chiama `_ = dedup.Release(ctx, res.ClaimedID)` lasciando il messaggio in `inbox/` per il retry al poll successivo.
         - Con `--dead-letter-on-hook-error == true`: chiama `tr.DeadLetter(ctx, env.Ref, hookErrRec)`; se riuscito esegue `dedup.Commit(..., Outcome: "dead_letter")`, se `ErrNotFound` esegue `dedup.Release(ctx, res.ClaimedID)`.

### 6.5 Sottocomando `inspect` (`cmd_inspect.go`)

```go
package main

import (
	"context"
	"time"

	"github.com/letthemtalk/mdbus/internal/message"
	"github.com/letthemtalk/mdbus/internal/transport"
)

type ThreadSummary struct {
	ThreadID     string                    `json:"thread_id"`
	MessageCount int                       `json:"message_count"`
	LatestStatus message.Status            `json:"latest_status"`
	LastUpdated  time.Time                 `json:"last_updated"`
	Messages     []transport.StoredMessage `json:"messages"`
}

type InspectReport struct {
	BusDir      string                    `json:"bus_dir"`
	GeneratedAt time.Time                 `json:"generated_at"`
	Threads     []ThreadSummary           `json:"threads"`
	Malformed   []transport.StoredMessage `json:"malformed,omitempty"`
}

func (a *App) runInspect(ctx context.Context, args []string) int
```

- **Flag**:
  - `--bus <path>` (default `".mdbus"`)
  - `--thread <thread_id>` (filtro thread)
  - `--agent <agent>` (filtro su `from_agent` o `to_agent`)
  - `--status <status>` (validato via `message.ParseStatus` se valorizzato)
  - `--folder <inbox|outbox|processed|dead-letter>` (ripetibile; default tutte e 4)
  - `--json` (default `false`)
- **Comportamento**:
  - Invoca `tr.List(ctx, filter)`.
  - Aggrega i messaggi validi per `ThreadID`, ordina i messaggi dentro ciascun thread cronologicamente, determina `LatestStatus` e `LastUpdated` dall'ultimo messaggio, ordina i `ThreadSummary` per `LastUpdated` decrescente (tie-break su `ThreadID`) e raccoglie i file privi di messaggio valido in `Malformed`.
  - Emette tabella leggibile su `a.stdout` oppure JSON indentato se `--json`.

### 6.6 Tabella riepilogativa flag, default ed exit code CLI

| Sottocomando | Flag principali e default | Exit `0` | Exit `1` | Exit `2` |
| :--- | :--- | :--- | :--- | :--- |
| `init` | `--bus .mdbus`, `--json=false` | Directory e `.state/bus.json` pronti | Errore I/O filesystem/permessi | Flag sconosciuto o sintassi errata |
| `send` | `--bus .mdbus`, `--from`*, `--to`*, `--thread` (auto), `--id` (auto), `--hop-count 0`, `--max-hops 5`, `--forward=false`, `--status pending`, `--body`/`--body-file`, `--json=false` | Messaggio validato e consegnato sul bus | `PrepareOutbound` o `Transport.Send` fallito (`ErrAlreadyExists`, `ErrLoopDetected`, I/O) | Flag mancanti/invalidi, conflitto `--body` & `--body-file`, valore flag non valido |
| `watch` | `--bus .mdbus`, `--agent`*, `--hook`*, `--hook-arg` (ripetibile), `--interval 1s`, `--hook-timeout 30s`, `--once=false`, `--dead-letter-on-hook-error=false`, `--json=false` | Terminazione pulita (`--once` o `SIGINT`/`SIGTERM`) | Bus non inizializzato o errore fatale `Poll`/`Seed` | `--agent` o `--hook` mancanti, `--agent` non valido, `--interval <= 0` |
| `inspect` | `--bus .mdbus`, `--thread`, `--agent`, `--status`, `--folder` (ripetibile), `--json=false` | Report prodotto (anche con 0 messaggi o `Malformed` presenti) | Bus non inizializzato o errore `Transport.List` | `--status` o `--folder` non validi, flag sconosciuto |

*(\* = flag obbligatorio)*

---

## 7. Suddivisione in 3 task indipendenti e parallelizzabili per 3 worker

Grazie al DAG delle dipendenze (Sezione 2.2) e ai contratti Go congelati nelle Sezioni 3–6, il lavoro implementativo futuro viene ripartito in **3 task completamente indipendenti** con proprietà esclusiva dei file (*disjoint ownership*).

### 7.1 Tabella di Disjoint File Ownership

| Task | Worker | File e directory di proprietà esclusiva | Dipendenze interne consumate |
| :--- | :--- | :--- | :--- |
| **Task 1** | Worker 1 | `go.mod`, `internal/message/**`, `internal/transport/**` | Nessuna in `message`; `internal/message` in `transport` |
| **Task 2** | Worker 2 | `internal/guardrail/**` | Contratto congelato di `internal/message` |
| **Task 3** | Worker 3 | `cmd/mdbus/**` | Contratti congelati di `internal/message`, `internal/transport`, `internal/guardrail` |

### 7.2 Contratti di confine congelati per lo sviluppo parallelo
1. **Confine `internal/message` <-> `internal/guardrail`, `internal/transport`, `cmd/mdbus`**:
   - Nomi, tipi e tag JSON di `Message`, `Status`, `ValidStatuses`, `ParseStatus`, `ValidateIdentifier`, `Parse`, `ParseReader`, `ExtractAgentHint`, `Marshal` e tutti i sentinel error (`ErrMissingFrontmatter` .. `ErrMessageTooLarge`) sono congelati.
   - Worker 2 e Worker 3 possono sviluppare e testare in parallelo rispetto a Worker 1 compilando contro gli stub/definizioni congelate di `internal/message` (o integrando subito il package foglia `internal/message` al merge di Task 1) senza mai modificare file fuori dal proprio perimetro.
2. **Confine `internal/transport` <-> `cmd/mdbus`**:
   - `cmd/mdbus` dipende esclusivamente dall'interfaccia `transport.Transport` (e da `transport.WriteFileAtomic` in `cmd_init.go` + `transport.NewLocalTransport` nella factory di default di `NewApp`).
   - Worker 3 usa l'iniezione delle factory `App.newTransport` e `App.newDedup` per eseguire test unitari veloci con fake/mock in memoria in parallelo a Worker 1 e Worker 2.
3. **Confine `internal/guardrail` <-> `cmd/mdbus`**:
   - `cmd/mdbus` invoca `guardrail.NewPipeline(guardrail.DefaultConfig(), dedup)`, `EvaluateInbound` (leggendo `Decision`, `ClaimedID`, `Sanitized`, `Message`) e `PrepareOutbound`.
   - La regola di ownership (`EvaluateInbound` chiama solo `Claim`; `cmd_watch` chiama `Commit` o `Release`) evita qualsiasi doppio unlock o commit prematuro.

### 7.3 Dettaglio operativo, edge case e criteri di accettazione per i 3 worker

#### Task 1 — Core Message Protocol & Local Filesystem Transport (`go.mod`, `internal/message/**`, `internal/transport/**`)
- **Deliverable**:
  - `go.mod` (`module github.com/letthemtalk/mdbus`, `go 1.22`, zero `require`).
  - `internal/message/{types,validate,parser,marshal,message_test}.go`.
  - `internal/transport/{transport,atomic,local,local_test}.go`.
- **Edge case obbligatori da coprire nei test**:
  1. Frontmatter con `\r\n` vs `\n`, senza chiusura `---`, con BOM iniziale, con testo prima dell'apertura `---`, con righe vuote o commenti `#` nel frontmatter.
  2. Chiavi sconosciute, chiavi duplicate, chiavi mancanti, valori con indentazione iniziale (`  nested: true`), liste (`- a`), blocchi `|` / `>`, flow `{}` / `[]`, anchor `&` / alias `*`, apici singoli spuri interni (`'foo' 'bar'`).
  3. `hop_count` / `max_hops` con stringhe vuote, `+1`, `-1`, `1.5`, `1_0`, `0x1`, spazi; `max_hops == 0` rifiutato da `Validate()`.
  4. `Body` contenente `---` multipli, `Body` vuoto `""`, `Body` senza `\n` finale: verifica `Parse(Marshal(m))` uguale byte-per-byte su `Body`.
  5. `SafeBusFilename` e `ResolveSafeChild` contro `../escape`, path assoluti, separatori `\`/`/`, `.hidden`, verificando inoltre che un identificatore valido `foo.` generi `foo..md` e venga accettato da `ResolveSafeChild`.
  6. `WriteFileAtomicNoClobber` e `Send` duplicato -> `ErrAlreadyExists` senza sovrascrittura.
  7. Concorrenza multi-watcher su `Poll` / `Ack` / `DeadLetter` / `Drop` (solo un vincitore, gli altri ottengono `ErrNotFound`), collisione nome in `dead-letter/` con generazione suffisso `<UTC>-<4hex>`, e deduplica di `filter.Folders` in `List`.
- **Criteri di accettazione Task 1**:
  - `go test -race ./internal/message/... ./internal/transport/...` verde al 100%.
  - Zero import esterni o cross-package verso `guardrail`/`cmd`.

#### Task 2 — Guardrail Engine (`internal/guardrail/**`)
- **Deliverable**:
  - `internal/guardrail/{types,loop,dedup,sanitize,pipeline,guardrail_test}.go`.
- **Edge case obbligatori da coprire nei test**:
  1. `LoopGuard`: `max_hops <= 0` o `hop_count < 0` -> `ErrInvalidHopBounds`; `hop_count == max_hops` -> `ErrLoopDetected`; `NextHop` con `hop_count=0, max_hops=1` -> `ErrLoopDetected`; `hop_count=0, max_hops=2` -> ok al primo `NextHop` (`hop_count=1`), errore al secondo.
  2. `FileDedupStore`: test concorrente con N goroutine che fanno `Claim` sullo stesso `ID` (esattamente 1 riceve `ClaimAcquired`, le altre `ClaimInFlight`), distinzione netta `ClaimInFlight` (`.lock` attivo -> `DecisionSkipInFlight`) vs `ClaimAlreadySeen` (`.seen`), test `Claim` vs `Commit` senza TOCTOU (ri-verifica `.seen` post-lock), test `Release` + re-`Claim`, test stale-lock recovery serializzato via `.reclaim` quando `.lock` supera `LockTTL` usando il clock iniettabile `now` (incluso fallback `ModTime()` e `.reclaim` orfano), test `Seed` su directory con file validi e file malformati.
  3. `PayloadSanitizer`: payload oltre `MaxBodyBytes` -> `ErrPayloadTooLarge`; rimozione sequenze ANSI CSI/OSC e caratteri di controllo (`\x00`, `\x07`, `\x7f`) preservando `\n`, `\r`, `\t`; neutralizzazione `<<<MDBUS_`, `<<<END_MDBUS_`, prefissi `<system`, `</system`, `<developer`, `</developer`, `<instructions`, `</instructions` (seguiti da `>`, spazio, tab o newline, case-insensitive); verifica unicità `BoundaryNonce` per messaggio, presenza di `\n` garantita prima di `<<<END_MDBUS_UNTRUSTED_PAYLOAD_<nonce>>>` quando `SanitizedBody` non termina con `\n`, e coerenza `BodySHA256` sul body originale.
  4. `Pipeline.EvaluateInbound`: verifica che su `INVALID_FRONTMATTER`, `IN_FLIGHT` (`DecisionSkipInFlight`), `DUPLICATE_MESSAGE_ID`, `HOP_LIMIT_EXCEEDED`, `PAYLOAD_REJECTED` e `DecisionAllow` non venga mai chiamato `Commit` o `Release`, e che `ClaimedID` sia valorizzato esclusivamente quando `Claim` restituisce `ClaimAcquired`. Verifica `DuplicateToDeadLetter == false` -> `DecisionDropDuplicate`.
- **Criteri di accettazione Task 2**:
  - `go test -race ./internal/guardrail/...` verde al 100%.
  - Test `LockTTL` deterministici tramite `now` iniettato in `NewFileDedupStore`.
  - Import interni limitati esclusivamente a `internal/message`.

#### Task 3 — CLI MVP & Hook Runner (`cmd/mdbus/**`)
- **Deliverable**:
  - `cmd/mdbus/{main,cli,cmd_init,cmd_send,cmd_watch,cmd_inspect,cli_test}.go`.
- **Edge case obbligatori da coprire nei test**:
  1. Exit code `0`/`1`/`2` su tutti e 4 i sottocomandi (`init`, `send`, `watch`, `inspect`), incluso `--json` su ciascuno.
  2. `init` idempotente e verifica creazione `.state/bus.json` (`BusState`) e `.state/dedup/`.
  3. `send` con `--body`, `--body-file -` (stdin), `--forward` (incremento `hop_count`), conflitto `--body` + `--body-file` (exit `2`), rifiuto `--hop-count >= --max-hops`, e verifica pre-check inizializzazione bus prima di `a.newDedup` (nessuna creazione accidentale di `.state/dedup/` su bus non inizializzato).
  4. `watch --once` end-to-end su `tempdir`:
     - messaggio valido -> hook eseguito (verifica `HookInput` JSON su stdin + env var sicure e assenza body in env), messaggio spostato in `processed/`, `.seen` committato;
     - messaggio con metacaratteri shell (`; rm -rf /`, `$(whoami)`) in `Body`/`ID` -> nessun shell injection (hook invocato via `exec.CommandContext` diretto);
     - messaggio in-flight (`DecisionSkipInFlight`) -> lasciato intatto in `inbox/` senza `DeadLetter`/`Drop`/`Commit`/`Release`;
     - messaggio malformato (`res.Message == nil` con guard `if res.Message != nil` per `DeadLetterRecord.OriginalID`) / loop / duplicato -> instradamento in `dead-letter/` con `.err` oppure `Drop` quando configurato;
     - hook che fallisce con `--dead-letter-on-hook-error=false` (rilascio claim e retry possibile) vs `--dead-letter-on-hook-error=true` (spostamento in `dead-letter/` + commit dedup);
     - simulazione race benigna `transport.ErrNotFound` su `Ack` / `DeadLetter` (rilascio claim, nessuna terminazione anomala).
  5. `inspect` con filtri `--thread`, `--agent`, `--status`, `--folder` (con deduplica folder ripetute) e presenza contemporanea di messaggi validi e malformati (`InspectReport.Malformed`).
- **Criteri di accettazione Task 3**:
  - `go test -race ./cmd/mdbus/...` verde al 100%.
  - Nessuna invocazione `sh -c` né interpolazione di dati untrusted in `exec.CommandContext`.

### 7.4 Piano di integrazione e comandi di verifica futuri

Quando i 3 task verranno implementati in seguito, l'integrazione dovrà seguire questa sequenza:

1. **Sviluppo parallelo**:
   - Avvio simultaneo di Worker 1 (`Task 1`), Worker 2 (`Task 2`) e Worker 3 (`Task 3`) sui rispettivi perimetri disgiunti definiti in Tabella 7.1.
2. **Merge Step 1 (Task 1)**:
   - Integrazione di `go.mod`, `internal/message/`, `internal/transport/`.
   - Verifica:
     ```sh
     go test -race ./internal/message/... ./internal/transport/...
     ```
3. **Merge Step 2 (Task 2)**:
   - Integrazione di `internal/guardrail/`.
   - Verifica:
     ```sh
     go test -race ./internal/guardrail/...
     ```
4. **Merge Step 3 (Task 3) & Verifica globale**:
   - Integrazione di `cmd/mdbus/` e verifica completa end-to-end del workspace:
     ```sh
     go vet ./...
     go test -race -count=1 ./...
     go build -o mdbus ./cmd/mdbus
     go list -m all
     ```
   - Controllo di conformità finale: `go list -m all` deve stampare **esclusivamente** `github.com/letthemtalk/mdbus`, confermando l'assenza totale di dipendenze esterne.
