package transport

import (
	"context"
	"errors"
	"time"

	"github.com/emilianoPiz/LetThemTalk/internal/message"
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
	ErrNotInitialized    = errors.New("transport: bus directories not initialized")
	ErrAlreadyExists     = errors.New("transport: message already exists")
	ErrNotFound          = errors.New("transport: envelope not found")
	ErrInvalidPath       = errors.New("transport: unsafe path or identifier")
	ErrSymlinkNotAllowed = errors.New("transport: symlink not allowed")
)

// EnvelopeRef uniquely identifies a message file in a transport folder.
type EnvelopeRef struct {
	ID         string    `json:"id"`
	Filename   string    `json:"filename"`
	Folder     Folder    `json:"folder"`
	Path       string    `json:"path"`
	ReceivedAt time.Time `json:"received_at"`
}

// InboundEnvelope carries raw untrusted bytes toward the guardrail pipeline.
type InboundEnvelope struct {
	Ref      EnvelopeRef
	RawBytes []byte
}

// DeadLetterRecord describes the rejection reason stored in the `.err` sidecar file.
type DeadLetterRecord struct {
	Code       string    `json:"code"`
	Reason     string    `json:"reason"`
	Agent      string    `json:"agent,omitempty"`
	OriginalID string    `json:"original_id,omitempty"`
	SourceFile string    `json:"source_file"`
	RecordedAt time.Time `json:"recorded_at"`
}

// ListFilter defines filters for inspect and bus queries.
type ListFilter struct {
	Folders  []Folder
	ThreadID string
	Agent    string
	Status   message.Status
}

// StoredMessage represents an inspectable message (valid or malformed) on the bus.
type StoredMessage struct {
	Ref        EnvelopeRef       `json:"ref"`
	Message    *message.Message  `json:"message,omitempty"`
	ParseError string            `json:"parse_error,omitempty"`
	DeadLetter *DeadLetterRecord `json:"dead_letter,omitempty"`
}

// Transport is the medium-agnostic bus interface.
type Transport interface {
	Init(ctx context.Context) error
	Send(ctx context.Context, msg message.Message) (EnvelopeRef, error)
	Poll(ctx context.Context, toAgent string) ([]InboundEnvelope, error)
	Ack(ctx context.Context, ref EnvelopeRef) (EnvelopeRef, error)
	DeadLetter(ctx context.Context, ref EnvelopeRef, rec DeadLetterRecord) (EnvelopeRef, error)
	Drop(ctx context.Context, ref EnvelopeRef) error
	List(ctx context.Context, filter ListFilter) ([]StoredMessage, error)
}
