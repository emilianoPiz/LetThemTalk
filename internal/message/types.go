package message

import (
	"errors"
	"time"
)

const (
	FrontmatterDelimiter = "---"
	MaxIdentifierLength  = 128
	MaxRawMessageBytes   = 2 << 20 // 2 MiB hard limit for Parse / ParseReader
)

// Status represents the lifecycle state of a message on the bus.
type Status string

const (
	StatusPending    Status = "pending"
	StatusDelivered  Status = "delivered"
	StatusProcessed  Status = "processed"
	StatusFailed     Status = "failed"
	StatusDeadLetter Status = "dead_letter"
)

// Message models an mdbus .md file with the 8 required frontmatter fields and Markdown body.
type Message struct {
	ID        string    `json:"id"`
	Timestamp time.Time `json:"timestamp"`
	FromAgent string    `json:"from_agent"`
	ToAgent   string    `json:"to_agent"`
	ThreadID  string    `json:"thread_id"`
	HopCount  int       `json:"hop_count"`
	MaxHops   int       `json:"max_hops"`
	Status    Status    `json:"status"`
	Signature string    `json:"signature,omitempty"`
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
	ErrInvalidSignature    = errors.New("message: invalid signature")
	ErrMissingSignature    = errors.New("message: missing signature")
	ErrEmptySigningKey     = errors.New("message: signing key must not be empty")
)
