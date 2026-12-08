package message

import (
	"fmt"
	"strings"
)

// ValidStatuses returns a sorted copy of the allowed Status values.
func ValidStatuses() []Status {
	return []Status{
		StatusDeadLetter,
		StatusDelivered,
		StatusFailed,
		StatusPending,
		StatusProcessed,
	}
}

// IsValid checks whether s belongs to the allowed Status enum.
func (s Status) IsValid() bool {
	switch s {
	case StatusPending, StatusDelivered, StatusProcessed, StatusFailed, StatusDeadLetter:
		return true
	default:
		return false
	}
}

// ParseStatus converts and validates a raw string into the corresponding Status.
func ParseStatus(raw string) (Status, error) {
	s := Status(raw)
	if !s.IsValid() {
		return "", fmt.Errorf("%w: unknown status %q", ErrInvalidFieldValue, raw)
	}
	return s, nil
}

// ValidateIdentifier verifies that id, from_agent, to_agent, and thread_id obey
// the safe identifier grammar: non-empty, length <= MaxIdentifierLength, only
// ASCII [A-Za-z0-9._-], no '/', '\', "..", whitespace, or leading '.'.
func ValidateIdentifier(value string) error {
	if value == "" {
		return fmt.Errorf("%w: empty identifier", ErrInvalidIdentifier)
	}
	if len(value) > MaxIdentifierLength {
		return fmt.Errorf("%w: identifier exceeds %d bytes", ErrInvalidIdentifier, MaxIdentifierLength)
	}
	if value[0] == '.' {
		return fmt.Errorf("%w: identifier must not start with '.'", ErrInvalidIdentifier)
	}
	if strings.Contains(value, "..") {
		return fmt.Errorf("%w: identifier must not contain '..'", ErrInvalidIdentifier)
	}
	for i := 0; i < len(value); i++ {
		b := value[i]
		isAlphaNum := (b >= 'a' && b <= 'z') || (b >= 'A' && b <= 'Z') || (b >= '0' && b <= '9')
		if isAlphaNum || b == '.' || b == '_' || b == '-' {
			continue
		}
		return fmt.Errorf("%w: disallowed character %q in %q", ErrInvalidIdentifier, b, value)
	}
	return nil
}

// Validate checks all structural and semantic invariants of Message.
// Policy check HopCount >= MaxHops is intentionally left to internal/guardrail.
func (m Message) Validate() error {
	if err := ValidateIdentifier(m.ID); err != nil {
		return fmt.Errorf("id: %w", err)
	}
	if m.Timestamp.IsZero() {
		return fmt.Errorf("%w: timestamp must not be zero", ErrInvalidFieldValue)
	}
	if err := ValidateIdentifier(m.FromAgent); err != nil {
		return fmt.Errorf("from_agent: %w", err)
	}
	if err := ValidateIdentifier(m.ToAgent); err != nil {
		return fmt.Errorf("to_agent: %w", err)
	}
	if err := ValidateIdentifier(m.ThreadID); err != nil {
		return fmt.Errorf("thread_id: %w", err)
	}
	if m.HopCount < 0 {
		return fmt.Errorf("%w: hop_count must be >= 0", ErrInvalidFieldValue)
	}
	if m.MaxHops <= 0 {
		return fmt.Errorf("%w: max_hops must be > 0", ErrInvalidFieldValue)
	}
	if !m.Status.IsValid() {
		return fmt.Errorf("%w: invalid status %q", ErrInvalidFieldValue, m.Status)
	}
	if m.Signature != "" && !isValidHexSignature(m.Signature) {
		return fmt.Errorf("%w: invalid signature format", ErrInvalidFieldValue)
	}
	return nil
}

func isValidHexSignature(sig string) bool {
	if len(sig) != 64 {
		return false
	}
	for i := 0; i < len(sig); i++ {
		b := sig[i]
		isHex := (b >= '0' && b <= '9') || (b >= 'a' && b <= 'f') || (b >= 'A' && b <= 'F')
		if !isHex {
			return false
		}
	}
	return true
}
