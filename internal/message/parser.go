package message

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"time"
)

var canonicalFields = []string{
	"id",
	"timestamp",
	"from_agent",
	"to_agent",
	"thread_id",
	"hop_count",
	"max_hops",
	"status",
}

// Parse strictly parses an mdbus .md document from raw bytes.
func Parse(raw []byte) (Message, error) {
	if len(raw) > MaxRawMessageBytes {
		return Message{}, fmt.Errorf("%w: %d > %d", ErrMessageTooLarge, len(raw), MaxRawMessageBytes)
	}

	br := bufio.NewReader(bytes.NewReader(raw))
	offset := 0

	firstLine, hasMore, err := readFrontmatterLine(br, &offset)
	if err != nil {
		return Message{}, err
	}
	if !hasMore && firstLine == "" {
		return Message{}, ErrMissingFrontmatter
	}
	if firstLine != FrontmatterDelimiter {
		return Message{}, ErrMissingFrontmatter
	}

	var msg Message
	seen := make(map[string]struct{}, len(canonicalFields))
	closed := false

	for {
		line, ok, err := readFrontmatterLine(br, &offset)
		if err != nil {
			return Message{}, err
		}
		if !ok {
			break
		}
		if line == FrontmatterDelimiter {
			closed = true
			break
		}
		if err := parseFrontmatterLine(line, &msg, seen); err != nil {
			return Message{}, err
		}
	}

	if !closed {
		return Message{}, ErrUnclosedFrontmatter
	}

	for _, field := range canonicalFields {
		if _, ok := seen[field]; !ok {
			return Message{}, fmt.Errorf("%w: %s", ErrMissingField, field)
		}
	}

	if offset < len(raw) {
		msg.Body = string(raw[offset:])
	}

	if err := msg.Validate(); err != nil {
		return Message{}, err
	}
	return msg, nil
}

// ParseReader reads up to MaxRawMessageBytes+1 bytes from r and delegates to Parse.
func ParseReader(r io.Reader) (Message, error) {
	raw, err := io.ReadAll(io.LimitReader(r, MaxRawMessageBytes+1))
	if err != nil {
		return Message{}, err
	}
	if len(raw) > MaxRawMessageBytes {
		return Message{}, fmt.Errorf("%w: exceeds %d bytes", ErrMessageTooLarge, MaxRawMessageBytes)
	}
	return Parse(raw)
}

// ExtractAgentHint performs a best-effort extraction of to_agent from potentially
// malformed frontmatter without invoking the full parser.
func ExtractAgentHint(raw []byte) (string, bool) {
	if len(raw) == 0 || len(raw) > MaxRawMessageBytes {
		return "", false
	}

	br := bufio.NewReader(bytes.NewReader(raw))
	offset := 0

	firstLine, hasMore, err := readFrontmatterLine(br, &offset)
	if err != nil || !hasMore || firstLine != FrontmatterDelimiter {
		return "", false
	}

	for {
		line, ok, err := readFrontmatterLine(br, &offset)
		if err != nil || !ok || line == FrontmatterDelimiter {
			break
		}
		if strings.HasPrefix(line, " ") || strings.HasPrefix(line, "\t") {
			continue
		}
		key, rawVal, cutOK := strings.Cut(line, ":")
		if !cutOK || key != "to_agent" {
			continue
		}
		val, err := unquoteScalar(strings.TrimSpace(rawVal))
		if err != nil {
			return "", false
		}
		if ValidateIdentifier(val) != nil {
			return "", false
		}
		return val, true
	}

	return "", false
}

func readFrontmatterLine(br *bufio.Reader, offset *int) (string, bool, error) {
	lineBytes, err := br.ReadBytes('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return "", false, err
	}
	*offset += len(lineBytes)
	if len(lineBytes) == 0 && errors.Is(err, io.EOF) {
		return "", false, nil
	}
	line := stripEOL(string(lineBytes))
	return line, true, nil
}

func stripEOL(s string) string {
	s = strings.TrimSuffix(s, "\n")
	s = strings.TrimSuffix(s, "\r")
	return s
}

func parseFrontmatterLine(line string, msg *Message, seen map[string]struct{}) error {
	if strings.HasPrefix(line, " ") || strings.HasPrefix(line, "\t") {
		return ErrUnsupportedYAML
	}
	if line == "" || strings.HasPrefix(line, "#") {
		return ErrInvalidSyntax
	}
	if strings.HasPrefix(line, "- ") || line == "-" || strings.HasPrefix(line, "...") {
		return ErrUnsupportedYAML
	}

	key, rawVal, ok := strings.Cut(line, ":")
	if !ok || key == "" || key != strings.TrimSpace(key) {
		return ErrInvalidSyntax
	}

	if !isKnownField(key) {
		return fmt.Errorf("%w: %s", ErrUnknownField, key)
	}
	if _, exists := seen[key]; exists {
		return fmt.Errorf("%w: %s", ErrDuplicateField, key)
	}
	seen[key] = struct{}{}

	val, err := unquoteScalar(strings.TrimSpace(rawVal))
	if err != nil {
		return err
	}
	if val == "" {
		return fmt.Errorf("%w: empty value for %s", ErrInvalidFieldValue, key)
	}

	return assignField(msg, key, val)
}

func isKnownField(key string) bool {
	if key == "signature" {
		return true
	}
	for _, f := range canonicalFields {
		if f == key {
			return true
		}
	}
	return false
}

func unquoteScalar(val string) (string, error) {
	if val == "" {
		return "", nil
	}
	switch val[0] {
	case '|', '>', '[', '{', '&', '*', '!':
		return "", ErrUnsupportedYAML
	case '"':
		if len(val) < 2 || val[len(val)-1] != '"' {
			return "", ErrInvalidSyntax
		}
		unquoted, err := strconv.Unquote(val)
		if err != nil {
			return "", ErrInvalidSyntax
		}
		return unquoted, nil
	case '\'':
		if len(val) < 2 || val[len(val)-1] != '\'' {
			return "", ErrInvalidSyntax
		}
		return unquoteSingleQuotedYAML(val[1 : len(val)-1])
	default:
		return val, nil
	}
}

func unquoteSingleQuotedYAML(inner string) (string, error) {
	var b strings.Builder
	b.Grow(len(inner))
	for i := 0; i < len(inner); i++ {
		if inner[i] == '\'' {
			if i+1 < len(inner) && inner[i+1] == '\'' {
				b.WriteByte('\'')
				i++
				continue
			}
			return "", ErrInvalidSyntax
		}
		b.WriteByte(inner[i])
	}
	return b.String(), nil
}

func assignField(msg *Message, key, val string) error {
	switch key {
	case "id":
		if err := ValidateIdentifier(val); err != nil {
			return err
		}
		msg.ID = val
	case "from_agent":
		if err := ValidateIdentifier(val); err != nil {
			return err
		}
		msg.FromAgent = val
	case "to_agent":
		if err := ValidateIdentifier(val); err != nil {
			return err
		}
		msg.ToAgent = val
	case "thread_id":
		if err := ValidateIdentifier(val); err != nil {
			return err
		}
		msg.ThreadID = val
	case "timestamp":
		t, err := time.Parse(time.RFC3339Nano, val)
		if err != nil {
			return fmt.Errorf("%w: invalid timestamp %q", ErrInvalidFieldValue, val)
		}
		msg.Timestamp = t.UTC()
	case "hop_count":
		n, err := parseStrictNonNegInt(val)
		if err != nil {
			return err
		}
		msg.HopCount = n
	case "max_hops":
		n, err := parseStrictNonNegInt(val)
		if err != nil {
			return err
		}
		msg.MaxHops = n
	case "status":
		s, err := ParseStatus(val)
		if err != nil {
			return err
		}
		msg.Status = s
	case "signature":
		msg.Signature = val
	}
	return nil
}

func parseStrictNonNegInt(val string) (int, error) {
	if !isASCIIDigits(val) {
		return 0, fmt.Errorf("%w: invalid integer %q", ErrInvalidFieldValue, val)
	}
	n, err := strconv.Atoi(val)
	if err != nil {
		return 0, fmt.Errorf("%w: integer overflow %q", ErrInvalidFieldValue, val)
	}
	return n, nil
}

func isASCIIDigits(val string) bool {
	if len(val) == 0 {
		return false
	}
	for i := 0; i < len(val); i++ {
		if val[i] < '0' || val[i] > '9' {
			return false
		}
	}
	return true
}
