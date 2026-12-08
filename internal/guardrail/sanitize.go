package guardrail

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/emilianoPiz/LetThemTalk/internal/message"
)

// PayloadSanitizer isolates untrusted Markdown message bodies from trusted metadata.
type PayloadSanitizer struct {
	maxBodyBytes         int
	stripControlChars    bool
	neutralizePromptTags bool
}

// NewPayloadSanitizer constructs a PayloadSanitizer from cfg.
func NewPayloadSanitizer(cfg Config) *PayloadSanitizer {
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = DefaultConfig().MaxBodyBytes
	}
	return &PayloadSanitizer{
		maxBodyBytes:         maxBody,
		stripControlChars:    cfg.StripControlChars,
		neutralizePromptTags: cfg.NeutralizePromptTags,
	}
}

// Sanitize applies anti-prompt-injection isolation and returns a SanitizedPayload.
func (s *PayloadSanitizer) Sanitize(msg message.Message) (SanitizedPayload, error) {
	if len(msg.Body) > s.maxBodyBytes {
		return SanitizedPayload{}, ErrPayloadTooLarge
	}

	rawSum := sha256.Sum256([]byte(msg.Body))
	bodySHA256 := hex.EncodeToString(rawSum[:])

	sanitizedBody := msg.Body
	var modFlags []string

	if s.stripControlChars {
		var strippedANSI, strippedCtrl bool
		sanitizedBody, strippedANSI, strippedCtrl = stripANSIAndControlChars(sanitizedBody)
		if strippedANSI {
			modFlags = append(modFlags, "stripped_ansi")
		}
		if strippedCtrl {
			modFlags = append(modFlags, "stripped_control_chars")
		}
	}

	if s.neutralizePromptTags {
		var neutralized bool
		sanitizedBody, neutralized = neutralizePromptMarkers(sanitizedBody)
		if neutralized {
			modFlags = append(modFlags, "neutralized_prompt_tags")
		}
	}

	nonce, err := generateBoundaryNonce()
	if err != nil {
		return SanitizedPayload{}, err
	}

	openBoundary := fmt.Sprintf("<<<MDBUS_UNTRUSTED_PAYLOAD_%s>>>", nonce)
	closeBoundary := fmt.Sprintf("<<<END_MDBUS_UNTRUSTED_PAYLOAD_%s>>>", nonce)

	var env strings.Builder
	env.WriteString(openBoundary)
	env.WriteByte('\n')
	env.WriteString(sanitizedBody)
	if sanitizedBody != "" && !strings.HasSuffix(sanitizedBody, "\n") {
		env.WriteByte('\n')
	}
	env.WriteString(closeBoundary)

	return SanitizedPayload{
		Metadata: TrustedMetadata{
			ID:        msg.ID,
			Timestamp: msg.Timestamp,
			FromAgent: msg.FromAgent,
			ToAgent:   msg.ToAgent,
			ThreadID:  msg.ThreadID,
			HopCount:  msg.HopCount,
			MaxHops:   msg.MaxHops,
			Status:    msg.Status,
		},
		BoundaryNonce:    nonce,
		IsolatedEnvelope: env.String(),
		SanitizedBody:    sanitizedBody,
		BodySHA256:       bodySHA256,
		ModFlags:         modFlags,
	}, nil
}

func generateBoundaryNonce() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", fmt.Errorf("guardrail: generate boundary nonce: %w", err)
	}
	return hex.EncodeToString(buf[:]), nil
}

func stripANSIAndControlChars(input string) (string, bool, bool) {
	var b strings.Builder
	b.Grow(len(input))

	strippedANSI := false
	strippedCtrl := false

	for i := 0; i < len(input); {
		ch := input[i]
		if ch == 0x1b && i+1 < len(input) {
			next := input[i+1]
			if next == '[' {
				// ANSI CSI sequence: ESC [ <params 0x30-0x3F>* <interm 0x20-0x2F>* <final 0x40-0x7E>
				j := i + 2
				for j < len(input) && input[j] >= 0x20 && input[j] <= 0x3f {
					j++
				}
				if j < len(input) && input[j] >= 0x40 && input[j] <= 0x7e {
					j++
				}
				strippedANSI = true
				i = j
				continue
			}
			if next == ']' {
				// ANSI OSC sequence: ESC ] ... (BEL 0x07 or ST ESC \)
				j := i + 2
				for j < len(input) {
					if input[j] == 0x07 {
						j++
						break
					}
					if input[j] == 0x1b && j+1 < len(input) && input[j+1] == '\\' {
						j += 2
						break
					}
					j++
				}
				strippedANSI = true
				i = j
				continue
			}
		}

		if isDisallowedControlByte(ch) {
			strippedCtrl = true
			i++
			continue
		}

		b.WriteByte(ch)
		i++
	}

	if !strippedANSI && !strippedCtrl {
		return input, false, false
	}
	return b.String(), strippedANSI, strippedCtrl
}

func isDisallowedControlByte(ch byte) bool {
	if ch == '\n' || ch == '\r' || ch == '\t' {
		return false
	}
	return ch <= 0x1f || ch == 0x7f
}

var (
	breakoutMarkers = []string{
		"<<<mdbus_",
		"<<<end_mdbus_",
	}
	instructionTagPrefixes = []string{
		"<system",
		"</system",
		"<developer",
		"</developer",
		"<instructions",
		"</instructions",
	}
)

func neutralizePromptMarkers(input string) (string, bool) {
	var b strings.Builder
	neutralized := false
	last := 0

	for i := 0; i < len(input); i++ {
		if input[i] != '<' {
			continue
		}
		if matchesPromptMarkerAt(input, i) {
			if !neutralized {
				b.Grow(len(input) + 16)
				neutralized = true
			}
			b.WriteString(input[last:i])
			b.WriteString("&lt;")
			last = i + 1
		}
	}

	if !neutralized {
		return input, false
	}
	b.WriteString(input[last:])
	return b.String(), true
}

func matchesPromptMarkerAt(input string, idx int) bool {
	rest := input[idx:]
	for _, marker := range breakoutMarkers {
		if hasASCIIPrefixFold(rest, marker) {
			return true
		}
	}
	for _, prefix := range instructionTagPrefixes {
		if hasASCIIPrefixFold(rest, prefix) && len(rest) > len(prefix) {
			delim := rest[len(prefix)]
			if delim == '>' || delim == '/' || delim == ' ' || delim == '\t' || delim == '\n' || delim == '\r' {
				return true
			}
		}
	}
	return false
}

func hasASCIIPrefixFold(s, lowerPrefix string) bool {
	if len(s) < len(lowerPrefix) {
		return false
	}
	for i := 0; i < len(lowerPrefix); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lowerPrefix[i] {
			return false
		}
	}
	return true
}
