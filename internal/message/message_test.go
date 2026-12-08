package message

import (
	"bytes"
	"errors"
	"strings"
	"testing"
	"time"
)

func validSampleMessage() Message {
	return Message{
		ID:        "msg-9f2c4a1b8e7d6c50",
		Timestamp: time.Date(2026, 12, 8, 9, 30, 0, 123456000, time.UTC),
		FromAgent: "planner-alpha",
		ToAgent:   "coder-beta",
		ThreadID:  "thr-a1b2c3d4e5f6",
		HopCount:  0,
		MaxHops:   5,
		Status:    StatusPending,
		Body:      "# Alignment Request\n\nProposta di modifica all'interfaccia `Transport`.\n",
	}
}

func TestParseAndMarshalRoundTrip(t *testing.T) {
	cases := []struct {
		name string
		body string
	}{
		{name: "standard_body", body: "# Hello\n\nWorld\n"},
		{name: "empty_body", body: ""},
		{name: "no_trailing_newline", body: "line without trailing newline"},
		{name: "multiple_hr_in_body", body: "Intro\n---\nMiddle\n---\nEnd"},
		{name: "crlf_in_body_preserved", body: "Line1\r\n---\r\nLine2\r\n"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			msg := validSampleMessage()
			msg.Body = tc.body
			// Use a non-UTC timezone to verify UTC normalization.
			loc := time.FixedZone("CET", 3600)
			msg.Timestamp = msg.Timestamp.In(loc)

			raw, err := Marshal(msg)
			if err != nil {
				t.Fatalf("Marshal failed: %v", err)
			}

			parsed, err := Parse(raw)
			if err != nil {
				t.Fatalf("Parse failed: %v", err)
			}

			if parsed.Body != tc.body {
				t.Fatalf("Body mismatch: got %q, want %q", parsed.Body, tc.body)
			}
			if parsed.Timestamp.Location() != time.UTC {
				t.Fatalf("Timestamp not normalized to UTC: %v", parsed.Timestamp.Location())
			}
			if !parsed.Timestamp.Equal(msg.Timestamp) {
				t.Fatalf("Timestamp mismatch: got %v, want %v", parsed.Timestamp, msg.Timestamp)
			}
			if parsed.ID != msg.ID || parsed.FromAgent != msg.FromAgent || parsed.ToAgent != msg.ToAgent ||
				parsed.ThreadID != msg.ThreadID || parsed.HopCount != msg.HopCount ||
				parsed.MaxHops != msg.MaxHops || parsed.Status != msg.Status {
				t.Fatalf("Parsed metadata mismatch: got %+v, want %+v", parsed, msg)
			}
		})
	}
}

func TestParseCRLFAndEOFClosing(t *testing.T) {
	rawCRLF := strings.Join([]string{
		"---",
		"id: msg-1",
		"timestamp: 2026-12-08T09:30:00Z",
		"from_agent: alpha",
		"to_agent: beta",
		"thread_id: thr-1",
		"hop_count: 1",
		"max_hops: 3",
		"status: delivered",
		"---",
		"Body line 1\r\nBody line 2",
	}, "\r\n")

	msg, err := Parse([]byte(rawCRLF))
	if err != nil {
		t.Fatalf("Parse CRLF failed: %v", err)
	}
	if msg.Body != "Body line 1\r\nBody line 2" {
		t.Fatalf("unexpected body: %q", msg.Body)
	}

	rawEOFClose := strings.Join([]string{
		"---",
		"id: msg-2",
		"timestamp: 2026-12-08T09:30:00Z",
		"from_agent: alpha",
		"to_agent: beta",
		"thread_id: thr-1",
		"hop_count: 0",
		"max_hops: 1",
		"status: pending",
		"---",
	}, "\n")

	msgEOF, err := Parse([]byte(rawEOFClose))
	if err != nil {
		t.Fatalf("Parse EOF close failed: %v", err)
	}
	if msgEOF.Body != "" {
		t.Fatalf("expected empty body, got %q", msgEOF.Body)
	}
}

func TestParseQuotedScalars(t *testing.T) {
	raw := strings.Join([]string{
		"---",
		`id: "msg-quoted"`,
		`timestamp: '2026-12-08T09:30:00Z'`,
		`from_agent: "agent-1"`,
		`to_agent: 'agent-2'`,
		`thread_id: thr-1`,
		`hop_count: "0"`,
		`max_hops: '5'`,
		`status: pending`,
		"---",
		"ok",
	}, "\n")

	msg, err := Parse([]byte(raw))
	if err != nil {
		t.Fatalf("Parse quoted failed: %v", err)
	}
	if msg.ID != "msg-quoted" || msg.ToAgent != "agent-2" || msg.MaxHops != 5 {
		t.Fatalf("unexpected parsed fields: %+v", msg)
	}
}

func TestParseErrors(t *testing.T) {
	baseFields := map[string]string{
		"id":         "msg-1",
		"timestamp":  "2026-12-08T09:30:00Z",
		"from_agent": "alpha",
		"to_agent":   "beta",
		"thread_id":  "thr-1",
		"hop_count":  "0",
		"max_hops":   "5",
		"status":     "pending",
	}

	buildDoc := func(override map[string]string, omit string) []byte {
		var b strings.Builder
		b.WriteString("---\n")
		for _, k := range canonicalFields {
			if k == omit {
				continue
			}
			v := baseFields[k]
			if ov, ok := override[k]; ok {
				v = ov
			}
			b.WriteString(k + ": " + v + "\n")
		}
		b.WriteString("---\n")
		return []byte(b.String())
	}

	tests := []struct {
		name    string
		raw     []byte
		wantErr error
	}{
		{
			name:    "empty",
			raw:     []byte(""),
			wantErr: ErrMissingFrontmatter,
		},
		{
			name:    "utf8_bom",
			raw:     append([]byte("\xef\xbb\xbf"), buildDoc(nil, "")...),
			wantErr: ErrMissingFrontmatter,
		},
		{
			name:    "text_before_opening",
			raw:     []byte("hello\n" + string(buildDoc(nil, ""))),
			wantErr: ErrMissingFrontmatter,
		},
		{
			name:    "unclosed_frontmatter",
			raw:     []byte("---\nid: msg-1\n"),
			wantErr: ErrUnclosedFrontmatter,
		},
		{
			name:    "empty_line_in_frontmatter",
			raw:     []byte("---\nid: msg-1\n\ntimestamp: 2026-12-08T09:30:00Z\n---\n"),
			wantErr: ErrInvalidSyntax,
		},
		{
			name:    "comment_in_frontmatter",
			raw:     []byte("---\n# comment\nid: msg-1\n---\n"),
			wantErr: ErrInvalidSyntax,
		},
		{
			name:    "unknown_field",
			raw:     []byte("---\nextra: foo\n---\n"),
			wantErr: ErrUnknownField,
		},
		{
			name:    "duplicate_field",
			raw:     []byte("---\nid: msg-1\nid: msg-2\n---\n"),
			wantErr: ErrDuplicateField,
		},
		{
			name:    "missing_field",
			raw:     buildDoc(nil, "status"),
			wantErr: ErrMissingField,
		},
		{
			name:    "indented_nested",
			raw:     []byte("---\n  nested: true\n---\n"),
			wantErr: ErrUnsupportedYAML,
		},
		{
			name:    "block_list",
			raw:     []byte("---\n- item\n---\n"),
			wantErr: ErrUnsupportedYAML,
		},
		{
			name:    "block_scalar_pipe",
			raw:     buildDoc(map[string]string{"id": "|"}, ""),
			wantErr: ErrUnsupportedYAML,
		},
		{
			name:    "block_scalar_gt",
			raw:     buildDoc(map[string]string{"id": ">"}, ""),
			wantErr: ErrUnsupportedYAML,
		},
		{
			name:    "flow_seq",
			raw:     buildDoc(map[string]string{"id": "[a, b]"}, ""),
			wantErr: ErrUnsupportedYAML,
		},
		{
			name:    "flow_map",
			raw:     buildDoc(map[string]string{"id": "{a: 1}"}, ""),
			wantErr: ErrUnsupportedYAML,
		},
		{
			name:    "anchor",
			raw:     buildDoc(map[string]string{"id": "&anc msg-1"}, ""),
			wantErr: ErrUnsupportedYAML,
		},
		{
			name:    "alias",
			raw:     buildDoc(map[string]string{"id": "*anc"}, ""),
			wantErr: ErrUnsupportedYAML,
		},
		{
			name:    "spurious_single_quotes",
			raw:     buildDoc(map[string]string{"id": "'foo' 'bar'"}, ""),
			wantErr: ErrInvalidSyntax,
		},
		{
			name:    "unbalanced_double_quote",
			raw:     buildDoc(map[string]string{"id": `"foo`}, ""),
			wantErr: ErrInvalidSyntax,
		},
		{
			name:    "hop_count_empty",
			raw:     buildDoc(map[string]string{"hop_count": `""`}, ""),
			wantErr: ErrInvalidFieldValue,
		},
		{
			name:    "hop_count_plus",
			raw:     buildDoc(map[string]string{"hop_count": "+1"}, ""),
			wantErr: ErrInvalidFieldValue,
		},
		{
			name:    "hop_count_minus",
			raw:     buildDoc(map[string]string{"hop_count": "-1"}, ""),
			wantErr: ErrInvalidFieldValue,
		},
		{
			name:    "hop_count_float",
			raw:     buildDoc(map[string]string{"hop_count": "1.5"}, ""),
			wantErr: ErrInvalidFieldValue,
		},
		{
			name:    "hop_count_underscore",
			raw:     buildDoc(map[string]string{"hop_count": "1_0"}, ""),
			wantErr: ErrInvalidFieldValue,
		},
		{
			name:    "hop_count_hex",
			raw:     buildDoc(map[string]string{"hop_count": "0x1"}, ""),
			wantErr: ErrInvalidFieldValue,
		},
		{
			name:    "hop_count_spaces",
			raw:     buildDoc(map[string]string{"hop_count": `"1 0"`}, ""),
			wantErr: ErrInvalidFieldValue,
		},
		{
			name:    "max_hops_zero",
			raw:     buildDoc(map[string]string{"max_hops": "0"}, ""),
			wantErr: ErrInvalidFieldValue,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(tc.raw)
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("Parse() error = %v, want errors.Is(_, %v)", err, tc.wantErr)
			}
		})
	}
}

func TestParseSizeLimit(t *testing.T) {
	oversized := bytes.Repeat([]byte("a"), MaxRawMessageBytes+1)
	if _, err := Parse(oversized); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("Parse oversized err = %v, want ErrMessageTooLarge", err)
	}
	if _, err := ParseReader(bytes.NewReader(oversized)); !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("ParseReader oversized err = %v, want ErrMessageTooLarge", err)
	}
}

func TestValidateIdentifier(t *testing.T) {
	valid := []string{"msg-1", "agent_A.01", "foo."}
	for _, id := range valid {
		if err := ValidateIdentifier(id); err != nil {
			t.Fatalf("ValidateIdentifier(%q) unexpected error: %v", id, err)
		}
	}

	invalid := []string{
		"",
		".hidden",
		"../escape",
		"a..b",
		"a/b",
		`a\b`,
		"a b",
		strings.Repeat("x", MaxIdentifierLength+1),
	}
	for _, id := range invalid {
		if err := ValidateIdentifier(id); !errors.Is(err, ErrInvalidIdentifier) {
			t.Fatalf("ValidateIdentifier(%q) err = %v, want ErrInvalidIdentifier", id, err)
		}
	}
}

func TestStatusesAndExtractAgentHint(t *testing.T) {
	statuses := ValidStatuses()
	if len(statuses) != 5 {
		t.Fatalf("expected 5 statuses, got %d", len(statuses))
	}
	for _, s := range statuses {
		parsed, err := ParseStatus(string(s))
		if err != nil || parsed != s {
			t.Fatalf("ParseStatus(%q) failed: %v", s, err)
		}
	}
	if _, err := ParseStatus("unknown"); !errors.Is(err, ErrInvalidFieldValue) {
		t.Fatalf("expected ErrInvalidFieldValue for unknown status, got %v", err)
	}

	malformed := []byte("---\nto_agent: coder-beta\nbad line\n---\nbody")
	agent, ok := ExtractAgentHint(malformed)
	if !ok || agent != "coder-beta" {
		t.Fatalf("ExtractAgentHint got (%q, %v), want (coder-beta, true)", agent, ok)
	}

	badAgent := []byte("---\nto_agent: ../evil\n---\n")
	if _, ok := ExtractAgentHint(badAgent); ok {
		t.Fatalf("ExtractAgentHint should reject invalid identifier")
	}
}
