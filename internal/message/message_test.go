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

func TestSignatureMarshalCompatibilityAndPreservation(t *testing.T) {
	t.Run("unsigned_marshal_omits_signature_line", func(t *testing.T) {
		msg := validSampleMessage()
		msg.Signature = ""
		raw, err := Marshal(msg)
		if err != nil {
			t.Fatalf("Marshal failed: %v", err)
		}
		if strings.Contains(string(raw), "signature:") {
			t.Fatalf("unsigned Marshal must not emit signature line, got:\n%s", string(raw))
		}
	})

	t.Run("lossless_parse_marshal_preserves_uppercase_hex", func(t *testing.T) {
		upperSig := strings.Repeat("A1B2C3D4E5F60789", 4) // 64 uppercase hex chars
		raw := strings.Join([]string{
			"---",
			"id: msg-upper-sig",
			"timestamp: 2026-12-08T09:30:00.123456Z",
			"from_agent: planner-alpha",
			"to_agent: coder-beta",
			"thread_id: thr-a1b2c3d4e5f6",
			"hop_count: 0",
			"max_hops: 5",
			"status: pending",
			"signature: " + upperSig,
			"---",
			"Hello\n",
		}, "\n")

		parsed, err := Parse([]byte(raw))
		if err != nil {
			t.Fatalf("Parse failed: %v", err)
		}
		if parsed.Signature != upperSig {
			t.Fatalf("parsed.Signature = %q, want %q", parsed.Signature, upperSig)
		}

		marshaled, err := Marshal(parsed)
		if err != nil {
			t.Fatalf("Marshal failed: %v", err)
		}
		if string(marshaled) != raw {
			t.Fatalf("Marshal did not preserve uppercase signature losslessly.\ngot:\n%s\nwant:\n%s", string(marshaled), raw)
		}
	})
}

func TestSignMarshalParseVerifyRoundTrip(t *testing.T) {
	key := []byte("super-secret-shared-hmac-key")
	msg := validSampleMessage()
	// Non-UTC timezone must normalize identically on Sign and VerifySignature.
	cet := time.FixedZone("CET", 3600)
	msg.Timestamp = msg.Timestamp.In(cet)

	signed, err := Sign(msg, key)
	if err != nil {
		t.Fatalf("Sign failed: %v", err)
	}
	if len(signed.Signature) != 64 || signed.Signature != strings.ToLower(signed.Signature) {
		t.Fatalf("expected 64-char lowercase hex signature, got %q", signed.Signature)
	}

	raw, err := Marshal(signed)
	if err != nil {
		t.Fatalf("Marshal failed: %v", err)
	}
	parsed, err := Parse(raw)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if err := VerifySignature(parsed, key); err != nil {
		t.Fatalf("VerifySignature after Marshal+Parse failed: %v", err)
	}

	// Verify that signing a UTC timestamp and verifying a non-UTC representation matches.
	msgUTC := validSampleMessage()
	signedUTC, err := Sign(msgUTC, key)
	if err != nil {
		t.Fatalf("Sign UTC failed: %v", err)
	}
	signedUTC.Timestamp = signedUTC.Timestamp.In(time.FixedZone("PST", -8*3600))
	if err := VerifySignature(signedUTC, key); err != nil {
		t.Fatalf("VerifySignature with non-UTC equivalent timestamp failed: %v", err)
	}
}

func TestVerifySignatureFailuresAndValidation(t *testing.T) {
	key := []byte("primary-signing-key")
	wrongKey := []byte("wrong-signing-key")
	base := validSampleMessage()
	signed, err := Sign(base, key)
	if err != nil {
		t.Fatalf("Sign failed: %v", err)
	}

	t.Run("tampered_from_agent", func(t *testing.T) {
		tampered := signed
		tampered.FromAgent = "evil-agent"
		if err := VerifySignature(tampered, key); !errors.Is(err, ErrInvalidSignature) {
			t.Fatalf("err = %v, want ErrInvalidSignature", err)
		}
	})

	t.Run("tampered_hop_count", func(t *testing.T) {
		tampered := signed
		tampered.HopCount = signed.HopCount + 1
		if err := VerifySignature(tampered, key); !errors.Is(err, ErrInvalidSignature) {
			t.Fatalf("err = %v, want ErrInvalidSignature", err)
		}
	})

	t.Run("tampered_to_agent", func(t *testing.T) {
		tampered := signed
		tampered.ToAgent = "other-agent"
		if err := VerifySignature(tampered, key); !errors.Is(err, ErrInvalidSignature) {
			t.Fatalf("err = %v, want ErrInvalidSignature", err)
		}
	})

	t.Run("tampered_body", func(t *testing.T) {
		tampered := signed
		tampered.Body = signed.Body + "extra"
		if err := VerifySignature(tampered, key); !errors.Is(err, ErrInvalidSignature) {
			t.Fatalf("err = %v, want ErrInvalidSignature", err)
		}
	})

	t.Run("wrong_key", func(t *testing.T) {
		if err := VerifySignature(signed, wrongKey); !errors.Is(err, ErrInvalidSignature) {
			t.Fatalf("err = %v, want ErrInvalidSignature", err)
		}
	})

	t.Run("missing_signature", func(t *testing.T) {
		unsigned := validSampleMessage()
		if err := VerifySignature(unsigned, key); !errors.Is(err, ErrMissingSignature) {
			t.Fatalf("err = %v, want ErrMissingSignature", err)
		}
	})

	t.Run("empty_signing_key", func(t *testing.T) {
		if _, err := ComputeSignature(base, nil); !errors.Is(err, ErrEmptySigningKey) {
			t.Fatalf("ComputeSignature(nil) err = %v, want ErrEmptySigningKey", err)
		}
		if _, err := Sign(base, []byte{}); !errors.Is(err, ErrEmptySigningKey) {
			t.Fatalf("Sign(empty) err = %v, want ErrEmptySigningKey", err)
		}
		if err := VerifySignature(signed, nil); !errors.Is(err, ErrEmptySigningKey) {
			t.Fatalf("VerifySignature(nil) err = %v, want ErrEmptySigningKey", err)
		}
		if err := VerifySignature(signed, []byte{}); !errors.Is(err, ErrEmptySigningKey) {
			t.Fatalf("VerifySignature(empty) err = %v, want ErrEmptySigningKey", err)
		}
	})

	t.Run("malformed_hex_signature_parse_validate_vs_direct_verify", func(t *testing.T) {
		malformedCases := []struct {
			name string
			sig  string
		}{
			{name: "too_short", sig: "deadbeef"},
			{name: "too_long", sig: strings.Repeat("a", 66)},
			{name: "non_hex", sig: strings.Repeat("z", 64)},
		}

		for _, tc := range malformedCases {
			t.Run(tc.name, func(t *testing.T) {
				// Direct VerifySignature on unvalidated struct returns ErrInvalidSignature.
				m := signed
				m.Signature = tc.sig
				if err := VerifySignature(m, key); !errors.Is(err, ErrInvalidSignature) {
					t.Fatalf("VerifySignature err = %v, want ErrInvalidSignature", err)
				}

				// Validate() returns ErrInvalidFieldValue.
				if err := m.Validate(); !errors.Is(err, ErrInvalidFieldValue) {
					t.Fatalf("Validate() err = %v, want ErrInvalidFieldValue", err)
				}

				// Parse() rejects malformed signature with ErrInvalidFieldValue.
				raw := strings.Join([]string{
					"---",
					"id: msg-bad-sig",
					"timestamp: 2026-12-08T09:30:00Z",
					"from_agent: alpha",
					"to_agent: beta",
					"thread_id: thr-1",
					"hop_count: 0",
					"max_hops: 5",
					"status: pending",
					"signature: " + tc.sig,
					"---",
					"body",
				}, "\n")
				if _, err := Parse([]byte(raw)); !errors.Is(err, ErrInvalidFieldValue) {
					t.Fatalf("Parse() err = %v, want ErrInvalidFieldValue", err)
				}
			})
		}

		// Empty signature scalar in frontmatter is also rejected by Parse with ErrInvalidFieldValue.
		rawEmptySig := strings.Join([]string{
			"---",
			"id: msg-empty-sig",
			"timestamp: 2026-12-08T09:30:00Z",
			"from_agent: alpha",
			"to_agent: beta",
			"thread_id: thr-1",
			"hop_count: 0",
			"max_hops: 5",
			"status: pending",
			`signature: ""`,
			"---",
			"body",
		}, "\n")
		if _, err := Parse([]byte(rawEmptySig)); !errors.Is(err, ErrInvalidFieldValue) {
			t.Fatalf("Parse(empty signature) err = %v, want ErrInvalidFieldValue", err)
		}

		// Duplicate signature field rejected with ErrDuplicateField.
		validHex := strings.Repeat("a", 64)
		rawDupSig := strings.Join([]string{
			"---",
			"id: msg-dup-sig",
			"timestamp: 2026-12-08T09:30:00Z",
			"from_agent: alpha",
			"to_agent: beta",
			"thread_id: thr-1",
			"hop_count: 0",
			"max_hops: 5",
			"status: pending",
			"signature: " + validHex,
			"signature: " + validHex,
			"---",
			"body",
		}, "\n")
		if _, err := Parse([]byte(rawDupSig)); !errors.Is(err, ErrDuplicateField) {
			t.Fatalf("Parse(duplicate signature) err = %v, want ErrDuplicateField", err)
		}
	})
}
