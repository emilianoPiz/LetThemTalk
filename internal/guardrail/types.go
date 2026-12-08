package guardrail

import (
	"errors"
	"time"

	"github.com/emilianoPiz/LetThemTalk/internal/message"
)

// Decision represents the outcome of inbound guardrail evaluation.
type Decision string

const (
	DecisionAllow         Decision = "allow"
	DecisionDeadLetter    Decision = "dead_letter"
	DecisionDropDuplicate Decision = "drop_duplicate"
	DecisionSkipInFlight  Decision = "skip_in_flight"
)

// ClaimStatus represents the result of attempting to claim a message ID in DedupStore.
type ClaimStatus string

const (
	ClaimAcquired    ClaimStatus = "acquired"
	ClaimAlreadySeen ClaimStatus = "already_seen"
	ClaimInFlight    ClaimStatus = "in_flight"
)

const (
	DefaultLockTTL    = 5 * time.Minute
	HookLockTTLMargin = 30 * time.Second
)

var (
	ErrLoopDetected      = errors.New("guardrail: infinite loop detected (hop_count >= max_hops)")
	ErrInvalidHopBounds  = errors.New("guardrail: invalid hop_count or max_hops")
	ErrDuplicateID       = errors.New("guardrail: duplicate message id")
	ErrPayloadTooLarge   = errors.New("guardrail: payload body exceeds maximum bytes")
	ErrEmptyHookInput    = errors.New("guardrail: empty raw message")
	ErrSymlinkNotAllowed = errors.New("guardrail: symlink not allowed")
	ErrLockNotHeld       = errors.New("guardrail: dedup lock not held by current worker")
	ErrMissingHMACKey    = errors.New("guardrail: require_signature enabled without hmac_key")
	ErrInvalidSignature  = errors.New("guardrail: invalid or missing message signature")
)

// EffectiveLockTTL derives a safe dedup lock TTL from baseTTL and hookTimeout so
// slow hooks do not lose their exclusive lock before completion.
func EffectiveLockTTL(baseTTL, hookTimeout time.Duration) time.Duration {
	if baseTTL <= 0 {
		baseTTL = DefaultLockTTL
	}
	if hookTimeout > 0 && hookTimeout+HookLockTTLMargin > baseTTL {
		return hookTimeout + HookLockTTLMargin
	}
	return baseTTL
}

// Config configures the guardrail pipeline behavior.
type Config struct {
	MaxBodyBytes          int              // default 1 << 20 (1 MiB)
	DuplicateToDeadLetter bool             // default true
	LockTTL               time.Duration    // default 5 * time.Minute
	StripControlChars     bool             // default true
	NeutralizePromptTags  bool             // default true
	Now                   func() time.Time // default time.Now
	HMACKey               []byte           // optional shared key for HMAC-SHA256 authentication
	RequireSignature      bool             // when true, reject unsigned inbound messages
}

// DefaultConfig returns the safe default configuration for all guardrails.
func DefaultConfig() Config {
	return Config{
		MaxBodyBytes:          1 << 20,
		DuplicateToDeadLetter: true,
		LockTTL:               DefaultLockTTL,
		StripControlChars:     true,
		NeutralizePromptTags:  true,
		Now:                   time.Now,
	}
}

// TrustedMetadata exposes only the frontmatter fields already validated by the strict parser.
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

// SanitizedPayload cleanly separates trusted metadata from isolated untrusted content.
type SanitizedPayload struct {
	Metadata         TrustedMetadata `json:"trusted_metadata"`
	BoundaryNonce    string          `json:"boundary_nonce"`
	IsolatedEnvelope string          `json:"isolated_envelope"`
	SanitizedBody    string          `json:"sanitized_body"`
	BodySHA256       string          `json:"body_sha256"`
	ModFlags         []string        `json:"mod_flags,omitempty"`
}

// EvaluationResult represents the deterministic outcome of the guardrail pipeline.
type EvaluationResult struct {
	Decision  Decision
	Code      string
	Reason    string
	Message   *message.Message
	Sanitized *SanitizedPayload
	Err       error
	ClaimedID string // set whenever DedupStore.Claim returned ClaimAcquired
}
