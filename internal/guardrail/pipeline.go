package guardrail

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/emilianoPiz/LetThemTalk/internal/message"
)

// Pipeline orchestrates strict parsing, deduplication, loop protection, and payload sanitization.
type Pipeline struct {
	cfg       Config
	loop      *LoopGuard
	dedup     DedupStore
	sanitizer *PayloadSanitizer
}

// NewPipeline creates a guardrail Pipeline with the provided configuration and DedupStore.
func NewPipeline(cfg Config, dedup DedupStore) (*Pipeline, error) {
	if cfg.RequireSignature && len(cfg.HMACKey) == 0 {
		return nil, ErrMissingHMACKey
	}
	if len(cfg.HMACKey) > 0 {
		cfg.HMACKey = bytes.Clone(cfg.HMACKey)
	}

	defaults := DefaultConfig()
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = defaults.MaxBodyBytes
	}
	if cfg.LockTTL <= 0 {
		cfg.LockTTL = defaults.LockTTL
	}
	if cfg.Now == nil {
		cfg.Now = defaults.Now
	}

	return &Pipeline{
		cfg:       cfg,
		loop:      NewLoopGuard(),
		dedup:     dedup,
		sanitizer: NewPayloadSanitizer(cfg),
	}, nil
}

// EvaluateInbound runs the inbound guardrails in strict order.
// IMPORTANT: EvaluateInbound only calls dedup.Claim (never Commit or Release).
func (p *Pipeline) EvaluateInbound(ctx context.Context, raw []byte, sourceName string) EvaluationResult {
	if len(bytes.TrimSpace(raw)) == 0 {
		return EvaluationResult{
			Decision:  DecisionDeadLetter,
			Code:      "INVALID_FRONTMATTER",
			Reason:    fmt.Sprintf("empty raw message (%s)", sourceName),
			Err:       ErrEmptyHookInput,
			ClaimedID: "",
		}
	}

	msg, err := message.Parse(raw)
	if err != nil {
		return EvaluationResult{
			Decision:  DecisionDeadLetter,
			Code:      "INVALID_FRONTMATTER",
			Reason:    err.Error(),
			Err:       err,
			ClaimedID: "",
		}
	}

	if len(p.cfg.HMACKey) > 0 && (p.cfg.RequireSignature || msg.Signature != "") {
		if sigErr := message.VerifySignature(msg, p.cfg.HMACKey); sigErr != nil {
			return EvaluationResult{
				Decision:  DecisionDeadLetter,
				Code:      "INVALID_SIGNATURE",
				Reason:    sigErr.Error(),
				Message:   &msg,
				Err:       fmt.Errorf("%w: %v", ErrInvalidSignature, sigErr),
				ClaimedID: "",
			}
		}
	}

	if p.dedup == nil {
		return EvaluationResult{
			Decision:  DecisionDeadLetter,
			Code:      "DEDUP_ERROR",
			Reason:    "dedup store is nil",
			Message:   &msg,
			Err:       errors.New("guardrail: dedup store is nil"),
			ClaimedID: "",
		}
	}

	status, claimErr := p.dedup.Claim(ctx, msg.ID)
	if claimErr != nil {
		return EvaluationResult{
			Decision:  DecisionDeadLetter,
			Code:      "DEDUP_ERROR",
			Reason:    claimErr.Error(),
			Message:   &msg,
			Err:       claimErr,
			ClaimedID: "",
		}
	}

	switch status {
	case ClaimInFlight:
		return EvaluationResult{
			Decision:  DecisionSkipInFlight,
			Code:      "IN_FLIGHT",
			Reason:    "message is currently in flight",
			Message:   &msg,
			ClaimedID: "",
		}
	case ClaimAlreadySeen:
		decision := DecisionDropDuplicate
		if p.cfg.DuplicateToDeadLetter {
			decision = DecisionDeadLetter
		}
		return EvaluationResult{
			Decision:  decision,
			Code:      "DUPLICATE_MESSAGE_ID",
			Reason:    ErrDuplicateID.Error(),
			Message:   &msg,
			Err:       ErrDuplicateID,
			ClaimedID: "",
		}
	case ClaimAcquired:
		// ClaimedID must be set to msg.ID from this point onward.
	default:
		return EvaluationResult{
			Decision:  DecisionDeadLetter,
			Code:      "DEDUP_ERROR",
			Reason:    fmt.Sprintf("unexpected claim status: %q", status),
			Message:   &msg,
			Err:       fmt.Errorf("guardrail: unexpected claim status %q", status),
			ClaimedID: "",
		}
	}

	if loopErr := p.loop.Check(msg); loopErr != nil {
		return EvaluationResult{
			Decision:  DecisionDeadLetter,
			Code:      "HOP_LIMIT_EXCEEDED",
			Reason:    loopErr.Error(),
			Message:   &msg,
			Err:       loopErr,
			ClaimedID: msg.ID,
		}
	}

	sanitized, sanErr := p.sanitizer.Sanitize(msg)
	if sanErr != nil {
		return EvaluationResult{
			Decision:  DecisionDeadLetter,
			Code:      "PAYLOAD_REJECTED",
			Reason:    sanErr.Error(),
			Message:   &msg,
			Err:       sanErr,
			ClaimedID: msg.ID,
		}
	}

	return EvaluationResult{
		Decision:  DecisionAllow,
		Code:      "OK",
		Reason:    "ok",
		Message:   &msg,
		Sanitized: &sanitized,
		ClaimedID: msg.ID,
	}
}

// PrepareOutbound validates an outbound message before sending.
func (p *Pipeline) PrepareOutbound(ctx context.Context, msg message.Message, forward bool) (message.Message, error) {
	if err := msg.Validate(); err != nil {
		return message.Message{}, err
	}
	if len(msg.Body) > p.cfg.MaxBodyBytes {
		return message.Message{}, ErrPayloadTooLarge
	}
	if p.dedup != nil {
		seen, err := p.dedup.Has(ctx, msg.ID)
		if err != nil {
			return message.Message{}, err
		}
		if seen {
			return message.Message{}, ErrDuplicateID
		}
	}
	var out message.Message
	if forward {
		var err error
		out, err = p.loop.NextHop(msg)
		if err != nil {
			return message.Message{}, err
		}
	} else {
		if err := p.loop.Check(msg); err != nil {
			return message.Message{}, err
		}
		out = msg
	}
	if len(p.cfg.HMACKey) > 0 {
		signed, err := message.Sign(out, p.cfg.HMACKey)
		if err != nil {
			return message.Message{}, err
		}
		out = signed
	}
	return out, nil
}
