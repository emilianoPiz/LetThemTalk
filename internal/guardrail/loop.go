package guardrail

import "github.com/emilianopizzuti/letThemTalk/internal/message"

// LoopGuard enforces hop_count and max_hops bounds to prevent infinite forwarding loops.
type LoopGuard struct{}

// NewLoopGuard creates a new LoopGuard.
func NewLoopGuard() *LoopGuard {
	return &LoopGuard{}
}

// Check verifies that MaxHops > 0 and HopCount >= 0 (otherwise ErrInvalidHopBounds)
// and that HopCount < MaxHops (otherwise ErrLoopDetected).
func (g *LoopGuard) Check(msg message.Message) error {
	if msg.MaxHops <= 0 || msg.HopCount < 0 {
		return ErrInvalidHopBounds
	}
	if msg.HopCount >= msg.MaxHops {
		return ErrLoopDetected
	}
	return nil
}

// NextHop validates msg via Check, computes next.HopCount = msg.HopCount + 1 on a copy,
// and verifies again that next.HopCount < next.MaxHops (returning ErrLoopDetected otherwise).
func (g *LoopGuard) NextHop(msg message.Message) (message.Message, error) {
	if err := g.Check(msg); err != nil {
		return message.Message{}, err
	}
	next := msg
	next.HopCount = msg.HopCount + 1
	if next.HopCount >= next.MaxHops {
		return message.Message{}, ErrLoopDetected
	}
	return next, nil
}
