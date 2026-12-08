package message

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
)

const signatureDomainPrefix = "mdbus-hmac-v1\n"

// CanonicalSigningPayload returns the domain-separated canonical byte representation
// of msg used for HMAC-SHA256 signing and verification.
func CanonicalSigningPayload(msg Message) ([]byte, error) {
	msg.Signature = ""
	canonical, err := Marshal(msg)
	if err != nil {
		return nil, err
	}
	payload := make([]byte, len(signatureDomainPrefix)+len(canonical))
	copy(payload, signatureDomainPrefix)
	copy(payload[len(signatureDomainPrefix):], canonical)
	return payload, nil
}

// ComputeSignature computes the lowercase hex HMAC-SHA256 signature of msg using key.
func ComputeSignature(msg Message, key []byte) (string, error) {
	if len(key) == 0 {
		return "", ErrEmptySigningKey
	}
	payload, err := CanonicalSigningPayload(msg)
	if err != nil {
		return "", err
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil)), nil
}

// Sign computes the HMAC-SHA256 signature for msg and returns a copy with Signature set.
func Sign(msg Message, key []byte) (Message, error) {
	sig, err := ComputeSignature(msg, key)
	if err != nil {
		return Message{}, err
	}
	msg.Signature = sig
	return msg, nil
}

// VerifySignature verifies msg.Signature against the canonical HMAC-SHA256 computed with key.
func VerifySignature(msg Message, key []byte) error {
	if len(key) == 0 {
		return ErrEmptySigningKey
	}
	if msg.Signature == "" {
		return ErrMissingSignature
	}
	sigBytes, err := hex.DecodeString(msg.Signature)
	if err != nil || len(sigBytes) != sha256.Size {
		return ErrInvalidSignature
	}
	payload, err := CanonicalSigningPayload(msg)
	if err != nil {
		return err
	}
	mac := hmac.New(sha256.New, key)
	_, _ = mac.Write(payload)
	expected := mac.Sum(nil)
	if subtle.ConstantTimeCompare(expected, sigBytes) != 1 {
		return ErrInvalidSignature
	}
	return nil
}
