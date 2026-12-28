// Package crypto implements IETF draft-thomas-crypto-conditions-02
// PREIMAGE-SHA-256 binary encoding (used natively by XRPL Escrow),
// EVM HTLC SHA-256 hashlock verification, webhook HMAC-SHA256 authentication,
// and asymmetric timelock safety validation.
package crypto

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
)

const (
	// PreimageSize is the fixed 32-byte secret size for cross-chain binding.
	PreimageSize = 32
	// XRPLConditionLen is the DER length of a PREIMAGE-SHA-256 condition:
	// A0 25 80 20 <32-byte fingerprint> 81 01 20.
	XRPLConditionLen = 39
	// XRPLFulfillmentLen is the DER length of a PREIMAGE-SHA-256 fulfillment:
	// A0 22 80 20 <32-byte preimage>.
	XRPLFulfillmentLen = 36
)

var (
	// ErrInvalidPreimageSize indicates the preimage is not 32 bytes.
	ErrInvalidPreimageSize = errors.New("crypto: preimage must be exactly 32 bytes")
	// ErrMalformedCondition indicates an invalid PREIMAGE-SHA-256 DER condition.
	ErrMalformedCondition = errors.New("crypto: malformed XRPL PREIMAGE-SHA-256 condition")
	// ErrMalformedFulfillment indicates an invalid PREIMAGE-SHA-256 DER fulfillment.
	ErrMalformedFulfillment = errors.New("crypto: malformed XRPL PREIMAGE-SHA-256 fulfillment")
	// ErrHashlockMismatch indicates constant-time verification failed.
	ErrHashlockMismatch = errors.New("crypto: fulfillment/preimage does not match condition/hashlock")
)

// SwapSecret binds one 32-byte secret preimage simultaneously to an XRPL
// Crypto-Condition Escrow and an EVM HTLC bytes32 hashlock.
type SwapSecret struct {
	Preimage        []byte
	Hashlock        [32]byte
	XRPLCondition   []byte
	XRPLFulfillment []byte
}

// GenerateSwapSecret creates a cryptographically random SwapSecret.
func GenerateSwapSecret() (*SwapSecret, error) {
	p := make([]byte, PreimageSize)
	if _, err := rand.Read(p); err != nil {
		return nil, fmt.Errorf("crypto: rand failed: %w", err)
	}
	return FromPreimage(p)
}

// FromPreimage constructs the XRPL DER condition, XRPL DER fulfillment, and
// EVM SHA-256 hashlock from an existing 32-byte preimage.
func FromPreimage(preimage []byte) (*SwapSecret, error) {
	if len(preimage) != PreimageSize {
		return nil, ErrInvalidPreimageSize
	}
	p := make([]byte, PreimageSize)
	copy(p, preimage)
	hl := sha256.Sum256(p)

	cond := encodeXRPLCondition(hl)
	fulfill := encodeXRPLFulfillment(p)

	return &SwapSecret{
		Preimage:        p,
		Hashlock:        hl,
		XRPLCondition:   cond,
		XRPLFulfillment: fulfill,
	}, nil
}

// ConditionHex returns the uppercase hex-encoded XRPL DER condition.
func (s *SwapSecret) ConditionHex() string {
	return stringsToUpperHex(s.XRPLCondition)
}

// FulfillmentHex returns the uppercase hex-encoded XRPL DER fulfillment.
func (s *SwapSecret) FulfillmentHex() string {
	return stringsToUpperHex(s.XRPLFulfillment)
}

// HashlockHex returns the lowercase 0x-prefixed EVM bytes32 hashlock.
func (s *SwapSecret) HashlockHex() string {
	return "0x" + hex.EncodeToString(s.Hashlock[:])
}

// EncodeXRPLFulfillment wraps a 32-byte preimage in PREIMAGE-SHA-256 DER framing.
func EncodeXRPLFulfillment(preimage []byte) ([]byte, error) {
	if len(preimage) != PreimageSize {
		return nil, ErrInvalidPreimageSize
	}
	return encodeXRPLFulfillment(preimage), nil
}

// EncodeXRPLCondition wraps a 32-byte SHA-256 hashlock in PREIMAGE-SHA-256 DER framing.
func EncodeXRPLCondition(hashlock [32]byte) []byte {
	return encodeXRPLCondition(hashlock)
}

func encodeXRPLCondition(hashlock [32]byte) []byte {
	cond := make([]byte, XRPLConditionLen)
	cond[0] = 0xA0 // context-specific constructed tag 0 (PREIMAGE-SHA-256)
	cond[1] = 0x25 // length 37
	cond[2] = 0x80 // context-specific primitive tag 0 (fingerprint)
	cond[3] = 0x20 // length 32
	copy(cond[4:36], hashlock[:])
	cond[36] = 0x81 // context-specific primitive tag 1 (cost)
	cond[37] = 0x01 // length 1
	cond[38] = 0x20 // cost = 32 bytes
	return cond
}

func encodeXRPLFulfillment(preimage []byte) []byte {
	ful := make([]byte, XRPLFulfillmentLen)
	ful[0] = 0xA0 // context-specific constructed tag 0 (PREIMAGE-SHA-256)
	ful[1] = 0x22 // length 34
	ful[2] = 0x80 // context-specific primitive tag 0 (preimage)
	ful[3] = 0x20 // length 32
	copy(ful[4:36], preimage)
	return ful
}

// VerifyXRPLFulfillment strictly parses both DER structures, recomputes the
// condition from the fulfillment's preimage, and compares in constant time.
func VerifyXRPLFulfillment(condition, fulfillment []byte) ([]byte, error) {
	if len(condition) != XRPLConditionLen ||
		condition[0] != 0xA0 || condition[1] != 0x25 ||
		condition[2] != 0x80 || condition[3] != 0x20 ||
		condition[36] != 0x81 || condition[37] != 0x01 || condition[38] != 0x20 {
		return nil, ErrMalformedCondition
	}
	if len(fulfillment) != XRPLFulfillmentLen ||
		fulfillment[0] != 0xA0 || fulfillment[1] != 0x22 ||
		fulfillment[2] != 0x80 || fulfillment[3] != 0x20 {
		return nil, ErrMalformedFulfillment
	}
	preimage := make([]byte, PreimageSize)
	copy(preimage, fulfillment[4:36])
	digest := sha256.Sum256(preimage)
	recomputed := encodeXRPLCondition(digest)
	if subtle.ConstantTimeCompare(condition, recomputed) != 1 {
		return nil, ErrHashlockMismatch
	}
	return preimage, nil
}

// VerifyEVMHashlock checks SHA256(preimage) == hashlock in constant time.
func VerifyEVMHashlock(hashlock [32]byte, preimage []byte) error {
	if len(preimage) != PreimageSize {
		return ErrInvalidPreimageSize
	}
	digest := sha256.Sum256(preimage)
	if subtle.ConstantTimeCompare(hashlock[:], digest[:]) != 1 {
		return ErrHashlockMismatch
	}
	return nil
}

// SignWebhookHMAC produces a hex-encoded HMAC-SHA256 signature over payload.
func SignWebhookHMAC(secret, payload []byte) string {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write(payload)
	return hex.EncodeToString(mac.Sum(nil))
}

// VerifyWebhookHMAC validates a hex-encoded HMAC-SHA256 signature in constant time.
func VerifyWebhookHMAC(secret, payload []byte, sigHex string) bool {
	if len(secret) == 0 || sigHex == "" {
		return false
	}
	expected := SignWebhookHMAC(secret, payload)
	expBytes, err := hex.DecodeString(expected)
	if err != nil {
		return false
	}
	gotBytes, err := hex.DecodeString(sigHex)
	if err != nil {
		return false
	}
	return hmac.Equal(expBytes, gotBytes)
}

func stringsToUpperHex(b []byte) string {
	const hexDigits = "0123456789ABCDEF"
	out := make([]byte, len(b)*2)
	for i, v := range b {
		out[i*2] = hexDigits[v>>4]
		out[i*2+1] = hexDigits[v&0x0F]
	}
	return string(out)
}
