package crypto

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"testing"
	"time"
)

func TestSwapSecretRoundTripAndTamperRejection(t *testing.T) {
	s, err := GenerateSwapSecret()
	if err != nil {
		t.Fatalf("GenerateSwapSecret failed: %v", err)
	}
	if len(s.XRPLCondition) != XRPLConditionLen {
		t.Fatalf("condition length = %d, want %d", len(s.XRPLCondition), XRPLConditionLen)
	}
	if len(s.XRPLFulfillment) != XRPLFulfillmentLen {
		t.Fatalf("fulfillment length = %d, want %d", len(s.XRPLFulfillment), XRPLFulfillmentLen)
	}

	gotPreimage, err := VerifyXRPLFulfillment(s.XRPLCondition, s.XRPLFulfillment)
	if err != nil {
		t.Fatalf("VerifyXRPLFulfillment failed: %v", err)
	}
	if !bytes.Equal(gotPreimage, s.Preimage) {
		t.Fatal("extracted preimage does not match original")
	}
	if err := VerifyEVMHashlock(s.Hashlock, gotPreimage); err != nil {
		t.Fatalf("VerifyEVMHashlock failed: %v", err)
	}

	// Ensure deterministic RFC SHA-256 fingerprint match.
	sum := sha256.Sum256(s.Preimage)
	if !bytes.Equal(s.XRPLCondition[4:36], sum[:]) {
		t.Fatal("XRPL condition fingerprint does not match SHA-256(preimage)")
	}

	// Tamper fulfillment byte.
	badFulfill := append([]byte(nil), s.XRPLFulfillment...)
	badFulfill[10] ^= 0xFF
	if _, err := VerifyXRPLFulfillment(s.XRPLCondition, badFulfill); !errors.Is(err, ErrHashlockMismatch) {
		t.Fatalf("expected ErrHashlockMismatch, got %v", err)
	}
	if err := VerifyEVMHashlock(s.Hashlock, badFulfill[4:36]); !errors.Is(err, ErrHashlockMismatch) {
		t.Fatalf("expected ErrHashlockMismatch on EVM check, got %v", err)
	}

	// Malformed DER framing.
	if _, err := VerifyXRPLFulfillment([]byte{0x00}, s.XRPLFulfillment); !errors.Is(err, ErrMalformedCondition) {
		t.Fatalf("expected ErrMalformedCondition, got %v", err)
	}
	if _, err := VerifyXRPLFulfillment(s.XRPLCondition, []byte{0x00}); !errors.Is(err, ErrMalformedFulfillment) {
		t.Fatalf("expected ErrMalformedFulfillment, got %v", err)
	}
}

func TestWebhookHMAC(t *testing.T) {
	secret := []byte("clearing-webhook-secret")
	payload := []byte(`{"saga_id":"sg_123","event":"LOCK_FINALIZED"}`)
	sig := SignWebhookHMAC(secret, payload)
	if !VerifyWebhookHMAC(secret, payload, sig) {
		t.Fatal("expected valid HMAC verification")
	}
	if VerifyWebhookHMAC(secret, []byte(`{"saga_id":"sg_999"}`), sig) {
		t.Fatal("expected tampered payload to fail HMAC verification")
	}
	if VerifyWebhookHMAC([]byte("wrong-secret"), payload, sig) {
		t.Fatal("expected wrong secret to fail HMAC verification")
	}
}

func TestValidateTimelocks(t *testing.T) {
	now := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	policy := DefaultTimelockPolicy()

	legA, legB := ComputeSafeTimelocks(now, policy)
	if err := ValidateTimelocks(now, legA, legB, policy); err != nil {
		t.Fatalf("ComputeSafeTimelocks failed validation: %v", err)
	}
	if !SafeToReveal(now, legA, legB, policy) {
		t.Fatal("expected SafeToReveal true at creation time")
	}
	if SafeToReveal(legB.Add(-time.Minute), legA, legB, policy) {
		t.Fatal("expected SafeToReveal false inside RevealSafetyMargin")
	}

	// Inverted timelocks (classic HTLC race vulnerability).
	if err := ValidateTimelocks(now, now.Add(45*time.Minute), now.Add(2*time.Hour), policy); !errors.Is(err, ErrUnsafeTimelockWindow) {
		t.Fatalf("expected ErrUnsafeTimelockWindow on inverted timelocks, got %v", err)
	}
	// Too narrow stagger window.
	if err := ValidateTimelocks(now, now.Add(90*time.Minute), now.Add(60*time.Minute), policy); !errors.Is(err, ErrUnsafeTimelockWindow) {
		t.Fatalf("expected ErrUnsafeTimelockWindow on narrow stagger, got %v", err)
	}
	// Responder window too short.
	if err := ValidateTimelocks(now, now.Add(4*time.Hour), now.Add(10*time.Minute), policy); !errors.Is(err, ErrUnsafeTimelockWindow) {
		t.Fatalf("expected ErrUnsafeTimelockWindow on short responder window, got %v", err)
	}
}

func BenchmarkCryptoConditionVerify(b *testing.B) {
	s, err := GenerateSwapSecret()
	if err != nil {
		b.Fatal(err)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := VerifyXRPLFulfillment(s.XRPLCondition, s.XRPLFulfillment); err != nil {
			b.Fatal(err)
		}
	}
}
