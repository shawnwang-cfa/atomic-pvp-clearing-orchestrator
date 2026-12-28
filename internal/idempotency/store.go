// Package idempotency enforces Stripe-style request idempotency and exact
// rail webhook/callback deduplication with WAL-hydration support.
package idempotency

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
)

// ErrIdempotencyConflict indicates a reused Idempotency-Key with a divergent
// request payload (HTTP 409 Conflict).
var ErrIdempotencyConflict = errors.New("idempotency: key already used with different request payload")

// ErrMissingIdempotencyKey indicates an empty idempotency key.
var ErrMissingIdempotencyKey = errors.New("idempotency: key is required")

type requestEntry struct {
	Hash   string
	SagaID string
}

// Store maintains goroutine-safe idempotency reservations and callback markers.
type Store struct {
	mu       sync.RWMutex
	requests map[string]requestEntry
	cbs      map[string]struct{}
}

// NewStore initializes an empty idempotency store.
func NewStore() *Store {
	return &Store{
		requests: make(map[string]requestEntry),
		cbs:      make(map[string]struct{}),
	}
}

// HashRequest computes a canonical SHA-256 hex digest of a request payload.
func HashRequest(v any) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("idempotency: hash marshal: %w", err)
	}
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:]), nil
}

// CheckOrReserve returns:
//   - (existingSagaID, true, nil) when key and requestHash match a prior entry;
//   - ("", false, ErrIdempotencyConflict) when key matches with a different hash;
//   - (sagaID, false, nil) when newly reserved.
func (s *Store) CheckOrReserve(key, requestHash, sagaID string) (string, bool, error) {
	if key == "" {
		return "", false, ErrMissingIdempotencyKey
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.requests[key]; ok {
		if existing.Hash != requestHash {
			return "", false, ErrIdempotencyConflict
		}
		return existing.SagaID, true, nil
	}
	s.requests[key] = requestEntry{Hash: requestHash, SagaID: sagaID}
	return sagaID, false, nil
}

// Release deletes an uncommitted reservation (e.g., if pre-WAL validation fails).
func (s *Store) Release(key, sagaID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.requests[key]; ok && existing.SagaID == sagaID {
		delete(s.requests, key)
	}
}

// MarkCallbackProcessed atomically records dedupeKey and reports whether it had
// already been processed previously.
func (s *Store) MarkCallbackProcessed(dedupeKey string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, seen := s.cbs[dedupeKey]; seen {
		return true
	}
	s.cbs[dedupeKey] = struct{}{}
	return false
}

// RestoreRequestKey hydrates a persisted idempotency reservation from the WAL.
func (s *Store) RestoreRequestKey(key, requestHash, sagaID string) {
	if key == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.requests[key] = requestEntry{Hash: requestHash, SagaID: sagaID}
}

// RestoreCallbackKey hydrates a processed callback marker from the WAL.
func (s *Store) RestoreCallbackKey(dedupeKey string) {
	if dedupeKey == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cbs[dedupeKey] = struct{}{}
}
