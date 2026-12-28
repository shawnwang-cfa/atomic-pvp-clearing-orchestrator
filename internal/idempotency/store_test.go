package idempotency

import (
	"errors"
	"sync"
	"testing"
)

func TestIdempotencyCheckOrReserveAndConflict(t *testing.T) {
	st := NewStore()
	h1, err := HashRequest(map[string]any{"amt": 100, "asset": "CNH"})
	if err != nil {
		t.Fatal(err)
	}
	h2, _ := HashRequest(map[string]any{"amt": 200, "asset": "CNH"})

	id, replay, err := st.CheckOrReserve("k1", h1, "sg_1")
	if err != nil || replay || id != "sg_1" {
		t.Fatalf("expected fresh reservation sg_1, got id=%s replay=%v err=%v", id, replay, err)
	}
	id, replay, err = st.CheckOrReserve("k1", h1, "sg_2")
	if err != nil || !replay || id != "sg_1" {
		t.Fatalf("expected replay sg_1, got id=%s replay=%v err=%v", id, replay, err)
	}
	if _, _, err := st.CheckOrReserve("k1", h2, "sg_3"); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("expected ErrIdempotencyConflict, got %v", err)
	}
	if _, _, err := st.CheckOrReserve("", h1, "sg_4"); !errors.Is(err, ErrMissingIdempotencyKey) {
		t.Fatalf("expected ErrMissingIdempotencyKey, got %v", err)
	}
}

func TestConcurrentCallbackDeduplication(t *testing.T) {
	st := NewStore()
	var wg sync.WaitGroup
	var mu sync.Mutex
	firstCount := 0
	for i := 0; i < 64; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			seen := st.MarkCallbackProcessed("sg_1:legB:LOCK:tx_abc:blk_99")
			if !seen {
				mu.Lock()
				firstCount++
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if firstCount != 1 {
		t.Fatalf("expected exactly 1 first-time callback acceptance, got %d", firstCount)
	}
}
