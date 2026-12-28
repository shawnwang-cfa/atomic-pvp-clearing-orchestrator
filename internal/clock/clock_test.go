package clock

import (
	"sync"
	"testing"
	"time"
)

func TestFakeClockConcurrentAdvance(t *testing.T) {
	start := time.Date(2026, 12, 28, 15, 0, 0, 0, time.UTC)
	fc := NewFakeClock(start)

	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 100; j++ {
				fc.Advance(time.Second)
				_ = fc.Now()
			}
		}()
	}
	wg.Wait()

	want := start.Add(1600 * time.Second)
	if !fc.Now().Equal(want) {
		t.Fatalf("got %s, want %s", fc.Now(), want)
	}
	fc.Set(start)
	if !fc.Now().Equal(start) {
		t.Fatalf("Set failed: got %s, want %s", fc.Now(), start)
	}
	if (RealClock{}).Now().IsZero() {
		t.Fatal("RealClock returned zero time")
	}
}
