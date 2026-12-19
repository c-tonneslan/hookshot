package worker

import (
	"testing"
	"time"
)

func TestBackoffBounds(t *testing.T) {
	b := Backoff{Base: time.Second, Max: time.Hour}
	tests := []struct {
		attempt int
		ceiling time.Duration
	}{
		{1, time.Second},
		{2, 2 * time.Second},
		{3, 4 * time.Second},
		{10, 512 * time.Second},
		{13, time.Hour}, // 4096s > 1h, capped
		{100, time.Hour},
		{10_000, time.Hour},
	}
	for _, tt := range tests {
		for range 1000 {
			d := b.Delay(tt.attempt)
			if d < tt.ceiling/2 || d > tt.ceiling {
				t.Fatalf("attempt %d: delay %v outside [%v, %v]", tt.attempt, d, tt.ceiling/2, tt.ceiling)
			}
		}
	}
}

func TestBackoffIsJittered(t *testing.T) {
	b := Backoff{Base: time.Second, Max: time.Hour}
	seen := map[time.Duration]bool{}
	for range 100 {
		seen[b.Delay(5)] = true
	}
	if len(seen) < 50 {
		t.Fatalf("expected jittered delays, got only %d distinct values", len(seen))
	}
}
