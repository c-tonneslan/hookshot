package worker

import (
	"math/rand/v2"
	"time"
)

// Backoff computes retry delays: exponential growth from Base, capped at Max,
// with "equal jitter". The ceiling for attempt n is min(Max, Base * 2^(n-1));
// the delay is a random value in [ceiling/2, ceiling].
//
// The jitter spreads retries out so that a burst of failures (say, an endpoint
// that was down for a minute) doesn't come back as a synchronized burst of
// retries. Keeping the lower half fixed guarantees the delay still grows with
// each attempt, unlike "full jitter" which can pick something near zero.
type Backoff struct {
	Base time.Duration
	Max  time.Duration
}

// Delay returns how long to wait after the given failed attempt (1-based).
func (b Backoff) Delay(attempt int) time.Duration {
	// Double from Base until we reach the attempt or the cap. Looping (rather
	// than Base << (attempt-1)) can't overflow for large attempt numbers.
	ceiling := b.Base
	for i := 1; i < attempt && ceiling < b.Max; i++ {
		ceiling *= 2
	}
	ceiling = min(ceiling, b.Max)
	half := ceiling / 2
	return half + rand.N(ceiling-half+1)
}
