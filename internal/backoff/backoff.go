// Package backoff spaces repeated connection and polling attempts.
package backoff

import (
	"math/rand/v2"
	"time"
)

// Backoff belongs to one retry loop. The upper bound doubles on each failure.
type Backoff struct {
	base, limit, upper time.Duration
}

func New(base, limit time.Duration) Backoff {
	return Backoff{base: base, limit: max(base, limit), upper: base}
}

func (b *Backoff) Reset() { b.upper = b.base }

// Next samples the upper half of the current window. Saturating before
// addition keeps even very large user-supplied poll intervals safe.
func (b *Backoff) Next() time.Duration {
	b.upper += min(b.upper, b.limit-b.upper)
	low := max(b.base, b.upper/2)
	return low + rand.N(b.upper-low+1)
}
