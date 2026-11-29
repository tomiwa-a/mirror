package sink

import (
	"errors"
	"math/rand/v2"
	"time"
)

type Retry struct {
	MaxAttempts int
	Base        time.Duration
	Max         time.Duration
}

// Backoff returns a full-jitter delay after the given failed attempt (1-based).
func (r Retry) Backoff(attempt int) time.Duration {
	ceiling := r.Base
	for i := 1; i < attempt && ceiling < r.Max; i++ {
		ceiling *= 2
	}
	ceiling = min(ceiling, r.Max)
	if ceiling <= 0 {
		return 0
	}
	return rand.N(ceiling) + 1
}

type permanent struct{ err error }

func (p permanent) Error() string { return p.err.Error() }
func (p permanent) Unwrap() error { return p.err }

// Permanent marks an error that retrying cannot fix.
func Permanent(err error) error { return permanent{err} }

func IsPermanent(err error) bool {
	var p permanent
	return errors.As(err, &p)
}
