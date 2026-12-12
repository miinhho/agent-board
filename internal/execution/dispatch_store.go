package execution

import "time"

// WakeBackoff excludes work at or before each failed pass's store-clock sample.
type WakeBackoff struct {
	Schedule, Reconcile, Claim time.Time
}

// DispatchWake is an observation, not a reservation. The store rechecks each
// selected transition inside its transaction.
type DispatchWake struct {
	Sampled, Schedule, Reconcile, Claim, LockedUntil time.Time
}

func (w DispatchWake) Next() time.Time {
	return firstDispatchTime(w.Schedule, w.Reconcile, w.Claim, w.LockedUntil)
}

func firstDispatchTime(times ...time.Time) time.Time {
	var first time.Time
	for _, at := range times {
		if !at.IsZero() && (first.IsZero() || at.Before(first)) {
			first = at
		}
	}
	return first
}

type ClaimedAttempt struct {
	AttemptInput
	TraceContext  string
	LocalDeadline time.Time // Monotonic deadline for a lease granted by the database.
}

func ClockTime(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }

func instant(n int64) time.Time {
	if n == 0 {
		return time.Time{}
	}
	return time.UnixMicro(n).UTC()
}

// PreSubmissionReason recognizes only proof bound to this exact attempt.
func PreSubmissionReason(input AttemptInput, err error) (AttemptReason, bool) {
	if rejected, ok := err.(*AttemptNotSubmitted); ok && rejected.matches(input) {
		return rejected.Reason, true
	}
	return "", false
}
