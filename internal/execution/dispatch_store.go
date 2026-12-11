package execution

import "time"

type WakeBackoff struct {
	Schedule, Reconcile, Claim bool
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
