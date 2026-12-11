package execution

import (
	"fmt"
	"strings"
	"time"

	"github.com/robfig/cron/v3"
)

var calendarParser = cron.NewParser(cron.Minute | cron.Hour | cron.Dom | cron.Month | cron.Dow)

func ParseCalendar(expression string) (cron.Schedule, error) {
	if strings.HasPrefix(expression, "CRON_TZ=") || strings.HasPrefix(expression, "TZ=") {
		return nil, ErrInvalid
	}
	// The parser drops empty list members and ignores suffixes on wildcard ranges.
	for field := range strings.FieldsSeq(expression) {
		for member := range strings.SplitSeq(field, ",") {
			if member == "" || strings.HasPrefix(member, "*-") || strings.HasPrefix(member, "?-") {
				return nil, ErrInvalid
			}
		}
	}
	schedule, err := calendarParser.Parse(expression)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return schedule, nil
}

func lastCalendarStart(timeout time.Duration) time.Time {
	return time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC).Add(-time.Microsecond).Add(-timeout)
}

func nextCalendarSlot(schedule cron.Schedule, after, limit time.Time) time.Time {
	start := after.UTC()
	// Next stops after five years; UTC calendar patterns repeat every 400 years.
	for end := start.AddDate(400, 0, 0); start.Before(end) && start.Before(limit); start = start.AddDate(5, 0, 0) {
		if next := schedule.Next(start); !next.IsZero() {
			if next.After(limit) {
				break
			}
			return next
		}
	}
	return time.Time{}
}

func FirstCalendarSlot(schedule cron.Schedule, after time.Time, timeout time.Duration) time.Time {
	return nextCalendarSlot(schedule, after, lastCalendarStart(timeout))
}

func RecurrenceSlots(spec Schedule, due, now time.Time, timeout time.Duration) (time.Time, time.Time, error) {
	if spec.Cron == "" {
		interval := spec.Every.Microseconds()
		slot := now.UnixMicro() - (now.UnixMicro()-due.UnixMicro())%interval
		return instant(slot), instant(slot + interval), nil
	}
	schedule, err := ParseCalendar(spec.Cron)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	limit := lastCalendarStart(timeout)
	next := nextCalendarSlot(schedule, due, limit)
	if next.IsZero() || next.After(now) {
		return due, next, nil
	}
	// Probe minutes instead of replaying every missed occurrence under the write lock.
	const secondsPerMinute = int64(time.Minute / time.Second)
	if limit.Before(now) {
		now = limit
	}
	lo, hi := next.Unix()/secondsPerMinute, now.Truncate(time.Minute).Unix()/secondsPerMinute+1
	for hi-lo > 1 {
		mid := lo + (hi-lo)/2
		probe := time.Unix((mid-1)*secondsPerMinute, 0).UTC()
		match := nextCalendarSlot(schedule, probe, limit)
		if !match.IsZero() && !match.After(now) {
			lo = mid
		} else {
			hi = mid
		}
	}
	slot := time.Unix(lo*secondsPerMinute, 0).UTC()
	return slot, nextCalendarSlot(schedule, now, limit), nil
}
