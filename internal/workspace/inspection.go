package workspace

import (
	"context"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

const providerInspectionTimeout = 2 * time.Second

type Inspection struct {
	Workspace           Summary
	BindingReadAt       time.Time
	ProviderObservation ProviderObservation
}

type ProviderObservationStatus uint8

const (
	ProviderNotQueried ProviderObservationStatus = iota
	ProviderPresent
	ProviderAbsent
	ProviderUnavailable
)

type ProviderObservation struct {
	Status            ProviderObservationStatus
	CheckedAt         time.Time
	ProviderState     string
	ProviderExpiresAt time.Time
}

func (s *Service) Inspect(ctx context.Context, actor identity.Actor, id string, observeProvider bool) (Inspection, error) {
	record, err := s.lookup(ctx, actor, id)
	if err != nil {
		return Inspection{}, err
	}
	if record.ProviderID == "" {
		return Inspection{}, ErrNotFound
	}
	result := Inspection{
		Workspace: Summary{
			ID:                record.ID,
			Image:             record.Image,
			RecordedExpiresAt: record.ExpiresAt,
			DeletionRecorded:  record.Deleted,
		},
		BindingReadAt: time.Now().UTC(),
	}
	if !observeProvider {
		return result, nil
	}

	if err := ctx.Err(); err != nil {
		return Inspection{}, err
	}
	probe, cancel := context.WithTimeout(ctx, providerInspectionTimeout)
	defer cancel()
	runtime, err := s.provider.Get(probe, record.ProviderID)
	result.ProviderObservation.CheckedAt = time.Now().UTC()
	if err := ctx.Err(); err != nil {
		return Inspection{}, err
	}
	switch {
	case probe.Err() != nil:
		result.ProviderObservation.Status = ProviderUnavailable
	case errors.Is(err, ErrNotFound):
		result.ProviderObservation.Status = ProviderAbsent
	case err != nil || runtime.ID != record.ProviderID || runtime.State == "" || runtime.ExpiresAt.IsZero():
		result.ProviderObservation.Status = ProviderUnavailable
	default:
		result.ProviderObservation.Status = ProviderPresent
		result.ProviderObservation.ProviderState = runtime.State
		result.ProviderObservation.ProviderExpiresAt = runtime.ExpiresAt
	}
	return result, nil
}
