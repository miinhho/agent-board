package access

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type BootstrapIntent struct {
	AuthorityID  string
	RequestID    string
	Principal    identity.Principal
	CredentialID string
}

// BootstrapStageReceipt is the offline custody writer's attestation for a
// recoverable artifact. Access checks the binding; it does not write, open, or
// establish the durability of that artifact.
type BootstrapStageReceipt struct {
	Intent       BootstrapIntent
	BearerDigest [sha256.Size]byte
}

type BootstrapState uint8

const (
	BootstrapUnknown BootstrapState = iota
	BootstrapPending
	BootstrapCommitted
	BootstrapSuperseded
)

type BootstrapOutcome struct {
	State   BootstrapState
	Receipt Receipt
}

// Bootstrap commits the already-staged first administrator, or reconciles the
// staged intent against the winner. Never generate another bearer on retry.
func (s *Store) Bootstrap(ctx context.Context, intent BootstrapIntent, stage BootstrapStageReceipt, bearer string) (BootstrapOutcome, error) {
	key, digest, err := s.validateBootstrap(intent, stage, bearer)
	if err != nil {
		return BootstrapOutcome{}, err
	}
	var out BootstrapOutcome
	err = s.backend.Write(ctx, func(w Writer) error {
		current, err := s.reconcileBootstrap(ctx, w, key, digest)
		if err != nil || current.State != BootstrapPending {
			out = current
			return err
		}
		p := intent.Principal
		if err := w.InsertPrincipal(ctx, p, true); err != nil {
			return err
		}
		at := s.now().UTC()
		credential := CredentialMetadata{ID: intent.CredentialID, CredentialSpec: CredentialSpec{Label: "bootstrap"}, IssuedAt: at}
		if err := w.InsertCredential(ctx, p, credential, digest); err != nil {
			return err
		}
		event := AuditEvent{Key: key, Actor: p, At: at, Result: Result{AccessAdmin: true, Credential: &credential}}
		event.Sequence, err = w.AppendAudit(ctx, event)
		if err != nil {
			return err
		}
		if err := w.RecordBootstrap(ctx, intent.RequestID); err != nil {
			return err
		}
		out = BootstrapOutcome{State: BootstrapCommitted, Receipt: Receipt{AuthorityID: s.AuthorityID(), Event: event}}
		return nil
	})
	if err != nil {
		return BootstrapOutcome{}, err
	}
	return out, nil
}

func (s *Store) ReconcileBootstrap(ctx context.Context, intent BootstrapIntent, stage BootstrapStageReceipt, bearer string) (BootstrapOutcome, error) {
	key, digest, err := s.validateBootstrap(intent, stage, bearer)
	if err != nil {
		return BootstrapOutcome{}, err
	}
	var out BootstrapOutcome
	err = s.backend.Read(ctx, func(r Reader) error {
		out, err = s.reconcileBootstrap(ctx, r, key, digest)
		return err
	})
	return out, err
}

// CheckEnrolled gates serving separately from opening a pinned database.
// The offline provisioner may open a pristine store, but no listener may
// accept it as an authority until the enrollment transaction has committed.
func (s *Store) CheckEnrolled(ctx context.Context) error {
	return s.backend.Read(ctx, func(r Reader) error { return CheckEnrollment(ctx, r) })
}

// CheckEnrollment verifies the committed bootstrap history in one snapshot.
// Offline transfer checks the source before making the destination writable.
func CheckEnrollment(ctx context.Context, r Reader) error {
	_, verifier, err := readBootstrapHistory(ctx, r)
	if err != nil {
		return err
	}
	if verifier == nil {
		return ErrBootstrapRequired
	}
	clear(verifier)
	return nil
}

func (s *Store) validateBootstrap(intent BootstrapIntent, stage BootstrapStageReceipt, bearer string) (ReceiptKey, [sha256.Size]byte, error) {
	key := ReceiptKey{RequestID: intent.RequestID, Operation: OpBootstrap, Target: Target{Principal: intent.Principal, CredentialID: intent.CredentialID}}
	digest, ok := bearerDigest(bearer)
	if !ok || !key.valid() || stage.Intent != intent || subtle.ConstantTimeCompare(digest[:], stage.BearerDigest[:]) != 1 {
		return ReceiptKey{}, [sha256.Size]byte{}, ErrInvalidArgument
	}
	if intent.AuthorityID != s.AuthorityID() {
		return ReceiptKey{}, [sha256.Size]byte{}, ErrAuthorityMismatch
	}
	return key, digest, nil
}

func (s *Store) reconcileBootstrap(ctx context.Context, r Reader, key ReceiptKey, digest [sha256.Size]byte) (BootstrapOutcome, error) {
	event, stored, err := readBootstrapHistory(ctx, r)
	if err != nil {
		return BootstrapOutcome{}, err
	}
	if stored == nil {
		return BootstrapOutcome{State: BootstrapPending}, nil
	}
	defer clear(stored)
	if event.Key != key || subtle.ConstantTimeCompare(digest[:], stored) != 1 {
		return BootstrapOutcome{State: BootstrapSuperseded}, nil
	}
	return BootstrapOutcome{State: BootstrapCommitted, Receipt: Receipt{AuthorityID: s.AuthorityID(), Event: event}}, nil
}

func readBootstrapHistory(ctx context.Context, r Reader) (AuditEvent, []byte, error) {
	winner, err := r.BootstrapRequest(ctx)
	if errors.Is(err, ErrNotFound) {
		populated, err := r.HasAuthorityRecords(ctx)
		if err == nil && populated {
			err = ErrBootstrapHistory
		}
		return AuditEvent{}, nil, err
	}
	if err != nil {
		return AuditEvent{}, nil, err
	}

	event, err := r.FirstAuditIsOnlyBootstrap(ctx, winner)
	if errors.Is(err, ErrNotFound) {
		return AuditEvent{}, nil, ErrBootstrapHistory
	}
	if err != nil {
		return AuditEvent{}, nil, err
	}
	key, credential := event.Key, event.Result.Credential
	p := key.Target.Principal
	if key.RequestID != winner || key.Operation != OpBootstrap || !key.valid() || event.Actor != p ||
		!event.Result.AccessAdmin || credential == nil || credential.ID != key.Target.CredentialID ||
		!credential.IssuedAt.Equal(event.At) || !credential.ExpiresAt.IsZero() || !credential.RevokedAt.IsZero() {
		return AuditEvent{}, nil, ErrBootstrapHistory
	}

	// Current administrator status and credential revocation do not change the
	// historical enrollment receipt.
	stored, err := r.BootstrapVerifier(ctx, p, *credential)
	if errors.Is(err, ErrNotFound) || (err == nil && len(stored) != sha256.Size) {
		clear(stored)
		return AuditEvent{}, nil, ErrBootstrapHistory
	}
	if err != nil {
		return AuditEvent{}, nil, err
	}
	return event, stored, nil
}
