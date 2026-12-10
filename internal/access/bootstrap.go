package access

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"database/sql"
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
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return BootstrapOutcome{}, err
	}
	defer func() { _ = tx.Rollback() }()
	out, err := s.reconcileBootstrap(ctx, tx, key, digest)
	if err != nil || out.State != BootstrapPending {
		return out, err
	}

	p := intent.Principal
	if _, err := tx.ExecContext(ctx, `INSERT INTO access_principals (kind, subject_id, access_admin) VALUES (?, ?, 1)`, p.Kind, p.SubjectID); err != nil {
		return BootstrapOutcome{}, err
	}
	at := s.now().UTC()
	credential := CredentialMetadata{ID: intent.CredentialID, CredentialSpec: CredentialSpec{Label: "bootstrap"}, IssuedAt: at}
	if err := insertCredential(ctx, tx, p, credential, digest); err != nil {
		return BootstrapOutcome{}, err
	}
	event := AuditEvent{Key: key, Actor: p, At: at, Result: Result{AccessAdmin: true, Credential: &credential}}
	if err := insertAudit(ctx, tx, &event); err != nil {
		return BootstrapOutcome{}, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO access_bootstrap (singleton, request_id) VALUES (1, ?)`, intent.RequestID); err != nil {
		return BootstrapOutcome{}, err
	}
	if err := tx.Commit(); err != nil {
		return BootstrapOutcome{}, err
	}
	return BootstrapOutcome{State: BootstrapCommitted, Receipt: Receipt{AuthorityID: s.id, Event: event}}, nil
}

func (s *Store) ReconcileBootstrap(ctx context.Context, intent BootstrapIntent, stage BootstrapStageReceipt, bearer string) (BootstrapOutcome, error) {
	key, digest, err := s.validateBootstrap(intent, stage, bearer)
	if err != nil {
		return BootstrapOutcome{}, err
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return BootstrapOutcome{}, err
	}
	defer func() { _ = tx.Rollback() }()
	return s.reconcileBootstrap(ctx, tx, key, digest)
}

func (s *Store) validateBootstrap(intent BootstrapIntent, stage BootstrapStageReceipt, bearer string) (ReceiptKey, [sha256.Size]byte, error) {
	key := ReceiptKey{RequestID: intent.RequestID, Operation: OpBootstrap, Target: Target{Principal: intent.Principal, CredentialID: intent.CredentialID}}
	digest, ok := bearerDigest(bearer)
	if !ok || !key.valid() || stage.Intent != intent || subtle.ConstantTimeCompare(digest[:], stage.BearerDigest[:]) != 1 {
		return ReceiptKey{}, [sha256.Size]byte{}, ErrInvalidArgument
	}
	if intent.AuthorityID != s.id {
		return ReceiptKey{}, [sha256.Size]byte{}, ErrAuthorityMismatch
	}
	return key, digest, nil
}

func (s *Store) reconcileBootstrap(ctx context.Context, tx *sql.Tx, key ReceiptKey, digest [sha256.Size]byte) (BootstrapOutcome, error) {
	var winner string
	err := tx.QueryRowContext(ctx, `SELECT request_id FROM access_bootstrap WHERE singleton = 1`).Scan(&winner)
	if errors.Is(err, sql.ErrNoRows) {
		return BootstrapOutcome{State: BootstrapPending}, nil
	}
	if err != nil {
		return BootstrapOutcome{}, err
	}
	if winner != key.RequestID {
		return BootstrapOutcome{State: BootstrapSuperseded}, nil
	}
	event, err := findAudit(ctx, tx, winner)
	if err != nil {
		return BootstrapOutcome{}, err
	}
	if event.Key != key {
		return BootstrapOutcome{State: BootstrapSuperseded}, nil
	}
	var stored []byte
	p := key.Target.Principal
	if err := tx.QueryRowContext(ctx, `SELECT digest FROM access_credentials WHERE id = ? AND kind = ? AND subject_id = ?`,
		key.Target.CredentialID, p.Kind, p.SubjectID).Scan(&stored); err != nil {
		return BootstrapOutcome{}, err
	}
	if subtle.ConstantTimeCompare(digest[:], stored) != 1 {
		return BootstrapOutcome{State: BootstrapSuperseded}, nil
	}
	return BootstrapOutcome{State: BootstrapCommitted, Receipt: Receipt{AuthorityID: s.id, Event: event}}, nil
}
