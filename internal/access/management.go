package access

import (
	"context"
	"crypto/sha256"
	"errors"
	"time"

	"github.com/miinhho/agent-board/internal/platform/identity"
)

type change struct {
	role               Role
	expectedAssignment *AssignmentState
	admin              *bool
	credential         CredentialSpec
}

func (s *Store) CreatePrincipal(ctx context.Context, bearer, requestID string, p identity.Principal) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpCreatePrincipal, Target{Principal: p}}, change{})
}

func (s *Store) DisablePrincipal(ctx context.Context, bearer, requestID string, p identity.Principal) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpDisablePrincipal, Target{Principal: p}}, change{})
}

func (s *Store) CreateNamespace(ctx context.Context, bearer, requestID, namespace string) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpCreateNamespace, Target{Namespace: namespace}}, change{})
}

// SetAssignment unconditionally inserts or replaces one assignment.
func (s *Store) SetAssignment(ctx context.Context, bearer, requestID string, p identity.Principal, namespace string, role Role) (Receipt, error) {
	return s.setAssignment(ctx, bearer, requestID, p, namespace, role, nil)
}

func (s *Store) SetAssignmentIfCurrent(ctx context.Context, bearer, requestID string, p identity.Principal, namespace string, role Role, expected AssignmentState) (Receipt, error) {
	return s.setAssignment(ctx, bearer, requestID, p, namespace, role, &expected)
}

func (s *Store) setAssignment(ctx context.Context, bearer, requestID string, p identity.Principal, namespace string, role Role, expected *AssignmentState) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpSetAssignment, Target{Principal: p, Namespace: namespace}}, change{role: role, expectedAssignment: expected})
}

func (s *Store) RemoveAssignment(ctx context.Context, bearer, requestID string, p identity.Principal, namespace string) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpRemoveAssignment, Target{Principal: p, Namespace: namespace}}, change{})
}

func (s *Store) SetAdmin(ctx context.Context, bearer, requestID string, p identity.Principal, admin *bool) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpSetAdmin, Target{Principal: p}}, change{admin: admin})
}

// IssueCredential decodes the credential specification only after authorizing
// the caller under the write lock. Decode must not perform I/O.
func (s *Store) IssueCredential(ctx context.Context, bearer, requestID string, p identity.Principal, decode func() (CredentialSpec, error)) (Issuance, error) {
	key := ReceiptKey{requestID, OpIssueCredential, Target{Principal: p}}
	return s.mutate(ctx, bearer, key, func() (change, error) {
		spec, err := decode()
		return change{credential: spec}, err
	})
}

func (s *Store) RevokeCredential(ctx context.Context, bearer, requestID string, p identity.Principal, credentialID string) (Receipt, error) {
	return s.writeReceipt(ctx, bearer, ReceiptKey{requestID, OpRevokeCredential, Target{Principal: p, CredentialID: credentialID}}, change{})
}

func (s *Store) writeReceipt(ctx context.Context, bearer string, key ReceiptKey, c change) (Receipt, error) {
	out, err := s.mutate(ctx, bearer, key, func() (change, error) { return c, nil })
	return out.Receipt, err
}

func (s *Store) mutate(ctx context.Context, bearer string, key ReceiptKey, decode func() (change, error)) (Issuance, error) {
	digest, ok := bearerDigest(bearer)
	if !ok {
		return Issuance{}, ErrUnauthenticated
	}
	var out Issuance
	err := s.backend.Write(ctx, func(w Writer) error {
		caller, err := s.authenticate(ctx, w, digest)
		if err != nil {
			return err
		}
		if !caller.AccessAdmin {
			return ErrPermissionDenied
		}
		c, err := decode()
		if err != nil {
			return err
		}
		if !key.valid() || !c.valid(key.Operation) {
			return ErrInvalidArgument
		}

		original, err := w.AuditEvent(ctx, key.RequestID)
		switch {
		case err == nil:
			if original.Key != key || original.Actor != caller.Principal || !c.matches(original) {
				return ErrConflict
			}
			out.Receipt = Receipt{AuthorityID: s.AuthorityID(), Event: original}
			return nil
		case !errors.Is(err, ErrNotFound):
			return err
		}

		at := s.now().UTC()
		result, issued, err := applyChange(ctx, w, key, c, at)
		if err != nil {
			return err
		}
		if key.Operation == OpDisablePrincipal || key.Operation == OpRevokeCredential || (key.Operation == OpSetAdmin && !*c.admin) {
			usable, err := w.HasUsableAdmin(ctx)
			if err != nil {
				return err
			}
			if !usable {
				return ErrLastAdmin
			}
		}
		event := AuditEvent{
			Key: key, Actor: caller.Principal, ActorCredentialID: caller.CredentialID, At: at, Result: result,
			ExpectedAssignment: c.expectedAssignment,
		}
		event.Sequence, err = w.AppendAudit(ctx, event)
		if err != nil {
			return err
		}
		out = Issuance{Receipt: Receipt{AuthorityID: s.AuthorityID(), Event: event}, Bearer: issued}
		return nil
	})
	if err != nil {
		return Issuance{}, err
	}
	return out, nil
}

func (c change) valid(op Operation) bool {
	switch op {
	case OpSetAssignment:
		return (c.role == Member || c.role == Operator) && (c.expectedAssignment == nil || c.expectedAssignment.valid())
	case OpSetAdmin:
		return c.admin != nil
	case OpIssueCredential:
		return validText(c.credential.Label, 128) && validExpiry(c.credential.ExpiresAt)
	default:
		return true
	}
}

func (c change) matches(event AuditEvent) bool {
	switch event.Key.Operation {
	case OpSetAssignment:
		a, b := c.expectedAssignment, event.ExpectedAssignment
		return event.Result.Role == c.role && (a == b || (a != nil && b != nil && *a == *b))
	case OpSetAdmin:
		return event.Result.AccessAdmin == *c.admin
	case OpIssueCredential:
		spec := event.Result.Credential
		return spec != nil && spec.Label == c.credential.Label && spec.ExpiresAt.Equal(c.credential.ExpiresAt)
	default:
		return true
	}
}

func applyChange(ctx context.Context, w Writer, key ReceiptKey, c change, at time.Time) (Result, string, error) {
	p, namespace := key.Target.Principal, key.Target.Namespace
	var result Result
	var err error
	switch key.Operation {
	case OpCreatePrincipal:
		_, err = w.Principal(ctx, p)
		switch {
		case errors.Is(err, ErrNotFound):
			err = w.InsertPrincipal(ctx, p, false)
		case err == nil:
			err = ErrConflict
		}
	case OpDisablePrincipal:
		if _, err = w.Principal(ctx, p); err == nil {
			err = w.DisablePrincipal(ctx, p)
		}
	case OpCreateNamespace:
		var exists bool
		exists, err = w.NamespaceExists(ctx, namespace)
		if err == nil {
			if exists {
				err = ErrConflict
			} else {
				err = w.InsertNamespace(ctx, namespace)
			}
		}
	case OpSetAssignment:
		previous, err := w.AssignmentRole(ctx, namespace, p)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return Result{}, "", err
		}
		state := AssignmentState(previous)
		if previous == "" {
			state = AssignmentUnassigned
		}
		if c.expectedAssignment != nil && state != *c.expectedAssignment {
			return Result{}, "", ErrAssignmentChanged
		}
		assignment := Assignment{Principal: p, Namespace: namespace, Role: c.role}
		if state == AssignmentUnassigned {
			exists, err := w.NamespaceExists(ctx, namespace)
			if err != nil {
				return Result{}, "", err
			}
			if !exists {
				return Result{}, "", ErrNotFound
			}
			if _, err := w.Principal(ctx, p); err != nil {
				return Result{}, "", err
			}
			err = w.InsertAssignment(ctx, assignment)
			return Result{Role: c.role, PreviousAssignment: &state, ResultingAssignment: new(AssignmentState(c.role))}, "", err
		}
		err = w.UpdateAssignment(ctx, assignment)
		return Result{Role: c.role, PreviousAssignment: &state, ResultingAssignment: new(AssignmentState(c.role))}, "", err
	case OpRemoveAssignment:
		previous, err := w.AssignmentRole(ctx, namespace, p)
		if err != nil {
			return Result{}, "", err
		}
		err = w.DeleteAssignment(ctx, namespace, p)
		return Result{PreviousAssignment: new(AssignmentState(previous)), ResultingAssignment: new(AssignmentUnassigned)}, "", err
	case OpSetAdmin:
		if _, err = w.Principal(ctx, p); err == nil {
			err = w.SetAdmin(ctx, p, *c.admin)
		}
		result.AccessAdmin = *c.admin
	case OpIssueCredential:
		return issueCredential(ctx, w, p, c.credential, at)
	case OpRevokeCredential:
		var metadata CredentialMetadata
		metadata, err = w.RevokeCredential(ctx, p, key.Target.CredentialID, at)
		result.Credential = &metadata
	default:
		return Result{}, "", ErrInvalidArgument
	}
	return result, "", err
}

func issueCredential(ctx context.Context, w Writer, p identity.Principal, spec CredentialSpec, at time.Time) (Result, string, error) {
	if !spec.ExpiresAt.IsZero() {
		if !spec.ExpiresAt.After(at) {
			return Result{}, "", ErrInvalidArgument
		}
		spec.ExpiresAt = spec.ExpiresAt.UTC()
	}
	principal, err := w.Principal(ctx, p)
	if err != nil {
		return Result{}, "", err
	}
	if !principal.Enabled {
		return Result{}, "", ErrConflict
	}
	id := credentialID()
	bearer := GenerateBearer()
	digest := sha256.Sum256([]byte(bearer))
	metadata := CredentialMetadata{ID: id, CredentialSpec: spec, IssuedAt: at}
	if err := w.InsertCredential(ctx, p, metadata, digest); err != nil {
		return Result{}, "", err
	}
	return Result{Credential: &metadata}, bearer, nil
}
