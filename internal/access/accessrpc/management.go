package accessrpc

import (
	"context"
	"errors"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func (s *server) CreatePrincipal(ctx context.Context, in *accessv1.CreatePrincipalRequest) (*accessv1.CreatePrincipalResponse, error) {
	r, err := s.store.CreatePrincipal(ctx, credential(ctx), in.GetRequestId(), decodePrincipal(in.GetPrincipal()))
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.CreatePrincipalResponse{Receipt: encodeReceipt(r)}, nil
}

func (s *server) DisablePrincipal(ctx context.Context, in *accessv1.DisablePrincipalRequest) (*accessv1.DisablePrincipalResponse, error) {
	r, err := s.store.DisablePrincipal(ctx, credential(ctx), in.GetRequestId(), decodePrincipal(in.GetPrincipal()))
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.DisablePrincipalResponse{Receipt: encodeReceipt(r)}, nil
}

func (s *server) CreateNamespace(ctx context.Context, in *accessv1.CreateNamespaceRequest) (*accessv1.CreateNamespaceResponse, error) {
	r, err := s.store.CreateNamespace(ctx, credential(ctx), in.GetRequestId(), in.GetNamespace())
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.CreateNamespaceResponse{Receipt: encodeReceipt(r)}, nil
}

func (s *server) SetAssignment(ctx context.Context, in *accessv1.SetAssignmentRequest) (*accessv1.SetAssignmentResponse, error) {
	r, err := s.store.SetAssignment(ctx, credential(ctx), in.GetRequestId(), decodePrincipal(in.GetPrincipal()), in.GetNamespace(), decodeRole(in.GetRole()))
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.SetAssignmentResponse{Receipt: encodeReceipt(r)}, nil
}

func (s *server) SetAssignmentIfCurrent(ctx context.Context, in *accessv1.SetAssignmentIfCurrentRequest) (*accessv1.SetAssignmentIfCurrentResponse, error) {
	r, err := s.store.SetAssignmentIfCurrent(ctx, credential(ctx), in.GetRequestId(), decodePrincipal(in.GetPrincipal()),
		in.GetNamespace(), decodeRole(in.GetRole()), decodeAssignmentState(in.GetExpectedCurrentRole()))
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.SetAssignmentIfCurrentResponse{Receipt: encodeReceipt(r)}, nil
}

func (s *server) RemoveAssignment(ctx context.Context, in *accessv1.RemoveAssignmentRequest) (*accessv1.RemoveAssignmentResponse, error) {
	r, err := s.store.RemoveAssignment(ctx, credential(ctx), in.GetRequestId(), decodePrincipal(in.GetPrincipal()), in.GetNamespace())
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.RemoveAssignmentResponse{Receipt: encodeReceipt(r)}, nil
}

func (s *server) SetAdmin(ctx context.Context, in *accessv1.SetAdminRequest) (*accessv1.SetAdminResponse, error) {
	r, err := s.store.SetAdmin(ctx, credential(ctx), in.GetRequestId(), decodePrincipal(in.GetPrincipal()), in.AccessAdmin)
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.SetAdminResponse{Receipt: encodeReceipt(r)}, nil
}

func (s *server) IssueCredential(ctx context.Context, in *accessv1.IssueCredentialRequest) (*accessv1.IssueCredentialResponse, error) {
	out, err := s.store.IssueCredential(ctx, credential(ctx), in.GetRequestId(), decodePrincipal(in.GetPrincipal()), func() (access.CredentialSpec, error) {
		spec := access.CredentialSpec{Label: in.GetLabel()}
		if t := in.GetExpiresAt(); t != nil {
			if err := t.CheckValid(); err != nil {
				return access.CredentialSpec{}, access.ErrInvalidArgument
			}
			spec.ExpiresAt = t.AsTime()
			if spec.ExpiresAt.IsZero() {
				return access.CredentialSpec{}, access.ErrInvalidArgument
			}
		}
		return spec, nil
	})
	if err != nil {
		return nil, wireError(err)
	}
	r := &accessv1.IssueCredentialResponse{Receipt: encodeReceipt(out.Receipt)}
	if out.Bearer != "" {
		r.Bearer = &out.Bearer
	}
	return r, nil
}

func (s *server) RevokeCredential(ctx context.Context, in *accessv1.RevokeCredentialRequest) (*accessv1.RevokeCredentialResponse, error) {
	r, err := s.store.RevokeCredential(ctx, credential(ctx), in.GetRequestId(), decodePrincipal(in.GetPrincipal()), in.GetCredentialId())
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.RevokeCredentialResponse{Receipt: encodeReceipt(r)}, nil
}

func (s *server) ListPrincipals(ctx context.Context, in *accessv1.ListPrincipalsRequest) (*accessv1.ListPrincipalsResponse, error) {
	page := access.PageRequest[identity.Principal]{After: decodePrincipal(in.GetAfterPrincipal()), Size: int(in.GetPageSize())}
	out, err := s.store.ListPrincipals(ctx, credential(ctx), in.GetNamespace(), page)
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.ListPrincipalsResponse{
		AuthorityId: s.store.AuthorityID(), Principals: project(out.Items, encodePrincipalMetadata), NextPrincipal: encodePrincipal(out.Next),
	}, nil
}

func (s *server) ListNamespaces(ctx context.Context, in *accessv1.ListNamespacesRequest) (*accessv1.ListNamespacesResponse, error) {
	page := access.PageRequest[string]{After: in.GetAfterNamespace(), Size: int(in.GetPageSize())}
	out, err := s.store.ListNamespaces(ctx, credential(ctx), page)
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.ListNamespacesResponse{AuthorityId: s.store.AuthorityID(), Namespaces: out.Items, NextNamespace: out.Next}, nil
}

func (s *server) GetPrincipal(ctx context.Context, in *accessv1.GetPrincipalRequest) (*accessv1.GetPrincipalResponse, error) {
	assignments := access.PageRequest[string]{After: in.GetAfterNamespace(), Size: int(in.GetAssignmentPageSize())}
	credentials := access.PageRequest[string]{After: in.GetAfterCredentialId(), Size: int(in.GetCredentialPageSize())}
	out, err := s.store.GetPrincipal(ctx, credential(ctx), decodePrincipal(in.GetPrincipal()), assignments, credentials)
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.GetPrincipalResponse{
		AuthorityId: s.store.AuthorityID(), Principal: encodePrincipalMetadata(out.PrincipalMetadata),
		Assignments: project(out.Assignments.Items, encodeAssignment), NextNamespace: out.Assignments.Next,
		Credentials: project(out.Credentials.Items, encodeCredential), NextCredentialId: out.Credentials.Next,
	}, nil
}

func (s *server) GetNamespace(ctx context.Context, in *accessv1.GetNamespaceRequest) (*accessv1.GetNamespaceResponse, error) {
	page := access.PageRequest[identity.Principal]{After: decodePrincipal(in.GetAfterPrincipal()), Size: int(in.GetPageSize())}
	out, err := s.store.GetNamespace(ctx, credential(ctx), in.GetNamespace(), page)
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.GetNamespaceResponse{
		AuthorityId: s.store.AuthorityID(), Namespace: out.Name, Assignments: project(out.Assignments.Items, encodeAssignment), NextPrincipal: encodePrincipal(out.Assignments.Next),
	}, nil
}

func (s *server) ListAudit(ctx context.Context, in *accessv1.ListAuditRequest) (*accessv1.ListAuditResponse, error) {
	page := access.PageRequest[int64]{After: in.GetAfterSequence(), Size: int(in.GetPageSize())}
	out, err := s.store.ListAudit(ctx, credential(ctx), page)
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.ListAuditResponse{
		AuthorityId: s.store.AuthorityID(), Events: project(out.Items, encodeEvent), NextSequence: out.Next,
	}, nil
}

func (s *server) GetManagementReceipt(ctx context.Context, in *accessv1.GetManagementReceiptRequest) (*accessv1.GetManagementReceiptResponse, error) {
	out, err := s.store.GetManagementReceipt(ctx, credential(ctx), func() (access.ReceiptKey, error) {
		return decodeReceiptKey(in.GetKey())
	})
	if errors.Is(err, access.ErrNotFound) {
		return nil, errReceiptUnknown
	}
	if err != nil {
		return nil, wireError(err)
	}
	return &accessv1.GetManagementReceiptResponse{Receipt: encodeReceipt(out)}, nil
}
