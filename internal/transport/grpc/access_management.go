package grpctransport

import (
	"context"
	"errors"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

func (s *accessServer) CreatePrincipal(ctx context.Context, in *accessv1.CreatePrincipalRequest) (*accessv1.CreatePrincipalResponse, error) {
	r, err := s.source.CreatePrincipal(ctx, accessCredential(ctx), in.GetRequestId(), decodeAccessPrincipal(in.GetPrincipal()))
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.CreatePrincipalResponse{Receipt: encodeAccessReceipt(r)}, nil
}

func (s *accessServer) DisablePrincipal(ctx context.Context, in *accessv1.DisablePrincipalRequest) (*accessv1.DisablePrincipalResponse, error) {
	r, err := s.source.DisablePrincipal(ctx, accessCredential(ctx), in.GetRequestId(), decodeAccessPrincipal(in.GetPrincipal()))
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.DisablePrincipalResponse{Receipt: encodeAccessReceipt(r)}, nil
}

func (s *accessServer) CreateNamespace(ctx context.Context, in *accessv1.CreateNamespaceRequest) (*accessv1.CreateNamespaceResponse, error) {
	r, err := s.source.CreateNamespace(ctx, accessCredential(ctx), in.GetRequestId(), in.GetNamespace())
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.CreateNamespaceResponse{Receipt: encodeAccessReceipt(r)}, nil
}

func (s *accessServer) SetAssignment(ctx context.Context, in *accessv1.SetAssignmentRequest) (*accessv1.SetAssignmentResponse, error) {
	r, err := s.source.SetAssignment(ctx, accessCredential(ctx), in.GetRequestId(), decodeAccessPrincipal(in.GetPrincipal()), in.GetNamespace(), decodeAccessRole(in.GetRole()))
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.SetAssignmentResponse{Receipt: encodeAccessReceipt(r)}, nil
}

func (s *accessServer) SetAssignmentIfCurrent(ctx context.Context, in *accessv1.SetAssignmentIfCurrentRequest) (*accessv1.SetAssignmentIfCurrentResponse, error) {
	r, err := s.source.SetAssignmentIfCurrent(ctx, accessCredential(ctx), in.GetRequestId(), decodeAccessPrincipal(in.GetPrincipal()),
		in.GetNamespace(), decodeAccessRole(in.GetRole()), decodeAccessAssignmentState(in.GetExpectedCurrentRole()))
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.SetAssignmentIfCurrentResponse{Receipt: encodeAccessReceipt(r)}, nil
}

func (s *accessServer) RemoveAssignment(ctx context.Context, in *accessv1.RemoveAssignmentRequest) (*accessv1.RemoveAssignmentResponse, error) {
	r, err := s.source.RemoveAssignment(ctx, accessCredential(ctx), in.GetRequestId(), decodeAccessPrincipal(in.GetPrincipal()), in.GetNamespace())
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.RemoveAssignmentResponse{Receipt: encodeAccessReceipt(r)}, nil
}

func (s *accessServer) SetAdmin(ctx context.Context, in *accessv1.SetAdminRequest) (*accessv1.SetAdminResponse, error) {
	r, err := s.source.SetAdmin(ctx, accessCredential(ctx), in.GetRequestId(), decodeAccessPrincipal(in.GetPrincipal()), in.AccessAdmin)
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.SetAdminResponse{Receipt: encodeAccessReceipt(r)}, nil
}

func (s *accessServer) IssueCredential(ctx context.Context, in *accessv1.IssueCredentialRequest) (*accessv1.IssueCredentialResponse, error) {
	out, err := s.source.IssueCredential(ctx, accessCredential(ctx), in.GetRequestId(), decodeAccessPrincipal(in.GetPrincipal()), func() (access.CredentialSpec, error) {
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
		return nil, accessWireError(err)
	}
	r := &accessv1.IssueCredentialResponse{Receipt: encodeAccessReceipt(out.Receipt)}
	if out.Bearer != "" {
		r.Bearer = &out.Bearer
	}
	return r, nil
}

func (s *accessServer) RevokeCredential(ctx context.Context, in *accessv1.RevokeCredentialRequest) (*accessv1.RevokeCredentialResponse, error) {
	r, err := s.source.RevokeCredential(ctx, accessCredential(ctx), in.GetRequestId(), decodeAccessPrincipal(in.GetPrincipal()), in.GetCredentialId())
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.RevokeCredentialResponse{Receipt: encodeAccessReceipt(r)}, nil
}

func (s *accessServer) ListPrincipals(ctx context.Context, in *accessv1.ListPrincipalsRequest) (*accessv1.ListPrincipalsResponse, error) {
	page := access.PageRequest[identity.Principal]{After: decodeAccessPrincipal(in.GetAfterPrincipal()), Size: int(in.GetPageSize())}
	out, err := s.source.ListPrincipals(ctx, accessCredential(ctx), in.GetNamespace(), page)
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.ListPrincipalsResponse{
		AuthorityId: s.source.AuthorityID(), Principals: projectAccess(out.Items, encodeAccessPrincipalMetadata), NextPrincipal: encodeAccessPrincipal(out.Next),
	}, nil
}

func (s *accessServer) ListNamespaces(ctx context.Context, in *accessv1.ListNamespacesRequest) (*accessv1.ListNamespacesResponse, error) {
	page := access.PageRequest[string]{After: in.GetAfterNamespace(), Size: int(in.GetPageSize())}
	out, err := s.source.ListNamespaces(ctx, accessCredential(ctx), page)
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.ListNamespacesResponse{AuthorityId: s.source.AuthorityID(), Namespaces: out.Items, NextNamespace: out.Next}, nil
}

func (s *accessServer) GetPrincipal(ctx context.Context, in *accessv1.GetPrincipalRequest) (*accessv1.GetPrincipalResponse, error) {
	assignments := access.PageRequest[string]{After: in.GetAfterNamespace(), Size: int(in.GetAssignmentPageSize())}
	credentials := access.PageRequest[string]{After: in.GetAfterCredentialId(), Size: int(in.GetCredentialPageSize())}
	out, err := s.source.GetPrincipal(ctx, accessCredential(ctx), decodeAccessPrincipal(in.GetPrincipal()), assignments, credentials)
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.GetPrincipalResponse{
		AuthorityId: s.source.AuthorityID(), Principal: encodeAccessPrincipalMetadata(out.PrincipalMetadata),
		Assignments: projectAccess(out.Assignments.Items, encodeAccessAssignment), NextNamespace: out.Assignments.Next,
		Credentials: projectAccess(out.Credentials.Items, encodeAccessCredential), NextCredentialId: out.Credentials.Next,
	}, nil
}

func (s *accessServer) GetNamespace(ctx context.Context, in *accessv1.GetNamespaceRequest) (*accessv1.GetNamespaceResponse, error) {
	page := access.PageRequest[identity.Principal]{After: decodeAccessPrincipal(in.GetAfterPrincipal()), Size: int(in.GetPageSize())}
	out, err := s.source.GetNamespace(ctx, accessCredential(ctx), in.GetNamespace(), page)
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.GetNamespaceResponse{
		AuthorityId: s.source.AuthorityID(), Namespace: out.Name, Assignments: projectAccess(out.Assignments.Items, encodeAccessAssignment), NextPrincipal: encodeAccessPrincipal(out.Assignments.Next),
	}, nil
}

func (s *accessServer) ListAudit(ctx context.Context, in *accessv1.ListAuditRequest) (*accessv1.ListAuditResponse, error) {
	page := access.PageRequest[int64]{After: in.GetAfterSequence(), Size: int(in.GetPageSize())}
	out, err := s.source.ListAudit(ctx, accessCredential(ctx), page)
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.ListAuditResponse{
		AuthorityId: s.source.AuthorityID(), Events: projectAccess(out.Items, encodeAccessEvent), NextSequence: out.Next,
	}, nil
}

func (s *accessServer) GetManagementReceipt(ctx context.Context, in *accessv1.GetManagementReceiptRequest) (*accessv1.GetManagementReceiptResponse, error) {
	out, err := s.source.GetManagementReceipt(ctx, accessCredential(ctx), func() (access.ReceiptKey, error) {
		return decodeAccessReceiptKey(in.GetKey())
	})
	if errors.Is(err, access.ErrNotFound) {
		return nil, errAccessReceiptUnknown
	}
	if err != nil {
		return nil, accessWireError(err)
	}
	return &accessv1.GetManagementReceiptResponse{Receipt: encodeAccessReceipt(out)}, nil
}
