package app

import (
	"context"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/access/accessrpc"
	"github.com/miinhho/agent-board/internal/access/accessrpc/executiondecisionv1"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// Both clients belong to the selected split deployment. The resolver is scoped
// to this authority and Inbox consumer purpose and has no legacy source.
type managedExecutionInbox struct {
	authority string
	access    executiondecisionv1.ExecutionAdmissionClient
	inbox     inboxv1.InboxServiceClient
	bearer    func(context.Context, identity.Actor) (string, error)
}

func (s managedExecutionInbox) bind(ctx context.Context, binding execution.InboxBinding, workerID string) (execution.ManagedInboxConsumer, error) {
	if s.authority == "" || s.access == nil || s.inbox == nil || s.bearer == nil {
		return execution.ManagedInboxConsumer{}, execution.ErrAssignmentAuthorityUnavailable
	}
	worker := identity.Actor{Namespace: binding.Owner.Namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: workerID}}
	token, err := s.bearer(ctx, worker)
	if err != nil {
		if ctx.Err() != nil {
			return execution.ManagedInboxConsumer{}, ctx.Err()
		}
		return execution.ManagedInboxConsumer{}, execution.ErrAssignmentAuthorityUnavailable
	}
	if token == "" {
		return execution.ManagedInboxConsumer{}, execution.ErrUnauthorized
	}
	return execution.ManagedInboxConsumer{
		Inbox: remoteInbox{client: s.inbox, token: token, expected: worker},
		Admit: func(ctx context.Context) error {
			call := metadata.NewOutgoingContext(ctx, metadata.Pairs(accessrpc.AuthorityIDHeader, s.authority, "authorization", "Bearer "+token))
			result, err := s.access.AdmitPair(call, &executiondecisionv1.AdmitPairRequest{
				Namespace: worker.Namespace, OwnerId: binding.Owner.SubjectID, ExpectedWorkloadId: worker.SubjectID,
			}, grpc.MaxCallSendMsgSize(2048), grpc.MaxCallRecvMsgSize(2048))
			if err != nil {
				if ctx.Err() != nil {
					return ctx.Err()
				}
				switch status.Code(err) {
				case codes.Unauthenticated, codes.PermissionDenied, codes.InvalidArgument:
					return execution.ErrUnauthorized
				default:
					return execution.ErrAssignmentAuthorityUnavailable
				}
			}
			if result.GetAuthorityId() != s.authority || result.GetNamespace() != worker.Namespace ||
				result.GetOwnerId() != binding.Owner.SubjectID || result.GetWorkloadId() != worker.SubjectID {
				return execution.ErrAssignmentAuthorityUnavailable
			}
			return nil
		},
	}, nil
}
