package app

import (
	"errors"

	"github.com/miinhho/agent-board/internal/platform/identity"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func admitDelegated(policy identity.Namespaces, actor identity.Actor) error {
	if _, err := policy.Admit(actor.Namespace, actor.Principal); err != nil {
		return status.Error(codes.PermissionDenied, identity.ErrNamespaceDenied.Error())
	}
	return nil
}

func admittedWorker(policy identity.Namespaces, owner identity.Actor, worker workload) (identity.Actor, error) {
	if owner.Kind != identity.User {
		return identity.Actor{}, identity.ErrNamespaceDenied
	}
	if _, err := policy.Admit(owner.Namespace, owner.Principal); err != nil {
		return identity.Actor{}, err
	}
	if worker.SubjectID == "" {
		return identity.Actor{}, errors.New("no workload configured for operation")
	}
	return policy.Admit(owner.Namespace, identity.Principal{Kind: identity.Workload, SubjectID: worker.SubjectID})
}
