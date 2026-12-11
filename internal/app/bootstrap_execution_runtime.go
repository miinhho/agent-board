package app

import (
	"context"
	"crypto/tls"
	"errors"
	"io"

	inboxv1 "github.com/miinhho/agent-board/gen/go/inbox/v1"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
	wire "github.com/miinhho/agent-board/internal/workspace/executionrpc/workspaceexecutionv1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
)

type installedExecutionAuthority interface {
	scopedAdmission
	executionPairAdmission
}

type installedExecutionRuntime struct {
	config      execution.Config
	admit       execution.WorkloadAssignmentAdmission
	connections [2]io.Closer
}

func newInstalledExecutionRuntime(config *bootstrapExecutionReady, authority string, access installedExecutionAuthority,
	grants *auth.TrackedGrant, local *trackedWorkspace, inboxPeer func(identity.Actor, string) execution.Inbox, tel *telemetry) (*installedExecutionRuntime, error) {
	runtime := &installedExecutionRuntime{}
	runner := installedProgramRunner{local: local, authority: authority, access: access, grants: grants, controlAddress: config.controlAddress,
		tracer: tel.programTracer(),
		bearer: func(actor identity.Actor) string { return config.bearer(actor, executionLaunchPurpose) }}
	if local == nil {
		conn, err := dialInstalledPeer(config.workspaceAddress, config.workspaceTLS, tel.dialOptions()...)
		if err != nil {
			return nil, err
		}
		runtime.connections[0] = conn
		runner.remote = wire.NewWorkspaceExecutionClient(conn)
	}
	if config.inboxAddress != "" {
		conn, err := dialInstalledPeer(config.inboxAddress, config.inboxTLS, tel.dialOptions()...)
		if err != nil {
			runtime.close()
			return nil, err
		}
		runtime.connections[1] = conn
		client := inboxv1.NewInboxServiceClient(conn)
		inboxPeer = func(actor identity.Actor, token string) execution.Inbox {
			return remoteInbox{client: client, expected: actor, token: token}
		}
	}
	runtime.config = execution.Config{Runner: runner, MaxConcurrent: config.maxConcurrent}
	runtime.config.Tracer = runner.tracer
	observe, err := tel.signalObserver()
	if err != nil {
		runtime.close()
		return nil, err
	}
	runtime.config.ObserveSignal = observe
	if inboxPeer != nil {
		binding := managedExecutionInbox{authority: authority, access: access, consumer: inboxPeer,
			bearer: func(_ context.Context, actor identity.Actor) (string, error) {
				return config.bearer(actor, executionInboxPurpose), nil
			}}
		runtime.config.ManagedInboxFor = binding.bind
		runtime.config.DecodeSignal = decodeSignal
	}
	runtime.admit = func(ctx context.Context, namespace, owner, workload string) error {
		worker := identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.Workload, SubjectID: workload}}
		bearer := runner.bearer(worker)
		if bearer == "" {
			return execution.ErrAssignmentUnavailable
		}
		actor := identity.Actor{Namespace: namespace, Principal: identity.Principal{Kind: identity.User, SubjectID: owner}}
		err := admitInstalledPair(ctx, access, authority, bearer, actor, workload)
		if errors.Is(err, execution.ErrUnauthorized) {
			return execution.ErrAssignmentUnavailable
		}
		return err
	}
	return runtime, nil
}

func (r *installedExecutionRuntime) close() {
	for _, conn := range r.connections {
		if conn != nil {
			_ = conn.Close()
		}
	}
}

func dialInstalledPeer(target string, config *tls.Config, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	return grpc.NewClient("passthrough:///"+target, append(opts, grpc.WithNoProxy(), grpc.WithDisableRetry(), grpc.WithTransportCredentials(credentials.NewTLS(config)))...)
}
