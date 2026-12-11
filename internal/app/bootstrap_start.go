package app

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"sync"
	"time"

	accessv1 "github.com/miinhho/agent-board/gen/go/access/v1"
	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/access/accessrpc"
	"github.com/miinhho/agent-board/internal/execution"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/inbox"
	"github.com/miinhho/agent-board/internal/platform/identity"
	"github.com/miinhho/agent-board/internal/platform/serverdb"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

var errBootstrapTopology = errors.New("manifest role topology is not installed")

type manifestLaunch struct {
	ready     bootstrapReady
	holdState func(Role, string) (io.Closer, error)
}

// StartManifest opens only the services selected by the admitted manifest.
func StartManifest(ctx context.Context, path string) string {
	launch, err := prepareManifestLaunch(path)
	if err != nil {
		return bootstrapFailureCategory(err)
	}
	switch err := serveManifest(ctx, launch); {
	case err == nil:
		return ""
	case errors.Is(err, access.ErrAuthorityMismatch):
		return "authority-mismatch"
	case errors.Is(err, access.ErrBootstrapHistory), errors.Is(err, access.ErrBootstrapRequired):
		return "enrollment-required"
	case errors.Is(err, errBootstrapTopology):
		return "role-topology-unsupported"
	case errors.Is(err, errBootstrapCustody):
		return "state-custody"
	case errors.Is(err, serverdb.ErrAmbient):
		return "ambient-configuration"
	default:
		return "startup-resource"
	}
}

func serveManifest(ctx context.Context, launch manifestLaunch) error {
	ready := launch.ready
	if ready.workspace != nil && ready.workspace.limits == nil {
		return errBootstrapTopology
	}
	var connectors map[Role]serverdb.Connector
	for _, role := range bootstrapDatabaseRoles {
		if db := ready.databases[role].server; db != nil {
			connector, err := db.Connector()
			if err != nil {
				return err
			}
			if connectors == nil {
				connectors = make(map[Role]serverdb.Connector, len(ready.databases))
			}
			connectors[role] = connector
		}
	}
	openCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	exports, err := newBootstrapOTLPExporters(openCtx, ready.telemetry)
	if err != nil {
		return err
	}
	var tel *telemetry
	if exports != nil {
		defer func() {
			join := context.Background()
			if tel == nil {
				_ = exports.shutdown(join)
			} else {
				_ = tel.stop(join)
				exports.transport.CloseIdleConnections()
			}
		}()
	}
	sockets := ready.sockets()
	defer sockets.close()
	if err := sockets.reserve(openCtx); err != nil {
		return err
	}

	for _, state := range [...]struct {
		role     Role
		database string
	}{
		{bootstrapAccessRole, ready.access.database}, {Inbox, ready.databases[Inbox].sqlite},
		{Workspace, ready.databases[Workspace].sqlite}, {Execution, ready.databases[Execution].sqlite},
		{Gateway, ready.databases[Gateway].sqlite},
	} {
		if state.database == "" {
			continue
		}
		namespace, err := launch.holdState(state.role, state.database)
		if err != nil {
			return err
		}
		defer func() { _ = namespace.Close() }()
	}
	tel = startInstalledTelemetry(exports)

	var decisions inboxAuthority
	var workspaceDecisions, executionDecisions installedExecutionAuthority
	var gatewayAccess *gatewayAdmission
	var localInbox *inbox.Service
	var localWorkspace *trackedWorkspace
	var stopObservers func()
	authority := ready.access.authorityID
	if ready.access.database != "" {
		store, err := access.OpenInstalledSQLite(openCtx, ready.access.database, authority)
		if err != nil {
			return err
		}
		defer func() { _ = store.Close() }()
		if err := store.CheckEnrolled(openCtx); err != nil {
			return err
		}
		decisions, workspaceDecisions, executionDecisions = store, store, store
		if ready.gateway != nil {
			gatewayAccess = &gatewayAdmission{authority: authority, source: store, installed: true, pushCredential: store.CheckPushCredential,
				caller: func(ctx context.Context, bearer string) (*accessv1.GetCallerResponse, error) {
					return accessrpc.ReadCaller(ctx, store, bearer)
				}}
		}
		admin, err := accessrpc.NewServer(store, sockets[manifestAccessPublic].tls)
		if err != nil {
			return err
		}
		sockets[manifestAccessPublic].receiver = admin
		for _, item := range [...]struct {
			id   int
			plan *bootstrapDecisionReady
			open func(*access.Store, *tls.Config, *x509.Certificate) (*accessrpc.Receiver, error)
		}{
			{manifestInboxDecision, ready.access.inboxDecision, accessrpc.NewInboxAdmissionServer},
			{manifestWorkspaceDecision, ready.access.workspaceDecision, accessrpc.NewWorkspaceAdmissionServer},
			{manifestExecutionDecision, ready.access.executionDecision, accessrpc.NewExecutionAdmissionServer},
			{manifestGatewayDecision, ready.access.gatewayDecision, accessrpc.NewSelectedGatewayAdmissionServer},
		} {
			if item.plan == nil {
				continue
			}
			server, err := item.open(store, sockets[item.id].tls, item.plan.client)
			if err != nil {
				return err
			}
			sockets[item.id].receiver = server
		}
	}
	if ready.databases[Inbox].selected() {
		if decisions == nil {
			client, err := accessrpc.NewInboxAdmissionClient(ready.access.target, authority, ready.access.clients[Inbox])
			if err != nil {
				return err
			}
			defer func() { _ = client.Close() }()
			decisions = client
		}
		var store inboxStore
		var err error
		if connector, server := connectors[Inbox]; server {
			store, err = inbox.OpenInstalledServer(openCtx, connector)
		} else {
			store, err = inbox.OpenSQLite(openCtx, ready.databases[Inbox].sqlite)
		}
		if err != nil {
			return err
		}
		defer func() { _ = store.Close() }()
		server, service, err := newSelectedInboxServer(sockets[manifestInboxPublic].tls, store, ready.inboxLease, authority, decisions, tel.serverOptions()...)
		if err != nil {
			return err
		}
		localInbox = service
		sockets[manifestInboxPublic].receiver = server
	}
	if config := ready.workspace; config != nil {
		if workspaceDecisions == nil {
			client, err := accessrpc.NewWorkspaceAdmissionClient(ready.access.workspaceTarget, authority, ready.access.clients[Workspace])
			if err != nil {
				return err
			}
			defer func() { _ = client.Close() }()
			workspaceDecisions = client
		}
		provider, err := opensandbox.New(opensandbox.Config{URL: config.origin, APIKey: config.apiKey, TLS: &opensandbox.TLSConfig{
			LifecycleRootCAs: config.tls.RootCAs, LifecycleServerName: config.tls.ServerName, ExecdRootCAs: config.execdRoots,
		}})
		if err != nil {
			return err
		}
		var store interface {
			workspace.PolicyStore
			workspaceStore
		}
		if connector, server := connectors[Workspace]; server {
			store, err = workspace.OpenInstalledServer(openCtx, connector)
		} else {
			store, err = workspace.OpenSQLiteWithCreatePolicy(openCtx, ready.databases[Workspace].sqlite)
		}
		if err != nil {
			return err
		}
		defer func() { _ = store.Close() }()
		if err := store.SetProvider(openCtx, workspaceProviderName); err != nil {
			return err
		}
		service, err := workspace.NewPolicyService(store, provider, *config.limits, func(ctx context.Context, actor identity.Actor) (bool, error) {
			return decisionOperator(ctx, actor), nil
		})
		if err != nil {
			return err
		}
		stopObservers = sync.OnceFunc(service.StopObservers)
		defer stopObservers()
		server, err := newDirectWorkspaceReceiver(sockets[manifestWorkspacePublic].tls, service, authority, workspaceDecisions, tel.serverOptions()...)
		if err != nil {
			return err
		}
		sockets[manifestWorkspacePublic].receiver = server
		if ready.trackedGrants != nil {
			localWorkspace = &trackedWorkspace{service: service, grants: ready.trackedGrants, authority: authority, access: workspaceDecisions}
			if peer := ready.workspaceExecution; peer != nil {
				config := sockets[manifestWorkspaceExecution].tls.Clone()
				config.ClientAuth = tls.RequireAndVerifyClientCert
				config.VerifyConnection = bootstrapVerifyPeerLeaf(peer.client)
				config.SessionTicketsDisabled = true
				sockets[manifestWorkspaceExecution].receiver = localWorkspace.receiver(config, tel.serverOptions()...)
			}
		}
	}
	var workers *execution.Service
	if config := ready.execution; config != nil {
		if executionDecisions == nil {
			client, err := accessrpc.NewExecutionAdmissionClient(ready.access.executionTarget, authority, ready.access.clients[Execution])
			if err != nil {
				return err
			}
			defer func() { _ = client.Close() }()
			executionDecisions = client
		}
		var inboxPeer func(identity.Actor, string) execution.Inbox
		if localInbox != nil {
			inboxPeer = joinedExecutionInbox(localInbox, decisions, authority)
		}
		runtime, err := newInstalledExecutionRuntime(config, authority, executionDecisions, ready.trackedGrants, localWorkspace, inboxPeer, tel)
		if err != nil {
			return err
		}
		defer runtime.close()
		var store *execution.WorkloadAssignmentStore
		if connector, server := connectors[Execution]; server {
			store, err = execution.OpenInstalledServer(openCtx, connector)
		} else {
			store, err = execution.OpenInstalledSQLite(openCtx, ready.databases[Execution].sqlite)
		}
		if err != nil {
			return err
		}
		defer func() { _ = store.Close() }()
		tasks, assignments, err := newManagedExecutionReceivers(openCtx, store, runtime.config, func(ctx context.Context, actor identity.Actor) (bool, error) {
			return decisionOperator(ctx, actor), nil
		}, runtime.admit)
		if err != nil {
			return err
		}
		workers = tasks.svc
		sockets[manifestExecutionPublic].receiver = newSelectedExecutionServer(sockets[manifestExecutionPublic].tls, tasks, assignments, authority, executionDecisions, tel.serverOptions()...)
	}
	if config := ready.gateway; config != nil {
		if gatewayAccess == nil {
			client, err := accessrpc.NewGatewayAdmissionClient(ready.access.gatewayTarget, authority, ready.access.clients[Gateway])
			if err != nil {
				return err
			}
			defer func() { _ = client.Close() }()
			gatewayAccess = &gatewayAdmission{authority: authority, source: client, caller: client.GetCaller, installed: true, pushCredential: client.CheckPushCredential}
		}
		var store interface {
			gateway.DirectStore
			io.Closer
		}
		var err error
		if connector, server := connectors[Gateway]; server {
			store, err = gateway.OpenInstalledServer(openCtx, connector)
		} else {
			store, err = gateway.OpenSQLite(openCtx, ready.databases[Gateway].sqlite)
		}
		if err != nil {
			return err
		}
		defer func() { _ = store.Close() }()
		runtime, err := newInstalledGateway(config, sockets[manifestGatewayPublic].tls, store, gatewayAccess, tel)
		if err != nil {
			return err
		}
		defer runtime.closeTransports()
		sockets[manifestGatewayPublic].receiver = runtime.public
		if runtime.http != nil {
			sockets[manifestGatewayHTTP].receiver = runtime.http
		}
	}
	return sockets.serve(ctx, openCtx, cancel, workers, stopObservers)
}
