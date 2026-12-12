package config

import (
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"

	"github.com/miinhho/agent-board/internal/access"
	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/platform/auth"
	"github.com/miinhho/agent-board/internal/platform/identity"
)

// ManagedServices carries the live Access and pinned peer inputs used by role
// assembly, independently of listener reservation and exporter startup.
type ManagedServices struct {
	Access              AccessReady
	Gateway             *GatewayReady
	Execution           *ExecutionReady
	TrackedGrants       *auth.TrackedGrant
	WorkspaceExecution  *DecisionReady
	RegisteredGateway   *RegisteredGatewayReady
	RegisteredWorkspace *RegisteredWorkspaceReady
}

func (ManagedServices) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted managed services]")
}

type AccessReady struct {
	AuthorityID                                                          string
	Target                                                               string
	Clients                                                              map[Role]*tls.Config
	InboxDecision, WorkspaceDecision, ExecutionDecision, GatewayDecision *DecisionReady
	WorkspaceTarget, ExecutionTarget, GatewayTarget                      string
	GatewayInventoryOIDC                                                 *access.InventoryVerifier
}

type ListenerReady struct {
	Address string
	TLS     *tls.Config
}

type DecisionReady struct {
	ListenerReady
	Client *x509.Certificate
}

type GatewayReady struct {
	HTTP              ListenerReady
	Roots             *x509.CertPool
	Push              *PushReady
	WorkspaceBindings map[gateway.CommandApprovalKey]struct{}
}

type RegisteredGatewayReady struct {
	Target             string
	TLS                *tls.Config
	WorkloadID, Bearer string
	Grant              *auth.RegisteredRuntimeGrant
	Routes             []RegisteredRoute
}

func (RegisteredGatewayReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted registered Gateway settings]")
}

type RegisteredWorkspaceReady struct {
	Receiver   *DecisionReady
	WorkloadID string
	Grant      *auth.RegisteredRuntimeGrant
}

type PushReady struct {
	Policy     a2ahttp.PushPolicy
	Enrollment *a2ahttp.PushEnrollment
}

func (PushReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted A2A push settings]")
}

const ExecutionLaunchPurpose = "launch"
const ExecutionInboxPurpose = "inbox"

type WorkloadScope struct {
	Namespace  string `json:"namespace"`
	WorkloadID string `json:"workload_id"`
	Purpose    string `json:"purpose"`
}

type ExecutionReady struct {
	WorkspaceAddress, InboxAddress string
	WorkspaceTLS, InboxTLS         *tls.Config
	Bearers                        map[WorkloadScope]string
}

func (r ExecutionReady) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted Execution settings]")
}

func (r *ExecutionReady) Bearer(actor identity.Actor, purpose string) string {
	return r.Bearers[WorkloadScope{Namespace: actor.Namespace, WorkloadID: actor.SubjectID, Purpose: purpose}]
}
