package config

import (
	"crypto/tls"
	"fmt"
	"io"
	"slices"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

// Deployment contains the validated inputs common to both startup formats.
// Static credentials and live Access admission remain in their own plans.
type Deployment struct {
	Roles          []Role
	Databases      map[Role]Database
	Listen         string
	RPCTLS         *tls.Config
	ExecutionPeers ExecutionPeers
	ExecutionRuntime
	GatewayRoutes     *GatewayRoutes
	Runtimes          []RuntimeSpec
	InboxLease        time.Duration
	WorkspaceProvider opensandbox.Config
	WorkspaceConfig   workspace.Config
	WorkspaceLimits   *workspace.CreatePolicyLimits
	WorkspaceCommands map[gateway.CommandTarget]WorkspaceCommand
}

// Format excludes provider and runtime credentials from diagnostics.
func (Deployment) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted deployment settings]")
}

func (d Deployment) Serves(role Role) bool { return slices.Contains(d.Roles, role) }

// GatewayRoutes holds the listener and policies selected for Gateway wiring.
type GatewayRoutes struct {
	HTTPListen       string
	MCP              map[string]mcphttp.Route
	A2A              map[string]a2ahttp.Route
	A2ACardTargets   gateway.CardTargets
	A2AOperator      *a2ahttp.OperatorSettings
	A2APush          *a2ahttp.PushPolicy
	CommandWorkloads map[string]Workload
}

// ExecutionRuntime is independent of how callers authenticate to Execution's peers.
type ExecutionRuntime struct {
	MaxConcurrent  int
	ControlAddress string
}

// ExecutionPeers identifies the validated dependency layout for the selected
// Execution role, independent of how the input declares endpoints.
type ExecutionPeers struct {
	Workspace PeerMode
	Inbox     PeerMode
}

type PeerMode uint8

const (
	PeerAbsent PeerMode = iota
	PeerJoined
	PeerSplit
)

// ResolvePeerMode classifies a local, remote, or unconfigured peer.
func ResolvePeerMode(joined bool, address string) PeerMode {
	switch {
	case joined:
		return PeerJoined
	case address != "":
		return PeerSplit
	default:
		return PeerAbsent
	}
}
