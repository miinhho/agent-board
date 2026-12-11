package config

import (
	"crypto/tls"
	"fmt"
	"io"
	"time"

	"github.com/miinhho/agent-board/internal/gateway"
	"github.com/miinhho/agent-board/internal/gateway/a2ahttp"
	"github.com/miinhho/agent-board/internal/gateway/mcphttp"
	"github.com/miinhho/agent-board/internal/workspace"
	"github.com/miinhho/agent-board/internal/workspace/opensandbox"
)

const WorkspaceProviderName = "opensandbox"

// Deployment contains validated role and adapter inputs.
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
	WorkspaceLimits   *workspace.CreatePolicyLimits
	WorkspaceCommands map[gateway.CommandTarget]WorkspaceCommand
}

// Format excludes provider and runtime credentials from diagnostics.
func (Deployment) Format(out fmt.State, _ rune) {
	_, _ = io.WriteString(out, "[redacted deployment settings]")
}

// GatewayRoutes holds the listener and policies selected for Gateway wiring.
type GatewayRoutes struct {
	MCP            map[string]mcphttp.Route
	A2A            map[string]a2ahttp.Route
	A2ACardTargets gateway.CardTargets
	A2AOperator    *a2ahttp.OperatorSettings
	InventoryPath  string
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
