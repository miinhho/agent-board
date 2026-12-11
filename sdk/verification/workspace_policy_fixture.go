//go:build ignore

// Runs an installed consumer against an explicitly composed policy fixture,
// without activating the management service in the Agent Board binary.
package main

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/miinhho/agent-board/internal/testharness/workspacepolicy"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	if len(os.Args) < 2 {
		return fmt.Errorf("usage: workspace_policy_fixture <consumer> [args...]")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "agent-board-workspace-policy-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	fixture, err := workspacepolicy.New(filepath.Join(dir, "workspace.sqlite"))
	if err != nil {
		return err
	}
	defer fixture.Close()
	server, err := fixture.Listen(ctx)
	if err != nil {
		return err
	}
	_, port, err := net.SplitHostPort(server.Address)
	if err != nil {
		return err
	}
	defer server.Close()
	cmd := exec.CommandContext(ctx, os.Args[1], os.Args[2:]...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.Env = append(os.Environ(),
		"AGENT_BOARD_POLICY_VERIFY=1",
		"AGENT_BOARD_POLICY_ADDRESS="+net.JoinHostPort("localhost", port),
		"AGENT_BOARD_POLICY_NAMESPACE="+workspacepolicy.Namespace,
		"AGENT_BOARD_POLICY_OPERATOR="+fixture.OperatorToken,
		"AGENT_BOARD_POLICY_GUEST="+fixture.GuestToken,
		"AGENT_BOARD_POLICY_CA="+string(fixture.RootPEM),
	)
	return cmd.Run()
}
