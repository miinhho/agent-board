package command

import "github.com/miinhho/agent-board/internal/platform/auth"

type TrackedLaunch struct {
	Target auth.TrackedTarget
	Grant  string
	Bearer string
	Argv   []string
	Env    map[string]string
}

type TrackedStop struct {
	Target auth.TrackedTarget
	Grant  string
}

type LaunchRefusal uint8

const (
	LaunchAllowed LaunchRefusal = iota
	LaunchDenied
	LaunchUnavailable
)

// TrackedLaunchResult distinguishes a known refusal before reservation from an
// error, which does not establish whether the provider ran the command.
type TrackedLaunchResult struct {
	ExitCode int
	Refusal  LaunchRefusal
}
