package config

import (
	"fmt"
	"slices"
	"strings"
)

type Role string

const (
	All       Role = "all"
	Access    Role = "access"
	Gateway   Role = "gateway"
	Workspace Role = "workspace"
	Inbox     Role = "inbox"
	Execution Role = "execution"
)

var componentRoles = [...]Role{Gateway, Workspace, Inbox, Execution}

type Config struct {
	Role       Role
	Listen     string
	ConfigFile string
	Check      bool
	Shard      *ShardConfig
}

type ShardConfig struct {
	Mode string
	ID   string
}

func SelectedRoles(selection Role) ([]Role, error) {
	if selection == All {
		return componentRoles[:], nil
	}
	var roles []Role
	for name := range strings.SplitSeq(string(selection), ",") {
		role := Role(name)
		if !slices.Contains(componentRoles[:], role) {
			return nil, fmt.Errorf("unknown role %q", role)
		}
		if slices.Contains(roles, role) {
			return nil, fmt.Errorf("duplicate role %q", role)
		}
		roles = append(roles, role)
	}
	return roles, nil
}
