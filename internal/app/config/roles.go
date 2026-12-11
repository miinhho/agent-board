package config

type Role string

const (
	Access    Role = "access"
	Gateway   Role = "gateway"
	Workspace Role = "workspace"
	Inbox     Role = "inbox"
	Execution Role = "execution"
)
