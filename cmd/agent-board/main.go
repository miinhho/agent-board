package main

import (
	"flag"
	"log/slog"
	"os"

	"github.com/miinhho/agent-board/internal/app"
)

func main() {
	role := flag.String("role", "all", "deployment roles: all or a comma-separated list of gateway, workspace, inbox, execution")
	listen := flag.String("listen", "127.0.0.1:8080", "gRPC listen address")
	config := flag.String("config", "", "service configuration JSON; unset starts only bootstrap health")
	flag.Parse()
	if flag.NArg() != 0 {
		slog.Error("unexpected positional arguments", "args", flag.Args())
		os.Exit(2)
	}

	if err := app.Run(app.Config{Role: app.Role(*role), Listen: *listen, ConfigFile: *config}); err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(2)
	}
}
