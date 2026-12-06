package main

import (
	"flag"
	"log/slog"
	"os"

	"github.com/miinhho/agent-board/internal/app"
)

func main() {
	role := flag.String("role", "all", "deployment role: all, gateway, workspace, inbox, or execution")
	listen := flag.String("listen", "127.0.0.1:8080", "gRPC listen address")
	flag.Parse()
	if flag.NArg() != 0 {
		slog.Error("unexpected positional arguments", "args", flag.Args())
		os.Exit(2)
	}

	options, err := app.Options(app.Config{Role: app.Role(*role), Listen: *listen}, nil)
	if err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(2)
	}
	app.Run(options)
}
