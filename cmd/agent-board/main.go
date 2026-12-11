package main

import (
	"context"
	"flag"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/miinhho/agent-board/internal/app"
)

func main() {
	if len(os.Args) > 1 {
		var run func(context.Context, []string, io.Writer, io.Writer) int
		switch os.Args[1] {
		case "config":
			os.Exit(runConfigCommand(os.Args[2:], os.Stdout, os.Stderr))
		case "access":
			run = func(ctx context.Context, args []string, stdout, stderr io.Writer) int {
				return runAccessCommand(ctx, args, os.Stdin, stdout, stderr)
			}
		case "gateway":
			run = func(ctx context.Context, args []string, stdout, stderr io.Writer) int {
				return runGatewayCommand(ctx, args, os.Stdin, stdout, stderr)
			}
		case "start":
			run = runStartCommand
		}
		if run != nil {
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			code := run(ctx, os.Args[2:], os.Stdout, os.Stderr)
			stop()
			os.Exit(code)
		}
	}

	role := flag.String("role", "all", "deployment roles: all or a comma-separated list of gateway, workspace, inbox, execution")
	listen := flag.String("listen", "127.0.0.1:8080", "gRPC listen address")
	config := flag.String("config", "", "service configuration JSON; unset starts only bootstrap health")
	check := flag.Bool("check-config", false, "validate configuration and selected roles without opening resources")
	shardMode := flag.String("shard-mode", "", "guard a single SQLite role: new or resume")
	shardID := flag.String("shard-id", "", "expected SQLite volume marker")
	flag.Parse()
	if flag.NArg() != 0 {
		slog.Error("unexpected positional arguments")
		os.Exit(2)
	}

	cfg := app.Config{Role: app.Role(*role), Listen: *listen, ConfigFile: *config, Check: *check}
	flag.Visit(func(f *flag.Flag) {
		if cfg.Shard == nil && (f.Name == "shard-mode" || f.Name == "shard-id") {
			cfg.Shard = &app.ShardConfig{Mode: *shardMode, ID: *shardID}
		}
	})
	if err := app.Run(cfg); err != nil {
		slog.Error("invalid configuration", "error", err)
		os.Exit(2)
	}
}
