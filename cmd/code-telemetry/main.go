package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/abhirupghosh/code-telemetry/internal/config"
	"github.com/abhirupghosh/code-telemetry/internal/daemon"
	"github.com/abhirupghosh/code-telemetry/internal/version"
)

func main() {
	// Use a one-off FlagSet so tests can drive main() without polluting
	// the global flag.CommandLine.
	fs := flag.NewFlagSet("code-telemetry", flag.ExitOnError)
	var showVersion bool
	fs.BoolVar(&showVersion, "version", false, "print version and exit")
	fs.BoolVar(&showVersion, "v", false, "print version and exit (shorthand)")
	if err := fs.Parse(os.Args[1:]); err != nil {
		os.Exit(2)
	}
	if showVersion {
		fmt.Println(version.String())
		os.Exit(0)
	}

	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	log.Info("code-telemetry starting", "version", version.String())

	cfg, err := config.Load()
	if err != nil {
		log.Error("config", "err", err)
		os.Exit(2)
	}

	d, err := daemon.New(cfg, log)
	if err != nil {
		log.Error("daemon init", "err", err)
		os.Exit(1)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	log.Info("starting",
		"claude_root", cfg.ClaudeRoot,
		"codex_root", cfg.CodexRoot,
		"neura", cfg.NeuraBaseURL,
		"state", cfg.StatePath,
	)
	if err := d.Run(ctx); err != nil {
		log.Error("daemon", "err", err)
		os.Exit(1)
	}
}
