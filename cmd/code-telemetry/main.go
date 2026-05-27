package main

import (
	"context"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/abhirupghosh/code-telemetry/internal/config"
	"github.com/abhirupghosh/code-telemetry/internal/daemon"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelInfo}))
	log.Info("code-telemetry starting")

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
