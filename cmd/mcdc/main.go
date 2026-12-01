// Command mcdc streams MongoDB change streams into Kafka-protocol brokers.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"golang.org/x/sync/errgroup"

	"github.com/anand-codes-with-ai/mcdc/internal/config"
	"github.com/anand-codes-with-ai/mcdc/internal/pipeline"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	cfgPath := flag.String("config", "mcdc.yaml", "path to the YAML config file")
	showVersion := flag.Bool("version", false, "print the version and exit")
	checkOnly := flag.Bool("check", false, "validate the config and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println(version)
		return
	}

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mcdc:", err)
		os.Exit(1)
	}
	if *checkOnly {
		// Do not print the config itself: Mongo URIs can hold credentials.
		fmt.Printf("config ok: %d pipeline(s)\n", len(cfg.Pipelines))
		return
	}

	pipeline.Version = version
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	// A fatal error in one pipeline stops them all: mcdc runs as one unit.
	g, ctx := errgroup.WithContext(ctx)
	for _, p := range cfg.Pipelines {
		g.Go(func() error { return pipeline.Run(ctx, p, log) })
	}
	if err := g.Wait(); err != nil {
		log.Error("mcdc stopped", "err", err)
		os.Exit(1)
	}
	log.Info("mcdc stopped")
}
