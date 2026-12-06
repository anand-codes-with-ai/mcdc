// Command mcdc streams MongoDB change streams into Kafka-protocol brokers.
package main

import (
	"context"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/anand-codes-with-ai/mcdc/internal/config"
	"github.com/anand-codes-with-ai/mcdc/internal/metrics"
	"github.com/anand-codes-with-ai/mcdc/internal/offsets"
	"github.com/anand-codes-with-ai/mcdc/internal/pipeline"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	if len(os.Args) > 1 && os.Args[1] == "offsets" {
		os.Exit(offsetsCmd(os.Args[2:]))
	}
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

	ln, err := net.Listen("tcp", cfg.HTTP.Addr)
	if err != nil {
		log.Error("mcdc cannot serve /metrics and /healthz", "addr", cfg.HTTP.Addr, "err", err)
		os.Exit(1)
	}
	srv := &http.Server{Handler: metrics.Handler(), ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	log.Info("serving /metrics and /healthz", "addr", ln.Addr().String())
	defer srv.Close()
	for _, p := range cfg.Pipelines {
		g.Go(func() error { return pipeline.Run(ctx, p, log) })
	}
	if err := g.Wait(); err != nil {
		log.Error("mcdc stopped", "err", err)
		os.Exit(1)
	}
	log.Info("mcdc stopped")
}

const offsetsUsage = `usage:
  mcdc offsets show  [-config mcdc.yaml] [-pipeline id]
  mcdc offsets reset  -config mcdc.yaml   -pipeline id -yes

show prints each pipeline's committed position (read-only).
reset deletes one pipeline's position: its next run starts like a new
pipeline, and with snapshot: initial copies every document again. A running
mcdc for that pipeline is fenced and stops. Without -yes, reset only says
what it would do.
`

func offsetsCmd(args []string) int {
	if len(args) == 0 || (args[0] != "show" && args[0] != "reset") {
		fmt.Fprint(os.Stderr, offsetsUsage)
		return 2
	}
	fs := flag.NewFlagSet("offsets "+args[0], flag.ContinueOnError)
	fs.Usage = func() { fmt.Fprint(os.Stderr, offsetsUsage) }
	cfgPath := fs.String("config", "mcdc.yaml", "path to the YAML config file")
	id := fs.String("pipeline", "", "pipeline id")
	yes := fs.Bool("yes", false, "really reset")
	if err := fs.Parse(args[1:]); err != nil {
		return 2
	}
	cfg, err := config.Load(*cfgPath)
	if err != nil {
		fmt.Fprintln(os.Stderr, "mcdc:", err)
		return 1
	}
	var ps []config.Pipeline
	for _, p := range cfg.Pipelines {
		if *id == "" || p.ID == *id {
			ps = append(ps, p)
		}
	}
	if len(ps) == 0 {
		fmt.Fprintf(os.Stderr, "mcdc: no pipeline %q in %s\n", *id, *cfgPath)
		return 1
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	if args[0] == "reset" {
		if *id == "" {
			fmt.Fprintln(os.Stderr, "mcdc: offsets reset needs -pipeline")
			return 2
		}
		p := ps[0]
		if !*yes {
			fmt.Printf("would delete the committed position of pipeline %q (Kafka %v). Its next run starts over", p.ID, p.Kafka.Brokers)
			if p.Snapshot == "initial" {
				fmt.Print(" and snapshots every collection again")
			}
			fmt.Println(". Run again with -yes to do it.")
			return 0
		}
		if err := pipeline.ResetOffset(ctx, p); err != nil {
			fmt.Fprintln(os.Stderr, "mcdc: reset:", err)
			return 1
		}
		fmt.Printf("pipeline %q: offset reset\n", p.ID)
		return 0
	}

	for _, p := range ps {
		kopts, err := pipeline.KafkaOpts(ctx, p.Kafka)
		if err != nil {
			fmt.Fprintln(os.Stderr, "mcdc:", err)
			return 1
		}
		got, err := offsets.Peek(ctx, kopts, []string{p.ID})
		if err != nil {
			fmt.Fprintln(os.Stderr, "mcdc:", err)
			return 1
		}
		v, ok := got[p.ID]
		switch {
		case !ok:
			fmt.Printf("%s: no offset (never ran)\n", p.ID)
		case v == nil:
			fmt.Printf("%s: no offset (reset)\n", p.ID)
		default:
			fmt.Printf("%s: %s\n", p.ID, v)
		}
	}
	return 0
}
