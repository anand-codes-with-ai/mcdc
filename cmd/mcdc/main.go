// Command mcdc streams MongoDB change streams into Kafka-protocol brokers.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/anand-codes-with-ai/mcdc/internal/config"
)

// version is set at build time with -ldflags "-X main.version=...".
var version = "dev"

func main() {
	cfgPath := flag.String("config", "mcdc.yaml", "path to the YAML config file")
	showVersion := flag.Bool("version", false, "print the version and exit")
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
	// Do not print the config itself: Mongo URIs can hold credentials.
	fmt.Printf("config ok: %d pipeline(s)\n", len(cfg.Pipelines))
}
