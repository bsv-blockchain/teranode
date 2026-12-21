//go:build coverflush

// Coverage flush hook for coverage-instrumented builds (go build -cover, see
// COVER_FLAGS in the Makefile). Go writes coverage counters only when the
// process exits cleanly; this lets a test harness snapshot them on demand
// instead, by sending SIGUSR2 (docker kill -s USR2 <container>). Each flush
// writes a new counter file into $GOCOVERDIR; go tool covdata merge combines
// them. Built only with -tags coverflush, so production binaries never carry it.
package main

import (
	"fmt"
	"os"
	"os/signal"
	"runtime/coverage"
	"syscall"
)

func init() {
	dir := os.Getenv("GOCOVERDIR")
	if dir == "" {
		return
	}

	ch := make(chan os.Signal, 1)
	signal.Notify(ch, syscall.SIGUSR2)

	go func() {
		for range ch {
			if err := coverage.WriteMetaDir(dir); err != nil {
				fmt.Fprintf(os.Stderr, "coverflush: write meta: %v\n", err)
				continue
			}

			if err := coverage.WriteCountersDir(dir); err != nil {
				fmt.Fprintf(os.Stderr, "coverflush: write counters: %v\n", err)
				continue
			}

			fmt.Fprintf(os.Stderr, "coverflush: counters written to %s\n", dir)
		}
	}()
}
