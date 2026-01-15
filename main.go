package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
)

func main() {
	srcDir := flag.String("src", "", "First directory to sync (required)")
	dstDir := flag.String("dst", "", "Second directory to sync (required)")
	debounceMs := flag.Int("debounce", 100, "Debounce interval in milliseconds")
	guardTTLMs := flag.Int("guard-ttl", 500, "Loop prevention TTL in milliseconds")
	verbose := flag.Bool("v", false, "Verbose output")
	dryRun := flag.Bool("dry-run", false, "Show what would be synced without syncing")
	initialOnly := flag.Bool("initial", false, "Run initial sync only, then exit")
	flag.Parse()

	if *srcDir == "" || *dstDir == "" {
		fmt.Fprintln(os.Stderr, "Usage: wslsink -src <dir-a> -dst <dir-b>")
		fmt.Fprintln(os.Stderr, "\nRequired flags:")
		fmt.Fprintln(os.Stderr, "  -src    First directory to sync")
		fmt.Fprintln(os.Stderr, "  -dst    Second directory to sync")
		fmt.Fprintln(os.Stderr, "\nOptional flags:")
		fmt.Fprintln(os.Stderr, "  -debounce   Debounce interval in ms (default: 100)")
		fmt.Fprintln(os.Stderr, "  -guard-ttl  Loop prevention TTL in ms (default: 500)")
		fmt.Fprintln(os.Stderr, "  -v          Verbose output")
		fmt.Fprintln(os.Stderr, "  -dry-run    Show what would happen without syncing")
		fmt.Fprintln(os.Stderr, "  -initial    Run initial sync only, no watching")
		os.Exit(1)
	}

	// Resolve to absolute paths
	dirA, err := filepath.Abs(*srcDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error resolving path: %v\n", err)
		os.Exit(1)
	}
	dirB, err := filepath.Abs(*dstDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error resolving path: %v\n", err)
		os.Exit(1)
	}

	// Validate both directories exist
	infoA, err := os.Stat(dirA)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Directory A error: %v\n", err)
		os.Exit(1)
	}
	if !infoA.IsDir() {
		fmt.Fprintln(os.Stderr, "First path must be a directory")
		os.Exit(1)
	}

	// Create directory B if needed
	if err := os.MkdirAll(dirB, 0755); err != nil {
		fmt.Fprintf(os.Stderr, "Cannot create directory B: %v\n", err)
		os.Exit(1)
	}

	// Setup context with signal handling
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Create SyncGuard for loop prevention
	guard := NewSyncGuard(time.Duration(*guardTTLMs) * time.Millisecond)

	// Create BiSyncer
	syncer := NewBiSyncer(dirA, dirB, guard, *verbose, *dryRun)

	// Initial bidirectional sync
	fmt.Printf("Syncing: %s <-> %s\n", dirA, dirB)
	if *dryRun {
		fmt.Println("(dry-run mode)")
	}

	fmt.Println("Running initial bidirectional sync...")
	if err := syncer.FullSync(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "Initial sync failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("Initial sync complete")

	if *initialOnly {
		return
	}

	// Create two watchers
	watcherA, err := NewWatcher(dirA, OriginA)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create watcher for dir A: %v\n", err)
		os.Exit(1)
	}
	defer watcherA.Close()

	watcherB, err := NewWatcher(dirB, OriginB)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create watcher for dir B: %v\n", err)
		os.Exit(1)
	}
	defer watcherB.Close()

	// Create debouncer with guard
	debouncer := NewDebouncer(time.Duration(*debounceMs)*time.Millisecond, guard)

	// Start components
	go watcherA.Run(ctx)
	go watcherB.Run(ctx)
	go debouncer.Run(ctx)

	// Periodic guard cleanup
	go func() {
		ticker := time.NewTicker(10 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				guard.Cleanup()
			}
		}
	}()

	// Merge both watchers' events into debouncer
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case event, ok := <-watcherA.Events:
				if !ok {
					return
				}
				debouncer.Input() <- event
			case event, ok := <-watcherB.Events:
				if !ok {
					return
				}
				debouncer.Input() <- event
			}
		}
	}()

	fmt.Println("Watching both directories for changes... (Ctrl+C to stop)")

	// Main loop
	for {
		select {
		case <-ctx.Done():
			fmt.Println("\nShutting down...")
			return

		case events := <-debouncer.Output:
			if *verbose {
				fmt.Printf("Processing %d event(s)\n", len(events))
			}
			if err := syncer.ProcessEvents(ctx, events); err != nil {
				if err != context.Canceled {
					fmt.Fprintf(os.Stderr, "Sync error: %v\n", err)
				}
			}

		case err := <-watcherA.Errors:
			fmt.Fprintf(os.Stderr, "Watcher A error: %v\n", err)
		case err := <-watcherB.Errors:
			fmt.Fprintf(os.Stderr, "Watcher B error: %v\n", err)
		}
	}
}
