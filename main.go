package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func main() {
	srcDir := flag.String("src", "", "Source directory in WSL (required)")
	dstDir := flag.String("dst", "", "Destination directory on Windows mount (required)")
	debounceMs := flag.Int("debounce", 100, "Debounce interval in milliseconds")
	verbose := flag.Bool("v", false, "Verbose output")
	dryRun := flag.Bool("dry-run", false, "Show what would be synced without syncing")
	initialOnly := flag.Bool("initial", false, "Run initial sync only, then exit")
	flag.Parse()

	if *srcDir == "" || *dstDir == "" {
		fmt.Fprintln(os.Stderr, "Usage: wslsink -src <source> -dst <destination>")
		fmt.Fprintln(os.Stderr, "\nRequired flags:")
		fmt.Fprintln(os.Stderr, "  -src    Source directory in WSL")
		fmt.Fprintln(os.Stderr, "  -dst    Destination directory (typically under /mnt/c/...)")
		fmt.Fprintln(os.Stderr, "\nOptional flags:")
		fmt.Fprintln(os.Stderr, "  -debounce  Debounce interval in ms (default: 100)")
		fmt.Fprintln(os.Stderr, "  -v         Verbose output")
		fmt.Fprintln(os.Stderr, "  -dry-run   Show what would happen without syncing")
		fmt.Fprintln(os.Stderr, "  -initial   Run initial sync only, no watching")
		os.Exit(1)
	}

	// Resolve to absolute paths
	srcAbs, err := filepath.Abs(*srcDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error resolving source path: %v\n", err)
		os.Exit(1)
	}
	dstAbs, err := filepath.Abs(*dstDir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error resolving destination path: %v\n", err)
		os.Exit(1)
	}

	// Validate source exists
	srcInfo, err := os.Stat(srcAbs)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Source directory error: %v\n", err)
		os.Exit(1)
	}
	if !srcInfo.IsDir() {
		fmt.Fprintln(os.Stderr, "Source must be a directory")
		os.Exit(1)
	}

	// Validate destination is under /mnt/
	if !strings.HasPrefix(dstAbs, "/mnt/") {
		fmt.Fprintln(os.Stderr, "Warning: Destination is not under /mnt/ - this may not be a Windows path")
	}

	// Create destination if needed
	if err := os.MkdirAll(dstAbs, 0755); err != nil {
		fmt.Fprintf(os.Stderr, "Cannot create destination: %v\n", err)
		os.Exit(1)
	}

	// Setup context with signal handling
	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	// Create components
	syncer := NewSyncer(srcAbs, dstAbs, *verbose, *dryRun)

	// Initial sync
	fmt.Printf("Syncing: %s -> %s\n", srcAbs, dstAbs)
	if *dryRun {
		fmt.Println("(dry-run mode)")
	}

	fmt.Println("Running initial sync...")
	if err := syncer.FullSync(ctx); err != nil {
		fmt.Fprintf(os.Stderr, "Initial sync failed: %v\n", err)
		os.Exit(1)
	}
	fmt.Println("Initial sync complete")

	if *initialOnly {
		return
	}

	// Create watcher
	watcher, err := NewWatcher(srcAbs)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to create watcher: %v\n", err)
		os.Exit(1)
	}
	defer watcher.Close()

	// Create debouncer
	debouncer := NewDebouncer(time.Duration(*debounceMs) * time.Millisecond)

	// Start components
	go watcher.Run(ctx)
	go debouncer.Run(ctx)

	// Forward watcher events to debouncer
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case event, ok := <-watcher.Events:
				if !ok {
					return
				}
				debouncer.Input() <- event
			}
		}
	}()

	fmt.Println("Watching for changes... (Ctrl+C to stop)")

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

		case err := <-watcher.Errors:
			fmt.Fprintf(os.Stderr, "Watcher error: %v\n", err)
		}
	}
}
