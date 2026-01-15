package main

import (
	"context"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
)

type BiSyncer struct {
	dirA    string
	dirB    string
	guard   *SyncGuard
	verbose bool
	dryRun  bool
}

func NewBiSyncer(dirA, dirB string, guard *SyncGuard, verbose, dryRun bool) *BiSyncer {
	return &BiSyncer{
		dirA:    dirA,
		dirB:    dirB,
		guard:   guard,
		verbose: verbose,
		dryRun:  dryRun,
	}
}

type SyncDecision int

const (
	SyncNone SyncDecision = iota
	SyncAtoB
	SyncBtoA
)

// FullSync performs bidirectional reconciliation of both directories
func (s *BiSyncer) FullSync(ctx context.Context) error {
	// Build file maps for both sides
	filesA, err := s.buildFileMap(ctx, s.dirA)
	if err != nil {
		return fmt.Errorf("scanning dir A: %w", err)
	}

	filesB, err := s.buildFileMap(ctx, s.dirB)
	if err != nil {
		return fmt.Errorf("scanning dir B: %w", err)
	}

	// Collect all unique relative paths
	allPaths := make(map[string]struct{})
	for p := range filesA {
		allPaths[p] = struct{}{}
	}
	for p := range filesB {
		allPaths[p] = struct{}{}
	}

	// Process each path and decide action
	for relPath := range allPaths {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		infoA := filesA[relPath]
		infoB := filesB[relPath]

		decision := s.decideSync(infoA, infoB)

		if err := s.executeDecision(ctx, relPath, decision, infoA, infoB); err != nil {
			s.logf("WARN: Failed to sync %s: %v", relPath, err)
		}
	}

	return nil
}

func (s *BiSyncer) buildFileMap(ctx context.Context, dir string) (map[string]fs.FileInfo, error) {
	files := make(map[string]fs.FileInfo)
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // Skip inaccessible
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		relPath, _ := filepath.Rel(dir, path)
		if relPath == "." {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			return nil
		}
		files[relPath] = info
		return nil
	})
	return files, err
}

// decideSync determines the sync action based on file states.
// Implements last-write-wins conflict resolution.
func (s *BiSyncer) decideSync(infoA, infoB fs.FileInfo) SyncDecision {
	existsA := infoA != nil
	existsB := infoB != nil

	// File only in A -> copy to B
	if existsA && !existsB {
		return SyncAtoB
	}

	// File only in B -> copy to A
	if !existsA && existsB {
		return SyncBtoA
	}

	// File in neither (shouldn't happen)
	if !existsA && !existsB {
		return SyncNone
	}

	// Both are directories - nothing to do
	if infoA.IsDir() && infoB.IsDir() {
		return SyncNone
	}

	// Type mismatch (one dir, one file) - newer wins
	if infoA.IsDir() != infoB.IsDir() {
		if infoA.ModTime().After(infoB.ModTime()) {
			return SyncAtoB
		}
		return SyncBtoA
	}

	// Both are files - check if they differ
	if infoA.Size() == infoB.Size() && infoA.ModTime().Equal(infoB.ModTime()) {
		return SyncNone // Files are identical
	}

	// Files differ - last-write-wins
	if infoA.ModTime().After(infoB.ModTime()) {
		return SyncAtoB
	} else if infoB.ModTime().After(infoA.ModTime()) {
		return SyncBtoA
	}

	// Same mtime but different size - A wins as tie-breaker
	if infoA.Size() != infoB.Size() {
		return SyncAtoB
	}

	return SyncNone
}

func (s *BiSyncer) executeDecision(ctx context.Context, relPath string, decision SyncDecision, infoA, infoB fs.FileInfo) error {
	pathA := filepath.Join(s.dirA, relPath)
	pathB := filepath.Join(s.dirB, relPath)

	switch decision {
	case SyncAtoB:
		s.logf("SYNC A->B %s", relPath)
		if !s.dryRun {
			s.guard.MarkSyncing(relPath)
			return s.syncPath(ctx, pathA, pathB, infoA, relPath)
		}
	case SyncBtoA:
		s.logf("SYNC B->A %s", relPath)
		if !s.dryRun {
			s.guard.MarkSyncing(relPath)
			return s.syncPath(ctx, pathB, pathA, infoB, relPath)
		}
	}
	return nil
}

// ProcessEvents handles incremental sync events from either side
func (s *BiSyncer) ProcessEvents(ctx context.Context, events []Event) error {
	// Sort: removes first, then by path
	sort.Slice(events, func(i, j int) bool {
		if events[i].Op == OpRemove && events[j].Op != OpRemove {
			return true
		}
		if events[i].Op != OpRemove && events[j].Op == OpRemove {
			return false
		}
		return events[i].RelPath < events[j].RelPath
	})

	for _, e := range events {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		// Determine source and destination based on event origin
		var srcDir, dstDir string
		if e.Origin == OriginA {
			srcDir, dstDir = s.dirA, s.dirB
		} else {
			srcDir, dstDir = s.dirB, s.dirA
		}
		dstPath := filepath.Join(dstDir, e.RelPath)

		switch e.Op {
		case OpRemove:
			// Propagate deletion to other side
			s.logf("DELETE %s (from %s)", e.RelPath, originName(e.Origin))
			if !s.dryRun {
				s.guard.MarkSyncing(e.RelPath)
				if err := os.RemoveAll(dstPath); err != nil && !os.IsNotExist(err) {
					s.logf("WARN: Failed to delete %s: %v", e.RelPath, err)
				}
			}

		case OpCreate, OpWrite:
			srcPath := e.Path
			info, err := os.Stat(srcPath)
			if err != nil {
				if !os.IsNotExist(err) {
					s.logf("WARN: Cannot stat %s: %v", e.RelPath, err)
				}
				continue
			}

			// Check if destination is newer (conflict resolution)
			if dstInfo, err := os.Stat(dstPath); err == nil {
				if !info.IsDir() && !dstInfo.IsDir() && dstInfo.ModTime().After(info.ModTime()) {
					s.logf("SKIP %s (dest is newer)", e.RelPath)
					continue
				}
			}

			s.logf("SYNC %s (from %s)", e.RelPath, originName(e.Origin))
			if !s.dryRun {
				s.guard.MarkSyncing(e.RelPath)
				if err := s.syncPath(ctx, srcPath, dstPath, info, e.RelPath); err != nil {
					s.logf("WARN: Failed to sync %s: %v", e.RelPath, err)
				}
			}
		}

		_ = srcDir // silence unused warning
	}
	return nil
}

func originName(o Origin) string {
	if o == OriginA {
		return "A"
	}
	return "B"
}

func (s *BiSyncer) syncPath(ctx context.Context, src, dst string, info fs.FileInfo, relPath string) error {
	if info.IsDir() {
		s.logf("MKDIR %s", relPath)
		if !s.dryRun {
			return os.MkdirAll(dst, 0755)
		}
		return nil
	}

	if s.dryRun {
		return nil
	}

	return s.copyFile(ctx, src, dst, info)
}

func (s *BiSyncer) copyFile(ctx context.Context, src, dst string, srcInfo fs.FileInfo) error {
	// Ensure parent directory exists
	if err := os.MkdirAll(filepath.Dir(dst), 0755); err != nil {
		return err
	}

	srcFile, err := os.Open(src)
	if err != nil {
		return err
	}
	defer srcFile.Close()

	dstFile, err := os.Create(dst)
	if err != nil {
		return err
	}
	defer dstFile.Close()

	// Buffered copy with context check for large files
	buf := make([]byte, 32*1024)
	for {
		select {
		case <-ctx.Done():
			os.Remove(dst)
			return ctx.Err()
		default:
		}

		n, readErr := srcFile.Read(buf)
		if n > 0 {
			if _, err := dstFile.Write(buf[:n]); err != nil {
				return err
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return readErr
		}
	}

	// Preserve mtime
	return os.Chtimes(dst, srcInfo.ModTime(), srcInfo.ModTime())
}

func (s *BiSyncer) logf(format string, args ...any) {
	if s.verbose {
		fmt.Printf(format+"\n", args...)
	}
}
