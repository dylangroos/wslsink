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

type Syncer struct {
	srcDir  string
	dstDir  string
	verbose bool
	dryRun  bool
}

func NewSyncer(srcDir, dstDir string, verbose, dryRun bool) *Syncer {
	return &Syncer{
		srcDir:  srcDir,
		dstDir:  dstDir,
		verbose: verbose,
		dryRun:  dryRun,
	}
}

func (s *Syncer) translatePath(srcPath string) string {
	relPath, _ := filepath.Rel(s.srcDir, srcPath)
	return filepath.Join(s.dstDir, relPath)
}

func (s *Syncer) FullSync(ctx context.Context) error {
	// Build source file map
	srcFiles := make(map[string]fs.FileInfo)
	err := filepath.WalkDir(s.srcDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		relPath, _ := filepath.Rel(s.srcDir, path)
		info, err := d.Info()
		if err != nil {
			return nil // Skip files we can't stat
		}
		srcFiles[relPath] = info
		return nil
	})
	if err != nil {
		return fmt.Errorf("walking source: %w", err)
	}

	// Copy new/changed files
	for relPath, srcInfo := range srcFiles {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		srcPath := filepath.Join(s.srcDir, relPath)
		dstPath := filepath.Join(s.dstDir, relPath)

		dstInfo, err := os.Stat(dstPath)
		needsSync := os.IsNotExist(err) || (!srcInfo.IsDir() && needsUpdate(srcInfo, dstInfo))

		if needsSync {
			if err := s.syncPath(ctx, srcPath, dstPath, srcInfo); err != nil {
				s.logf("WARN: Failed to sync %s: %v", relPath, err)
			}
		}
	}

	// Delete files in dst not in src
	err = filepath.WalkDir(s.dstDir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil // Skip inaccessible paths
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		relPath, _ := filepath.Rel(s.dstDir, path)
		if relPath == "." {
			return nil
		}

		if _, exists := srcFiles[relPath]; !exists {
			s.logf("DELETE %s", relPath)
			if !s.dryRun {
				os.RemoveAll(path)
			}
			if d.IsDir() {
				return filepath.SkipDir
			}
		}
		return nil
	})
	if err != nil && err != context.Canceled {
		return fmt.Errorf("cleaning destination: %w", err)
	}

	return nil
}

func (s *Syncer) ProcessEvents(ctx context.Context, events []Event) error {
	// Sort: removes first
	sort.Slice(events, func(i, j int) bool {
		if events[i].Op == OpRemove && events[j].Op != OpRemove {
			return true
		}
		return false
	})

	for _, e := range events {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		dstPath := s.translatePath(e.Path)
		relPath, _ := filepath.Rel(s.srcDir, e.Path)

		switch e.Op {
		case OpRemove:
			s.logf("DELETE %s", relPath)
			if !s.dryRun {
				if err := os.RemoveAll(dstPath); err != nil && !os.IsNotExist(err) {
					s.logf("WARN: Failed to delete %s: %v", relPath, err)
				}
			}

		case OpCreate, OpWrite:
			info, err := os.Stat(e.Path)
			if err != nil {
				if !os.IsNotExist(err) {
					s.logf("WARN: Cannot stat %s: %v", relPath, err)
				}
				continue
			}
			if err := s.syncPath(ctx, e.Path, dstPath, info); err != nil {
				s.logf("WARN: Failed to sync %s: %v", relPath, err)
			}
		}
	}
	return nil
}

func (s *Syncer) syncPath(ctx context.Context, src, dst string, info fs.FileInfo) error {
	relPath, _ := filepath.Rel(s.srcDir, src)

	if info.IsDir() {
		s.logf("MKDIR %s", relPath)
		if !s.dryRun {
			return os.MkdirAll(dst, 0755)
		}
		return nil
	}

	s.logf("COPY %s", relPath)
	if s.dryRun {
		return nil
	}

	return s.copyFile(ctx, src, dst, info)
}

func (s *Syncer) copyFile(ctx context.Context, src, dst string, srcInfo fs.FileInfo) error {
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

func (s *Syncer) logf(format string, args ...any) {
	if s.verbose {
		fmt.Printf(format+"\n", args...)
	}
}

func needsUpdate(src, dst fs.FileInfo) bool {
	if dst == nil {
		return true
	}
	return src.Size() != dst.Size() || src.ModTime().After(dst.ModTime())
}
