package main

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/fsnotify/fsnotify"
)

type Op int

const (
	OpCreate Op = iota
	OpWrite
	OpRemove
)

type Origin int

const (
	OriginA Origin = iota
	OriginB
)

type Event struct {
	Path    string
	Op      Op
	Origin  Origin // Which side this event came from
	RelPath string // Path relative to root directory
}

type Watcher struct {
	fsw     *fsnotify.Watcher
	rootDir string
	origin  Origin
	Events  chan Event
	Errors  chan error
}

func NewWatcher(rootDir string, origin Origin) (*Watcher, error) {
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}

	w := &Watcher{
		fsw:     fsw,
		rootDir: rootDir,
		origin:  origin,
		Events:  make(chan Event, 100),
		Errors:  make(chan error, 10),
	}

	if err := w.addRecursive(rootDir); err != nil {
		fsw.Close()
		return nil, err
	}

	return w, nil
}

func (w *Watcher) addRecursive(dir string) error {
	return filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return w.fsw.Add(path)
		}
		return nil
	})
}

func (w *Watcher) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case event, ok := <-w.fsw.Events:
			if !ok {
				return
			}
			w.handleEvent(event)
		case err, ok := <-w.fsw.Errors:
			if !ok {
				return
			}
			w.Errors <- err
		}
	}
}

func (w *Watcher) handleEvent(event fsnotify.Event) {
	// Skip chmod events
	if event.Has(fsnotify.Chmod) && !event.Has(fsnotify.Write) {
		return
	}

	var op Op
	switch {
	case event.Has(fsnotify.Create):
		op = OpCreate
		// If it's a new directory, add it to the watcher
		if info, err := os.Stat(event.Name); err == nil && info.IsDir() {
			w.addRecursive(event.Name)
		}
	case event.Has(fsnotify.Write):
		op = OpWrite
	case event.Has(fsnotify.Remove) || event.Has(fsnotify.Rename):
		op = OpRemove
	default:
		return
	}

	relPath, _ := filepath.Rel(w.rootDir, event.Name)
	w.Events <- Event{
		Path:    event.Name,
		Op:      op,
		Origin:  w.origin,
		RelPath: relPath,
	}
}

func (w *Watcher) Close() error {
	return w.fsw.Close()
}
