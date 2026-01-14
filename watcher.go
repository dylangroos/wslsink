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

type Event struct {
	Path string
	Op   Op
}

type Watcher struct {
	fsw     *fsnotify.Watcher
	rootDir string
	Events  chan Event
	Errors  chan error
}

func NewWatcher(rootDir string) (*Watcher, error) {
	fsw, err := fsnotify.NewWatcher()
	if err != nil {
		return nil, err
	}

	w := &Watcher{
		fsw:     fsw,
		rootDir: rootDir,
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

	w.Events <- Event{Path: event.Name, Op: op}
}

func (w *Watcher) Close() error {
	return w.fsw.Close()
}
