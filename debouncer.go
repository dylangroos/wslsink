package main

import (
	"context"
	"sync"
	"time"
)

type Debouncer struct {
	interval time.Duration
	pending  map[string]Event
	mu       sync.Mutex
	input    chan Event
	Output   chan []Event
}

func NewDebouncer(interval time.Duration) *Debouncer {
	return &Debouncer{
		interval: interval,
		pending:  make(map[string]Event),
		input:    make(chan Event, 100),
		Output:   make(chan []Event, 10),
	}
}

func (d *Debouncer) Input() chan<- Event {
	return d.input
}

func (d *Debouncer) Run(ctx context.Context) {
	timer := time.NewTimer(d.interval)
	timer.Stop()

	for {
		select {
		case <-ctx.Done():
			d.flush()
			return
		case event, ok := <-d.input:
			if !ok {
				d.flush()
				return
			}
			d.mu.Lock()
			// For removes, always overwrite. For creates/writes, keep remove if pending
			existing, exists := d.pending[event.Path]
			if !exists || event.Op == OpRemove || existing.Op != OpRemove {
				d.pending[event.Path] = event
			}
			d.mu.Unlock()
			timer.Reset(d.interval)
		case <-timer.C:
			d.flush()
		}
	}
}

func (d *Debouncer) flush() {
	d.mu.Lock()
	defer d.mu.Unlock()

	if len(d.pending) == 0 {
		return
	}

	events := make([]Event, 0, len(d.pending))
	for _, e := range d.pending {
		events = append(events, e)
	}
	d.pending = make(map[string]Event)

	select {
	case d.Output <- events:
	default:
		// Output channel full, drop oldest batch
		select {
		case <-d.Output:
		default:
		}
		d.Output <- events
	}
}
