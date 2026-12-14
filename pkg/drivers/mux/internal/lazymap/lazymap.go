// Package lazymap caches values created on first use.
package lazymap

import (
	"context"
	"iter"
	"maps"
	"slices"
	"sync"
)

// Map retains successful creations by key. Only its worker creates new
// values after startup; callers can read existing values during creation.
type Map[T any] struct {
	mu       sync.RWMutex
	ready    map[string]T
	create   func(context.Context, string) (T, error)
	requests chan createRequest[T]
	stopped  chan struct{}
}

type createRequest[T any] struct {
	key   string
	reply chan createResult[T]
}

type createResult[T any] struct {
	value T
	err   error
}

// New starts a worker tracked by wg. Cancel ctx to stop it before waiting on wg.
func New[T any](ctx context.Context, wg *sync.WaitGroup, create func(context.Context, string) (T, error)) *Map[T] {
	m := &Map[T]{
		ready:    make(map[string]T),
		create:   create,
		requests: make(chan createRequest[T]),
		stopped:  make(chan struct{}),
	}
	wg.Go(func() { m.run(ctx) })
	return m
}

// run handles creation requests until the service context is canceled.
func (m *Map[T]) run(ctx context.Context) {
	defer close(m.stopped)
	for {
		select {
		case <-ctx.Done():
			return
		case req := <-m.requests:
			req.reply <- m.loadOrCreate(ctx, req.key)
		}
	}
}

func (m *Map[T]) lookup(key string) (T, bool) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	v, ok := m.ready[key]
	return v, ok
}

// Only the creator calls loadOrCreate. Recheck the map because another request
// may have populated this key while the current request waited.
func (m *Map[T]) loadOrCreate(ctx context.Context, key string) createResult[T] {
	if err := ctx.Err(); err != nil {
		return createResult[T]{err: err}
	}
	if value, ok := m.lookup(key); ok {
		return createResult[T]{value: value}
	}
	v, err := m.create(ctx, key)
	if err == nil {
		m.mu.Lock()
		m.ready[key] = v
		m.mu.Unlock()
	}
	return createResult[T]{v, err}
}

// GetOrCreate waits for the value to be created under the map's service context.
func (m *Map[T]) GetOrCreate(key string) (T, error) {
	if v, ok := m.lookup(key); ok {
		return v, nil
	}
	req := createRequest[T]{key: key, reply: make(chan createResult[T])}
	select {
	case m.requests <- req:
		result := <-req.reply
		return result.value, result.err
	case <-m.stopped:
		var zero T
		return zero, context.Canceled
	}
}

// Values returns an iterator over a snapshot of successfully created values.
func (m *Map[T]) Values() iter.Seq[T] {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Values(slices.Collect(maps.Values(m.ready)))
}
