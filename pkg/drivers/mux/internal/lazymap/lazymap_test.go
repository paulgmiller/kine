package lazymap_test

import (
	"context"
	"slices"
	"sync"
	"testing"

	"github.com/k3s-io/kine/pkg/drivers/mux/internal/lazymap"
)

func TestLazyMapCachesZeroValue(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	var wg sync.WaitGroup
	defer func() { stop(); wg.Wait() }()

	started := make(chan struct{})
	release := make(chan struct{})
	var calls int
	m := lazymap.New(ctx, &wg, func(service context.Context, _ string) (int, error) {
		calls++
		if calls == 1 {
			close(started)
		}
		select {
		case <-release:
			return 0, nil
		case <-service.Done():
			return 0, service.Err()
		}
	})
	done := make(chan error, 1)
	go func() { _, err := m.GetOrCreate("new"); done <- err }()
	<-started
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	value, err := m.GetOrCreate("new")
	if err != nil || value != 0 || calls != 1 {
		t.Fatalf("got %d, %v after %d creations", value, err, calls)
	}
}

func TestValuesSnapshot(t *testing.T) {
	var wg sync.WaitGroup
	ctx, stop := context.WithCancel(t.Context())
	m := lazymap.New(ctx, &wg, func(_ context.Context, key string) (string, error) { return key, nil })
	defer func() { stop(); wg.Wait() }()
	if _, err := m.GetOrCreate("first"); err != nil {
		t.Fatal(err)
	}
	snapshot := m.Values()
	if _, err := m.GetOrCreate("second"); err != nil {
		t.Fatal(err)
	}
	if got := slices.Collect(snapshot); !slices.Equal(got, []string{"first"}) {
		t.Fatalf("snapshot = %v", got)
	}
}
