package mux

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/server"
)

func TestRoute(t *testing.T) {
	for _, tc := range []struct{ key, end, want string }{
		{"/registry/pods", "", "pods"},
		{"/registry/pods/", "/registry/pods0", "pods"},
		{"/registry/pods/ns/a\x00", "/registry/pods0", "pods"},
		{"/registry/services/specs/ns/a", "", "services_specs"},
		{"/registry/services/endpoints/ns/a", "", "services_endpoints"},
		{"/registry/minions/a", "", "minions"},
		{"/registry/apiextensions.k8s.io/customresourcedefinitions/a", "", "apiextensions_k8s_io_customresourcedefinitions"},
		{"/registry/example.org/pods/foo", "", "example_org_pods"},
		{"/registry/podsa/ns/foo", "", "podsa"},
		{"/registry/example.org/widgets/ns/a\x00", "/registry/example.org/widgets0", "example_org_widgets"},
		{"/registry/example.org/", "/registry/example.org0", ""},
		{"/registry/other.org/widgets", "", "other_org_widgets"},
		{"/registry/health", "", "default"},
		{"compact_rev_key", "", "default"},
		{"/registry/services/", "/registry/services0", ""},
		{"", "", ""}, {"/registry/", "\x00", ""},
		{"/registry/pods/a", "/registry/secrets/a", ""},
		{"/registry/example", "/registry/jobs0", ""},
	} {
		name, err := route(tc.key, tc.end)
		if name != tc.want || (err != nil) != (tc.want == "") {
			t.Errorf("route(%q,%q) = %q,%v; want %q", tc.key, tc.end, name, err, tc.want)
		}
	}
}

func TestShorten(t *testing.T) {
	prefix := strings.Repeat("a", 60)
	a := shorten(prefix+"widgets", 30)
	if len(a) != 30 || a != shorten(prefix+"widgets", 30) || a == shorten(prefix+"things", 30) {
		t.Fatalf("invalid shortened name %q", a)
	}
}

type testChild struct{ server.Backend }

func (*testChild) Start(context.Context) error           { return nil }
func (*testChild) DbSize(context.Context) (int64, error) { return 42, nil }

func TestConcurrentChildOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var opens atomic.Int32
		release := make(chan struct{})
		failed := errors.New("open failed")
		db := new(testChild)
		drivers.Register("mux-concurrency-test", func(context.Context, *sync.WaitGroup, *drivers.Config) (bool, server.Backend, error) {
			if opens.Add(1) == 1 {
				<-release
				return false, nil, failed
			}
			return false, db, nil
		})
		ctx := t.Context()
		b := &backend{ctx: ctx, wg: new(sync.WaitGroup), cfg: drivers.Config{DataSourceName: "mux-concurrency-test://{database}"}}
		const readers = 16
		results := make(chan error, readers)
		for range readers {
			go func() { _, err := b.database(ctx, "pods"); results <- err }()
		}
		synctest.Wait()
		if opens.Load() != 1 {
			t.Fatalf("started %d opens", opens.Load())
		}
		if size, err := b.DbSize(ctx); err != nil || size != 0 {
			t.Fatalf("size during open: %d, %v", size, err)
		}
		canceled, cancel := context.WithCancel(ctx)
		cancel()
		if _, err := b.database(canceled, "pods"); !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled wait: %v", err)
		}
		close(release)
		for range readers {
			if err := <-results; !errors.Is(err, failed) {
				t.Fatalf("failed open: %v", err)
			}
		}
		for range readers {
			go func() {
				got, err := b.database(ctx, "pods")
				if err == nil && got != db {
					err = errors.New("unexpected backend")
				}
				results <- err
			}()
		}
		for range readers {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		if opens.Load() != 2 {
			t.Fatalf("started %d opens after retry", opens.Load())
		}
		if size, err := b.DbSize(ctx); err != nil || size != 42 {
			t.Fatalf("size after open: %d, %v", size, err)
		}
	})
}
