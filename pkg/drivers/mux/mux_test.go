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
	"github.com/k3s-io/kine/pkg/drivers/mux/internal/lazymap"
	"github.com/k3s-io/kine/pkg/drivers/pgsql"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/prometheus/client_golang/prometheus"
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

func TestMuxEndpoints(t *testing.T) {
	for _, dsn := range []string{"postgres://user@host/cluster1", "postgresql://server/cluster_1?sslmode=require", "postgres://server/cluster-1?serial_normalization=sql_sequence"} {
		leader, _, err := New(t.Context(), new(sync.WaitGroup), &drivers.Config{DataSourceName: dsn})
		if err != nil || !leader {
			t.Errorf("New(%q): leader=%t, err=%v", dsn, leader, err)
		}
	}
	for _, dsn := range []string{
		"mysql://server/db", "sqlite:///tmp/db", "postgres:/db", "postgres://server", "postgres://server/",
		"postgres://server/{database}", "postgres://server/db_{database}", "postgres://server/db?dbname=other",
		"postgres://server/db?search_path=public", "postgres://server/db?options=-c%20search_path%3Dpublic",
		"postgres://server/db?database=other", "postgres://server/db/schema", "postgres://server/" + strings.Repeat("x", 64),
	} {
		if _, _, err := New(t.Context(), new(sync.WaitGroup), &drivers.Config{DataSourceName: dsn}); err == nil {
			t.Errorf("accepted %q", dsn)
		}
	}
}

func TestSchemaName(t *testing.T) {
	if got := schemaName("pods"); got != "kine_pods" {
		t.Fatal(got)
	}
	prefix := strings.Repeat("a", 60)
	a := schemaName(prefix + "widgets")
	if len(a) != 63 || !strings.HasPrefix(a, "kine_") || a != schemaName(prefix+"widgets") || a == schemaName(prefix+"things") {
		t.Fatalf("invalid shortened name %q", a)
	}
}

func TestPoolSearchPath(t *testing.T) {
	for _, cockroach := range []bool{false, true} {
		cfg := drivers.Config{Scheme: "postgres", DataSourceName: "user@host/cluster1?sslmode=disable&application_name=kine%20test"}
		if err := configurePool(&cfg, "kine_pods", cockroach); err != nil {
			t.Fatal(err)
		}
		config, err := pgsql.ParseConfig(cfg.DataSourceName, cfg.BackendTLSConfig)
		if err != nil {
			t.Fatal(err)
		}
		params := config.RuntimeParams
		if config.Database != "cluster1" || params["search_path"] != "kine_pods" || params["application_name"] != "kine test" || (params["serial_normalization"] == "sql_sequence") != cockroach {
			t.Fatalf("database %q parameters %v", config.Database, params)
		}
	}
	cfg := drivers.Config{Scheme: "postgres", DataSourceName: "host/cluster1?serial_normalization=rowid"}
	if err := configurePool(&cfg, "kine_pods", true); err == nil {
		t.Fatal("accepted non-sequential revisions")
	}
}

type testChild struct{ server.Backend }

func (*testChild) Start(context.Context) error           { return nil }
func (*testChild) DbSize(context.Context) (int64, error) { return 42, nil }

type compactChild struct {
	server.Backend
	revision            int64
	readErr, compactErr error
	targets             []int64
}

func (c *compactChild) CurrentRevision(context.Context) (int64, error) {
	return c.revision, c.readErr
}

func (c *compactChild) Compact(_ context.Context, rev int64) (int64, error) {
	c.targets = append(c.targets, rev)
	return c.revision, c.compactErr
}

func TestCompactOpenChildren(t *testing.T) {
	failed := errors.New("database unavailable")
	children := map[string]*compactChild{
		"pods":    {revision: 300},
		"events":  {revision: 80, compactErr: server.ErrCompacted},
		"secrets": {readErr: failed},
		"nodes":   {revision: 12, compactErr: failed},
	}
	var wg sync.WaitGroup
	ctx, stop := context.WithCancel(t.Context())
	defer func() { stop(); wg.Wait() }()
	b := &backend{children: lazymap.New(ctx, &wg, func(_ context.Context, name string) (server.Backend, error) {
		return children[name], nil
	})}
	for name := range children {
		if _, err := b.children.GetOrCreate(name); err != nil {
			t.Fatal(err)
		}
	}
	if rev, err := b.Compact(ctx, 999); rev != 0 || err != unscoped {
		t.Fatalf("Compact returned %d, %v", rev, err)
	}
	for name, c := range children {
		if c.readErr != nil {
			if len(c.targets) != 0 {
				t.Errorf("%s compacted after revision lookup failed", name)
			}
		} else if len(c.targets) != 1 || c.targets[0] != c.revision {
			t.Errorf("%s compacted at %v, want [%d]", name, c.targets, c.revision)
		}
	}
}

func TestMuxLeaderElect(t *testing.T) {
	var opens int
	open := func(context.Context, *sync.WaitGroup, *drivers.Config, string) (server.Backend, error) {
		opens++
		return new(testChild), nil
	}
	leader, db, err := newBackend(t.Context(), new(sync.WaitGroup), &drivers.Config{DataSourceName: "postgres://server/cluster1"}, open)
	if err != nil || !leader || opens != 0 {
		t.Fatalf("New: leaderElect=%t, opens=%d, err=%v", leader, opens, err)
	}
	if err := db.Start(t.Context()); err != nil {
		t.Fatal(err)
	}
	if opens != 1 {
		t.Fatalf("Start opened %d children, want one", opens)
	}
}

func TestStartFailsIfDefaultCannotOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		failed := errors.New("cannot open default")
		open := func(_ context.Context, _ *sync.WaitGroup, cfg *drivers.Config, name string) (server.Backend, error) {
			if name != "default" || cfg.DataSourceName != "server/cluster1" {
				t.Errorf("unexpected startup database %q", cfg.DataSourceName)
			}
			return nil, failed
		}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var wg sync.WaitGroup
		_, db, err := newBackend(ctx, &wg, &drivers.Config{DataSourceName: "postgres://server/cluster1"}, open)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.Start(ctx); !errors.Is(err, failed) {
			t.Fatalf("Start returned %v", err)
		}
		cancel() // endpoint.Listen cancels the backend context on startup errors.
		wg.Wait()
	})
}

func TestConcurrentChildOpen(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var opens atomic.Int32
		release := make(chan struct{})
		failed := errors.New("open failed")
		db := new(testChild)
		open := func(ctx context.Context, _ *sync.WaitGroup, cfg *drivers.Config, name string) (server.Backend, error) {
			cfg.MetricsRegisterer.MustRegister(prometheus.NewGauge(prometheus.GaugeOpts{Name: "test_pool"}))
			switch name {
			case "pods":
				if opens.Add(1) == 1 {
					<-release
					return nil, failed
				}
			case "events":
				<-ctx.Done()
				return nil, ctx.Err()
			}
			return db, nil
		}
		ctx, stop := context.WithCancel(t.Context())
		defer stop()
		wg := new(sync.WaitGroup)
		registry := prometheus.NewRegistry()
		_, driver, err := newBackend(ctx, wg, &drivers.Config{DataSourceName: "postgres://server/cluster1", MetricsRegisterer: registry}, open)
		if err != nil {
			t.Fatal(err)
		}
		b := driver.(*backend)
		if err := b.Start(ctx); err != nil {
			t.Fatal(err)
		}
		const readers = 16
		results := make(chan error, readers)
		get := func(ctx context.Context, name string) {
			_, err := b.resolveBackend(ctx, "/registry/"+name+"/a", "")
			results <- err
		}
		go get(ctx, "pods")
		synctest.Wait()
		if got, err := b.resolveBackend(ctx, server.HealthKey, ""); got != db || err != nil {
			t.Fatalf("ready child during open: %v, %v", got, err)
		}
		if size, err := b.DbSize(ctx); err != nil || size != 42 {
			t.Fatalf("size during open: %d, %v", size, err)
		}
		waiting, cancel := context.WithCancel(ctx)
		queued := make(chan error, 1)
		go func() { _, err := b.resolveBackend(waiting, "/registry/secrets/a", ""); queued <- err }()
		synctest.Wait()
		cancel()
		close(release)
		if err := <-results; !errors.Is(err, failed) {
			t.Fatalf("failed open: %v", err)
		}
		if err := <-queued; err != nil {
			t.Fatalf("open queued by canceled request: %v", err)
		}
		for range readers {
			go get(ctx, "pods")
		}
		for range readers {
			if err := <-results; err != nil {
				t.Fatal(err)
			}
		}
		families, err := registry.Gather()
		if err != nil || len(families) != 1 || len(families[0].Metric) != 3 {
			t.Fatalf("metrics after retry: %v, %v", families, err)
		}
		if opens.Load() != 2 {
			t.Fatalf("pods opened %d times, want two attempts", opens.Load())
		}
		// Cancel the requesting client after its open starts. The worker must
		// continue to own that open and exit on service shutdown.
		waiting, cancel = context.WithCancel(ctx)
		go get(waiting, "events")
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-results:
			t.Fatalf("open returned before service shutdown: %v", err)
		default:
		}
		go get(context.Background(), "nodes")
		synctest.Wait()
		stop()
		wg.Wait()
		for range 2 {
			if err := <-results; !errors.Is(err, context.Canceled) {
				t.Fatalf("waiter at shutdown: %v", err)
			}
		}

	})
}
