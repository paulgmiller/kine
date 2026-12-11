// Package mux routes Kubernetes storage prefixes to independent Kine databases.
package mux

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/k3s-io/kine/pkg/util"
	"github.com/prometheus/client_golang/prometheus"
	"golang.org/x/sync/singleflight"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const token = "{database}"

var unscoped = status.Error(codes.Unimplemented, "mux revisions are scoped to one database")
var crossRange = status.Error(codes.InvalidArgument, "range spans mux databases")

func init() { drivers.Register("mux", New) }

type backend struct {
	nameLimit      int
	cfg            drivers.Config
	wg             *sync.WaitGroup
	ctx            context.Context
	children       sync.Map // string database name -> started server.Backend
	opening        singleflight.Group
	defaultBackend server.Backend
	cancelDefault  context.CancelFunc
}

func New(ctx context.Context, wg *sync.WaitGroup, cfg *drivers.Config) (bool, server.Backend, error) {
	template := cfg.DataSourceName
	scheme, address := util.SchemeAndAddress(template)
	path, _, _ := strings.Cut(address, "?")
	if scheme == "" || scheme == "mux" || scheme == "split" || scheme == "http" || scheme == "https" {
		return false, nil, errors.New("mux requires a child database driver")
	}
	if _, ok := drivers.Get(scheme); !ok {
		return false, nil, drivers.ErrUnknownDriver
	}
	if scheme != "sqlite" && scheme != "litestream" {
		pos := strings.LastIndexByte(path, '/')
		if pos < 0 {
			return false, nil, errors.New("mux requires a database name")
		}
		path = path[pos+1:]
	}
	if strings.Count(template, token) != 1 || !strings.Contains(path, token) {
		return false, nil, errors.New("mux requires one {database} placeholder in the database name or file path")
	}
	limit := 63
	if scheme == "mysql" {
		limit = 64 - len(strings.Replace(path, token, "", 1))
	}
	if scheme == "postgres" || scheme == "postgresql" {
		var err error
		limit, err = postgresNameLimit(template)
		if err != nil {
			return false, nil, err
		}
	}
	if limit < 18 {
		return false, nil, errors.New("mux database template must leave 18 characters for the resource name")
	}
	b := &backend{nameLimit: limit, cfg: *cfg, wg: wg, ctx: ctx}
	db, leader, cancel, err := b.open("default", false)
	if err != nil {
		return false, nil, err
	}
	b.defaultBackend, b.cancelDefault = db, cancel
	return leader, b, nil
}

func (b *backend) Start(ctx context.Context) error {
	if err := b.defaultBackend.Start(ctx); err != nil {
		b.cancelDefault()
		return err
	}
	b.children.Store("default", b.defaultBackend)
	return nil
}

func (b *backend) open(name string, start bool) (server.Backend, bool, context.CancelFunc, error) {
	cfg := b.cfg
	cfg.Endpoint = strings.Replace(cfg.DataSourceName, token, name, 1)
	// Publish pool metrics only after successful initialization so a failed
	// attempt can be retried without registering the same collector twice.
	var registry *prometheus.Registry
	if cfg.MetricsRegisterer != nil {
		registry = prometheus.NewRegistry()
		cfg.MetricsRegisterer = registry
	}
	ctx, cancel := context.WithCancel(b.ctx)
	scheme, _ := util.SchemeAndAddress(cfg.Endpoint)
	if scheme == "postgres" || scheme == "postgresql" {
		if err := ensurePostgres(ctx, cfg); err != nil {
			cancel()
			return nil, false, nil, fmt.Errorf("open mux database %s: %w", name, err)
		}
	}
	leader, db, err := drivers.New(ctx, b.wg, &cfg)
	if err == nil && db == nil {
		err = errors.New("driver did not return a backend")
	}
	if err == nil && start {
		err = db.Start(ctx)
	}
	if err == nil && registry != nil {
		err = prometheus.WrapRegistererWith(prometheus.Labels{"mux_database": name}, b.cfg.MetricsRegisterer).Register(registry)
	}
	if err != nil {
		cancel()
		return nil, false, nil, fmt.Errorf("open mux database %s: %w", name, err)
	}
	return db, leader, cancel, nil
}

func (b *backend) database(ctx context.Context, name string) (server.Backend, error) {
	if db, ok := b.children.Load(name); ok {
		return db.(server.Backend), nil
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Register the work before the request can return on cancellation. Shutdown
	// waits for the open even if every caller stops waiting for its result.
	result := make(chan singleflight.Result, 1)
	b.wg.Go(func() {
		db, err, _ := b.opening.Do(name, func() (any, error) {
			// A previous open may have finished since the caller's cache miss.
			if cached, ok := b.children.Load(name); ok {
				return cached, nil
			}
			db, _, _, err := b.open(name, true)
			if err != nil {
				return nil, err
			}
			b.children.Store(name, db)
			return db, nil
		})
		result <- singleflight.Result{Val: db, Err: err}
	})
	select {
	case r := <-result:
		if r.Err != nil {
			return nil, r.Err
		}
		return r.Val.(server.Backend), nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (b *backend) ResolveBackend(ctx context.Context, key, end string) (server.Backend, error) {
	name, err := route(key, end)
	if err != nil {
		return nil, err
	}
	return b.database(ctx, shorten(name, b.nameLimit))
}

func (b *backend) Compact(context.Context, int64) (int64, error)  { return 0, unscoped }
func (b *backend) CurrentRevision(context.Context) (int64, error) { return 0, unscoped }
func (b *backend) Watch(context.Context, int64) server.WatchResult {
	events := make(chan server.EventBatch)
	close(events)
	return server.WatchResult{Eventc: events, Errorc: failure(unscoped)}
}
func failure(err error) <-chan error {
	ch := make(chan error, 1)
	ch <- err
	close(ch)
	return ch
}

func (b *backend) DbSize(ctx context.Context) (int64, error) {
	var total int64
	var err error
	b.children.Range(func(_, entry any) bool {
		var size int64
		size, err = entry.(server.Backend).DbSize(ctx)
		total += size
		return err == nil
	})
	if err != nil {
		return 0, err
	}
	return total, nil
}

func (b *backend) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	db, err := b.ResolveBackend(ctx, key, "")
	if err != nil {
		return 0, nil, err
	}
	return db.Get(ctx, key, revision, keysOnly)
}

func (b *backend) Create(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	db, err := b.ResolveBackend(ctx, key, "")
	if err != nil {
		return 0, err
	}
	return db.Create(ctx, key, value, lease)
}

func (b *backend) Update(ctx context.Context, key string, value []byte, revision int64, lease int64) (int64, *server.KeyValue, bool, error) {
	db, err := b.ResolveBackend(ctx, key, "")
	if err != nil {
		return 0, nil, false, err
	}
	return db.Update(ctx, key, value, revision, lease)
}

func (b *backend) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	db, err := b.ResolveBackend(ctx, key, "")
	if err != nil {
		return 0, nil, false, err
	}
	return db.Delete(ctx, key, revision)
}

func (b *backend) Count(ctx context.Context, key string, end string, revision int64) (int64, int64, error) {
	db, err := b.ResolveBackend(ctx, key, end)
	if err != nil {
		return 0, 0, err
	}
	return db.Count(ctx, key, end, revision)
}

func (b *backend) List(ctx context.Context, key string, end string, limit int64, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	db, err := b.ResolveBackend(ctx, key, end)
	if err != nil {
		return 0, nil, err
	}
	return db.List(ctx, key, end, limit, revision, keysOnly)
}

func (b *backend) ListStream(ctx context.Context, key string, end string, limit int64, revision int64, keysOnly bool) server.ListResult {
	db, err := b.ResolveBackend(ctx, key, end)
	if err != nil {
		kvs := make(chan *server.KeyValue)
		close(kvs)
		return server.ListResult{KVc: kvs, Errorc: failure(err)}
	}
	return db.ListStream(ctx, key, end, limit, revision, keysOnly)
}
