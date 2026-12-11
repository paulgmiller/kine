// Package mux routes Kubernetes storage prefixes to independent Kine databases.
package mux

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/mux/internal/lazymap"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/k3s-io/kine/pkg/util"
	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const token = "{database}"

var unscoped = status.Error(codes.Unimplemented, "mux revisions are scoped to one database")
var crossRange = status.Error(codes.InvalidArgument, "range spans mux databases")

func init() { drivers.Register("mux", New) }

type backend struct {
	nameLimit int
	children  *lazymap.Map[server.Backend]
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
	childConfig := *cfg
	if cfg.MetricsRegisterer != nil {
		pools := prometheus.NewRegistry()
		if err := cfg.MetricsRegisterer.Register(pools); err != nil {
			return false, nil, err
		}
		childConfig.MetricsRegisterer = pools
	}
	b := &backend{nameLimit: limit}
	b.children = lazymap.New(ctx, wg, func(ctx context.Context, name string) (server.Backend, error) {
		return openDatabase(ctx, wg, childConfig, name)
	})
	// Multiple K3s servers can share a mux deployment. Keep component leader
	// election enabled regardless of the child driver's single-server default.
	return true /*electleader*/, b, nil
}

func (b *backend) Start(_ context.Context) error {
	_, err := b.children.GetOrCreate("default")
	return err
}

func openDatabase(parent context.Context, wg *sync.WaitGroup, cfg drivers.Config, name string) (_ server.Backend, err error) {
	cfg.Endpoint = strings.Replace(cfg.DataSourceName, token, name, 1)
	// Publish pool metrics only after successful initialization so a failed
	// attempt can be retried without registering the same collector twice.
	pools := cfg.MetricsRegisterer
	var registry *prometheus.Registry
	if pools != nil {
		registry = prometheus.NewRegistry()
		cfg.MetricsRegisterer = prometheus.WrapRegistererWith(prometheus.Labels{"mux_database": name}, registry)
	}
	ctx, cancel := context.WithCancel(parent)
	// Successful children live until mux shutdown. Release failed attempts immediately.
	defer func() {
		if err != nil {
			cancel()
		}
	}()
	scheme, _ := util.SchemeAndAddress(cfg.Endpoint)
	if scheme == "postgres" || scheme == "postgresql" {
		if err := ensurePostgres(ctx, cfg); err != nil {
			return nil, fmt.Errorf("open mux database %s: %w", name, err)
		}
	}
	_, db, err := drivers.New(ctx, wg, &cfg)
	if err == nil && db == nil {
		err = errors.New("driver did not return a backend")
	}
	if err == nil {
		err = db.Start(ctx)
	}
	if err == nil && registry != nil {
		err = pools.Register(registry)
	}
	if err != nil {
		return nil, fmt.Errorf("open mux database %s: %w", name, err)
	}
	return db, nil
}

func (b *backend) ResolveBackend(_ context.Context, key, end string) (server.Backend, error) {
	name, err := route(key, end)
	if err != nil {
		return nil, err
	}
	return b.children.GetOrCreate(shorten(name, b.nameLimit))
}

func (b *backend) Compact(context.Context, int64) (int64, error)  { return 0, unscoped }
func (b *backend) CurrentRevision(context.Context) (int64, error) { return 0, unscoped }

// The etcd watch bridge resolves the request range and watches that child directly.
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
	for db := range b.children.Values() {
		size, err := db.DbSize(ctx)
		if err != nil {
			return 0, err
		}
		total += size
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
