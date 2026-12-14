// Package mux routes Kubernetes storage prefixes to independent Kine backends.
package mux

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/drivers/mux/internal/lazymap"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/k3s-io/kine/pkg/util"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/sirupsen/logrus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var unscoped = status.Error(codes.Unimplemented, "mux revisions are scoped to one resource")
var crossRange = status.Error(codes.InvalidArgument, "range spans mux resources")

func init() { drivers.Register("mux", New) }

type backend struct {
	children *lazymap.Map[server.Backend]
}

func New(ctx context.Context, wg *sync.WaitGroup, cfg *drivers.Config) (bool, server.Backend, error) {
	if err := validatePostgres(cfg.DataSourceName); err != nil {
		return false, nil, err
	}
	return newBackend(ctx, wg, cfg, openPostgres)
}

type childOpener func(context.Context, *sync.WaitGroup, *drivers.Config, string) (server.Backend, error)

func newBackend(ctx context.Context, wg *sync.WaitGroup, cfg *drivers.Config, open childOpener) (bool, server.Backend, error) {
	childConfig := *cfg
	childConfig.Scheme, childConfig.DataSourceName = util.SchemeAndAddress(cfg.DataSourceName)
	if cfg.MetricsRegisterer != nil {
		pools := prometheus.NewRegistry()
		if err := cfg.MetricsRegisterer.Register(pools); err != nil {
			return false, nil, err
		}
		childConfig.MetricsRegisterer = pools
	}
	b := &backend{}
	b.children = lazymap.New(ctx, wg, func(ctx context.Context, name string) (server.Backend, error) {
		return openChild(ctx, wg, childConfig, name, open)
	})
	// Multiple K3s servers can share this data and require leader election.
	return true, b, nil
}

func (b *backend) Start(_ context.Context) error {
	_, err := b.children.GetOrCreate("default")
	return err
}

func openChild(parent context.Context, wg *sync.WaitGroup, cfg drivers.Config, name string, open childOpener) (_ server.Backend, err error) {
	// Publish pool metrics only after successful initialization so a failed
	// attempt can be retried without registering the same collector twice.
	pools := cfg.MetricsRegisterer
	var registry *prometheus.Registry
	if pools != nil {
		registry = prometheus.NewRegistry()
		cfg.MetricsRegisterer = prometheus.WrapRegistererWith(prometheus.Labels{"mux_resource": name}, registry)
	}
	ctx, cancel := context.WithCancel(parent)
	// Successful children live until mux shutdown. Release failed attempts immediately.
	defer func() {
		if err != nil {
			cancel()
		}
	}()
	db, err := open(ctx, wg, &cfg, name)
	if err == nil {
		err = db.Start(ctx)
	}
	if err == nil && registry != nil {
		err = pools.Register(registry)
	}
	if err != nil {
		return nil, fmt.Errorf("open mux resource %s: %w", name, err)
	}
	return db, nil
}

func (b *backend) resolveBackend(_ context.Context, key, end string) (server.Backend, error) {
	name, err := route(key, end)
	if err != nil {
		return nil, err
	}
	return b.children.GetOrCreate(name)
}

// Compact uses the request as a maintenance tick. Its revision has no meaning across children.
func (b *backend) Compact(ctx context.Context, _ int64) (int64, error) {
	for db := range b.children.Values() {
		if ctx.Err() != nil {
			break
		}
		revision, err := db.CurrentRevision(ctx)
		if err != nil {
			logrus.WithError(err).Warn("Could not read mux child revision for compaction")
			continue
		}
		if _, err := db.Compact(ctx, revision); err != nil && !errors.Is(err, server.ErrCompacted) {
			logrus.WithError(err).Warnf("Could not compact mux child at revision %d", revision)
		}
	}
	return 0, unscoped
}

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
	db, err := b.resolveBackend(ctx, key, "")
	if err != nil {
		return 0, nil, err
	}
	return db.Get(ctx, key, revision, keysOnly)
}

func (b *backend) Create(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	db, err := b.resolveBackend(ctx, key, "")
	if err != nil {
		return 0, err
	}
	return db.Create(ctx, key, value, lease)
}

func (b *backend) Update(ctx context.Context, key string, value []byte, revision int64, lease int64) (int64, *server.KeyValue, bool, error) {
	db, err := b.resolveBackend(ctx, key, "")
	if err != nil {
		return 0, nil, false, err
	}
	return db.Update(ctx, key, value, revision, lease)
}

func (b *backend) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	db, err := b.resolveBackend(ctx, key, "")
	if err != nil {
		return 0, nil, false, err
	}
	return db.Delete(ctx, key, revision)
}

func (b *backend) Count(ctx context.Context, key string, end string, revision int64) (int64, int64, error) {
	db, err := b.resolveBackend(ctx, key, end)
	if err != nil {
		return 0, 0, err
	}
	return db.Count(ctx, key, end, revision)
}

func (b *backend) List(ctx context.Context, key string, end string, limit int64, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	db, err := b.resolveBackend(ctx, key, end)
	if err != nil {
		return 0, nil, err
	}
	return db.List(ctx, key, end, limit, revision, keysOnly)
}

func (b *backend) ListStream(ctx context.Context, key string, end string, limit int64, revision int64, keysOnly bool) server.ListResult {
	db, err := b.resolveBackend(ctx, key, end)
	if err != nil {
		kvs := make(chan *server.KeyValue)
		close(kvs)
		return server.ListResult{KVc: kvs, Errorc: failure(err)}
	}
	return db.ListStream(ctx, key, end, limit, revision, keysOnly)
}
