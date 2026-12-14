package mux_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/endpoint"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// BenchmarkMux measures an etcd conditional create followed by a point read.
// Supply a fresh disposable target for each invocation to measure cold opens.
func BenchmarkMux(b *testing.B) {
	dsn := os.Getenv("KINE_MUX_BENCH_DSN")
	if dsn == "" {
		b.Skip("set KINE_MUX_BENCH_DSN to a disposable PostgreSQL URL")
	}
	ctx, stop := context.WithTimeout(b.Context(), 2*time.Minute)
	var wg sync.WaitGroup
	defer func() { stop(); wg.Wait() }()
	ep, err := endpoint.Listen(ctx, endpoint.Config{
		Endpoint: "mux://" + dsn, Listener: "tcp://127.0.0.1:0", WaitGroup: &wg,
		PollInterval: 20 * time.Millisecond, NotifyInterval: time.Second, PollBatchSize: 100,
		CompactTimeout: 5 * time.Second, CompactBatchSize: 1000,
	})
	if err != nil {
		b.Fatal(err)
	}
	c, err := clientv3.New(clientv3.Config{Endpoints: ep.Endpoints, DialTimeout: 5 * time.Second})
	if err != nil {
		b.Fatal(err)
	}
	defer c.Close()
	if _, err := c.Get(ctx, "/registry/health"); err != nil {
		b.Fatal(err)
	}
	resources := []string{"pods", "events", "secrets", "leases"}
	start := time.Now()
	for _, resource := range resources {
		if _, err := c.Get(ctx, "/registry/"+resource+"/default/x"); err != nil {
			b.Fatal(err)
		}
	}
	cold := time.Since(start)
	prefix := time.Now().UnixNano()
	payload := strings.Repeat("x", 1024)
	var next atomic.Uint64
	b.ResetTimer()
	b.RunParallel(func(p *testing.PB) {
		for p.Next() {
			i := next.Add(1)
			key := fmt.Sprintf("/registry/%s/default/%d-%d", resources[i%uint64(len(resources))], prefix, i)
			res, err := c.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(key), "=", 0)).Then(clientv3.OpPut(key, payload)).Commit()
			if err != nil || !res.Succeeded {
				b.Errorf("create: %v %v", res, err)
				return
			}
			read, err := c.Get(ctx, key)
			if err != nil || len(read.Kvs) != 1 || read.Kvs[0].ModRevision != res.Header.Revision {
				b.Errorf("get %s: %v", key, err)
				return
			}
		}
	})
	b.StopTimer()
	b.ReportMetric(float64(cold.Microseconds())/1000/float64(len(resources)), "ms/first-get")
	b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "pairs/s")
}
