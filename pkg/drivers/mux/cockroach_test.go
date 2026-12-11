package mux_test

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/k3s-io/kine/pkg/endpoint"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCockroach(t *testing.T) {
	template := os.Getenv("KINE_MUX_TEST_DSN")
	if template == "" {
		t.Skip("set KINE_MUX_TEST_DSN to a disposable CockroachDB template containing {database}")
	}
	template = strings.Replace(template, "{database}", fmt.Sprintf("t%d_{database}", time.Now().UnixNano()), 1)
	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
	defer cancel()
	connect := func(dsn string) (*clientv3.Client, func()) {
		run, stop := context.WithCancel(ctx)
		wg := new(sync.WaitGroup)
		ep, err := endpoint.Listen(run, endpoint.Config{Endpoint: dsn, Listener: "tcp://127.0.0.1:0", WaitGroup: wg, PollInterval: 20 * time.Millisecond, NotifyInterval: 100 * time.Millisecond, CompactTimeout: 5 * time.Second, CompactBatchSize: 1000, PollBatchSize: 100})
		if err != nil {
			stop()
			t.Fatal(err)
		}
		c, err := clientv3.New(clientv3.Config{Endpoints: ep.Endpoints, DialTimeout: 5 * time.Second})
		if err != nil {
			stop()
			t.Fatal(err)
		}
		close := sync.OnceFunc(func() { c.Close(); stop(); wg.Wait() })
		t.Cleanup(close)
		return c, close
	}
	c, close := connect("mux://" + template)
	pod := "/registry/pods/default/a"
	event := "/registry/events/default/a"
	cr := "/registry/example.org/widgets/default/a"
	otherCR := "/registry/other.org/widgets/default/a"
	put := func(key string) int64 {
		r, err := c.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(key), "=", 0)).Then(clientv3.OpPut(key, "payload")).Commit()
		if err != nil || !r.Succeeded {
			t.Fatalf("create %s: %v %v", key, r, err)
		}
		return r.Header.Revision
	}
	// Two replicas encounter the same uninitialized destination at once.
	other, closeOther := connect("mux://" + template)
	errs := make(chan error, 2)
	for _, client := range []*clientv3.Client{c, other} {
		go func() { _, err := client.Get(ctx, pod); errs <- err }()
	}
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("concurrent open: %v", err)
		}
	}
	closeOther()
	podRev := put(pod)
	eventRev := put(event)
	firstAccess := time.Now()
	if _, err := c.Get(ctx, cr); err != nil {
		t.Fatal(err)
	}
	firstDuration := time.Since(firstAccess)
	warmAccess := time.Now()
	if _, err := c.Get(ctx, cr); err != nil {
		t.Fatal(err)
	}
	t.Logf("first custom resource get %s, subsequent get %s", firstDuration, time.Since(warmAccess))
	put(cr)
	put(otherCR)
	for name, key := range map[string]string{"pods": pod, "events": event, "example_org_widgets": cr, "other_org_widgets": otherCR} {
		db, err := pgx.Connect(ctx, strings.Replace(template, "{database}", name, 1))
		if err != nil {
			t.Fatal(err)
		}
		var n int
		err = db.QueryRow(ctx, "SELECT count(*) FROM kine WHERE name IN ($1,$2,$3,$4) AND name <> $5", pod, event, cr, otherCR, key).Scan(&n)
		if err != nil || n != 0 {
			t.Fatalf("unexpected placement in %s: %d %v", name, n, err)
		}
		err = db.QueryRow(ctx, "SELECT count(*) FROM kine WHERE name=$1", key).Scan(&n)
		db.Close(ctx)
		if err != nil || n != 1 {
			t.Fatalf("missing %s: %d %v", key, n, err)
		}
	}
	for range 6 {
		eventRev = put(fmt.Sprintf("%s%d", event, eventRev))
	}
	if _, err := c.Compact(ctx, podRev); status.Code(err) != codes.Unimplemented {
		t.Fatalf("compact: %v", err)
	}
	if _, err := c.Get(ctx, "/registry/", clientv3.WithPrefix()); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("cross range: %v", err)
	}
	if _, err := c.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(pod), "=", podRev)).Then(clientv3.OpPut(event, "wrong")).Else(clientv3.OpGet(pod)).Commit(); status.Code(err) != codes.InvalidArgument {
		t.Fatalf("cross-database transaction: %v", err)
	}
	// Explicitly compact the events database through a dedicated child endpoint.
	direct, closeDirect := connect(strings.Replace(template, "{database}", "events", 1))
	if _, err := direct.Compact(ctx, eventRev-1); err != nil {
		t.Fatal(err)
	}
	if _, err := direct.Get(ctx, event, clientv3.WithRev(eventRev-2)); err == nil {
		t.Fatal("events history still readable after compaction")
	}
	closeDirect()
	if _, err := c.Get(ctx, pod, clientv3.WithRev(podRev)); err != nil {
		t.Fatalf("pod history after event compaction: %v", err)
	}
	close()
	c, _ = connect("mux://" + template)
	r, err := c.Get(ctx, "/registry/events/", clientv3.WithPrefix(), clientv3.WithLimit(1), clientv3.WithRev(eventRev))
	if err != nil || !r.More || len(r.Kvs) != 1 {
		t.Fatalf("page: %v %v", r, err)
	}
	wctx, stopWatch := context.WithCancel(ctx)
	defer stopWatch()
	wp := c.Watch(wctx, "/registry/pods/", clientv3.WithPrefix(), clientv3.WithRev(podRev))
	we := c.Watch(wctx, event, clientv3.WithRev(eventRev+1), clientv3.WithCreatedNotify())
	read := func(w clientv3.WatchChan) clientv3.WatchResponse {
		select {
		case res := <-w:
			if res.Err() != nil {
				t.Fatal(res.Err())
			}
			return res
		case <-ctx.Done():
			t.Fatal(ctx.Err())
			return clientv3.WatchResponse{}
		}
	}
	if res := read(wp); len(res.Events) != 1 || res.Events[0].Kv.ModRevision != podRev {
		t.Fatalf("pod replay: %v", res)
	}
	if !read(we).Created {
		t.Fatal("expected event watch creation")
	}
	if err := c.RequestProgress(wctx); err != nil {
		t.Fatal(err)
	}
	for w, rev := range map[clientv3.WatchChan]int64{wp: podRev, we: eventRev} {
		if res := read(w); !res.IsProgressNotify() || res.Header.Revision != rev {
			t.Fatalf("watch progress: got %v, want %d", res, rev)
		}
	}
	updated, err := c.Txn(ctx).If(clientv3.Compare(clientv3.ModRevision(pod), "=", podRev)).Then(clientv3.OpPut(pod, "updated")).Else(clientv3.OpGet(pod)).Commit()
	if err != nil || !updated.Succeeded {
		t.Fatalf("conditional update: %v %v", updated, err)
	}
	if res := read(wp); len(res.Events) != 1 || res.Events[0].Kv.ModRevision != updated.Header.Revision {
		t.Fatalf("update after progress: %v", res)
	}

}

// The supplied role owns the expanded default database and has no CREATEDB.
// The pods database must initially be absent.
func TestPrecreatedCockroach(t *testing.T) {
	template := os.Getenv("KINE_MUX_PRECREATED_DSN")
	if template == "" {
		t.Skip("set KINE_MUX_PRECREATED_DSN to exercise a restricted login")
	}
	ctx, stop := context.WithCancel(t.Context())
	wg := new(sync.WaitGroup)
	defer func() { stop(); wg.Wait() }()
	ep, err := endpoint.Listen(ctx, endpoint.Config{
		Endpoint: "mux://" + template, Listener: "tcp://127.0.0.1:0", WaitGroup: wg,
		PollInterval: 50 * time.Millisecond, NotifyInterval: time.Second, CompactBatchSize: 1000, PollBatchSize: 100,
	})
	if err != nil {
		t.Fatal(err)
	}
	c, err := clientv3.New(clientv3.Config{Endpoints: ep.Endpoints, DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	query, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if _, err := c.Get(query, "/registry/health"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := c.Get(query, "/registry/pods/a"); err == nil || !strings.Contains(err.Error(), "42501") {
			t.Fatalf("expected provisioning permission error, got %v", err)
		}
	}
}
