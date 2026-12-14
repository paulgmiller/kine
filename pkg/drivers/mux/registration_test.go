package mux

import (
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/drivers/mux/internal/lazymap"
	"github.com/k3s-io/kine/pkg/server"
	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/test/bufconn"
)

type idleChild struct {
	server.Backend
	rev int64
}

func (b idleChild) Watch(ctx context.Context, _ int64) server.WatchResult {
	batches := make(chan server.EventBatch, 1)
	batches <- server.EventBatch{CurrentRev: b.rev}
	context.AfterFunc(ctx, func() { close(batches) })
	return server.WatchResult{CurrentRevision: b.rev, Eventc: batches}
}

func registeredWatch(t *testing.T, bridge *server.KVServerBridge) pb.Watch_WatchClient {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	srv := grpc.NewServer()
	bridge.Register(srv)
	go srv.Serve(listener)
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///kine", grpc.WithTransportCredentials(insecure.NewCredentials()), grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	stream, err := pb.NewWatchClient(conn).Watch(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

func createWatch(t *testing.T, stream pb.Watch_WatchClient, key, end string) *pb.WatchResponse {
	t.Helper()
	req := &pb.WatchCreateRequest{Key: []byte(key), RangeEnd: []byte(end)}
	if err := stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: req}}); err != nil {
		t.Fatal(err)
	}
	r, err := stream.Recv()
	if err != nil || !r.Created {
		t.Fatalf("create %s: %v %v", key, r, err)
	}
	return r
}

func TestRegisteredOrdinaryWatch(t *testing.T) {
	stream := registeredWatch(t, server.New(idleChild{rev: 42}, "http", time.Hour, ""))
	if r := createWatch(t, stream, "key", ""); r.Canceled || r.Header.Revision != 42 {
		t.Fatal(r)
	}
}

func TestRegisteredMuxWatch(t *testing.T) {
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(func() { cancel(); wg.Wait() })
	b := &backend{nameLimit: 63, children: lazymap.New(ctx, &wg, func(_ context.Context, name string) (server.Backend, error) {
		return idleChild{rev: map[string]int64{"pods": 100, "events": 7}[name]}, nil
	})}
	stream := registeredWatch(t, server.New(b, "http", time.Hour, ""))
	pods := createWatch(t, stream, "/registry/pods/a", "")
	events := createWatch(t, stream, "/registry/events/b", "")
	if pods.WatchId == events.WatchId || pods.Header.Revision != 100 || events.Header.Revision != 7 {
		t.Fatalf("unexpected watches %v %v", pods, events)
	}
	if r := createWatch(t, stream, "/registry/pods/a", "/registry/secrets/b"); !r.Canceled {
		t.Fatal(r)
	}
	progress := func(want map[int64]int64) {
		t.Helper()
		if err := stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_ProgressRequest{ProgressRequest: &pb.WatchProgressRequest{}}}); err != nil {
			t.Fatal(err)
		}
		for len(want) > 0 {
			r, err := stream.Recv()
			if err != nil {
				t.Fatal(err)
			}
			if rev, ok := want[r.WatchId]; !ok || r.Header.Revision != rev || r.Created || r.Canceled || len(r.Events) != 0 {
				t.Fatalf("progress %v, want %v", r, want)
			}
			delete(want, r.WatchId)
		}
	}
	progress(map[int64]int64{pods.WatchId: 100, events.WatchId: 7})
	if err := stream.Send(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CancelRequest{CancelRequest: &pb.WatchCancelRequest{WatchId: pods.WatchId}}}); err != nil {
		t.Fatal(err)
	}
	if r, err := stream.Recv(); err != nil || !r.Canceled || r.WatchId != pods.WatchId {
		t.Fatalf("cancel: %v %v", r, err)
	}
	progress(map[int64]int64{events.WatchId: 7})
}
