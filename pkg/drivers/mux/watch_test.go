package mux

import (
	"context"
	"testing"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
)

func TestWatchCompactMarker(t *testing.T) {
	key, end := watchRangeKeys(&etcdserverpb.WatchCreateRequest{Key: []byte("compact_rev_key")})
	if key != "compact_rev_key_apiserver" || end != "" {
		t.Fatalf("storage range %q to %q", key, end)
	}
	batch := server.EventBatch{Events: []*server.Event{{
		KV:     &server.KeyValue{Key: key, Value: server.EncodeVersion(3, []byte("42")), ModRevision: 9},
		PrevKV: &server.KeyValue{Key: key, Value: []byte("2"), ModRevision: 8},
	}}}
	events := toEvents(key, end, 9, batch)
	if len(events) != 1 || events[0].Type != mvccpb.PUT {
		t.Fatalf("expected one marker update, got %v", events)
	}
	kv, prev := events[0].Kv, events[0].PrevKv
	if string(kv.Key) != "compact_rev_key" || kv.Version != 3 || string(kv.Value) != "42" ||
		prev == nil || string(prev.Key) != "compact_rev_key" || prev.Version != 2 || string(prev.Value) != "0" {
		t.Fatalf("unexpected marker update %v", events[0])
	}
}

func TestWatchEventFiltering(t *testing.T) {
	key, end := watchRangeKeys(&etcdserverpb.WatchCreateRequest{Key: []byte{0}, RangeEnd: []byte{0}})
	if key != "" || end != "" {
		t.Fatalf("all-keys range %q to %q", key, end)
	}
	prev := &server.KeyValue{Key: "a", Value: []byte("old"), Lease: 7, CreateRevision: 1, ModRevision: 2}
	batch := server.EventBatch{Events: []*server.Event{
		{KV: prev},
		{KV: &server.KeyValue{Key: "b", ModRevision: 3}},
		{Delete: true, KV: &server.KeyValue{Key: "a", ModRevision: 4}, PrevKV: prev},
	}}
	events := toEvents("a", "b", 3, batch)
	if len(events) != 1 || events[0].Type != mvccpb.DELETE || events[0].Kv.ModRevision != 4 {
		t.Fatalf("expected one deletion, got %v", events)
	}
	if kv := events[0].PrevKv; kv == nil || string(kv.Value) != "old" || kv.Lease != 7 || kv.CreateRevision != 1 || kv.ModRevision != 2 {
		t.Fatalf("unexpected previous value %v", kv)
	}
}

type recordingWatchStream struct {
	etcdserverpb.Watch_WatchServer
	sent []*etcdserverpb.WatchResponse
}

func (s *recordingWatchStream) Send(r *etcdserverpb.WatchResponse) error {
	s.sent = append(s.sent, r)
	return nil
}

type replayBackend struct {
	server.Backend
	result server.WatchResult
}

func (b replayBackend) resolve(context.Context, string, string) (server.Backend, error) {
	return b, nil
}
func (b replayBackend) Watch(context.Context, int64) server.WatchResult {
	return b.result
}

func TestRangeWatchProgressDuringReplay(t *testing.T) {
	stream := new(recordingWatchStream)
	s := rangeStream{Watch_WatchServer: stream, watches: make(map[int64]*rangeWatch)}
	backend := replayBackend{result: server.WatchResult{CurrentRevision: 20, Eventc: make(chan server.EventBatch)}}
	w, wr, err := openRange(t.Context(), backend.resolve, &etcdserverpb.WatchCreateRequest{Key: []byte("pod")})
	if err != nil {
		t.Fatal(err)
	}
	defer w.cancel()
	if err := s.create(rangeRequest{watch: w, result: wr}, make(chan rangeBatch)); err != nil {
		t.Fatal(err)
	}
	id := stream.sent[0].WatchId

	// The resource is at 20, but the client still needs the historical events.
	if err := s.progress(false, 0); err != nil {
		t.Fatal(err)
	}
	if len(stream.sent) != 1 {
		t.Fatal("reported progress before replay")
	}
	events := []*server.Event{{Create: true, KV: &server.KeyValue{Key: "pod", ModRevision: 10}}}
	if err := s.deliver(rangeBatch{id: id, batch: server.EventBatch{CurrentRev: 10, Events: events}}); err != nil {
		t.Fatal(err)
	}
	if len(stream.sent) != 3 || len(stream.sent[1].Events) != 1 || stream.sent[2].Header.Revision != 10 || len(stream.sent[2].Events) != 0 {
		t.Fatalf("expected replay followed by progress at 10, got %v", stream.sent)
	}

	// A later batch only contains keys outside this watch.
	if err := s.deliver(rangeBatch{id: id, batch: server.EventBatch{CurrentRev: 15}}); err != nil {
		t.Fatal(err)
	}
	if err := s.progress(true, 0); err != nil {
		t.Fatal(err)
	}
	if len(stream.sent) != 3 {
		t.Fatal("sent unsolicited progress")
	}
	if err := s.progress(false, 0); err != nil {
		t.Fatal(err)
	}
	if len(stream.sent) != 4 || stream.sent[3].WatchId != id || stream.sent[3].Header.Revision != 15 {
		t.Fatalf("expected directed progress at 15, got %v", stream.sent)
	}
	w.periodic = true
	if err := s.progress(true, 0); err != nil {
		t.Fatal(err)
	}
	if len(stream.sent) != 5 || stream.sent[4].Header.Revision != 15 || stream.sent[4].WatchId != id {
		t.Fatalf("periodic progress: %v", stream.sent)
	}
}

func TestRangeWatchCompactedOnCreate(t *testing.T) {
	stream := new(recordingWatchStream)
	s := rangeStream{Watch_WatchServer: stream, watches: make(map[int64]*rangeWatch)}
	backend := replayBackend{result: server.WatchResult{CurrentRevision: 20, CompactRevision: 10}}
	w, wr, err := openRange(t.Context(), backend.resolve, &etcdserverpb.WatchCreateRequest{Key: []byte("pod"), StartRevision: 5})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.create(rangeRequest{watch: w, result: wr}, nil); err != nil {
		t.Fatal(err)
	}
	if len(stream.sent) != 2 || !stream.sent[0].Created {
		t.Fatalf("expected create followed by cancellation, got %v", stream.sent)
	}
	canceled := stream.sent[1]
	if !canceled.Canceled || canceled.WatchId != stream.sent[0].WatchId || canceled.Header.Revision != 20 || canceled.CompactRevision != 10 {
		t.Fatalf("unexpected compaction response: %v", canceled)
	}
	if len(s.watches) != 0 || w.ctx.Err() == nil {
		t.Fatal("compacted watch is still active")
	}
}

func TestCancelDuringReplay(t *testing.T) {
	stream := new(recordingWatchStream)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	s := rangeStream{Watch_WatchServer: stream, watches: map[int64]*rangeWatch{
		1: {ctx: ctx, cancel: cancel, key: "pod", progressPending: true},
		2: {key: "secret", consumedRev: 20},
	}}
	if err := s.closeWatch(1, 0, 0, nil); err != nil {
		t.Fatal(err)
	}
	if ctx.Err() == nil {
		t.Fatal("backend watch still active")
	}
	// The pod batch was already in flight when the client canceled.
	if err := s.deliver(rangeBatch{id: 1, batch: server.EventBatch{CurrentRev: 800}}); err != nil {
		t.Fatal(err)
	}
	if err := s.progress(false, 0); err != nil {
		t.Fatal(err)
	}
	if len(stream.sent) != 2 || !stream.sent[0].Canceled || stream.sent[0].WatchId != 1 ||
		stream.sent[1].WatchId != 2 || stream.sent[1].Header.Revision != 20 {
		t.Fatalf("expected pod cancellation and only secret progress, got %v", stream.sent)
	}
}
