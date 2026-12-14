package mux

import (
	"context"
	"testing"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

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
