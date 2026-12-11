package server

import (
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
)

type recordingWatchStream struct {
	etcdserverpb.Watch_WatchServer
	sent []*etcdserverpb.WatchResponse
}

func (s *recordingWatchStream) Send(r *etcdserverpb.WatchResponse) error {
	s.sent = append(s.sent, r)
	return nil
}

type testRangeWatcher struct{ rangeWatcher }

func TestRangeWatchProgressDuringReplay(t *testing.T) {
	stream := new(recordingWatchStream)
	s := &server{ws: stream, maxRev: make(map[int64]*revAt)}
	w := &watcher{server: s, keyed: testRangeWatcher{}}
	const id = 7
	if err := s.Send(id, 20, 0, nil, true, false, ""); err != nil {
		t.Fatal(err)
	}

	// The database is at 20, but the client still needs the historical events.
	w.rangeProgress(false)
	if len(stream.sent) != 1 {
		t.Fatal("reported progress before replay")
	}
	events := []*mvccpb.Event{{Kv: &mvccpb.KeyValue{ModRevision: 10}}}
	if err := w.sendBatch(id, 10, events, false); err != nil {
		t.Fatal(err)
	}
	if len(stream.sent) != 3 || len(stream.sent[1].Events) != 1 || stream.sent[2].Header.Revision != 10 || len(stream.sent[2].Events) != 0 {
		t.Fatalf("expected replay followed by progress at 10, got %v", stream.sent)
	}

	// A later batch only contains keys outside this watch.
	if err := w.sendBatch(id, 15, nil, false); err != nil {
		t.Fatal(err)
	}
	w.rangeProgress(true)
	if len(stream.sent) != 3 {
		t.Fatal("sent unsolicited progress")
	}
	w.rangeProgress(false)
	if len(stream.sent) != 4 || stream.sent[3].WatchId != id || stream.sent[3].Header.Revision != 15 {
		t.Fatalf("expected directed progress at 15, got %v", stream.sent)
	}
}
