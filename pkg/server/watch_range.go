package server

import (
	"context"
	"time"

	"github.com/sirupsen/logrus"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
)

// Each range watch has its own revision history.
type rangeWatcher interface {
	WatchRange(ctx context.Context, key, end string, revision int64) (WatchResult, error)
}

func (w *watcher) openWatch(ctx context.Context, key, end string, revision int64) (WatchResult, error) {
	if w.keyed != nil {
		return w.keyed.WatchRange(ctx, key, end, revision)
	}
	return w.backend.Watch(ctx, revision), nil
}

// Publish progress under the stream's send lock. A progress response can only
// acknowledge a batch after its matching events have been sent to the client.
func (w *watcher) sendBatch(id, revision int64, events []*mvccpb.Event, periodic bool) error {
	s := w.server
	if w.keyed == nil {
		if periodic || len(events) > 0 {
			return s.Send(id, revision, 0, events, false, false, "")
		}
		return nil
	}
	s.Lock()
	defer s.Unlock()
	state := s.maxRev[id]
	if state == nil || revision == 0 {
		return nil
	}
	if len(events) > 0 || periodic {
		if err := s.sendLocked(id, revision, 0, events, false, false, ""); err != nil {
			return err
		}
	} else {
		state.r = max(state.r, revision)
	}
	if state.pendingProgress {
		return s.rangeProgressLocked(id, state)
	}
	return nil
}

func (w *watcher) rangeProgress(periodic bool) {
	w.RLock()
	defer w.RUnlock()
	s := w.server
	s.Lock()
	defer s.Unlock()
	for id, state := range s.maxRev {
		if periodic && (w.progress[id] == nil || time.Since(state.t) < s.interval) {
			continue
		}
		if err := s.rangeProgressLocked(id, state); err != nil {
			logrus.Warnf("Failed to send watch %d progress: %v", id, err)
			return
		}
	}
}

func (s *server) rangeProgressLocked(id int64, state *revAt) error {
	// Creation can precede delivery of the first historical batch.
	state.pendingProgress = state.r == 0
	if state.pendingProgress {
		return nil
	}
	state.t = time.Now()
	return s.ws.Send(&etcdserverpb.WatchResponse{
		Header:  &etcdserverpb.ResponseHeader{Revision: state.r},
		WatchId: id,
	})
}
