package server

import (
	"bytes"
	"context"
	"sync/atomic"
	"time"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

type rangeWatcher interface {
	WatchRange(ctx context.Context, key, end string, revision int64) (WatchResult, error)
}

type rangeWatch struct {
	ctx      context.Context
	key, end string
	start    int64
	cancel   context.CancelFunc
	periodic bool
	pending  bool
	revision int64 // highest batch consumed, including filtered events
	lastSend time.Time
}

type rangeStream struct {
	etcdserverpb.Watch_WatchServer
	watches map[int64]*rangeWatch
}

type rangeRequest struct {
	*etcdserverpb.WatchRequest
	watch  *rangeWatch
	result WatchResult
	err    error
}

type rangeBatch struct {
	id     int64
	batch  EventBatch
	closed bool
	err    error
}

// One loop owns all watch state and sends every response. Progress requests and
// batches from different databases can interleave without sharing revisions.
func watchRanges(ws etcdserverpb.Watch_WatchServer, backend rangeWatcher, interval time.Duration) error {
	ctx, cancel := context.WithCancel(ws.Context())
	defer cancel()
	s := rangeStream{ws, make(map[int64]*rangeWatch)}
	requests := make(chan rangeRequest)
	recvErr := make(chan error, 1)
	go func() {
		for {
			r, err := ws.Recv()
			if err != nil {
				recvErr <- err
				return
			}
			request := rangeRequest{WatchRequest: r}
			if create := r.GetCreateRequest(); create != nil {
				// Opening a cold database must not block delivery on established watches.
				request.watch, request.result, request.err = openRange(ctx, backend, create)
			}
			select {
			case requests <- request:
			case <-ctx.Done():
				return
			}
		}
	}()

	batches := make(chan rangeBatch)
	var ticks <-chan time.Time
	if interval > 0 {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		ticks = ticker.C
	}
	for {
		var err error
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-recvErr:
			return err
		case r := <-requests:
			switch {
			case r.GetCreateRequest() != nil:
				err = s.create(r, batches)
			case r.GetCancelRequest() != nil:
				err = s.closeWatch(r.GetCancelRequest().WatchId, 0, 0, nil)
			case r.GetProgressRequest() != nil:
				err = s.progress(false, interval)
			}
		case batch := <-batches:
			err = s.deliver(batch)
		case <-ticks:
			err = s.progress(true, interval)
		}
		if err != nil {
			return err
		}
	}
}

func openRange(parent context.Context, backend rangeWatcher, r *etcdserverpb.WatchCreateRequest) (*rangeWatch, WatchResult, error) {
	ctx, cancel := context.WithCancel(parent)
	key, end := string(r.Key), string(r.RangeEnd)
	if bytes.Equal(r.Key, compactRevKey) {
		key = string(compactRevAPI)
	}
	if key == "\x00" && end == "\x00" {
		key, end = "", ""
	}
	var wr WatchResult
	var err error
	switch {
	case r.WatchId != 0:
		err = ErrInvalidWatch
	case r.StartRevision < 0:
		err = ErrCompacted
	default:
		wr, err = backend.WatchRange(ctx, key, end, r.StartRevision)
	}
	if err != nil {
		cancel()
		return nil, wr, err
	}
	return &rangeWatch{ctx: ctx, cancel: cancel, key: key, end: end, start: r.StartRevision, periodic: r.ProgressNotify}, wr, nil
}

func (s *rangeStream) create(r rangeRequest, batches chan<- rangeBatch) error {
	if r.err != nil {
		return s.Send(&etcdserverpb.WatchResponse{Header: &etcdserverpb.ResponseHeader{}, WatchId: invalidWatchID, Created: true, Canceled: true, CancelReason: r.err.Error()})
	}
	w, wr := r.watch, r.result
	id := atomic.AddInt64(&watchID, 1)
	if err := s.Send(&etcdserverpb.WatchResponse{Header: &etcdserverpb.ResponseHeader{Revision: wr.CurrentRevision}, WatchId: id, Created: true}); err != nil {
		w.cancel()
		return err
	}
	w.lastSend = time.Now()
	s.watches[id] = w
	if wr.CompactRevision != 0 {
		return s.closeWatch(id, wr.CurrentRevision, wr.CompactRevision, ErrCompacted)
	}
	go func() {
		for {
			b := rangeBatch{id: id}
			select {
			case <-w.ctx.Done():
				return
			case batch, ok := <-wr.Eventc:
				b.batch, b.closed = batch, !ok
				if !ok {
					select {
					case b.err = <-wr.Errorc:
					default:
					}
				}
			}
			select {
			case batches <- b:
			case <-w.ctx.Done():
				return
			}
			if b.closed {
				return
			}
		}
	}()
	return nil
}

func (s *rangeStream) closeWatch(id, revision, compact int64, err error) error {
	w := s.watches[id]
	if w == nil {
		return nil
	}
	w.cancel()
	delete(s.watches, id)
	r := &etcdserverpb.WatchResponse{Header: &etcdserverpb.ResponseHeader{Revision: revision}, WatchId: id, CompactRevision: compact, Canceled: true}
	if err != nil {
		r.CancelReason = err.Error()
	}
	return s.Send(r)
}

func (s *rangeStream) deliver(b rangeBatch) error {
	w := s.watches[b.id]
	if w == nil {
		return nil
	}
	if b.closed {
		return s.closeWatch(b.id, 0, 0, b.err)
	}
	events := toEvents(w.key, w.end, w.start, b.batch)
	if len(events) != 0 {
		if err := s.Send(&etcdserverpb.WatchResponse{Header: &etcdserverpb.ResponseHeader{Revision: b.batch.CurrentRev}, WatchId: b.id, Events: events}); err != nil {
			return err
		}
		w.lastSend = time.Now()
	}
	w.revision = max(w.revision, b.batch.CurrentRev)
	if w.pending {
		return s.sendProgress(b.id, w)
	}
	return nil
}

func (s *rangeStream) progress(periodic bool, interval time.Duration) error {
	for id, w := range s.watches {
		if periodic && (!w.periodic || time.Since(w.lastSend) < interval) {
			continue
		}
		if err := s.sendProgress(id, w); err != nil {
			return err
		}
	}
	return nil
}

func (s *rangeStream) sendProgress(id int64, w *rangeWatch) error {
	// The creation header may be ahead of historical events still awaiting delivery.
	w.pending = w.revision == 0
	if w.pending {
		return nil
	}
	w.lastSend = time.Now()
	return s.Send(&etcdserverpb.WatchResponse{Header: &etcdserverpb.ResponseHeader{Revision: w.revision}, WatchId: id})
}
