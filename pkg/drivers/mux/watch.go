package mux

import (
	"context"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type watchServer struct {
	etcdserverpb.UnsafeWatchServer
	backend  *backend
	interval time.Duration
}

func (b *backend) WatchServer(interval time.Duration) etcdserverpb.WatchServer {
	return &watchServer{backend: b, interval: interval}
}

type resolveFunc func(context.Context, string, string) (server.Backend, error)

type rangeWatch struct {
	ctx             context.Context
	key, end        string
	start           int64
	cancel          context.CancelFunc
	periodic        bool
	progressPending bool
	consumedRev     int64
	lastSend        time.Time
}

type rangeStream struct {
	etcdserverpb.Watch_WatchServer
	nextID  int64
	watches map[int64]*rangeWatch
}

type rangeRequest struct {
	*etcdserverpb.WatchRequest
	watch   *rangeWatch
	result  server.WatchResult
	openErr error
	recvErr error
}

type rangeBatch struct {
	id     int64
	batch  server.EventBatch
	closed bool
	err    error
}

// Watch serves one bidirectional etcd stream. Create subscribes to a key range
// and assigns a stream-local ID. Cancel ends just that ID. Progress asks how
// far each subscription has caught up, even if no keys matched.
//
// The receiver and backend readers can block independently. Only this loop
// changes the active watches or sends responses on the shared stream.
func (h *watchServer) Watch(ws etcdserverpb.Watch_WatchServer) error {
	ctx, cancel := context.WithCancel(ws.Context())
	defer cancel()
	s := rangeStream{Watch_WatchServer: ws, watches: make(map[int64]*rangeWatch)}
	requests := make(chan rangeRequest)
	go h.receive(ctx, ws, requests)
	batches := make(chan rangeBatch)
	interval := h.interval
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
		case r := <-requests:
			switch {
			case r.recvErr != nil:
				return r.recvErr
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

// Open ranges in request order here so a cold schema can't stall delivery
// on existing watches. A receive error ends the stream. An open error only
// rejects that create request.
func (h *watchServer) receive(ctx context.Context, ws etcdserverpb.Watch_WatchServer, requests chan<- rangeRequest) {
	for {
		r, err := ws.Recv()
		req := rangeRequest{WatchRequest: r, recvErr: err}
		if create := r.GetCreateRequest(); err == nil && create != nil {
			req.watch, req.result, req.openErr = openRange(ctx, h.backend.resolveBackend, create)
		}
		select {
		case requests <- req:
		case <-ctx.Done():
			return
		}
		if err != nil {
			return
		}
	}
}

func openRange(parent context.Context, resolve resolveFunc, r *etcdserverpb.WatchCreateRequest) (*rangeWatch, server.WatchResult, error) {
	if r.WatchId != 0 {
		return nil, server.WatchResult{}, server.ErrInvalidWatch
	}
	if r.StartRevision < 0 {
		return nil, server.WatchResult{}, server.ErrCompacted
	}
	key, end := watchRangeKeys(r)
	ctx, cancel := context.WithCancel(parent)
	db, err := resolve(ctx, key, end)
	if err != nil {
		cancel()
		return nil, server.WatchResult{}, err
	}
	w := &rangeWatch{
		ctx: ctx, cancel: cancel, key: key, end: end,
		start: r.StartRevision, periodic: r.ProgressNotify,
	}
	return w, db.Watch(ctx, w.start), nil
}

func watchResponse(id, revision int64) *etcdserverpb.WatchResponse {
	return &etcdserverpb.WatchResponse{
		WatchId: id,
		Header:  &etcdserverpb.ResponseHeader{Revision: revision},
	}
}

func (s *rangeStream) create(r rangeRequest, batches chan<- rangeBatch) error {
	if r.openErr != nil {
		resp := watchResponse(clientv3.InvalidWatchID, 0)
		resp.Created, resp.Canceled = true, true
		resp.CancelReason = r.openErr.Error()
		return s.Send(resp)
	}
	w, wr := r.watch, r.result
	s.nextID++
	id := s.nextID
	resp := watchResponse(id, wr.CurrentRevision)
	resp.Created = true
	if err := s.Send(resp); err != nil {
		w.cancel()
		return err
	}
	w.lastSend = time.Now()
	s.watches[id] = w
	if wr.CompactRevision != 0 {
		return s.closeWatch(id, wr.CurrentRevision, wr.CompactRevision, server.ErrCompacted)
	}
	go forwardBatches(w.ctx, id, wr, batches)
	return nil
}

// Tag each backend batch with its subscription ID. Forward closure after
// the last batch so cancellation cannot overtake queued events.
func forwardBatches(ctx context.Context, id int64, wr server.WatchResult, batches chan<- rangeBatch) {
	for {
		b := rangeBatch{id: id}
		select {
		case <-ctx.Done():
			return
		case batch, ok := <-wr.Eventc:
			b.batch, b.closed = batch, !ok
		}
		if b.closed {
			select {
			case b.err = <-wr.Errorc:
			default:
			}
		}
		select {
		case batches <- b:
		case <-ctx.Done():
			return
		}
		if b.closed {
			return
		}
	}
}

func (s *rangeStream) closeWatch(id, revision, compact int64, err error) error {
	w := s.watches[id]
	if w == nil {
		return nil
	}
	w.cancel()
	delete(s.watches, id)
	r := watchResponse(id, revision)
	r.Canceled = true
	r.CompactRevision = compact
	if err != nil {
		r.CancelReason = err.Error()
	}
	return s.Send(r)
}

func (s *rangeStream) deliver(b rangeBatch) error {
	w := s.watches[b.id]
	if w == nil { // The client canceled while this batch was in flight.
		return nil
	}
	if b.closed {
		return s.closeWatch(b.id, 0, 0, b.err)
	}
	events := toEvents(w.key, w.end, w.start, b.batch)
	if len(events) != 0 {
		resp := watchResponse(b.id, b.batch.CurrentRev)
		resp.Events = events
		if err := s.Send(resp); err != nil {
			return err
		}
		w.lastSend = time.Now()
	}
	// Even a fully filtered batch advances this watch.
	w.consumedRev = max(w.consumedRev, b.batch.CurrentRev)
	if w.progressPending {
		return s.sendProgress(b.id, w)
	}
	return nil
}

// Explicit requests cover every watch. Only idle watches that opted in get
// periodic updates. Always include the ID because the etcd client applies a
// broadcast progress response to every watch, even across resource schemas.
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
	w.progressPending = w.consumedRev == 0
	if w.progressPending {
		return nil
	}
	w.lastSend = time.Now()
	return s.Send(watchResponse(id, w.consumedRev))
}
