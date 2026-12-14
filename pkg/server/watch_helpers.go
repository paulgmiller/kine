package server

import (
	"bytes"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
)

// WatchRangeKeys returns the storage bounds for an etcd watch.
func WatchRangeKeys(r *etcdserverpb.WatchCreateRequest) (string, string) {
	key, end := string(r.Key), string(r.RangeEnd)
	if bytes.Equal(r.Key, compactRevKey) {
		key = string(compactRevAPI)
	}
	if key == "\x00" && end == "\x00" {
		key, end = "", ""
	}
	return key, end
}

// WatchEvents filters a backend batch and converts matching events to etcd events.
func WatchEvents(key, end string, revision int64, batch EventBatch) []*mvccpb.Event {
	return toEvents(key, end, revision, batch)
}
