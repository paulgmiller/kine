package mux

import (
	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
)

// Keep these keys in sync with compactRevKey and compactRevAPI in pkg/server/compact.go.
const (
	compactRevKey = "compact_rev_key"
	compactRevAPI = "compact_rev_key_apiserver"
)

// Keep key normalization in sync with watcher.Create in pkg/server/watch.go.
func watchRangeKeys(r *etcdserverpb.WatchCreateRequest) (string, string) {
	key, end := string(r.Key), string(r.RangeEnd)
	if key == compactRevKey {
		key = compactRevAPI
	}
	if key == "\x00" && end == "\x00" {
		return "", ""
	}
	return key, end
}

// Keep toEvents and toEvent in sync with their counterparts in pkg/server/watch.go.
func toEvents(key, end string, revision int64, batch server.EventBatch) []*mvccpb.Event {
	var ret []*mvccpb.Event
	for _, e := range batch.Events {
		if e.InRange(key, end) && e.KV.ModRevision >= revision {
			ret = append(ret, toEvent(e))
		}
	}
	return ret
}

func toEvent(event *server.Event) *mvccpb.Event {
	e := &mvccpb.Event{Kv: toKV(event.KV)}
	if !event.Create {
		e.PrevKv = toKV(event.PrevKV)
	}
	if event.Delete {
		e.Type = mvccpb.DELETE
	} else {
		e.Type = mvccpb.PUT
	}
	return e
}

// Keep field mapping and compaction marker decoding in sync with toKV in pkg/server/kv.go.
func toKV(kv *server.KeyValue) *mvccpb.KeyValue {
	if kv == nil {
		return nil
	}
	ret := &mvccpb.KeyValue{
		Key:            []byte(kv.Key),
		Value:          kv.Value,
		Version:        kv.Version,
		Lease:          kv.Lease,
		CreateRevision: kv.CreateRevision,
		ModRevision:    kv.ModRevision,
	}
	if kv.Key == compactRevAPI {
		ret.Key = []byte(compactRevKey)
		ret.Version, ret.Value = server.DecodeVersion(kv.Value)
	}
	return ret
}
