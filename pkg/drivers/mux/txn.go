package mux

import (
	"bytes"

	"github.com/k3s-io/kine/pkg/server"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
)

// ValidateTxn runs before the limited server folds the Kubernetes transaction
// patterns into a single-key backend call and loses their other operands.
func (*backend) ValidateTxn(txn *etcdserverpb.TxnRequest) error {
	var key []byte
	check := func(k, end []byte) bool {
		if len(k) == 0 || len(end) != 0 {
			return false
		}
		if key == nil {
			key = k
		}
		return bytes.Equal(key, k)
	}
	for _, c := range txn.Compare {
		if !check(c.Key, c.RangeEnd) {
			return server.ErrNotSupported
		}
	}
	for _, branch := range [][]*etcdserverpb.RequestOp{txn.Success, txn.Failure} {
		for _, op := range branch {
			switch r := op.Request.(type) {
			case *etcdserverpb.RequestOp_RequestRange:
				if !check(r.RequestRange.Key, r.RequestRange.RangeEnd) {
					return server.ErrNotSupported
				}
			case *etcdserverpb.RequestOp_RequestPut:
				if !check(r.RequestPut.Key, nil) {
					return server.ErrNotSupported
				}
			case *etcdserverpb.RequestOp_RequestDeleteRange:
				if !check(r.RequestDeleteRange.Key, r.RequestDeleteRange.RangeEnd) {
					return server.ErrNotSupported
				}
			default:
				return server.ErrNotSupported
			}
		}
	}
	return nil
}
