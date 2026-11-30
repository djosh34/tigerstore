package sim

import (
	"errors"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

// Diagnostic regression only: the same brief refusal is accepted from a raw
// gRPC client but not from clientv3 on main and PR #1017.
func TestDiag740Clientv3BusyRefusal(t *testing.T) {
	raw := rpctypes.ErrGRPCRequestTooManyRequests
	normalized := v3Error(rpctypes.ErrTooManyRequests)
	if !errors.Is(normalized, raw) {
		t.Errorf("v3Error returned %T (%v), not the server's busy error", normalized, normalized)
	}
	for _, tc := range []struct {
		name string
		err  error
	}{{"raw", raw}, {"clientv3", normalized}} {
		t.Run(tc.name, func(t *testing.T) {
			var h []*Record
			for i := range 100 {
				h = append(h, &Record{Client: 0, Node: 0, Call: int64(i+1) * Second, Return: int64(i+1)*Second + Millisecond})
			}
			h = append(h, &Record{Client: 1, Node: 0, Call: 200 * Second, Return: 200*Second + Millisecond, Err: tc.err}, &Record{Client: 1, Node: 0, Call: 201 * Second, Return: 201*Second + Millisecond})
			if !busyAnswered(h, 1)[100] {
				t.Fatalf("brief isolated busy refusal (%T) not accepted", tc.err)
			}
		})
	}
}
