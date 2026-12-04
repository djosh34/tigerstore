package sim

import (
	"errors"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
)

// A busy refusal to a clientv3 client is the server's busy error once the
// simulator takes it back (v3Error), and counts as an answer, as a raw
// gRPC client's does. clientv3 turns the server's status into its own
// rpctypes.ErrTooManyRequests, which v3Errors left as it was: a brief,
// legal refusal to a clientv3 client then failed the liveness rule
// (TestScenarios seed 483, #1046).
func TestAClientv3BusyRefusalIsTheServersBusyError(t *testing.T) {
	v3 := rpctypes.Error(rpctypes.ErrGRPCRequestTooManyRequests)
	if !errors.Is(v3, rpctypes.ErrTooManyRequests) {
		t.Fatalf("clientv3's form of the server's busy error is %v, not rpctypes.ErrTooManyRequests", v3)
	}
	got := v3Error(v3)
	if !errors.Is(got, rpctypes.ErrGRPCRequestTooManyRequests) {
		t.Fatalf("v3Error(%v) = %v, not the server's busy error that busyAnswered counts", v3, got)
	}
	// One brief refusal among a node's calls, its client's next call taken:
	// within every bound of busyAnswered, as seed 483's was.
	h := []*Record{{Call: 1000, Return: 1001, Client: 0, Node: 0, Err: got}, {Call: 1002, Return: 1003, Client: 0, Node: 0}}
	for i := range int64(200) {
		h = append(h, &Record{Call: i, Return: i + 1, Client: 1, Node: 0})
	}
	if answered := busyAnswered(h, 0); !answered[0] {
		t.Fatal("busyAnswered did not count a clientv3 client's busy refusal as an answer")
	}
}
