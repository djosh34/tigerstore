package wl

import (
	"fmt"
	"testing"

	"github.com/djosh34/tigerstore/internal/k8ssize"
)

// The past-ram capacity jobs' preload stays well under the key cap: at
// tigerstore's budget there, 560 MiB from GOMEMLIMIT, with three voters,
// the keys past-ram writes for its 3.1 times the 640 MiB cgroup of value
// bytes, at -value-scale 4, take less than half the cap. Unscaled, the
// preload hit the cap at 791,168 of its 1.43 million keys (#1036's
// dispatched ci; the manager's ruling (a)).
func TestThePastRAMPreloadStaysUnderHalfTheKeyCap(t *testing.T) {
	if testing.Short() {
		t.Skip("puts past-ram's 357,000 preload keys")
	}
	const (
		budget, cgroup, scale = 560 << 20, 640 << 20, 4
		target                = cgroup * 31 / 10
	)
	var rows []k8ssize.Bucket
	for _, b := range k8ssize.Buckets {
		for range b.Count {
			rows = append(rows, b)
		}
	}
	st, l := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	keys, bytes := 0, int64(0)
	for ; bytes < target; keys++ {
		b := rows[keys%len(rows)]
		putValue(t, st, l, fmt.Sprintf("/registry/%s/past-ram/%09d", b.Resource, keys), "v")
		bytes += int64(b.Size * scale)
	}
	tables, limit := st.tableBytes(), keyCapOf(budget, startFollowers(3, false))
	t.Logf("%d keys for %d value bytes: tables %d bytes, %.0f a key, %.1f%% of the cap %d at %d MiB", keys, bytes, tables, float64(tables)/float64(keys), 100*float64(tables)/float64(limit), limit, budget>>20)
	if 2*tables > limit {
		t.Fatalf("past-ram's preload takes the tables to %d bytes, past half the key cap %d", tables, limit)
	}
}
