package wl

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

// The least slab a node makes progress with (slabMin), measured on a
// cluster of three at its least budget, with the slab's limit capped from
// a page up (#1036, the manager's ruling S1): each cap runs the same
// mix, values of a mebibyte and small ones, read back one by one, in a
// range, and through a watch from the first revision, and each must
// finish within a deadline and read back what was put. A measurement:
// set WL_SLAB_MEASURE.
func TestTheLeastSlabANodeMakesProgressWith(t *testing.T) {
	if os.Getenv("WL_SLAB_MEASURE") == "" {
		t.Skip("a measurement: set WL_SLAB_MEASURE")
	}
	budget := leastBudget(startFollowers(3, false))
	const (
		big      = 48
		bigSize  = 1 << 20
		small    = 8000
		deadline = 3 * time.Minute
	)
	bigValue := func(i int) string {
		return strings.Repeat(string(rune('a'+i%26)), bigSize-16) + fmt.Sprintf("%016d", i)
	}
	for _, c := range []int64{4 << 10, 64 << 10, 256 << 10, 1 << 20, 2 << 20, 4 << 20, 8 << 20, 0} {
		t.Run(fmt.Sprintf("cap%dKiB", c>>10), func(t *testing.T) {
			loopOf := watchLoops(t)
			tc := newTestClusterOf(t, 3, func(tc *testCluster) {
				tc.budget = budget
				tc.config = func(cfg *Config) { cfg.slabCap = c }
			})
			cli := tc.client(t)
			ctx, cancel := context.WithTimeout(context.Background(), deadline)
			defer cancel()
			start, slowest := time.Now(), time.Duration(0)
			op := func(what string, f func() error) {
				t.Helper()
				at := time.Now()
				if err := f(); err != nil {
					t.Fatalf("cap %d KiB: %s after %v: %v", c>>10, what, time.Since(start), err)
				}
				slowest = max(slowest, time.Since(at))
			}
			first := int64(0)
			for i := range big + small {
				key, value := fmt.Sprintf("/s/b%03d", i), bigValue(i)
				if i >= big {
					key, value = fmt.Sprintf("/s/k%06d", i), fmt.Sprintf("value-%06d", i)
				}
				op("a put", func() error {
					r, err := cli.Put(ctx, key, value)
					if err == nil && first == 0 {
						first = r.Header.Revision
					}
					return err
				})
			}
			for i := range big + small {
				key, want := fmt.Sprintf("/s/b%03d", i), bigValue(i)
				if i >= big {
					key, want = fmt.Sprintf("/s/k%06d", i), fmt.Sprintf("value-%06d", i)
				}
				op("a get", func() error {
					r, err := cli.Get(ctx, key)
					if err == nil && (len(r.Kvs) != 1 || string(r.Kvs[0].Value) != want) {
						err = fmt.Errorf("%s reads %d values, not what was put", key, len(r.Kvs))
					}
					return err
				})
			}
			op("a range", func() error {
				r, err := cli.Get(ctx, "/s/k", clientv3.WithPrefix())
				if err == nil && len(r.Kvs) != small {
					err = fmt.Errorf("the range reads %d keys, want %d", len(r.Kvs), small)
				}
				return err
			})
			op("a watch from the first revision", func() error {
				wctx, wcancel := context.WithCancel(ctx)
				defer wcancel()
				seen := 0
				for wr := range cli.Watch(wctx, "/s/", clientv3.WithPrefix(), clientv3.WithRev(first)) {
					if err := wr.Err(); err != nil {
						return err
					}
					for _, ev := range wr.Events {
						if bytes.HasPrefix(ev.Kv.Key, []byte("/s/b")) && len(ev.Kv.Value) != bigSize {
							return fmt.Errorf("%s's event carries %d bytes", ev.Kv.Key, len(ev.Kv.Value))
						}
						if seen++; seen == big+small {
							return nil
						}
					}
				}
				return fmt.Errorf("the watch ended after %d of %d events: %w", seen, big+small, ctx.Err())
			})
			took := time.Since(start)
			tc.stop(t)
			var loads, evictions uint64
			for id := range uint64(3) {
				st := loopOf(id + 1).n.st
				loads, evictions = loads+st.loads, evictions+st.evictions
			}
			t.Logf("budget %d MiB, slab cap %d KiB: %d ops in %v, the slowest %v; evictions %d, loads %d",
				budget>>20, c>>10, 2*(big+small)+2, took.Round(time.Millisecond), slowest.Round(time.Millisecond), evictions, loads)
		})
	}
}
