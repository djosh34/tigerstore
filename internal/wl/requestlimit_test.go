package wl

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"testing"
	"time"
)

// bigLimit is the request limit #969 takes up to.
const bigLimit = 8 << 20

// raiseRequestCap lets the test's nodes take requests of up to bigLimit,
// as #969's last part will.
func raiseRequestCap(t *testing.T) {
	was := requestCap
	requestCap = bigLimit
	t.Cleanup(func() { requestCap = was })
}

// TestAStartBelowTheLeastBudgetForItsLimitIsRefused is #969's first part:
// the least budget follows the request limit. At 8 MiB a node refuses at
// start a budget below the least for its members at that limit, naming
// it, and takes the least itself; at the default the least is the one of
// #760's table.
func TestAStartBelowTheLeastBudgetForItsLimitIsRefused(t *testing.T) {
	raiseRequestCap(t)
	three := []Member{{ID: 1}, {ID: 2}, {ID: 3}}
	least := leastBudgetAt(startFollowers(3, false), bigLimit)
	if least <= leastBudget(startFollowers(3, false)) {
		t.Fatalf("at 8 MiB a least budget of %d MiB, not above the default's %d MiB", least>>20, leastBudget(startFollowers(3, false))>>20)
	}
	c := startConfig(three, false, least-1)
	c.MaxRequestBytes = bigLimit
	if err := c.check(); !errors.Is(err, errConfig) || !strings.Contains(err.Error(), strconv.FormatInt(least, 10)) {
		t.Errorf("a budget a byte below the least at 8 MiB: %v; want it refused, naming %d", err, least)
	}
	c.MemoryBudget = least
	if err := c.check(); err != nil {
		t.Errorf("the least budget at 8 MiB: %v", err)
	}
	c.MaxRequestBytes = 0
	c.MemoryBudget = leastBudget(startFollowers(3, false))
	if err := c.check(); err != nil {
		t.Errorf("the default limit's least budget: %v", err)
	}
}

// TestANodeAtALargeLimitServesAValueNearIt is #969's first part: a node
// at 8 MiB takes a put of a value near the limit and serves it back, its
// client side holding whole messages of the limit and its overhead. Sized
// for etcd's default, the reserve held a message of 2 MiB.
func TestANodeAtALargeLimitServesAValueNearIt(t *testing.T) {
	raiseRequestCap(t)
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) { c.MaxRequestBytes = bigLimit }
	})
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	v := strings.Repeat("v", bigLimit-64<<10)
	if _, err := c.Put(ctx, "/big", v); err != nil {
		t.Fatalf("a put of %d bytes at a limit of 8 MiB: %v", len(v), err)
	}
	r, err := c.Get(ctx, "/big")
	if err != nil || len(r.Kvs) != 1 || len(r.Kvs[0].Value) != len(v) {
		t.Fatalf("the value back: %v, %d keys", err, len(r.Kvs))
	}
}
