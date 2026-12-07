package wl

import "testing"

// mappedNode is a node of sys with a store and its three rings, as run
// makes them, released at the test's end if they are still mapped.
func mappedNode(t *testing.T, sys sysEnv) *node {
	t.Helper()
	st, err := newStoreFor(0, false)
	if err != nil {
		t.Fatal(err)
	}
	n := &node{sys: sys, st: st}
	t.Cleanup(n.release)
	sz := sizeFor(0)
	for _, r := range []**ring{&n.ring, &n.rx, &n.side} {
		if *r, err = newRing(sz.ring); err != nil {
			t.Fatal(err)
		}
	}
	return n
}
