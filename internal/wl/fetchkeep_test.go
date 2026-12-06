package wl

import (
	"testing"
	"time"
)

// Values fetched off the loop stay past fetchedFor while another fetch is
// under way, within fetchedMax: a prev_kv watch's catch-up needed the
// values of one fetch with those of the next, and once a fetch took more
// than fetchedFor, the first were let go before the next came, and the
// catch-up fetched them again, for good (#895). Once no fetch is under
// way, they go by age again; past fetchedMax, the oldest go always.
func TestFetchedValuesStayWhileAFetchIsUnderWay(t *testing.T) {
	n, _ := testNode(t)
	st, _ := newTestStore(t)
	t.Cleanup(func() { _ = st.close() })
	n.st = st
	n.fetching = map[int64]bool{}
	st.budget = 96 << 20
	t0 := time.Now()
	st.keepFetched(100, fetchedValue{val: make([]byte, 10), at: t0})
	n.fetching[200] = true // the next fetch, under way
	n.now = t0.Add(2 * time.Second)
	n.dropFetched()
	if _, ok := st.fetched[100]; !ok {
		t.Fatal("a value fetched 2 s ago went while the next fetch was under way")
	}
	delete(n.fetching, 200)
	n.dropFetched()
	if _, ok := st.fetched[100]; ok {
		t.Fatal("a value fetched 2 s ago stayed with no fetch under way")
	}
	// Past fetchedMax the oldest go, a fetch under way or not.
	n.fetching[200] = true
	half := fetchedMax(st.budget)/2 + 1
	st.keepFetched(300, fetchedValue{val: make([]byte, half), at: n.now})
	st.keepFetched(400, fetchedValue{val: make([]byte, half), at: n.now})
	n.dropFetched()
	if _, ok := st.fetched[300]; ok || st.fetchedBytes > fetchedMax(st.budget) {
		t.Fatalf("the values kept %d bytes past fetchedMax %d with a fetch under way", st.fetchedBytes, fetchedMax(st.budget))
	}
}
