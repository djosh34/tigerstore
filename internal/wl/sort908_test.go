package wl

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"runtime"
	"slices"
	"sort"
	"testing"
	"unsafe"
)

// etcdShape is shapeKVs as it was, on etcd's kvSortBy*: every candidate's
// record parsed, sorted with sort.Sort. Its order, ties included, is
// etcd's.
func etcdShape(kvs [][]byte, k0 int, r *rangeReq) [][]byte {
	if !r.sortsOther() && !r.filters() {
		return kvs
	}
	var recs []kvRec
	for _, rec := range kvs[k0:] {
		kv := parseKV(rec)
		switch {
		case r.maxMod != 0 && kv.mod > r.maxMod,
			r.minMod != 0 && kv.mod < r.minMod,
			r.maxCreate != 0 && kv.create > r.maxCreate,
			r.minCreate != 0 && kv.create < r.minCreate:
			continue
		}
		recs = append(recs, kv)
	}
	if r.sortsOther() {
		less := func(a, b *kvRec) bool {
			switch r.sortTarget {
			case sortByVersion:
				return a.version-b.version < 0
			case sortByCreate:
				return a.create-b.create < 0
			case sortByMod:
				return a.mod-b.mod < 0
			case sortByValue:
				return bytes.Compare(a.value, b.value) < 0
			}
			return bytes.Compare(a.key, b.key) < 0
		}
		var x sort.Interface = etcdSort{recs, less}
		if r.order() == sortDescend {
			x = sort.Reverse(x)
		}
		sort.Sort(x)
	}
	out := append([][]byte(nil), kvs[:k0]...)
	for _, kv := range recs {
		out = append(out, kv.rec)
	}
	return out
}

type etcdSort struct {
	recs []kvRec
	less func(a, b *kvRec) bool
}

func (s etcdSort) Len() int           { return len(s.recs) }
func (s etcdSort) Swap(i, j int)      { s.recs[i], s.recs[j] = s.recs[j], s.recs[i] }
func (s etcdSort) Less(i, j int) bool { return s.less(&s.recs[i], &s.recs[j]) }

// A sorted range orders its records as etcd does, ties included, sorting
// a key a candidate instead of every candidate's parsed record (#908):
// the same comparisons on the same order make the same swaps. Here
// candidates with few distinct values, versions and revisions, so most
// tie, sorted by every target both ways, with filters and without.
func TestASortedRangeKeepsEtcdsOrder(t *testing.T) {
	rng := rand.New(rand.NewPCG(9, 8))
	for round := range 400 {
		n := 1 + rng.IntN(300)
		kvs := make([][]byte, 0, n+1)
		kvs = append(kvs, []byte("before")) // k0: what the slice held before
		for i := range n {
			kvs = append(kvs, appendKV(nil, fmt.Appendf(nil, "/k/%04d", i), []byte{byte('a' + rng.IntN(3))},
				int64(1+rng.IntN(4)), int64(1+rng.IntN(4)), int64(1+rng.IntN(3)), 0))
		}
		r := rangeReq{sortTarget: uint64(rng.IntN(5)), sortOrder: uint64(rng.IntN(3))}
		if rng.IntN(2) == 0 {
			r.minMod, r.maxCreate = 2, 3
		}
		want := etcdShape(append([][]byte(nil), kvs...), 1, &r)
		got := shapeKVs(append([][]byte(nil), kvs...), 1, &r)
		if len(got) != len(want) {
			t.Fatalf("round %d, %+v: %d records, etcd's %d", round, r, len(got), len(want))
		}
		for i := range want {
			if !bytes.Equal(got[i], want[i]) {
				t.Fatalf("round %d, %+v: record %d is %q, etcd's %q", round, r, i, parseKV(got[i]).key, parseKV(want[i]).key)
			}
		}
	}
}

// sortByValueRange is a range of every key sorted by value ascending,
// keys only, of limit records.
func sortByValueRange(limit int) []byte {
	msg := appendBytesField(appendBytesField(nil, 1, []byte{0}), 2, []byte{0})
	msg = appendVarintField(msg, 3, uint64(limit))
	msg = appendVarintField(msg, 5, sortAscend)
	msg = appendVarintField(msg, 6, sortByValue)
	return appendVarintField(msg, 8, 1)
}

// sortClient is a client of a node of 83 MiB, its records kept in
// memory, with keys keys of five bytes put in one revision, each of a
// one-byte value among three, so that most tie. Their records, of 16
// bytes, are as small as records of so many keys are.
func sortClient(t *testing.T, keys int) (*client, *stream, *store) {
	t.Helper()
	c, s, st, _ := replyRoomClient(t)
	n := c.node
	n.sizes = sizeFor(83 << 20)
	n.connOut = n.sizes.connOut(1)
	st.setBudget(0, 0)
	putKeys(t, st, 0, keys)
	return c, s, st
}

// putKeys puts keys from up to, of five bytes, in one revision.
func putKeys(t *testing.T, st *store, from, to int) {
	t.Helper()
	l := st.log.(*memLog)
	rng := rand.New(rand.NewPCG(1, uint64(from)))
	st.rev++
	for i := from; i < to; i++ {
		id, err := st.intern(fmt.Appendf(nil, "%05x", i))
		if err != nil {
			t.Fatal(err)
		}
		v := string(rune('a' + rng.IntN(3)))
		if _, err := st.put(id, []byte(v), 0, st.rev, l.add(v), false); err != nil {
			t.Fatal(err)
		}
	}
	st.endApply()
}

// #908's range, sorted by value with a limit of one over 65,536 tiny
// keys, is served in etcd's order, its sort within the client pool and
// its reserve: the candidates, and a sortKey of each to sort, 64 bytes a
// candidate, where the candidates and each one's parsed record took 120,
// 7.9 MB of the 7.5 MB.
func TestARangeSortedByValueOverManyTinyKeysIsServedWithinTheBudget(t *testing.T) {
	const keys = 1 << 16
	c, s, st := sortClient(t, keys)
	n := c.node
	var cands [][]byte
	for i := range keys {
		id, _ := st.find(fmt.Appendf(nil, "%05x", i))
		rec, err := st.live(id)
		if err != nil {
			t.Fatal(err)
		}
		cands = append(cands, rec)
	}
	r := rangeReq{sortTarget: sortByValue, sortOrder: sortAscend}
	want := parseKV(etcdShape(slices.Clone(cands), 0, &r)[0]).key
	// The sort's scratch: the candidates, and what sorting them takes.
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	shapeKVs(cands, 0, &r)
	runtime.ReadMemStats(&m1)
	whole := n.sizes.clientPool + n.sizes.reserve()
	scratch := int64(cap(cands))*int64(unsafe.Sizeof([]byte(nil))) + int64(m1.TotalAlloc-m0.TotalAlloc)
	t.Logf("the sort holds %d bytes, against the client pool and its reserve's %d", scratch, whole)
	if scratch > whole {
		t.Fatalf("the sort holds %d bytes, past the client pool and its reserve's %d", scratch, whole)
	}
	serveRoomRange(t, c, s, sortByValueRange(1))
	reply := roomRangeReply(t, c)
	if len(reply.Kvs) != 1 || string(reply.Kvs[0].Key) != string(want) || reply.Count != keys {
		t.Fatalf("the range answered %d records, the first %q, and a count of %d; etcd answers %q of %d", len(reply.Kvs), reply.Kvs[0].Key, reply.Count, want, keys)
	}
}

// A range sorted by value over more keys than its sort may hold at once
// at the node's budget (shapeScratch) is refused at once, with
// ResourceExhausted and nothing of a reply; one over as many keys as it
// may hold is served (#908's ruling).
func TestARangeSortedByValuePastWhatItsSortHoldsIsRefused(t *testing.T) {
	c, s, st := sortClient(t, 0)
	n := c.node
	scratch, room := n.shapeScratch(&rangeReq{sortTarget: sortByValue, sortOrder: sortAscend})
	most := int(room / scratch)
	putKeys(t, st, 0, most)
	serveRoomRange(t, c, s, sortByValueRange(1))
	if reply := roomRangeReply(t, c); reply.Count != int64(most) || len(reply.Kvs) != 1 {
		t.Fatalf("a range sorted by value over %d keys, as many as its sort holds, answered %d records of %d", most, len(reply.Kvs), reply.Count)
	}
	putKeys(t, st, most, most+1)
	s2 := c.newStream(3, kRange)
	before := len(c.flow.held)
	out := len(c.out)
	serveRoomRange(t, c, s2, sortByValueRange(1))
	if len(c.flow.held) != before || !bytes.Contains(c.out[out:], []byte("refused past")) {
		t.Fatalf("a range sorted by value over %d keys, one past what its sort holds, was not refused at once: %d messages held, %q", most+1, len(c.flow.held)-before, c.out[out:])
	}
}
