package wl

import (
	"fmt"
	"runtime"
	"testing"
	"unsafe"
)

// Compactions that each drop under half of the change index leave at
// most a quarter of the changes left dropped in front of it, in its
// backing array, and the memory log counts what that array really holds:
// each such retrim resliced, and the dropped prefix stayed in the array
// until an append grew it (#1041).
func TestTheChangeIndexLetsGoOfWhatACompactionDrops(t *testing.T) {
	st, l := newTestStore(t)
	t.Cleanup(func() {
		if err := st.close(); err != nil {
			t.Error(err)
		}
	})
	// What the node's memory log reports for the change index (memStats).
	logged := func() int64 { return (&node{st: st}).memStats().ch }
	const n = 20000
	for i := range n {
		putValue(t, st, l, fmt.Sprintf("/c/%06d", i), "v")
	}
	size := unsafe.Sizeof(change{})
	// The array the index lies in: its start and its end. A reslice keeps
	// the end; a copy starts a new array at the index's first change.
	start := unsafe.Pointer(unsafe.SliceData(st.changes))
	end := uintptr(start) + uintptr(cap(st.changes))*size
	// A tenth of the changes left three times, then two fifths: under
	// half, so each retrim reslices first. The first two tenths stay under
	// the quarter together, so their prefix is kept and the log must count
	// it. The third crosses it only with them, so a retrim that compared
	// one drop alone with the quarter would keep too much (#1043's review).
	for step, tenths := range []int{1, 1, 1, 4} {
		st.compact(st.changes[len(st.changes)*tenths/10].rev)
		at := unsafe.Pointer(unsafe.SliceData(st.changes))
		if uintptr(at)+uintptr(cap(st.changes))*size != end {
			start, end = at, uintptr(at)+uintptr(cap(st.changes))*size
		}
		// What the array holds, in changes, from its start, and of it the
		// changes dropped in front of the index's first.
		held := int((end - uintptr(start)) / size)
		dead := int((uintptr(at) - uintptr(start)) / size)
		if left := len(st.changes); dead > left/changesDeadShare {
			t.Fatalf("after %d compactions, the change index's array holds %d dropped changes in front of the %d left, want at most %d", step+1, dead, left, left/changesDeadShare)
		}
		if got := logged(); got != int64(held)*int64(size) {
			t.Fatalf("after %d compactions, the memory log counts %d bytes of changes, the array holds %d", step+1, got, int64(held)*int64(size))
		}
	}
	runtime.KeepAlive(start)
	// A tenth more dropped, under the quarter: kept in front. An append
	// that grows the array then moves the changes to a new one without
	// them, and the log counts the new array alone.
	st.compact(st.changes[len(st.changes)/10].rev)
	if st.changesDead == 0 {
		t.Fatal("a tenth dropped was copied away, want it kept in front")
	}
	for i := 0; len(st.changes) < cap(st.changes); i++ {
		putValue(t, st, l, fmt.Sprintf("/g/%06d", i), "v")
	}
	putValue(t, st, l, "/g/grown", "v")
	if got, want := logged(), int64(cap(st.changes))*int64(size); got != want {
		t.Fatalf("after an append grew the change index, the memory log counts %d bytes of changes, the new array holds %d", got, want)
	}
}
