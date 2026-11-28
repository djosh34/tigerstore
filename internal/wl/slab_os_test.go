//go:build !(sim || simio)

package wl

import "testing"

// A budget past 24 GiB reserves a slab of twice its size, so the store
// keeps records up to the budget's limit, not up to half a slab of a
// fixed 48 GiB: a budget of 64 GiB kept at most 24 GiB of records (#778).
func TestALargeBudgetKeepsRecordsPastHalfTheFixedSlab(t *testing.T) {
	for _, budget := range []int64{1 << 30, 32 << 30, 64 << 30, 128 << 30} {
		st, err := newStoreFor(budget)
		if err != nil {
			t.Fatal(err)
		}
		st.setBudget(budget, 0)
		want := st.budget - st.goNeed() - (st.outside() - int64(st.slab.top))
		t.Logf("budget %d GiB: a slab of %d GiB, a limit of %d MiB", budget>>30, len(st.slab.mem)>>30, st.limit>>20)
		if st.limit != want {
			t.Errorf("budget %d GiB: the records' limit is %d MiB, half a slab of %d GiB, not the %d MiB the budget leaves them", budget>>30, st.limit>>20, len(st.slab.mem)>>30, want>>20)
		}
		if err := st.close(); err != nil {
			t.Fatal(err)
		}
	}
}
