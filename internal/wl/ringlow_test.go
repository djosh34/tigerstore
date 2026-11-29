package wl

import "testing"

// A ring is low while its free segments past the reserve can't take one
// more of the largest appends, a batch of the request limit: on a small
// ring that is half the ring, more than the eighth the margin was. TestScenarios seed
// 492 (#951): a ring of 68 segments of 16 KiB went from 13 free, not low,
// to 3, short, in one append, so its forced checkpoint started only once
// it was short, and a follower's forwarded writes were refused as busy.
// A ring of real segments keeps its margin of an eighth.
func TestARingIsLowBeforeOneAppendLeavesItShort(t *testing.T) {
	for _, c := range []struct {
		name          string
		segs, segSize int64
		free          int64
		low           bool
	}{
		{"seed 492's ring, 13 free", 68, 16 << 10, 13, true},
		{"seed 492's ring, room for one more append", 68, 16 << 10, ringReserve(68) + 34 + 1, false},
		{"a ring of 64 MiB segments, past its eighth", 128, 64 << 20, ringReserve(128) + 16 + 1, false},
		{"a ring of 64 MiB segments, within its eighth", 128, 64 << 20, ringReserve(128) + 16, true},
	} {
		w := &wal{ring: &ringInfo{segs: c.segs, segSize: c.segSize}}
		// The log's end in the last segment it holds: free = segs - held.
		held := c.segs - c.free
		w.rbase = 100
		w.off = (w.rbase + held - 1) * segSize
		if got := w.ringFree(); got != c.free {
			t.Fatalf("%s: setup: %d free, want %d", c.name, got, c.free)
		}
		if got := w.ringLow(); got != c.low {
			t.Errorf("%s: low %v, want %v", c.name, got, c.low)
		}
	}
}
