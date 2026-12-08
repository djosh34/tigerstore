package wl

import (
	"errors"
	"testing"
)

// A committed entry with data that is not a batch stops the node (#1044):
// only damaged bytes get there, and skipped, the node served a store one
// write behind its peers with nothing said. The apply's error ends the
// loop (ready).
func TestAnEntryThatIsNoBatchStopsTheApply(t *testing.T) {
	n := &node{}
	err := n.applyBatch([]byte("a batch whose bytes were overwritten"), 9, 0)
	if !errors.Is(err, ErrNotABatch) {
		t.Fatalf("applyBatch of damaged bytes gave %v, want ErrNotABatch", err)
	}
}

// emptyBatch is the data of a batch of no ops that node 2 proposed as its
// sequence seq: what a test's entry holds that only has to apply.
func emptyBatch(seq byte) string {
	b := make([]byte, batchHdr)
	b[0], b[4] = 2, seq
	copy(b[17:], magic)
	return string(b)
}
