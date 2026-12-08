package wl

import "testing"

// A Txn's range reads nothing once the Txn's reply is already too large
// (#1135). Before, each later range sorted other than by value was still
// scanned and sorted for a reply that is refused, and one past the sort's
// room turned the refusal's message from the reply's size into the
// sort's.
func TestATxnsRangeStopsOnceItsReplyIsTooLarge(t *testing.T) {
	n := txnRangeStore(t, 128<<20, 8, 16)
	scanned := 0
	n.testTxnScanned = func() { scanned++ }
	tr := txnRun{reply: true}
	tr.sized(replyRoom + 1)
	r := rangeReq{key: []byte("/a/"), end: []byte("/b"), sortTarget: sortByMod, sortOrder: sortDescend}
	count, more, err := n.txnRange(&tr, &r)
	if err != nil || count != 0 || more || len(tr.kvs) != 0 {
		t.Fatalf("a range of a Txn already too large: count %d, more %v, %d records, %v; want nothing", count, more, len(tr.kvs), err)
	}
	if scanned != 0 {
		t.Errorf("it scanned %d keys for a reply that is refused, want none", scanned)
	}
	if tr.selFull || tr.sortRoom != nil || tr.byValue || tr.size != replyRoom+1 {
		t.Errorf("the refusal changed: selFull %v, sortRoom %v, byValue %v, size %d; want the first range's size, %d", tr.selFull, tr.sortRoom != nil, tr.byValue, tr.size, replyRoom+1)
	}
}
