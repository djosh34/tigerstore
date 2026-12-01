package main

import (
	"errors"
	"strings"
	"testing"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"

	"github.com/djosh34/tigerstore/internal/k8ssize"
)

func TestExpectedValues(t *testing.T) {
	w := &workload{}
	for i, b := range k8ssize.Buckets {
		for range b.Count {
			w.rows = append(w.rows, i)
		}
	}
	w.objects = len(w.rows)
	var size int
	for i := range w.objects {
		v := w.value(i)
		size += len(v)
		if err := w.check([]byte(w.key(i)), v); err != nil {
			t.Fatal(err)
		}
		if i > 0 && len(w.value(i-1)) == len(v) {
			if err := w.check([]byte(w.key(i)), w.value(i-1)); err == nil {
				t.Fatalf("another key's value accepted for %s", w.key(i))
			}
		}
	}
	if w.objects != 6345 || size != 9253583 {
		t.Fatalf("histogram changed: %d objects, %d bytes", w.objects, size)
	}
}

// pastRAMWorkload is a workload of the measured mix at scale, without a
// cluster.
func pastRAMWorkload(scale int) *workload {
	w := &workload{scale: scale}
	for i, b := range k8ssize.Buckets {
		for range b.Count {
			w.rows = append(w.rows, i)
		}
	}
	return w
}

// The preload's values scale whole (#1036's ruling (a)): the same mix, each
// value scale times its size, and every one still checks.
func TestScaledValues(t *testing.T) {
	w := pastRAMWorkload(4)
	w.objects = len(w.rows)
	size := 0
	for i := range w.objects {
		v := w.value(i)
		size += len(v)
		if err := w.check([]byte(w.key(i)), v); err != nil {
			t.Fatal(err)
		}
	}
	if size != 4*9253583 {
		t.Fatalf("scaled by 4, the mix holds %d value bytes, want %d", size, 4*9253583)
	}
}

// A preload Txn stays well within the servers' 1.5 MiB request limit at
// any scale the capacity jobs use: 64 values of the mix, scaled by 4, took
// up to 4.9 MB, which both servers refuse.
func TestAPreloadBatchStaysWithinTheRequestLimit(t *testing.T) {
	for _, scale := range []int{1, 4} {
		w := pastRAMWorkload(scale)
		most, count := int64(0), 0
		for first := 0; first < len(w.rows); {
			n, bytes := w.batch(first)
			if n < 1 || n > batchObjects || (n > 1 && bytes > batchBytes) {
				t.Fatalf("scale %d: the batch from %d writes %d objects of %d bytes", scale, first, n, bytes)
			}
			most, count, first = max(most, bytes), count+1, first+n
		}
		t.Logf("scale %d: %d batches over the mix, the largest %d value bytes", scale, count, most)
	}
}

// NOSPACE from a server with a memory budget and no NOSPACE alarm raised
// fails the run naming the key cap and the budget, in the words
// scripts/past-ram.py's KEY_CAP_REFUSAL matches (#1036's rulings (a) and
// (1)); with the alarm raised, or unread, it is not the key cap; anything
// else, or a server with no budget, passes its error through.
func TestAPreloadRefusedByTheKeyCapSaysSo(t *testing.T) {
	w := pastRAMWorkload(4)
	w.cfg.budget, w.objects, w.live = 587202560, 791168, 1153513939
	err := w.preloadFailure(rpctypes.ErrNoSpace, noAlarm)
	const marker = "with no NOSPACE alarm raised: tigerstore's key cap, at its memory budget of "
	if !strings.Contains(err.Error(), marker) || !strings.HasSuffix(err.Error(), ": "+rpctypes.ErrNoSpace.Error()) {
		t.Fatalf("the refusal %q is not in past-ram.py's KEY_CAP_REFUSAL form", err)
	}
	for _, alarm := range []alarmState{alarmRaised, alarmUnknown} {
		if got := w.preloadFailure(rpctypes.ErrNoSpace, alarm); strings.Contains(got.Error(), "key cap,") || !errors.Is(got, rpctypes.ErrNoSpace) {
			t.Fatalf("with the alarm state %d, the refusal says %q", alarm, got)
		}
	}
	for _, want := range []string{"key cap", "587202560", "791168 objects", "-value-scale 4"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("the refusal says %q, without %q", err, want)
		}
	}
	if !errors.Is(err, rpctypes.ErrNoSpace) {
		t.Fatalf("the refusal %q lost its NOSPACE", err)
	}
	other := errors.New("rpc error: code = Unavailable desc = error reading from server: EOF")
	if got := w.preloadFailure(other, noAlarm); got.Error() != other.Error() {
		t.Fatalf("an unrelated failure became %q", got)
	}
	w.cfg.budget = 0
	if got := w.preloadFailure(rpctypes.ErrNoSpace, noAlarm); got.Error() != rpctypes.ErrNoSpace.Error() {
		t.Fatalf("with no budget, NOSPACE became %q", got)
	}
}

// verify's scans each stay within batchBytes of values (but a single
// object): 128 configmaps of the mix scaled by 4 took up to several MB a
// reply, eight scans at once, which tigerstore refused as too many
// requests past the client's room (#1036's dispatched ci, the proof and
// cache jobs' verify).
func TestVerifyScansStayWithinTheBatchBytes(t *testing.T) {
	for _, scale := range []int{1, 4} {
		w := pastRAMWorkload(scale)
		w.objects = 3 * len(w.rows)
		next, most := 0, int64(0)
		for _, span := range w.spans() {
			if span[0] != next || span[1] <= span[0] || span[1]-span[0] > 128 {
				t.Fatalf("scale %d: span %v after %d", scale, span, next)
			}
			var bytes int64
			for i := span[0]; i < span[1]; i++ {
				if w.bucket(i).Resource != w.bucket(span[0]).Resource {
					t.Fatalf("scale %d: span %v crosses resources", scale, span)
				}
				bytes += int64(len(w.value(i)))
			}
			if span[1]-span[0] > 1 && bytes > batchBytes {
				t.Fatalf("scale %d: span %v holds %d value bytes, past %d", scale, span, bytes, batchBytes)
			}
			next, most = span[1], max(most, bytes)
		}
		if next != w.objects {
			t.Fatalf("scale %d: the spans end at %d of %d objects", scale, next, w.objects)
		}
		t.Logf("scale %d: the largest span %d value bytes", scale, most)
	}
}
