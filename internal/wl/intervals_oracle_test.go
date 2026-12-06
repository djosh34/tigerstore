package wl

import (
	"bytes"
	"fmt"
	"math/rand/v2"
	"testing"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"
)

// oldIntervals is #689's intervals, kept as the oracle of the faster
// check (#968's review). It was etcd's checkIntervals for a Txn's branch: no key is put
// twice, nor put and deleted, in the branch and the Txns nested in it,
// but for a key a nested Txn puts in both of its branches, of which only
// one runs. A branch with no nested Txn, a Kubernetes write's, is checked
// pair by pair without allocating; one with nested Txns takes etcd's
// steps (nestedIntervals).
func oldIntervals(msg []byte, branch int) error {
	nested := false
	for m := msg; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return badRequest(err)
		}
		m = rest
		if num == branch {
			if onum, _, _, _, _, err := field(p); err == nil && onum == 4 {
				nested = true
			}
		}
	}
	if nested {
		_, _, err := oldNestedIntervals(msg, branch)
		return err
	}
	// Each put against the other puts and the deletes of the branch.
	i := -1
	for m := msg; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return badRequest(err)
		}
		m = rest
		if num != branch {
			continue
		}
		i++
		onum, _, _, op, _, err := field(p)
		if err != nil || onum != 2 {
			continue
		}
		var r putReq
		if err := parsePut(op, &r); err != nil {
			return badRequest(err)
		}
		j := -1
		for o := msg; len(o) > 0; {
			num, _, _, q, rest, err := field(o)
			if err != nil {
				return badRequest(err)
			}
			o = rest
			if num != branch {
				continue
			}
			if j++; j == i {
				continue
			}
			onum, _, _, op2, _, err := field(q)
			if err != nil {
				continue
			}
			switch onum {
			case 2:
				var r2 putReq
				if err := parsePut(op2, &r2); err != nil {
					return badRequest(err)
				}
				if bytes.Equal(r.key, r2.key) {
					return invalid(msgDuplicateKey)
				}
			case 3:
				var d delReq
				if err := parseDel(op2, &d); err != nil {
					return badRequest(err)
				}
				if overlaps(r.key, d.key, d.end) {
					return invalid(msgDuplicateKey)
				}
			}
		}
	}
	return nil
}

// oldNestedIntervals is #689's nestedIntervals, the oracle's: etcd's checkIntervals itself, for a branch with
// nested Txns: it returns the keys the branch puts and the ranges it
// deletes.
func oldNestedIntervals(msg []byte, branch int) (map[string]bool, [][2][]byte, error) {
	type op struct {
		kind int
		body []byte
	}
	var ops []op
	for m := msg; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return nil, nil, badRequest(err)
		}
		m = rest
		if num != branch {
			continue
		}
		onum, _, _, body, _, err := field(p)
		if err != nil {
			return nil, nil, badRequest(err)
		}
		ops = append(ops, op{onum, body})
	}
	var dels [][2][]byte
	deleted := func(k string) bool {
		for _, d := range dels {
			if overlaps([]byte(k), d[0], d[1]) {
				return true
			}
		}
		return false
	}
	for _, o := range ops {
		if o.kind == 3 {
			var r delReq
			if err := parseDel(o.body, &r); err != nil {
				return nil, nil, badRequest(err)
			}
			dels = append(dels, [2][]byte{r.key, r.end})
		}
	}
	puts := map[string]bool{}
	for _, o := range ops {
		if o.kind != 4 {
			continue
		}
		putsThen, delsThen, err := oldNestedIntervals(o.body, 2)
		if err != nil {
			return nil, nil, err
		}
		putsElse, delsElse, err := oldNestedIntervals(o.body, 3)
		if err != nil {
			return nil, nil, err
		}
		for k := range putsThen {
			if puts[k] || deleted(k) {
				return nil, nil, invalid(msgDuplicateKey)
			}
			puts[k] = true
		}
		for k := range putsElse {
			if (puts[k] && !putsThen[k]) || deleted(k) {
				return nil, nil, invalid(msgDuplicateKey)
			}
			puts[k] = true
		}
		dels = append(append(dels, delsThen...), delsElse...)
	}
	for _, o := range ops {
		if o.kind != 2 {
			continue
		}
		var r putReq
		if err := parsePut(o.body, &r); err != nil {
			return nil, nil, badRequest(err)
		}
		k := string(r.key)
		if puts[k] || deleted(k) {
			return nil, nil, invalid(msgDuplicateKey)
		}
		puts[k] = true
	}
	return puts, dels, nil
}

// ivTxnBytes is a TxnRequest of the ops in then and els, marshalled.
func ivTxnBytes(t *testing.T, then, els []*etcdserverpb.RequestOp) []byte {
	t.Helper()
	b, err := proto.Marshal(&etcdserverpb.TxnRequest{Success: then, Failure: els})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func ivPut(k string) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestPut{RequestPut: &etcdserverpb.PutRequest{Key: []byte(k)}}}
}

func ivDel(k, end string) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestDeleteRange{RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{Key: []byte(k), RangeEnd: []byte(end)}}}
}

func ivTxn(then, els []*etcdserverpb.RequestOp) *etcdserverpb.RequestOp {
	return &etcdserverpb.RequestOp{Request: &etcdserverpb.RequestOp_RequestTxn{RequestTxn: &etcdserverpb.TxnRequest{Success: then, Failure: els}}}
}

// sameIntervals checks msg's branches with intervals and with #689's
// oldIntervals, the oracle, and fails unless both give the same error.
func sameIntervals(t *testing.T, name string, msg []byte) {
	t.Helper()
	for branch := 2; branch <= 3; branch++ {
		got, want := intervals(msg, branch), oldIntervals(msg, branch)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s, branch %d: intervals gave %v, the oracle %v", name, branch, got, want)
		}
	}
}

// TestIntervalsMatchesTheOldCheck is #968's review: the faster duplicate
// check (flatIntervals, nestedIntervals over a delIndex) gives the errors
// #689's pair-by-pair check gave, on a table of cases and on small random
// Txns from a fixed seed, nested ones included, every branch taking the
// faster path (intervalsPairs 0) and the pair path.
func TestIntervalsMatchesTheOldCheck(t *testing.T) {
	type op = *etcdserverpb.RequestOp
	cases := []struct {
		name      string
		then, els []op
	}{
		{"distinct puts", []op{ivPut("a"), ivPut("b")}, nil},
		{"a key put twice", []op{ivPut("a"), ivPut("a")}, nil},
		{"a put in a deleted range", []op{ivPut("b"), ivDel("a", "c")}, nil},
		{"a put at a range's end", []op{ivPut("c"), ivDel("a", "c")}, nil},
		{"a put on a deleted key", []op{ivPut("a"), ivDel("a", "")}, nil},
		{"a range ending at \\x00", []op{ivPut("b"), ivDel("a", "\x00")}, nil},
		{"an empty range", []op{ivPut("b"), ivDel("c", "a")}, nil},
		{"touching ranges", []op{ivPut("b"), ivDel("a", "b"), ivDel("b", "c")}, nil},
		{"puts in both branches of a nested Txn", []op{ivTxn([]op{ivPut("a")}, []op{ivPut("a")})}, nil},
		{"a nested put and a put", []op{ivTxn([]op{ivPut("a")}, nil), ivPut("a")}, nil},
		{"a nested else put after a put of the then", []op{ivTxn([]op{ivPut("a")}, nil), ivTxn(nil, []op{ivPut("a")})}, nil},
		{"a nested delete and a put", []op{ivTxn([]op{ivDel("a", "c")}, nil), ivPut("b")}, nil},
		{"a nested put and a delete", []op{ivTxn([]op{ivPut("b")}, nil), ivDel("a", "c")}, nil},
		{"two levels", []op{ivTxn([]op{ivTxn([]op{ivPut("a")}, []op{ivDel("b", "")})}, nil), ivPut("b")}, nil},
		{"the else branch", nil, []op{ivPut("a"), ivPut("a")}},
	}
	was := intervalsPairs
	t.Cleanup(func() { intervalsPairs = was })
	for _, pairs := range []int{0, was} {
		intervalsPairs = pairs
		for _, c := range cases {
			sameIntervals(t, c.name, ivTxnBytes(t, c.then, c.els))
		}
	}
	keys := []string{"", "a", "b", "c", "d", "\x00", "a\x00"}
	rng := rand.New(rand.NewPCG(968, 1))
	var ops func(depth int) []op
	ops = func(depth int) []op {
		var out []op
		for range rng.IntN(6) {
			switch k := rng.IntN(10); {
			case k < 5:
				out = append(out, ivPut(keys[rng.IntN(len(keys))]))
			case k < 8 || depth == 0:
				end := ""
				if rng.IntN(2) == 0 {
					end = keys[rng.IntN(len(keys))]
				}
				out = append(out, ivDel(keys[rng.IntN(len(keys))], end))
			default:
				out = append(out, ivTxn(ops(depth-1), ops(depth-1)))
			}
		}
		return out
	}
	for _, pairs := range []int{0, was} {
		intervalsPairs = pairs
		for i := range 20000 {
			sameIntervals(t, fmt.Sprintf("random Txn %d (pairs %d)", i, pairs), ivTxnBytes(t, ops(2), ops(2)))
		}
	}
}

// TestADelIndexAnswersAsOverlaps is #968's review (Opus 9): a delIndex of
// many deletes, single keys and ranges overlapping, touching, inverted,
// empty and given in any order, answers for every key as overlaps does
// over the deletes one by one.
func TestADelIndexAnswersAsOverlaps(t *testing.T) {
	alphabet := []string{"", "a", "aa", "ab", "b", "ba", "c", "d", "\x00", "a\x00", "b\x00", "\xff"}
	rng := rand.New(rand.NewPCG(968, 2))
	for round := range 2000 {
		var x delIndex
		var dels [][2][]byte
		for range 1 + rng.IntN(40) {
			start := []byte(alphabet[rng.IntN(len(alphabet))])
			var end []byte
			if rng.IntN(3) > 0 {
				end = []byte(alphabet[rng.IntN(len(alphabet))])
			}
			x.add(start, end)
			dels = append(dels, [2][]byte{start, end})
		}
		for _, k := range alphabet {
			want := false
			for _, d := range dels {
				want = want || overlaps([]byte(k), d[0], d[1])
			}
			if got := x.has([]byte(k)); got != want {
				t.Fatalf("round %d: key %q in deletes %q: delIndex says %v, overlaps %v", round, k, dels, got, want)
			}
		}
	}
}
