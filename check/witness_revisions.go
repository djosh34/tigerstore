package check

import (
	"cmp"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"slices"
	"sort"
	"strings"

	"github.com/djosh34/tigerstore/history"
)

// fromRevisions builds the order from the revisions clients saw, revision
// by revision. The writer of a revision is the acked op that wrote it, or
// the ambiguous one whose value a client saw at it. A revision with
// neither is a gap: some ambiguous mutation, or an acked revoke, wrote it
// unseen. A depth-first search tries the candidates in call order,
// and goes back to the last gap when a later revision cannot be explained.
// A candidate must change exactly the keys that no client saw unchanged
// across the gap.
//
// Acked mutations that did not write their header revision (grants,
// compactions, revokes of leases without keys) follow its writer in call
// order. Ambiguous ones of those kinds go in only when a later answer
// needs them, after every answer that needs them left out.
func (w *witness) fromRevisions() error {
	r := newRevisionOrder(w)
	w.search = r
	if w.testRevision != nil {
		w.testRevision(r)
	}
	if err := r.index(); err != nil {
		return err
	}
	return r.search()
}

func newRevisionOrder(w *witness) *revisionOrder {
	return &revisionOrder{
		w:     w,
		first: w.live.rev,
		alive: map[int64]int64{}, grants: map[int64]grantCount{}, grantsOf: map[int64][]int{}, revokesOfLease: map[int64][]int{}, resolved: map[int64]int{}, reserved: map[int]int64{}, lives: map[string][]lifeTo{}, covered: map[string][]span{}, used: make([]bool, len(w.h.Ops)), ready: make([]bool, len(w.h.Ops)), lb: make([]int64, len(w.h.Ops)),
		counts: map[int64][]count{},
	}
}

// grantCount has the same eight-byte map payload as the previous int.
// n saturates at two: only uniqueness matters. op is the sole grant's
// identity, or a negative sentinel; histories beyond int32 use the
// conservative path rather than truncating an operation identity.
type grantCount struct{ n, op int32 }

const (
	imageGrant   = -1
	unknownGrant = -2
)

func (r *revisionOrder) countGrant(id int64, op int) {
	g := r.grants[id]
	if g.n < 2 {
		g.n++
	}
	g.op = unknownGrant
	if op >= imageGrant && op <= math.MaxInt32 {
		g.op = int32(op)
	}
	r.grants[id] = g
}

// revisionOrder is the state of fromRevisions.
type revisionOrder struct {
	w *witness
	// first is the revision the history starts from: 1, or its start's.
	first int64
	// writers are the acked ops that wrote each revision, and revokes the
	// acked revokes at each header revision, which may have written it.
	// writers holds each one's op plus one, 0 for none (writer); revokes,
	// others and seen are kept by revision, not in maps (byRev).
	writers []int
	revokes [][]int
	// others are the acked mutations that changed no key, by header
	// revision, in call order. seen are the acked ops that changed
	// nothing, by header revision.
	others [][]int
	seen   [][]int
	// ackedByCall are the acked ops but serializable reads, in call order
	// (lowerBounds).
	ackedByCall []int
	// limit is the highest revision any order can reach, and outOfRange
	// the failure for the first a client saw beyond it (checkRange).
	limit      int64
	outOfRange error
	// ambiguous are the ambiguous mutations, and lb the highest revision
	// returned before each was called: it writes no revision up to it.
	ambiguous []int
	lb        []int64
	// alive is, per lease, the highest revision at which an answer shows
	// it in use: an acked put with it wrote that revision, a key a
	// client saw still had it there, or an acked revoke needed it alive
	// before taking it away. An ambiguous revoke writes a later revision,
	// unless the ID was granted more than once (grants).
	alive  map[int64]int64
	grants map[int64]grantCount
	// grantsOf are the ambiguous grants of each lease ID (fitsGranted),
	// and revokesOfLease its ambiguous revokes; writing are the ambiguous
	// ops but the revokes (candidates).
	grantsOf       map[int64][]int
	revokesOfLease map[int64][]int
	writing        []int
	// returns and highest are the return times of the acked ops, in
	// order, and the highest header revision of those up to each; calls
	// and lowest their call times, in order, and the lowest header
	// revision of those from each on.
	returns, highest []int64
	calls, lowest    []int64
	// resolved are the ambiguous ops that a client saw write a revision,
	// and reserved the same by op: no other revision's candidate.
	resolved map[int64]int
	reserved map[int]int64
	// covered are, per key, the revisions at which a client saw it
	// unchanged.
	covered map[string][]span
	// lives are, per key, the lives clients saw it in: created at c, last
	// written at m with version v, still so at to. note gathers them in
	// noted, by m, and index sorts them by key. created, written and
	// deleted list, per revision, the keys, by their index, a client saw
	// it create, write or delete: the writer of that revision must. They
	// are kept by revision, not in maps: on a busy history the maps' cost
	// per op grew with their size (#499).
	lives map[string][]lifeTo
	noted [][]seenLife
	// notedAt deduplicates observations of a life without scanning all the
	// keys written at its revision. It is dropped with noted after indexing.
	notedAt                   map[lifeOf]int
	created, written, deleted [][]int
	// optional are the ambiguous mutations that change no key and that a
	// later answer needs, by the revision from which they may go, in call
	// order.
	optional []optional
	used     []bool
	// mutations are the acked mutations by return time, which an
	// optional one must follow if they returned before its call, and
	// ready the optional ones whose mutations are all placed.
	mutations []int
	ready     []bool
	// placedPrefix is how many of mutations, from the first, are placed
	// in the order, as far as isReady has looked; dues indexes the
	// optional mutations not used yet (dueIndex). restore drops both.
	placedPrefix int
	dues         *dueIndex
	// dueWork retains late due sets and their call order across queries.
	// Inner work shares a poll every 64 items, even when classes mix.
	// budgetLeft weighs that work separately in 1/16,384-step units.
	dueWork    *dueWork
	workLeft   uint8
	budgetLeft uint16
	// diagnosticLeft carries paid-for JSON bytes across writes and across
	// messages, so small explanations do not each round up to a whole step.
	diagnosticLeft int
	// counts are, per revision, how many keys of a range clients saw
	// then, and countRevs those revisions in order. putRevs and delRevs
	// are, per key, the revisions whose acked writer may create or delete
	// it, in order, and putters and deleters the ambiguous mutations that
	// may, in op-index order; revokers are the revokes, which may delete
	// any key (reachable).
	counts            map[int64][]count
	countRevs         []int64
	putRevs, delRevs  [][]int64
	putters, deleters [][]int
	revokers          []int
	// revokeRevs are the revisions of the acked revokes, in order, and
	// revokesByLB the ambiguous ones by their lower bounds, of which the
	// first revokePrefix are used (mayRevoke).
	revokeRevs   []int64
	revokesByLB  []int
	revokePrefix int
	// room bounds the writes the revisions ahead need together
	// (roomReachable).
	room *room
	// survives holds static image-survival deadlines, never branch state.
	survives      map[string]int64
	survivalItems int64
	// top is the highest revision any client saw.
	top int64
	// failure is the failure at the highest revision reached, and at its
	// revision.
	failure error
	at      int64
	// rev is the revision the search is at, stack its open gaps, and
	// backs how often it went back to one.
	rev   int64
	stack []*frame
	backs int
	// indexed distinguishes a stop in the index from one in the search.
	indexed      bool
	indexStopped bool
	indexLeft    uint8
	// Tests can substitute the pre-eligibility query and record every search
	// turn, candidate, application and restore. Both are nil in normal runs.
	testDueQuery    func(call, rev, from int64, yield func(optional) bool)
	testTrace       func(phase string, op int)
	testSaveUsed    func(*mark)
	testRestoreUsed func(mark)
	testKeepPopped  bool
	testNoSoleGrant bool
	testNoSurvival  bool
	testSurvival    func(op int, rev int64, key string)
	testSoleGrant   func(put, grant int)
	testRejection   func(rev int64, err error)
	// Test-only, nil in production: observe completed creator queries and
	// the decisive failed count before its borrowed trial state is undone.
	testCreate       func(s *state, k int, rev int64, skip int) func(possible bool)
	testCountFailure func(s *state, skip int, c count, sure, maybe int64)
	// The certificate oracle replays an isolated witness with independent
	// pre-certificate enumeration, never the fused candidate slice.
	testCandidates         func(int64) []int
	testNoEventCertificate bool
	testCertificate        func(int64, eventCertificate, []int)
}

// progress says where the search is, for the report of a timeout. A
// rejection of an earlier branch is not a failure of the unfinished search.
func (r *revisionOrder) progress() string {
	if !r.indexed {
		return "the revision index was being built"
	}
	var b strings.Builder
	fmt.Fprintf(&b, "the search was at revision %d of %d with %d gaps open and had gone back %d times", r.rev, r.top, len(r.stack), r.backs)
	for _, f := range r.stack[max(0, len(r.stack)-3):] {
		fmt.Fprintf(&b, "; gap %d had tried %d of its %d candidates", f.rev, f.next, len(f.cands))
		if f.next > 0 && f.next <= len(f.cands) {
			fmt.Fprintf(&b, ", the last %s", r.w.describeBrief(f.cands[f.next-1]))
		}
	}
	return b.String()
}

// optional is an ambiguous mutation that changes no key and may go in
// from revision from on, once the first after acked mutations by return
// time are placed: those that returned before its call. A late one, an
// expiry that a rejection found gone by time gone, goes in as late as
// that allows: before the event of the first op called after gone, and
// by the end of revision by, the lowest header revision of an acked op
// called after gone.
type optional struct {
	op    int
	from  int64
	after int
	late  bool
	gone  int64
	by    int64
	// follow are acked ops that must be placed before it. reads are the
	// acked reads below a compaction's revision, which must still find
	// their answers in the order built before it goes in.
	follow []int
	reads  []int
}

// life is what one observation of a key shows: created at c, last
// written at m, with version v.
type life struct{ c, m, v int64 }

// lifeTo is a life seen still so at revision to.
type lifeTo struct {
	life
	to int64
}

// seenLife is a life of key k, by its index, seen still so at to.
type seenLife struct {
	k int
	lifeTo
}

// byRev returns revs at rev, or nothing outside them. The tables by
// revision start at the history's first revision, not at 0, so that a
// start near the revision limit takes no more room than one at 1 (#768).
func (r *revisionOrder) byRev(revs [][]int, rev int64) []int {
	if rev < r.first || rev-r.first >= int64(len(revs)) {
		return nil
	}
	return revs[rev-r.first]
}

// checkRange reports whether no order rules revision rev out, from 0 to
// limit, and keeps the first it rules out as outOfRange.
func (r *revisionOrder) checkRange(rev int64) bool {
	if rev >= 0 && rev <= r.limit {
		return true
	}
	if r.outOfRange == nil {
		r.outOfRange = fmt.Errorf("a client saw revision %d, which no order of the history's writes reaches: they make at most revision %d", rev, r.limit)
	}
	return false
}

// writer returns the acked op that wrote revision rev, if any.
func (r *revisionOrder) writer(rev int64) (int, bool) {
	if rev < r.first || rev-r.first >= int64(len(r.writers)) || r.writers[rev-r.first] == 0 {
		return 0, false
	}
	return r.writers[rev-r.first] - 1, true
}

// setWriter notes acked op i as the writer of revision rev. Below the
// history's first revision, which the search never reaches, it notes
// nothing, as add.
func (r *revisionOrder) setWriter(rev int64, i int) {
	if rev < r.first {
		return
	}
	r.writers = at(r.writers, rev-r.first)
	r.writers[rev-r.first] = i + 1
}

// add appends v to revs at rev, which it grows to hold. The search goes
// from the history's first revision up, and reads the tables only there
// (byRev): one below it, such as a key's creation before the start, is
// left out.
func (r *revisionOrder) add(revs [][]int, rev int64, v int) [][]int {
	if rev < r.first {
		return revs
	}
	revs = at(revs, rev-r.first)
	revs[rev-r.first] = append(revs[rev-r.first], v)
	return revs
}

// at grows s to hold index i.
func at[T any](s []T, i int64) []T {
	if n := int(i) + 1; n > len(s) {
		// Grown in place, without a slice of the zeros to add.
		s = slices.Grow(s, n-len(s))[:n]
	}
	return s
}

// count is what an answer showed of the keys lo to hi of the key set at
// revision rev: that n of them existed.
type count struct {
	rev    int64
	lo, hi int
	n      int64
}

// span is the revisions after lo up to hi.
type span struct{ lo, hi int64 }

// index sorts the ops into the maps of r.
func (r *revisionOrder) index() error {
	defer func() { r.w.sorter.step = nil }()
	r.w.sorter.step = r.indexStep
	h := r.w.h
	// Each revision past the first takes a write, so none above limit
	// can be in any order; the indexes by revision rely on it. The first
	// is the start's, if the history has one.
	r.limit = r.first
	for i := range h.Ops {
		if r.indexStep() {
			return ErrWitnessTimeout
		}
		// No revision passes the int64 limit (#768).
		if r.indexMutates(h.Ops[i].Req) && r.limit < math.MaxInt64 {
			r.limit++
		}
	}
	values := map[[2]string][]int{}
	for i := range h.Ops {
		if r.indexStep() {
			return ErrWitnessTimeout
		}
		op := &h.Ops[i]
		if op.Resp != nil {
			if !r.checkRange(op.Resp.Revision) {
				return fmt.Errorf("%s: %w", r.w.describeBrief(i), r.outOfRange)
			}
			r.top = max(r.top, op.Resp.Revision)
		}
		switch {
		case op.Req.Range != nil && op.Req.Range.Serializable:
		case op.Resp != nil && r.indexBumps(op):
			if j, ok := r.writer(op.Resp.Revision); ok {
				return fmt.Errorf("%s and op %d both wrote revision %d", r.w.describeBrief(i), j, op.Resp.Revision)
			}
			r.setWriter(op.Resp.Revision, i)
		case op.Resp != nil && op.Req.LeaseRevoke != nil:
			r.revokes = r.add(r.revokes, op.Resp.Revision, i)
		case op.Resp != nil && r.indexMutation(op):
			r.others = r.add(r.others, op.Resp.Revision, i)
		case op.Resp != nil:
			r.seen = r.add(r.seen, op.Resp.Revision, i)
		case op.Err.Ambiguous && r.indexMutates(op.Req):
			if g := op.Req.LeaseGrant; g != nil && g.ID == 0 {
				// Nobody learned its ID, so no answer depends on it.
				continue
			}
			r.ambiguous = append(r.ambiguous, i)
			if l := op.Req.LeaseRevoke; l != nil {
				r.revokesOfLease[l.ID] = append(r.revokesOfLease[l.ID], i)
			} else {
				r.writing = append(r.writing, i)
			}
			if g := op.Req.LeaseGrant; g != nil {
				r.grantsOf[g.ID] = append(r.grantsOf[g.ID], i)
			}
			for p := range r.indexPuts(op.Req) {
				kv := [2]string{p.Key, p.Value}
				values[kv] = append(values[kv], i)
			}
		}
	}
	for _, ops := range r.others {
		if r.indexStep() {
			return ErrWitnessTimeout
		}
		r.byCall(ops)
	}
	r.lowerBounds()
	if r.indexStopped {
		return ErrWitnessTimeout
	}
	if err := r.inRealTime(); err != nil {
		return err
	}
	// The start's leases were granted before the history.
	if h.Start != nil {
		for _, id := range h.Start.Leases {
			if r.indexStep() {
				return ErrWitnessTimeout
			}
			r.countGrant(id, imageGrant)
		}
	}
	for i := range h.Ops {
		if r.indexStep() {
			return ErrWitnessTimeout
		}
		op := &h.Ops[i]
		if op.Resp != nil && op.Req.Put != nil && op.Req.Put.Lease != 0 {
			r.alive[op.Req.Put.Lease] = max(r.alive[op.Req.Put.Lease], op.Resp.Revision)
		}
		if op.Resp != nil && op.Req.LeaseRevoke != nil {
			// A successful revoke still found its lease alive. With no
			// other grant of the ID, no expiry can precede it, including
			// at its header revision: an ambiguous revoke of the same
			// lease ID cannot write the acked revoke's header revision
			// (another lease's expiry may). The image's expiries
			// are called at the start, so trying one of these first left
			// every order of the other gaps to fail at this revoke (#867).
			id := op.Req.LeaseRevoke.ID
			r.alive[id] = max(r.alive[id], op.Resp.Revision)
		}
		if g := op.Req.LeaseGrant; g != nil {
			id := g.ID
			if op.Resp != nil && op.Resp.LeaseGrant != nil {
				id = op.Resp.LeaseGrant.ID
			}
			grant := i
			if op.Err != nil && !op.Err.Ambiguous {
				grant = unknownGrant
			}
			r.countGrant(id, grant)
		}
	}
	// What clients saw: a key unchanged over a span, and the writer of a
	// value, if they saw the value, and the leases still in use.
	saw := func(kv history.KeyValue, unchangedTo int64, valued bool) {
		if r.indexStep() {
			return
		}
		if kv.Lease != 0 {
			r.alive[kv.Lease] = max(r.alive[kv.Lease], unchangedTo)
		}
		if kv.ModRevision < unchangedTo {
			r.covered[kv.Key] = append(r.covered[kv.Key], span{kv.ModRevision, unchangedTo})
		}
		r.note(kv, unchangedTo)
		r.top = max(r.top, kv.ModRevision)
		// A value of the start, or before it, has no writer in the history.
		if _, ok := r.writer(kv.ModRevision); ok || kv.ModRevision <= r.first || !valued {
			return
		}
		ops := values[[2]string{kv.Key, kv.Value}]
		if len(ops) != 1 {
			return
		}
		if j, ok := r.resolved[kv.ModRevision]; ok && j != ops[0] {
			// Two values seen at one revision: let the search decide.
			r.resolved[kv.ModRevision] = -1
			return
		}
		r.resolved[kv.ModRevision] = ops[0]
	}
	for i := range h.Ops {
		if r.indexStep() {
			return ErrWitnessTimeout
		}
		r.observed(&h.Ops[i], saw)
	}
	for _, wt := range h.Watches {
		if r.indexStep() {
			return ErrWitnessTimeout
		}
		for _, resp := range wt.Responses {
			if r.indexStep() {
				return ErrWitnessTimeout
			}
			for _, e := range resp.Events {
				if r.indexStep() {
					return ErrWitnessTimeout
				}
				if e.PrevKV != nil {
					saw(*e.PrevKV, e.Revision()-1, true)
				}
				if e.Type == history.EventPut {
					saw(e.KV, e.Revision(), true)
				} else if r.checkRange(e.Revision()) {
					// -1 for a key no request puts (note).
					r.deleted = r.add(r.deleted, e.Revision(), r.w.live.index(e.KV.Key))
				}
			}
		}
	}
	if r.indexStopped {
		return ErrWitnessTimeout
	}
	if r.outOfRange != nil {
		return r.outOfRange
	}
	for _, ls := range r.noted {
		if r.indexStep() {
			return ErrWitnessTimeout
		}
		for _, l := range ls {
			if r.indexStep() {
				return ErrWitnessTimeout
			}
			key := r.w.live.keys[l.k]
			r.lives[key] = append(r.lives[key], l.lifeTo)
		}
	}
	// An ambiguous op seen writing multiple revisions holds none for sure.
	// Count first, then remove only the current entry in a separate pass.
	// Removing pairs during map traversal left an order-dependent survivor
	// when three or more revisions named the same op.
	revOf := map[int]int{}
	for rev, i := range r.resolved {
		if r.indexStep() {
			return ErrWitnessTimeout
		}
		if i < 0 {
			delete(r.resolved, rev)
			continue
		}
		revOf[i]++
	}
	for rev, i := range r.resolved {
		if r.indexStep() {
			return ErrWitnessTimeout
		}
		if revOf[i] > 1 {
			delete(r.resolved, rev)
			continue
		}
		r.reserved[i] = rev
	}
	// Each key's spans have deterministic input order and are merged
	// independently. Map traversal changes neither the summed charge nor
	// another key's result; a stopped index discards all partial results.
	for k, ss := range r.covered {
		if r.indexStep() {
			return ErrWitnessTimeout
		}
		r.covered[k] = r.merge(ss)
	}
	r.indexCounts()
	if r.indexStopped {
		return ErrWitnessTimeout
	}
	r.indexSurvival()
	if r.indexStopped {
		return ErrWitnessTimeout
	}
	r.indexRoom()
	if r.indexStopped {
		return ErrWitnessTimeout
	}
	// The room index was the last to read the noted lives.
	r.noted, r.notedAt = nil, nil
	r.scheduleOptional()
	if r.indexStopped {
		return ErrWitnessTimeout
	}
	r.indexed = true
	return nil
}

// countHorizon is how many revisions ahead reachable looks.
const countHorizon = 64

// indexCounts records the counts that acked reads and deletes showed, and
// which writers may change each key. Range deletes expand to one entry per
// key they may delete; that work is charged per key, not just per request.
func (r *revisionOrder) indexCounts() {
	h, s := r.w.h, r.w.live
	add := func(rev int64, key, end string, n int64) {
		lo, hi := s.span(key, end)
		if len(r.counts[rev]) == 0 {
			// Preserve history order: a charged adaptive sort must not
			// receive the nondeterministic traversal order of a Go map.
			r.countRevs = append(r.countRevs, rev)
		}
		r.counts[rev] = append(r.counts[rev], count{rev: rev, lo: lo, hi: hi, n: n})
	}
	n := len(s.keys)
	r.putters, r.deleters, r.putRevs, r.delRevs = make([][]int, n), make([][]int, n), make([][]int64, n), make([][]int64, n)
	touch := func(i int, req history.Request) {
		acked := h.Ops[i].Resp != nil
		put := func(p *history.PutRequest) {
			if k := s.index(p.Key); k >= 0 {
				if acked {
					r.putRevs[k] = append(r.putRevs[k], h.Ops[i].Resp.Revision)
				} else {
					r.putters[k] = append(r.putters[k], i)
				}
			}
		}
		del := func(d *history.DeleteRequest) {
			lo, hi := s.span(d.Key, d.End)
			for k := lo; k < hi; k++ {
				if r.indexStep() {
					return
				}
				if acked {
					r.delRevs[k] = append(r.delRevs[k], h.Ops[i].Resp.Revision)
				} else {
					r.deleters[k] = append(r.deleters[k], i)
				}
			}
		}
		switch {
		case req.Put != nil:
			put(req.Put)
		case req.Delete != nil:
			del(req.Delete)
		case req.Txn != nil:
			for o := range req.Txn.Ops() {
				if r.indexStep() {
					return
				}
				if o.Put != nil {
					put(o.Put)
				}
				if o.Delete != nil {
					del(o.Delete)
				}
			}
		case req.LeaseRevoke != nil:
			r.revokers = append(r.revokers, i)
			if acked {
				r.revokeRevs = append(r.revokeRevs, h.Ops[i].Resp.Revision)
			}
		}
	}
	for i := range h.Ops {
		if r.indexStep() {
			return
		}
		op := &h.Ops[i]
		if r.indexMutates(op.Req) && (op.Resp != nil || op.Err.Ambiguous) {
			touch(i, r.w.reqs[i])
		}
		if op.Resp == nil {
			continue
		}
		rev := op.Resp.Revision
		switch {
		case op.Req.Range != nil && !op.Req.Range.Serializable:
			at := rev
			if op.Req.Range.Revision > 0 {
				at = op.Req.Range.Revision
			}
			add(at, op.Req.Range.Key, op.Req.Range.End, op.Resp.Range.Count)
		case op.Req.Delete != nil:
			at := rev
			if op.Resp.Delete.Deleted > 0 {
				at = rev - 1
			}
			add(at, op.Req.Delete.Key, op.Req.Delete.End, op.Resp.Delete.Deleted)
		}
	}
	for _, revs := range slices.Concat(r.putRevs, r.delRevs) {
		if r.indexStep() {
			return
		}
		indexSort(r, revs, cmp.Compare[int64])
	}
	indexSort(r, r.revokeRevs, cmp.Compare[int64])
	for range r.countRevs {
		if r.indexStep() {
			return
		}
	}
	indexSort(r, r.countRevs, cmp.Compare[int64])
}

// reachable reports whether the counts clients saw at the revisions ahead
// can still come true from s, the store right after its revision, once op
// skip is placed: in each range, the keys present that no writer left can
// delete are at most its count, and with the keys absent that a writer
// left can create, at least. Writers left are the acked writers of the
// revisions up to the count's, and the ambiguous mutations not yet placed
// that may come before it. A history whose writes no read sees for a long
// run of revisions made the search try their orders until a count far
// ahead failed them (#251).
//
// The counts of every revision within countHorizon are checked. Only the
// nearest one was before, and that one may be of other keys: in #425's
// history a delete lost a key that a count 14 revisions later needs, and
// the search tried every order of the writes in between, 15 million times
// back, before it saw that count.
func (r *revisionOrder) reachable(s *state, skip int) bool {
	if r.step() || !r.roomReachable(s, skip) {
		return false
	}
	first := sort.Search(len(r.countRevs), func(k int) bool { return r.countRevs[k] >= s.rev })
	for _, rev := range r.countRevs[first:] {
		if r.step() {
			return false
		}
		// rev is at least s.rev: the difference doesn't overflow (#768).
		if rev-s.rev > countHorizon {
			break
		}
		for _, c := range r.counts[rev] {
			if r.step() {
				return false
			}
			var sure, maybe int64
			for k := c.lo; k < c.hi; k++ {
				if r.step() {
					return false
				}
				present := s.kvs[k].Version != 0
				if present && !r.may(s, k, rev, skip, false) {
					sure++
				}
				if present || r.may(s, k, rev, skip, true) {
					maybe++
				}
			}
			if sure > c.n || maybe < c.n {
				if r.testCountFailure != nil && !r.w.stopped {
					r.testCountFailure(s, skip, c, sure, maybe)
				}
				return false
			}
		}
	}
	return true
}

// may reports whether a writer may create key k, or delete it, after s
// and up to revision rev: an acked writer of one of the revisions after
// s's, or an ambiguous mutation other than skip not yet placed whose lower
// bound is below rev and that may still write k (touches). Any revoke may
// delete a key.
func (r *revisionOrder) may(s *state, k int, rev int64, skip int, create bool) (possible bool) {
	if create && r.testCreate != nil {
		done := r.testCreate(s, k, rev, skip)
		defer func() { done(possible) }()
	}
	now := s.rev
	// Gap exhaustion is a rejection the unpruned search also makes.
	// A mandatory writer has no such continuation: keep its old path
	// so this optimization cannot invent a new explanation there.
	gap := create && len(r.stack) > 0 && r.stack[len(r.stack)-1].rev == s.rev
	ok := func(i int) bool {
		if r.step() {
			return true
		}
		op := &r.w.h.Ops[i]
		if op.Resp != nil {
			return op.Resp.Revision > now && op.Resp.Revision <= rev
		}
		return i != skip && !r.used[i] && r.lb[i] < rev && (!gap || !r.soleLeaseGone(s, i)) && touchesWithStep(s, op.Req, k, create, r.step)
	}
	acked := func(revs []int64) bool {
		j := sort.Search(len(revs), func(j int) bool { return revs[j] > now })
		return j < len(revs) && revs[j] <= rev
	}
	if create {
		return acked(r.putRevs[k]) || slices.ContainsFunc(r.putters[k], ok)
	}
	if r.w.slow {
		return acked(r.delRevs[k]) || slices.ContainsFunc(r.deleters[k], ok) || slices.ContainsFunc(r.revokers, ok)
	}
	return acked(r.delRevs[k]) || slices.ContainsFunc(r.deleters[k], ok) || acked(r.revokeRevs) || r.mayRevoke(rev, skip)
}

// soleLeaseGone only refines standalone put creation. The post-trial
// state's lease set and this branch's exact used identities are authoritative:
// with its sole grant consumed, an absent lease cannot become live again.
// Multiple/unused/unknown grants, transactions and lease-zero puts retain
// the old upper bound. No result is cached across trial rollback or restore.
func (r *revisionOrder) soleLeaseGone(s *state, i int) bool {
	p := r.w.reqs[i].Put
	if r.testNoSoleGrant || p == nil || p.Lease == 0 || s.hasLease(p.Lease) {
		return false
	}
	g := r.grants[p.Lease]
	gone := g.n == 1 && (g.op == imageGrant || g.op >= 0 && r.used[g.op])
	if gone && r.testSoleGrant != nil {
		r.testSoleGrant(i, int(g.op))
	}
	return gone
}

// mayRevoke reports whether an ambiguous revoke other than skip, not used
// yet, may come before rev: one whose lower bound is below it. A revoke
// may delete any key, and the ambiguous ones of a busy history are the
// expiries of every lease it grants, which may scanned for every key of
// every count (#499); so they are kept in the order of their lower
// bounds, and the used ones at the front are passed for good, until
// restore.
func (r *revisionOrder) mayRevoke(rev int64, skip int) bool {
	if r.revokesByLB == nil {
		for _, i := range r.revokers {
			if r.step() {
				return false
			}
			if r.w.h.Ops[i].Resp == nil {
				r.revokesByLB = append(r.revokesByLB, i)
			}
		}
		sortWithStep(r.revokesByLB, func(a, b int) int { return cmp.Compare(r.lb[a], r.lb[b]) }, r.step)
	}
	for r.revokePrefix < len(r.revokesByLB) && r.used[r.revokesByLB[r.revokePrefix]] {
		if r.step() {
			return false
		}
		r.revokePrefix++
	}
	for _, i := range r.revokesByLB[r.revokePrefix:] {
		if r.step() {
			return false
		}
		if r.lb[i] >= rev {
			return false
		}
		if i != skip && !r.used[i] {
			return true
		}
	}
	return false
}

// touches reports whether req, placed after s, may still create key k,
// or delete it. A transaction with a compare that can no longer hold
// (lostCompare) runs its failure branch, so only that branch counts.
// Counting its success branch let an ambiguous transaction seem to repair
// a key it never could, and the search tried the orders of every gap
// before a later count failed them (#281).
func touches(s *state, req history.Request, k int, create bool) bool {
	return touchesWithStep(s, req, k, create, func() bool { return false })
}

func touchesWithStep(s *state, req history.Request, k int, create bool, stop func() bool) bool {
	if req.Txn == nil || !slices.ContainsFunc(req.Txn.Compare, func(c history.Compare) bool { return stop() || lostCompare(s, c) }) {
		return true
	}
	return slices.ContainsFunc(req.Txn.Failure, func(o history.TxnOp) bool {
		if stop() {
			return true
		}
		if create {
			return o.Put != nil && o.Put.Key == s.keys[k]
		}
		if o.Delete == nil {
			return false
		}
		lo, hi := s.span(o.Delete.Key, o.Delete.End)
		return lo <= k && k < hi
	})
}

// lostCompare reports whether compare c can no longer hold after s: it
// asks for a key's mod revision to be one that s is at or past, and the
// key's is another. Every later write gives a newer mod revision, so the
// key never gets that one again.
func lostCompare(s *state, c history.Compare) bool {
	if c.Target != history.TargetMod || c.Result != history.Equal || c.Number <= 0 || c.Number > s.rev {
		return false
	}
	kv, _ := s.get(c.Key)
	return kv.ModRevision != c.Number
}

// note records what an observation of kv, unchanged up to revision to,
// shows of the key's life. One without a version, from a compare of the
// mod revision, shows only the revision of its last write.
func (r *revisionOrder) note(kv history.KeyValue, to int64) {
	if kv.ModRevision <= r.first || !r.checkRange(kv.ModRevision) || kv.Version != 0 && !r.checkRange(kv.CreateRevision) {
		return
	}
	// A key no request puts is -1: the store never holds it, so no writer
	// can make what a client saw of it (fits).
	k := r.w.live.index(kv.Key)
	if kv.Version == 0 || k < 0 {
		r.written = r.add(r.written, kv.ModRevision, k)
		if kv.Version != 0 {
			r.created = r.add(r.created, kv.CreateRevision, k)
		}
		return
	}
	l := life{kv.CreateRevision, kv.ModRevision, kv.Version}
	m := l.m - r.first
	r.noted = at(r.noted, m)
	if r.notedAt == nil {
		r.notedAt = map[lifeOf]int{}
	}
	key := lifeOf{k, l}
	if j, ok := r.notedAt[key]; ok {
		r.noted[m][j].to = max(r.noted[m][j].to, to)
		return
	}
	r.notedAt[key] = len(r.noted[m])
	r.noted[m] = append(r.noted[m], seenLife{k, lifeTo{l, to}})
	r.created, r.written = r.add(r.created, l.c, k), r.add(r.written, l.m, k)
}

func (r *revisionOrder) byCall(ops []int) {
	r.w.sorter.sort(ops, func(i int) int64 { return r.w.calls[i] })
}

// lowerBounds sets lb: for each ambiguous op, the highest header revision
// of an acked op that returned before its call.
func (r *revisionOrder) lowerBounds() {
	h := r.w.h
	var acked []int
	for i := range h.Ops {
		if r.indexStep() {
			return
		}
		if op := &h.Ops[i]; op.Resp != nil && (op.Req.Range == nil || !op.Req.Range.Serializable) {
			acked = append(acked, i)
		}
	}
	// A bound is looked up by a time, which never falls between two ops
	// of one time, so the order of ties changes nothing.
	r.w.sorter.sort(acked, func(i int) int64 { return r.w.returns[i] })
	r.highest = make([]int64, len(acked))
	r.returns = make([]int64, len(acked))
	for k, i := range acked {
		if r.indexStep() {
			return
		}
		r.returns[k] = r.w.returns[i]
		r.highest[k] = h.Ops[i].Resp.Revision
		if k > 0 {
			r.highest[k] = max(r.highest[k], r.highest[k-1])
		}
	}
	byCall := slices.Clone(acked)
	r.w.sorter.sort(byCall, func(i int) int64 { return r.w.calls[i] })
	r.ackedByCall = byCall
	r.calls = make([]int64, len(byCall))
	r.lowest = make([]int64, len(byCall))
	for k := len(byCall) - 1; k >= 0; k-- {
		if r.indexStep() {
			return
		}
		i := byCall[k]
		r.calls[k], r.lowest[k] = r.w.calls[i], h.Ops[i].Resp.Revision
		if k+1 < len(byCall) {
			r.lowest[k] = min(r.lowest[k], r.lowest[k+1])
		}
	}
	for _, i := range r.ambiguous {
		if r.indexStep() {
			return
		}
		r.lb[i] = r.boundAt(r.w.calls[i])
	}
}

// inRealTime refuses an acked answer whose header revision is below that
// of an acked op that returned before it was called: its state comes
// after that op's, and revisions only grow. No order of the gaps' writes
// changes that, so it is checked before the search, which would otherwise
// find it only once every gap is filled, and try every other order of
// them first (#387). Serializable reads may be stale and count on
// neither side.
func (r *revisionOrder) inRealTime() error {
	h := r.w.h
	// The acked ops in call order, against the returns in order: each
	// bound is the one boundAt gives, without a search per op.
	n := 0
	for _, i := range r.ackedByCall {
		if r.indexStep() {
			return ErrWitnessTimeout
		}
		op := &h.Ops[i]
		for n < len(r.returns) && r.returns[n] < op.Call {
			if r.indexStep() {
				return ErrWitnessTimeout
			}
			n++
		}
		before := r.first
		if n > 0 {
			before = r.highest[n-1]
		}
		if before > op.Resp.Revision {
			return fmt.Errorf("%s has no state that real time allows: it answers revision %d, but an op that returned before it was called answered %d", r.w.describeBrief(i), op.Resp.Revision, before)
		}
	}
	return nil
}

// lowestAfter is the lowest header revision of an acked op called after
// time t, or the top revision.
func (r *revisionOrder) lowestAfter(t int64) int64 {
	n := sort.Search(len(r.calls), func(k int) bool { return r.calls[k] > t })
	if n == len(r.calls) {
		return r.top
	}
	return r.lowest[n]
}

// boundAt is the highest header revision of an acked op that returned
// before time t, or the revision the history starts from (#772).
func (r *revisionOrder) boundAt(t int64) int64 {
	n := sort.Search(len(r.returns), func(k int) bool { return r.returns[k] >= t })
	if n == 0 {
		return max(r.first, 1)
	}
	return r.highest[n-1]
}

// observed calls saw with every key an acked op saw, the revision up to
// which the key had not changed since, and whether the op saw its value:
// a keys-only read and a compare of the mod revision do not.
func (r *revisionOrder) observed(op *history.Op, saw func(kv history.KeyValue, unchangedTo int64, valued bool)) {
	if op.Resp == nil {
		return
	}
	rev := op.Resp.Revision
	// Up to which revision what the op read before its own write held.
	before := rev
	if r.indexBumps(op) {
		before = rev - 1
	}
	reads := func(q *history.RangeRequest, got *history.RangeResponse, at int64) {
		if q.Revision > 0 {
			at = q.Revision
		}
		for _, kv := range got.KVs {
			if r.indexStep() {
				return
			}
			saw(kv, at, !q.KeysOnly)
		}
	}
	prev := func(kv *history.KeyValue) {
		if kv != nil {
			saw(*kv, before, true)
		}
	}
	switch {
	case op.Req.Range != nil:
		reads(op.Req.Range, op.Resp.Range, rev)
	case op.Req.Put != nil:
		prev(op.Resp.Put.PrevKV)
	case op.Req.Delete != nil:
		for k := range op.Resp.Delete.PrevKVs {
			if r.indexStep() {
				return
			}
			prev(&op.Resp.Delete.PrevKVs[k])
		}
	case op.Req.Txn != nil:
		branch := op.Req.Txn.Success
		if !op.Resp.Txn.Succeeded {
			branch = op.Req.Txn.Failure
		}
		wrote := false
		for k, o := range branch {
			if r.indexStep() {
				return
			}
			res := op.Resp.Txn.Results[k]
			switch {
			case o.Range != nil && !wrote:
				reads(o.Range, res.Range, before)
			case o.Put != nil:
				prev(res.Put.PrevKV)
				wrote = true
			case o.Delete != nil:
				for m := range res.Delete.PrevKVs {
					if r.indexStep() {
						return
					}
					prev(&res.Delete.PrevKVs[m])
				}
				wrote = wrote || res.Delete.Deleted > 0
			}
		}
		if op.Resp.Txn.Succeeded {
			for _, c := range op.Req.Txn.Compare {
				if r.indexStep() {
					return
				}
				if c.Target == history.TargetMod && c.Result == history.Equal && c.Number > 0 {
					saw(history.KeyValue{Key: c.Key, ModRevision: c.Number}, before, false)
				}
			}
		}
	}
}

// merge sorts spans and joins those that overlap.
func (r *revisionOrder) merge(ss []span) []span {
	indexSort(r, ss, func(a, b span) int { return cmp.Compare(a.lo, b.lo) })
	out := ss[:0]
	for _, s := range ss {
		if r.indexStep() {
			return nil
		}
		if n := len(out); n > 0 && s.lo <= out[n-1].hi {
			out[n-1].hi = max(out[n-1].hi, s.hi)
			continue
		}
		out = append(out, s)
	}
	return out
}

// unchanged reports whether a client saw key unchanged at revision rev:
// no write at rev changed it.
func (r *revisionOrder) unchanged(key string, rev int64) bool {
	ss := r.covered[key]
	k := sort.Search(len(ss), func(k int) bool { return ss[k].hi >= rev })
	return k < len(ss) && ss[k].lo < rev
}

// scheduleOptional picks the ambiguous mutations that change no key and
// that a later rejection needs: a revoke of a lease that a later call
// found gone, a compaction that a later read found, a grant whose lease
// a later call used. Each goes after the last revision that needs it left
// out, and never before its call.
func (r *revisionOrder) scheduleOptional() {
	h := r.w.h
	// What the answers need of each lease and of compaction.
	// present is, per lease, the highest revision at which an answer
	// shows it in use, and gone the earliest return of a rejection that
	// found it gone.
	present, gone := map[int64]int64{}, map[int64]int64{}
	granted, revoked := map[int64]bool{}, map[int64]bool{}
	// compacted are the compacted rejections, by the revision they asked
	// for, their call and their return, and whether they were reads;
	// reads are the acked reads at a revision, and compactions the acked
	// compactions.
	type rejection struct {
		rev, call, ret int64
		read           bool
	}
	// compacts reports whether a compaction to c explains rejection rj: a
	// read at a revision below c, or a compaction to c or below.
	compacts := func(c int64, rj rejection) bool { return c > rj.rev || c == rj.rev && !rj.read }
	var compacted []rejection
	var compactions, reads []int
	note := func(lease, rev int64) {
		if r.indexStep() {
			return
		}
		if lease != 0 {
			present[lease] = max(present[lease], rev)
		}
	}
	for i := range h.Ops {
		if r.indexStep() {
			return
		}
		op := &h.Ops[i]
		if op.Resp != nil {
			rev := op.Resp.Revision
			r.observed(op, func(kv history.KeyValue, to int64, _ bool) { note(kv.Lease, to) })
			switch {
			case op.Req.LeaseGrant != nil:
				granted[op.Resp.LeaseGrant.ID] = true
			case op.Req.LeaseRevoke != nil:
				note(op.Req.LeaseRevoke.ID, rev)
				revoked[op.Req.LeaseRevoke.ID] = true
			case op.Req.Range != nil && op.Req.Range.Revision > 0:
				reads = append(reads, i)
			case op.Req.Compact != nil:
				compactions = append(compactions, i)
			}
			// Only the branch that ran shows its leases in use (#290).
			for _, o := range branch(op) {
				if r.indexStep() {
					return
				}
				if o.Put != nil {
					note(o.Put.Lease, rev)
				}
			}
			continue
		}
		if op.Err.Ambiguous {
			continue
		}
		switch {
		case sameError(op.Err, errLeaseNotFound):
			var leases []int64
			for p := range r.indexPuts(op.Req) {
				if p.Lease != 0 {
					leases = append(leases, p.Lease)
				}
			}
			if op.Req.LeaseRevoke != nil {
				leases = append(leases, op.Req.LeaseRevoke.ID)
			}
			for _, lease := range leases {
				if r.indexStep() {
					return
				}
				if at, ok := gone[lease]; !ok || op.Return < at {
					gone[lease] = op.Return
				}
			}
		case sameError(op.Err, errLeaseExists):
			note(op.Req.LeaseGrant.ID, 1)
		case sameError(op.Err, errCompacted):
			compacted = append(compacted, rejection{requestedRevision(op.Req), op.Call, op.Return, op.Req.Range != nil})
		}
	}
	for _, w := range h.Watches {
		if r.indexStep() {
			return
		}
		for _, resp := range w.Responses {
			if r.indexStep() {
				return
			}
			for _, e := range resp.Events {
				if r.indexStep() {
					return
				}
				note(e.KV.Lease, e.Revision())
			}
		}
	}
	for i := range h.Ops {
		if r.indexStep() {
			return
		}
		if op := &h.Ops[i]; op.Resp != nil && r.indexMutation(op) {
			r.mutations = append(r.mutations, i)
		}
	}
	indexSort(r, r.mutations, func(a, b int) int { return cmp.Compare(r.w.returns[a], r.w.returns[b]) })
	// Only an ambiguous compaction, with a compacted rejection to explain,
	// uses the indexes below. Without one they are built empty, and an
	// ambiguous compaction finds no rejection to explain, as it would: a
	// history of reads alone took 17 times the old index's time building
	// them for nothing (#849's review).
	if len(compacted) == 0 || !slices.ContainsFunc(r.ambiguous, func(i int) bool { return h.Ops[i].Req.Compact != nil }) {
		reads, compactions, compacted = nil, nil, nil
	}
	readPrefix, compactPrefix := r.optionalPrefix(reads), r.optionalPrefix(compactions)
	// A suffix minimum answers whether any acked compaction large enough
	// returned strictly before a rejection's call. Compute explanations once,
	// not once for every ambiguous compaction and rejection pair.
	minReturn := make([]int64, len(compactPrefix.ops))
	for k := len(minReturn) - 1; k >= 0; k-- {
		if r.indexStep() {
			return
		}
		minReturn[k] = r.w.returns[compactPrefix.ops[k]]
		if k+1 < len(minReturn) {
			minReturn[k] = min(minReturn[k], minReturn[k+1])
		}
	}
	unexplained := compacted[:0]
	for _, rj := range compacted {
		if r.indexStep() {
			return
		}
		k := sort.Search(len(compactPrefix.revs), func(k int) bool { return compacts(compactPrefix.revs[k], rj) })
		// Keep the start's rule too: it explains only a named, positive
		// revision. A transaction's compacted rejection names none (0).
		explained := h.Start != nil && rj.rev > 0 && compacts(h.Start.Rev, rj) || k < len(minReturn) && minReturn[k] < rj.call
		if !explained {
			unexplained = append(unexplained, rj)
		}
	}
	// At the same revision, a rejected compaction is explained by equality,
	// but a rejected read needs a strictly higher compaction. This order makes
	// the rejections each compaction could explain a prefix, without adding
	// one to a revision (which may already be MaxInt64).
	indexSort(r, unexplained, func(a, b rejection) int {
		if a.rev != b.rev {
			return cmp.Compare(a.rev, b.rev)
		}
		if a.read == b.read {
			return 0
		}
		if a.read {
			return 1
		}
		return -1
	})
	gonePrefix := make([]int64, len(unexplained))
	for k, rj := range unexplained {
		if r.indexStep() {
			return
		}
		gonePrefix[k] = rj.ret
		if k > 0 {
			gonePrefix[k] = min(gonePrefix[k], gonePrefix[k-1])
		}
	}
	revoking := map[int64]bool{}
	for _, i := range r.ambiguous {
		if r.indexStep() {
			return
		}
		op := &h.Ops[i]
		// Not before the revision of the ops that returned before its
		// call; insertOptional also waits for their events.
		at := r.lb[i]
		// Not before the acked mutations that change no key and that
		// returned before call.
		call := op.Call
		o := optional{op: i}
		switch {
		case op.Req.LeaseRevoke != nil:
			id := op.Req.LeaseRevoke.ID
			// An acked revoke explains a lease found gone.
			goneAt, ok := gone[id]
			if !ok || revoked[id] || revoking[id] {
				continue
			}
			revoking[id] = true
			// As late as the answers allow, for an ambiguous put may
			// still have used the lease: a rejection that found the lease
			// gone, which may take effect up to its return, comes before
			// every op called after it returned. So the expiry goes in
			// before the event of the first such op, acked or not, and by
			// the end of the lowest header revision of an acked one,
			// which may have changed nothing. Where the first event is
			// depends on where the search puts the ambiguous ops, so
			// expire puts it in as the search goes, and a wrong guess is
			// undone with the rest. An expiry never returns, so real time
			// allows any later place.
			at = max(at, present[id])
			o.late, o.gone, o.by = true, goneAt, r.lowestAfter(goneAt)
		case op.Req.LeaseGrant != nil:
			id := op.Req.LeaseGrant.ID
			if _, ok := present[id]; !ok || granted[id] {
				continue
			}
		case op.Req.Compact != nil:
			// As late as the answers allow, as an expiry above: a
			// rejection that found the revision it asked for compacted
			// comes before every op called after it returned, so the
			// compaction goes in before the event of the first such op,
			// and by the end of the lowest header revision of an acked
			// one. It goes no earlier than the header revisions of the
			// acked reads below its revision, at which it can still come
			// after them: a rejection can need it between two reads of one
			// revision. They must find their answers before it, so it
			// waits for the mutations that returned before they were
			// called, and goes in only once the order built so far answers
			// them and the ops that returned before them (readsFit, #277).
			// And after the acked compactions to its revision or below, whose
			// answers it would turn into errors, but at their revision,
			// before the ops that follow them there (#258).
			c := op.Req.Compact.Revision
			n := sort.Search(len(unexplained), func(k int) bool { return !compacts(c, unexplained[k]) })
			if n == 0 || gonePrefix[n-1] == math.MaxInt64 {
				continue
			}
			goneAt := gonePrefix[n-1]
			n = sort.Search(len(readPrefix.revs), func(k int) bool { return readPrefix.revs[k] >= c })
			if n > 0 {
				at, call = max(at, readPrefix.header[n-1]), max(call, readPrefix.call[n-1])
				o.reads = readPrefix.ops[:n:n]
			}
			n = sort.Search(len(compactPrefix.revs), func(k int) bool { return compactPrefix.revs[k] > c })
			if n > 0 {
				at = max(at, compactPrefix.header[n-1])
				o.follow = compactPrefix.ops[:n:n]
			}
			o.late, o.gone, o.by = true, goneAt, r.lowestAfter(goneAt)
		default:
			continue
		}
		o.from = at
		o.after = sort.Search(len(r.mutations), func(k int) bool { return h.Ops[r.mutations[k]].Return >= call })
		r.optional = append(r.optional, o)
	}
}

// slotSteps bounds the steps of slotOrder's search.
const slotSteps = 4096

// slotOrder returns an order of ops, mutations that change no key at the
// current revision, in call order: acked ones, and ambiguous grants that
// acked revokes need (finish). It returns that order if the model gives
// each its answer in it, else the first order that follows real time in
// which it does, else call order. Two compactions at one revision, for
// one, must go in the order of their revisions, and a compaction after
// a grant that returned before a read below it was called (#284). The
// search drops an order once an op in it breaks real time or gets another
// answer, as answered would, so it reaches the orders of a revision with
// many such ops, a busy one's grants, within slotSteps: a grant and a
// revoke of its lease, or two compactions, whose calls overlap must go in
// one order among them (#514).
func (r *revisionOrder) slotOrder(ops []int) []int {
	if len(ops) < 2 || r.answered(ops) {
		return ops
	}
	w := r.w
	order := make([]int, 0, len(ops))
	placed := make([]bool, len(ops))
	steps := 0
	var next func(s *state) bool
	next = func(s *state) bool {
		if len(order) == len(ops) {
			return r.answered(order)
		}
		for k, i := range ops {
			if r.step() {
				return false
			}
			if placed[k] {
				continue
			}
			if steps++; steps > slotSteps {
				return false
			}
			// Every acked op left that returned before its call goes
			// first; an ambiguous op's return is no deadline.
			if slices.ContainsFunc(ops, func(j int) bool {
				return r.step() || w.acked(j) && w.returns[j] < w.calls[i] && !slices.ContainsFunc(order, func(k int) bool { return r.step() || k == j })
			}) {
				continue
			}
			t, undo := r.try(s, w.reqs[i])
			if w.stopped {
				undo()
				return false
			}
			if o := t.step(w.reqs[i], false); o.err == nil && w.gives(i, o) {
				placed[k] = true
				order = append(order, i)
				if next(t) {
					return true
				}
				order = order[:len(order)-1]
				placed[k] = false
			}
			undo()
		}
		return false
	}
	if next(w.live.clone()) {
		return order
	}
	return ops
}

// answered reports whether ops, in this order after the live store,
// follow real time and get their answers from the model. An order with a
// compaction must also leave the acked ops that changed nothing at this
// revision their answers, as observe would place them: a read below the
// compaction may have to go between two of ops (#284).
func (r *revisionOrder) answered(ops []int) bool {
	w := r.w
	s := w.live.clone()
	latestCall := int64(math.MinInt64)
	for _, i := range ops {
		if r.step() || w.acked(i) && w.returns[i] < latestCall {
			return false
		}
		latestCall = max(latestCall, w.calls[i])
		if o := s.step(w.reqs[i], false); o.err != nil || !w.gives(i, o) {
			return false
		}
	}
	seen := r.byRev(r.seen, w.live.rev)
	if len(seen) == 0 || !slices.ContainsFunc(ops, func(i int) bool { return r.step() || w.reqs[i].Compact != nil }) {
		return true
	}
	// The trial applies ops and places nothing as seen; it marks nothing
	// used and asks isReady and due nothing, so undoing the order is
	// enough.
	m := r.saveOrder()
	defer r.restoreOrder(m)
	for _, i := range ops {
		if r.step() {
			return false
		}
		w.apply(i, &w.reqs[i])
	}
	return w.placeSeen(seen, false) == nil
}

// insertOptional puts in, at revision rev, every optional mutation that
// may go in by now and that the model takes without a write.
func (r *revisionOrder) insertOptional(rev int64) {
	w := r.w
	optionals := r.optional
	if !w.slow {
		optionals = r.earlyDue(rev)
	}
	for _, o := range optionals {
		if r.step() {
			return
		}
		if o.late || o.from > rev || r.used[o.op] || !r.isReady(o) {
			continue
		}
		if r.tryOptional(w.live, o, func(s *state, o optional) bool {
			out := s.step(w.reqs[o.op], false)
			return out.err == nil && s.rev == rev
		}) {
			r.expire(w.h.Ops[o.op].Call, 0)
			if w.stopped {
				return
			}
			w.apply(o.op, &w.reqs[o.op])
			r.use(o.op)
		}
	}
}

// isReady reports whether the acked mutations that optional o must
// follow are all placed.
func (r *revisionOrder) isReady(o optional) bool {
	if r.ready[o.op] {
		return true
	}
	w := r.w
	unplaced := func(j int) bool { return r.step() || !w.at[j].set() }
	// Along one order a placed mutation stays placed, so the placed
	// prefix of mutations only grows until restore.
	for r.placedPrefix < len(r.mutations) && !unplaced(r.mutations[r.placedPrefix]) {
		r.placedPrefix++
	}
	missing := r.placedPrefix < o.after
	if w.slow {
		missing = slices.ContainsFunc(r.mutations[:o.after], unplaced)
	}
	if missing || slices.ContainsFunc(o.follow, unplaced) {
		return false
	}
	r.ready[o.op] = true
	return true
}

// readsFit reports whether the order built so far answers the acked reads
// that optional o must come after, with the ops that change nothing and
// that returned before the last of them was called, or, for a
// compaction, before its own call, as observe would place them. A
// rejection among those can need another optional compaction first,
// which then goes in before o (#277, seed 8238917), or an acked revoke
// (#514).
func (r *revisionOrder) readsFit(o optional) bool {
	w := r.w
	compact := w.reqs[o.op].Compact != nil
	if len(o.reads) == 0 && !compact {
		return true
	}
	var call int64
	if compact {
		call = w.calls[o.op]
	}
	reading := make(map[int]bool, len(o.reads))
	for _, k := range o.reads {
		if r.step() {
			return false
		}
		call = max(call, w.calls[k])
		reading[k] = true
	}
	ops := slices.Clone(o.reads)
	for i := range w.h.Ops {
		if r.step() {
			return false
		}
		op := &w.h.Ops[i]
		if op.Return < call && !w.at[i].set() && w.seen(i) && (op.Resp == nil || !mutationWithStep(op, r.step)) && !reading[i] {
			ops = append(ops, i)
		}
	}
	return w.placeSeen(ops, false) == nil
}

// takes steps s through late optional o if it may go in now and the
// model takes it without a write. The model goes before readsFit, which
// places reads and costs far more: a compaction that an acked one made
// pointless stays due to the end, and its reads were placed again at
// every event (#289). s is the caller's copy, which readsFit does not
// read.
func (r *revisionOrder) takes(s *state, o optional) bool {
	if r.step() || o.from > s.rev || !r.isReady(o) {
		return false
	}
	rev := s.rev
	out := s.step(r.w.reqs[o.op], false)
	return out.err == nil && s.rev == rev && r.readsFit(o)
}

// expire puts in the late optional mutations due before the event of an
// op called at time call, or by the end of revision rev. One that cannot
// go in now stays out, and the answer that needs it fails.
func (r *revisionOrder) expire(call, rev int64) {
	for o := range r.dueAt(call, rev, r.w.live.rev) {
		if r.step() {
			return
		}
		r.putIn(o, r.takes)
	}
}

// putIn puts in late optional o if take says it may go in now. A
// compaction is called at its own time, which can be after the rejection
// that an expiry must precede, so the expiries due before the event of an
// op called when it was go in first, as for any other op. An expiry is
// called when its lease is granted, so nothing goes in before it.
func (r *revisionOrder) putIn(o optional, take func(*state, optional) bool) {
	w := r.w
	// A compaction that cannot go in yet must not expire the leases due
	// before it: the expiries would stay, at revisions before its call
	// (#376).
	if r.step() || r.used[o.op] || o.from > w.live.rev || !r.isReady(o) {
		return
	}
	if w.h.Ops[o.op].Req.Compact != nil {
		for e := range r.dueAt(w.h.Ops[o.op].Call, 0, w.live.rev) {
			if w.h.Ops[e.op].Req.LeaseRevoke != nil && !r.used[e.op] && r.tryOptional(w.live, e, r.takes) {
				w.apply(e.op, &w.reqs[e.op])
				r.use(e.op)
			}
		}
	}
	if r.tryOptional(w.live, o, take) {
		w.apply(o.op, &w.reqs[o.op])
		r.use(o.op)
	}
}

// expireEarly puts in the late optional mutations due by the end of
// revision rev before the acked ops of rev that change no key. Those write
// nothing that an ambiguous put of the lease could come after, and an
// answer called after the rejection that found the lease gone may have to
// come before them, such as a read below a compaction of rev (#237). One
// that an answer at rev shows in use waits for the end of rev.
func (r *revisionOrder) expireEarly(rev int64) {
	w := r.w
	for o := range r.dueAt(0, rev, w.live.rev) {
		if l := w.h.Ops[o.op].Req.LeaseRevoke; l != nil && r.alive[l.ID] >= rev {
			continue
		}
		r.putIn(o, r.takes)
	}
}

// expireEnd puts in, past every revision a client saw, the late optional
// mutations not yet placed. Unlike expire, it lets them write: no answer
// shows the revisions they write. An expiry of a lease that still has
// keys deletes them, and when no client saw a revision after it, it can
// go in nowhere else (#237).
func (r *revisionOrder) expireEnd() {
	w := r.w
	for o := range r.due(math.MaxInt64, math.MaxInt64) {
		r.putIn(o, func(s *state, o optional) bool {
			return o.from <= s.rev && r.isReady(o) && s.step(w.reqs[o.op], false).err == nil && r.readsFit(o)
		})
	}
}

// leasesOf lists the leases the puts of a request use.
func leasesOf(req history.Request) []int64 {
	return leasesOfWithStep(req, func() bool { return false })
}

func leasesOfWithStep(req history.Request, stop func() bool) []int64 {
	var out []int64
	switch {
	case req.Put != nil && req.Put.Lease != 0:
		out = append(out, req.Put.Lease)
	case req.Txn != nil:
		for o := range req.Txn.Ops() {
			if stop() {
				return nil
			}
			if o.Put != nil && o.Put.Lease != 0 {
				out = append(out, o.Put.Lease)
			}
		}
	}
	return out
}

// mark is a point of the search to go back to.
type mark struct {
	events, appended, placed int
	live                     *state
	used                     []uint64
}

// frame is a gap of the search: its revision, the candidates to write it,
// and the next one to try.
type frame struct {
	rev   int64
	cands []int
	next  int
	mark  mark
}

func (r *revisionOrder) save() mark {
	m := r.saveOrder()
	if r.testSaveUsed != nil {
		r.testSaveUsed(&m)
	} else {
		m.used = packedUsed(r.used)
	}
	return m
}

// saveOrder marks the order so far: its events, versions, placements and
// live store, without what the search keeps beside it.
func (r *revisionOrder) saveOrder() mark {
	w := r.w
	return mark{events: len(w.events), appended: len(w.appended), placed: len(w.placed), live: w.live.clone()}
}

func (r *revisionOrder) restore(m mark) {
	r.restoreOrder(m)
	// What observe placed belongs to the order given up.
	for i, p := range r.w.at {
		if r.step() {
			return
		}
		if p.seen() {
			r.w.at[i] = place{}
		}
	}
	clear(r.ready)
	if r.testRestoreUsed != nil {
		r.testRestoreUsed(m)
	} else {
		restoreUsed(r.used, m.used)
	}
	r.placedPrefix, r.dues, r.revokePrefix = 0, nil, 0
	if r.dueWork != nil {
		r.dueWork.valid = false
	}
}

// packedUsed is a value snapshot, one bit per operation identity. The
// previous slices.Clone had no accounting/poll calls; neither does this
// representation change. Model/search charges stay at their old sites.
func packedUsed(used []bool) []uint64 {
	out := make([]uint64, (len(used)+63)/64)
	for i, set := range used {
		if set {
			out[i/64] |= uint64(1) << uint(i%64)
		}
	}
	return out
}

// restoreUsed reuses the order's full working array, not a fresh copy per
// restore. It runs only after restore's existing charged scan completes,
// preserving the stop boundary and the snapshot's immutable ownership.
func restoreUsed(used []bool, saved []uint64) {
	clear(used)
	for j, word := range saved {
		for word != 0 {
			i := j*64 + bits.TrailingZeros64(word)
			used[i] = true
			word &= word - 1
		}
	}
}

// restoreOrder goes back to the order of saveOrder.
func (r *revisionOrder) restoreOrder(m mark) {
	w := r.w
	w.events, w.states = w.events[:m.events], w.states[:m.events+1]
	if w.times != nil {
		w.times.truncate(m.events)
	}
	for k := len(w.appended) - 1; k >= m.appended; k-- {
		if r.step() {
			return
		}
		key := w.appended[k]
		w.past.drop(key)
	}
	w.appended = w.appended[:m.appended]
	for _, i := range w.placed[m.placed:] {
		if r.step() {
			return
		}
		w.at[i] = place{}
	}
	w.placed = w.placed[:m.placed]
	w.live = m.live.clone()
	w.kvsRev = -1
	if r.testTrace != nil {
		r.testTrace("restore", -1)
	}
}

// dead notes why the search cannot go on at revision rev.
func (r *revisionOrder) dead(rev int64, err error) bool {
	if r.w.stopped {
		return false
	}
	if r.testRejection != nil {
		r.testRejection(rev, err)
	}
	if r.failure == nil || rev >= r.at {
		r.failure, r.at = err, rev
	}
	return false
}

// search builds the order revision by revision. Once every revision has
// a writer, it places the ops that changed nothing and checks real time;
// if either fails, the search goes on with the next candidate of the last
// gap, as after a revision it cannot explain.
func (r *revisionOrder) search() (err error) {
	w := r.w
	defer func() {
		if w.stopped {
			err = ErrWitnessTimeout
		}
	}()
	defer func() { w.sorter.step = nil }()
	w.sorter.step = r.step
	w.live.stop = r.step
	w.live.mutate = r.mutationStep
	if r.step() {
		return ErrWitnessTimeout
	}
	// The order starts at the revision the history starts from.
	if !r.finish(r.first) {
		return r.failure
	}
	// u is the revision the search is at, as a uint64: past a top at the
	// int64 limit, it is one more (#768).
	for u := uint64(r.first) + 1; ; {
		rev := int64(min(u, math.MaxInt64))
		r.rev = rev
		if r.testTrace != nil {
			r.testTrace("revision", -1)
		}
		if w.tick() {
			return ErrWitnessTimeout
		}
		var ok bool
		if u > uint64(r.top) {
			// An optional compaction may need a revision that no answer
			// saw: then an unseen write past the top is tried too (#514).
			unseen := u <= uint64(r.limit) && slices.ContainsFunc(r.optional, func(o optional) bool {
				c := w.reqs[o.op].Compact
				return r.step() || !r.used[o.op] && c != nil && c.Revision >= rev && c.Revision <= r.limit
			})
			var m mark
			if unseen {
				m = r.save()
			}
			r.expireEnd()
			if w.stopped {
				return ErrWitnessTimeout
			}
			err := w.observe()
			if err == nil {
				err = w.verify()
			}
			if w.stopped {
				return ErrWitnessTimeout
			}
			if err == nil {
				return nil
			}
			if errors.Is(err, ErrWitnessTimeout) {
				return err
			}
			ok = r.dead(rev, err)
			if unseen {
				// The whole order is checked again after the write.
				r.restore(m)
				ok = r.write(rev) && r.finish(rev)
			}
		} else {
			ok = r.write(rev) && r.finish(rev)
		}
		if w.stopped {
			return ErrWitnessTimeout
		}
		if ok {
			u++
			continue
		}
		// Back to the last gap, for its next candidate.
		if len(r.stack) == 0 {
			return r.failure
		}
		f := r.stack[len(r.stack)-1]
		r.restore(f.mark)
		r.backs++
		u = uint64(f.rev)
	}
}

// write places the writer of rev, the next candidate if rev is a gap.
func (r *revisionOrder) write(rev int64) bool {
	w := r.w
	if i, ok := r.writer(rev); ok {
		r.expire(w.calls[i], 0)
		if w.stopped {
			return false
		}
		o := w.apply(i, &w.reqs[i])
		if w.stopped {
			return false
		}
		if o.err != nil || !matches(o, w.h.Ops[i].Resp) {
			return r.dead(rev, fmt.Errorf("acked %s, which wrote revision %d, gets %s from the model in the order so far; the order around it: %s", w.describe(i), rev, w.outputOf(o), w.around(len(w.events))))
		}
		return true
	}
	if i, ok := r.resolved[rev]; ok && !r.used[i] && r.lb[i] < rev {
		if r.fitsGranted(i, rev) {
			r.expire(w.calls[i], 0)
			if w.stopped {
				return false
			}
			w.apply(i, &w.reqs[i])
			r.use(i)
			return true
		}
		if w.stopped {
			return false
		}
		return r.dead(rev, fmt.Errorf("%s, whose value a client saw at revision %d, cannot write it in the order so far; the order around it: %s", w.describe(i), rev, w.around(len(w.events))))
	}
	var f *frame
	if n := len(r.stack); n > 0 && r.stack[n-1].rev == rev {
		f = r.stack[n-1]
	} else {
		m := r.save()
		cands, cert := r.candidates(rev)
		// A stop during construction/sort leaves a partial list, not an
		// exhausted search. In particular, do not format around() on stop.
		if w.stopped {
			return false
		}
		if cert.all {
			if r.testCertificate != nil {
				r.testCertificate(rev, cert, cands)
			}
			if r.testTrace != nil {
				r.testTrace("certified", -1)
			}
			return r.exhausted(rev)
		}
		f = &frame{rev: rev, mark: m, cands: cands}
		r.stack = append(r.stack, f)
		if r.testTrace != nil {
			r.testTrace("gap", -1)
		}
	}
	for ; f.next < len(f.cands); f.next++ {
		if r.step() {
			return false
		}
		i := f.cands[f.next]
		if r.testTrace != nil {
			r.testTrace("candidate", i)
		}
		if r.used[i] || !r.fitsGranted(i, rev) {
			continue
		}
		r.expire(w.calls[i], 0)
		if w.stopped {
			return false
		}
		w.apply(i, &w.reqs[i])
		r.use(i)
		f.next++
		return true
	}
	if w.stopped {
		return false
	}
	if r.testTrace != nil {
		r.testTrace("exhaust", -1)
	}
	last := len(r.stack) - 1
	if !r.testKeepPopped {
		// A truncated slice still keeps its backing slots reachable.
		// No search state uses this exhausted frame after the pop.
		r.stack[last] = nil
	}
	r.stack = r.stack[:last]
	return r.exhausted(rev)
}

func (r *revisionOrder) exhausted(rev int64) bool {
	if r.w.stopped {
		return false
	}
	return r.dead(rev, fmt.Errorf("no acked op wrote revision %d, and no ambiguous mutation or acked revoke can have written it in the order so far; the order before it: %s", rev, r.w.around(len(r.w.events))))
}

// candidates are the ops that may write gap rev: the acked revokes at it
// first, then the ambiguous mutations that no answer puts after it and
// that no client saw write another revision, earliest call first. When a
// fault hides a long prefix of writes, this tries the puts before later
// deletes that may depend on them. Reversing that order can exhaust the
// search on permutations before it reaches the first observed revision.
// Ambiguous revokes come last: a lease expiry is called when its lease
// is granted, so by call it would come first in every gap, and the
// search could try every order of the gaps after a wrong one before it
// found the delete that wrote it (seed 59113215 on #238). Call order is
// only a preference: the search still tries other orders, and verifies
// every response and real-time constraint before passing.
func (r *revisionOrder) candidates(rev int64) ([]int, eventCertificate) {
	if r.testCandidates != nil {
		return r.testCandidates(rev), eventCertificate{}
	}
	cert := r.newEventCertificate(rev)
	h := r.w.h
	out := slices.Clone(r.byRev(r.revokes, rev))
	// A revoke writes a revision only if a key holds its lease (fits), and
	// the ambiguous revokes of a busy history are its leases' expiries, so
	// only those of the leases the live keys hold are tried: going through
	// all of them at every gap grew with the history (#499).
	possible := r.ambiguous
	if !r.w.slow {
		possible = slices.Clone(r.writing)
		leases := map[int64]bool{}
		for k, kv := range r.w.live.kvs {
			if r.step() {
				return nil, eventCertificate{}
			}
			cert.key(r, rev, k)
			if kv.Version != 0 && kv.Lease != 0 && !leases[kv.Lease] {
				leases[kv.Lease] = true
				possible = append(possible, r.revokesOfLease[kv.Lease]...)
			}
		}
	}
	var amb []int
	for _, i := range possible {
		if r.step() {
			return nil, eventCertificate{}
		}
		if at, ok := r.reserved[i]; ok && at != rev {
			continue
		}
		if l := h.Ops[i].Req.LeaseRevoke; l != nil && r.grants[l.ID].n <= 1 && r.alive[l.ID] >= rev {
			// An answer shows the lease in use at rev or later (#237).
			continue
		}
		if !r.used[i] && r.lb[i] < rev {
			amb = append(amb, i)
			cert.candidate(r, i)
		}
	}
	revoke := func(i int) int {
		if h.Ops[i].Req.LeaseRevoke != nil {
			return 1
		}
		return 0
	}
	sortWithStep(amb, func(a, b int) int {
		return cmp.Or(cmp.Compare(revoke(a), revoke(b)), cmp.Compare(r.w.calls[a], r.w.calls[b]), cmp.Compare(a, b))
	}, r.step)
	return append(out, amb...), cert
}

// fitsGranted is fits, and if op i does not fit, it puts in first, for
// each lease it puts on that no live lease matches, an ambiguous grant of
// it not used yet that may come before rev, and keeps them if op i then
// fits. No answer need show such a lease in use, so its grant need not be
// an optional mutation, and an ambiguous put that a client saw write could
// not go in at all (#514). A grant changes no key and no revision; a
// wrong one is undone with the candidate. Test traces record a successful
// return before the caller's expire/apply: nested expiry may invalidate a fit.
func (r *revisionOrder) fitsGranted(i int, rev int64) bool {
	if r.testTrace != nil {
		r.testTrace("fit", i)
	}
	if r.fits(i, rev) {
		if r.testTrace != nil {
			r.testTrace("fit-accepted", i)
		}
		return true
	}
	grants := r.grantsFor(leasesOfWithStep(r.w.reqs[i], r.step), rev-1)
	if len(grants) == 0 {
		return false
	}
	m := r.saveOrder()
	r.grant(grants)
	if r.fits(i, rev) {
		if r.testTrace != nil {
			r.testTrace("fit-accepted", i)
		}
		return true
	}
	r.restoreOrder(m)
	for _, g := range grants {
		r.used[g] = false
	}
	return false
}

// grantsFor returns, for each lease of ids that no live lease matches, the
// ambiguous grant of it not used yet, called first, that may go in at
// revision at.
func (r *revisionOrder) grantsFor(ids []int64, at int64) []int {
	var grants []int
	seen := map[int64]bool{}
	for _, id := range ids {
		if r.step() {
			return nil
		}
		if seen[id] || r.w.live.hasLease(id) {
			continue
		}
		seen[id] = true
		// The one called first, which real time allows wherever it
		// allows another.
		first := -1
		for _, g := range r.grantsOf[id] {
			if r.step() {
				return nil
			}
			if !r.used[g] && r.lb[g] <= at && (first < 0 || r.w.calls[g] < r.w.calls[first]) {
				first = g
			}
		}
		if first >= 0 {
			grants = append(grants, first)
		}
	}
	return grants
}

// grant puts in the grants.
func (r *revisionOrder) grant(grants []int) {
	for _, g := range grants {
		if r.step() {
			return
		}
		r.w.apply(g, &r.w.reqs[g])
		r.use(g)
	}
}

// fits reports whether op i can write revision rev next, after the
// expiries due before it: the model says it writes exactly rev, it changes
// no key that a client saw unchanged at rev, and an acked revoke gets its
// answer.
func (r *revisionOrder) fits(i int, rev int64) bool {
	// Unlike "fit" (one fitsGranted invocation), this test-only event also
	// observes a second model trial after granting. No production tracing.
	if r.testTrace != nil {
		r.testTrace("fits-attempt", i)
	}
	if r.step() {
		return false
	}
	w := r.w
	if l := w.reqs[i].LeaseRevoke; l != nil && !slices.ContainsFunc(w.live.kvs, func(kv history.KeyValue) bool { return r.step() || kv.Version != 0 && kv.Lease == l.ID }) {
		// A revoke writes a revision only if a key holds its lease, and
		// the due optionals below change no key. The ambiguous revokes
		// of a busy history are its leases' expiries, tried at every gap
		// (#499).
		return false
	}
	s, undo := r.try(w.live, w.reqs[i])
	defer undo()
	if w.stopped {
		return false
	}
	for e := range r.dueAt(w.calls[i], 0, s.rev) {
		// takes accepts only an optional that changes no key, so its
		// undo puts back nothing that s keeps.
		t, undoE := r.try(s, w.reqs[e.op])
		ok := !w.stopped && r.takes(t, e)
		undoE()
		if ok {
			s = t
		}
	}
	if w.stopped {
		return false
	}
	o := s.step(w.reqs[i], true)
	if o.err != nil || s.rev != rev {
		return false
	}
	if op := &w.h.Ops[i]; op.Resp != nil && !matches(o, op.Resp) {
		return false
	}
	for _, e := range o.events {
		if r.step() {
			return false
		}
		if r.unchanged(e.KV.Key, rev) || r.survivalBlocked(i, rev, e.KV.Key) {
			return false
		}
		// A key it changes inside a life a client saw stays in that
		// life: created then, below the version seen before the last
		// write the client saw, since each write adds one, and with
		// exactly as many at that write, which no later write can make
		// up for (#386). A write that reached the version early passed,
		// and the search tried every order of the revisions up to that
		// write before it failed there (#499).
		for _, l := range r.lives[e.KV.Key] {
			if r.step() {
				return false
			}
			if l.c <= rev && rev <= l.to {
				kv, ok := s.get(e.KV.Key)
				if !ok || kv.CreateRevision != l.c || rev < l.m && kv.Version >= l.v || rev >= l.m && kv.Version != l.v {
					return false
				}
			}
		}
	}
	// What clients saw happen at rev must happen.
	for _, k := range r.byRev(r.created, rev) {
		if r.step() || k < 0 {
			return false
		}
		if kv := s.kvs[k]; kv.Version == 0 || kv.CreateRevision != rev {
			return false
		}
	}
	for _, k := range r.byRev(r.written, rev) {
		if r.step() || k < 0 {
			return false
		}
		if kv := s.kvs[k]; kv.Version == 0 || kv.ModRevision != rev {
			return false
		}
	}
	for _, k := range r.byRev(r.deleted, rev) {
		if r.step() || k < 0 || s.kvs[k].Version != 0 || !slices.ContainsFunc(o.events, func(e history.Event) bool { return r.step() || e.KV.Key == s.keys[k] }) {
			return false
		}
	}
	return r.reachable(s, i)
}

// finish places what follows the writer of rev: the acked mutations that
// changed no key at it, in call order, and the optional ones as early as
// the model takes them without a write, and checks that every acked op
// that changed nothing at rev has a state that answers it.
func (r *revisionOrder) finish(rev int64) bool {
	if r.step() {
		return false
	}
	w := r.w
	r.insertOptional(rev)
	r.expireEarly(rev)
	var acked []int
	for _, i := range slices.Concat(r.byRev(r.others, rev), r.byRev(r.revokes, rev)) {
		if r.step() {
			return false
		}
		if !r.used[i] {
			acked = append(acked, i)
		}
	}
	// A revoke can need a grant that insertOptional puts in only once
	// some of the revision's acked mutations are in: slotOrder then finds
	// no order without it, though one with the grant among them works
	// (#514). The only grant of such a lease joins the search; a lease
	// with more grants keeps its scheduling, as one of them may need a
	// revoke first.
	var leases []int64
	for _, i := range acked {
		if r.step() {
			return false
		}
		if l := w.reqs[i].LeaseRevoke; l != nil && r.grants[l.ID].n == 1 {
			leases = append(leases, l.ID)
		}
	}
	acked = append(acked, r.grantsFor(leases, rev)...)
	r.byCall(acked)
	for _, i := range r.slotOrder(acked) {
		if r.step() {
			return false
		}
		if r.used[i] {
			continue
		}
		r.expire(w.calls[i], 0)
		if w.stopped {
			return false
		}
		o := w.apply(i, &w.reqs[i])
		if w.stopped {
			return false
		}
		if o.err != nil || !w.gives(i, o) {
			return r.dead(rev, fmt.Errorf("%s gets %s from the model in the order so far; the order around it: %s", w.describe(i), w.outputOf(o), w.around(len(w.events))))
		}
		r.use(i)
		r.insertOptional(rev)
	}
	r.expire(0, rev)
	first := len(w.states) - 1
	for first > 0 && w.states[first-1].rev == rev {
		if r.step() {
			return false
		}
		first--
	}
	bounds := w.eventBounds()
	for _, i := range r.byRev(r.seen, rev) {
		if r.step() {
			return false
		}
		// An op that saw rev returned before the state of rev's writer
		// can be placed, so no order of the later gaps answers it: the
		// writer is wrong now, not once every later gap was tried (#627).
		if _, hi := bounds(&w.h.Ops[i]); hi < first {
			return r.dead(rev, w.unanswered(i, first, len(w.states)-1, first, hi))
		}
		j, ok := w.find(i, first, len(w.states)-1)
		if !ok {
			return r.dead(rev, w.unanswered(i, first, len(w.states)-1, first, len(w.states)-1))
		}
		w.firsts[i] = firstAnswer{at: j, id: w.states[j].id}
	}
	return true
}
