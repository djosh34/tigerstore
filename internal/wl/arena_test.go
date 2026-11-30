package wl

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/net/http2"
	"golang.org/x/sys/unix"
	"google.golang.org/protobuf/proto"
)

// arenaKey is the i-th key of the arena tests: under one of eight
// directories, with a name of 40 bytes for even i and 100 for odd, so that
// the two lengths take slots of different size classes.
func arenaKey(i int) string {
	pad := 40
	if i%2 == 1 {
		pad = 100
	}
	k := fmt.Sprintf("/arena/d%d/%06d-", i%8, i)
	for len(k) < pad {
		k += "k"
	}
	return k
}

// delAndCompact deletes the keys of st whose index keep reports false,
// compacts at the store's revision, and trims all it can: the keys and
// their directories leave the arena.
func delAndCompact(t *testing.T, st *store, n int, keep func(int) bool) {
	t.Helper()
	for i := range n {
		if keep(i) {
			continue
		}
		id, ok := st.find([]byte(arenaKey(i)))
		if !ok {
			t.Fatalf("%s is not in the store", arenaKey(i))
		}
		st.rev++
		if _, _, err := st.del(id, st.rev, false); err != nil {
			t.Fatal(err)
		}
		st.endApply()
	}
	st.compact(st.rev)
	st.trimSteps(1 << 30)
}

// checkArenaKeys checks that every kept key of st is found by its name,
// reads back its own bytes, sits under its directory's path, and comes out
// of a scan in order, and that the deleted ones are gone.
func checkArenaKeys(t *testing.T, st *store, n int, keep func(int) bool) {
	t.Helper()
	var want []string
	for i := range n {
		id, ok := st.find([]byte(arenaKey(i)))
		if !keep(i) {
			if ok && st.exists(id) {
				t.Fatalf("%s was deleted and compacted, but is still live", arenaKey(i))
			}
			continue
		}
		want = append(want, arenaKey(i))
		if !ok {
			t.Fatalf("%s is not found after the arena moved", arenaKey(i))
		}
		if got := string(st.key(id)); got != arenaKey(i) {
			t.Fatalf("key %d reads back as %q, want %q", id, got, arenaKey(i))
		}
		if dir := st.tree.path(st.keys[id].dir); !bytes.HasPrefix([]byte(arenaKey(i)), dir) || len(dir) == 0 {
			t.Fatalf("%s sits under directory %q", arenaKey(i), dir)
		}
	}
	slices.Sort(want)
	var got []string
	st.tree.scan([]byte("/arena/"), []byte("/arena0"), func(id uint32) bool {
		if st.exists(id) {
			got = append(got, string(st.key(id)))
		}
		return true
	})
	if !slices.Equal(got, want) {
		t.Fatalf("a scan after the arena moved finds %d keys, want %d in order (first %v)", len(got), len(want), got[:min(3, len(got))])
	}
}

// resident counts the pages of b that are resident.
func resident(t *testing.T, b []byte) int {
	t.Helper()
	if len(b) == 0 {
		return 0
	}
	vec := make([]byte, (len(b)+pageSize-1)/pageSize)
	if _, _, errno := unix.Syscall(unix.SYS_MINCORE, uintptr(unsafe.Pointer(&b[0])), uintptr(len(b)), uintptr(unsafe.Pointer(&vec[0]))); errno != 0 {
		t.Fatal(errno)
	}
	k := 0
	for _, v := range vec {
		k += int(v & 1)
	}
	return k
}

// TestTheArenaMovesDownAndGivesItsRoomBack is #998: keys of two lengths in
// eight directories, three in four of them deleted and compacted. The trim
// that frees their slots leaves more than a quarter of the arena free, so
// the apply's end moves the arena down: every kept key and directory reads
// back its own bytes at its new place, the pages past the new top are no
// longer resident, and keys of a third length then go into the room the
// deleted ones left, without the arena growing past where it was.
func TestTheArenaMovesDownAndGivesItsRoomBack(t *testing.T) {
	st, l := newTestStore(t)
	const n = 20000
	for i := range n {
		putValue(t, st, l, arenaKey(i), "v")
	}
	keep := func(i int) bool { return i%4 == 0 }
	top, moved := st.kmem.top, st.arenaMoves
	if r := resident(t, st.kmem.mem[:top]); r == 0 {
		t.Fatal("the arena holds no resident page before the deletes")
	}
	delAndCompact(t, st, n, keep)
	st.endApply()
	for st.amove != nil {
		st.stepArena()
	}
	if st.arenaMoves == moved {
		t.Fatalf("the arena did not move: %d of its %d bytes in use", st.kmem.used, st.kmem.top)
	}
	if st.kmem.top >= top*3/4 {
		t.Fatalf("the arena's top is %d after the move, from %d with a quarter of its keys kept", st.kmem.top, top)
	}
	checkArenaKeys(t, st, n, keep)
	from := (st.kmem.top + pageSize - 1) &^ (pageSize - 1)
	if r := resident(t, st.kmem.mem[from:top]); r != 0 {
		t.Fatalf("%d pages past the arena's new top are still resident", r)
	}
	// Keys of a new length, 70 bytes, take the room back.
	for i := range n / 2 {
		putValue(t, st, l, fmt.Sprintf("/fresh/%063d", i), "v")
	}
	if st.kmem.top > top {
		t.Fatalf("keys of a new length grew the arena to %d, past the %d it reached before the deletes", st.kmem.top, top)
	}
	checkArenaKeys(t, st, n, keep)
}

// TestTheArenaStaysWhileLittleOfItIsFree checks compactArena's threshold:
// with less than a quarter of the arena free it moves nothing.
func TestTheArenaStaysWhileLittleOfItIsFree(t *testing.T) {
	st, l := newTestStore(t)
	const n = 4000
	for i := range n {
		putValue(t, st, l, arenaKey(i), "v")
	}
	moved := st.arenaMoves
	delAndCompact(t, st, n, func(i int) bool { return i%8 != 0 })
	st.endApply()
	if st.arenaMoves != moved {
		t.Fatalf("the arena moved with an eighth of its keys deleted: %d of %d bytes in use", st.kmem.used, st.kmem.top)
	}
}

// TestARangeAndACatchUpReadTheirKeysAcrossAnArenaMove is #998's ruling: a
// watch catch-up and a range in pieces, each past one message, whose client
// does not read, so that they span turns. A move of the arena is forced
// between their turns, each time with holes below their keys, so that the
// keys do move. Every event and record must carry its own key and value:
// the catch-up and the range keep key ids across turns, not slices of the
// arena.
func TestARangeAndACatchUpReadTheirKeysAcrossAnArenaMove(t *testing.T) {
	// A move of a few slots a turn: it goes on over many of the range's and
	// the catch-up's turns (stepArena).
	wasStep := arenaStep
	arenaStep = 32
	t.Cleanup(func() { arenaStep = wasStep })
	loopOf := watchLoops(t)
	tc := newTestClusterOf(t, 1, func(tc *testCluster) { tc.budget = leastBudget(startFollowers(1, false)) })
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	// Three times one message (oneShot) of 1 KiB values: the reply goes in
	// pieces, and the catch-up over several turns.
	var oneShot int64
	{
		got := make(chan int64, 1)
		l := loopOf(tc.ids[0])
		l.post(func() error { got <- l.n.oneShot(); return nil })
		oneShot = <-got
	}
	keys := int(3 * oneShot / 1024)
	if keys > 60000 {
		t.Fatalf("one message is %d bytes at the least budget: %d keys of 1 KiB to pass it thrice", oneShot, keys)
	}
	key := func(i int) string { return fmt.Sprintf("/range/%06d", i) }
	value := func(i int, round string) string { return fmt.Sprintf("%06d%s", i, round) + strings.Repeat("v", 1018) }
	// Two sets of holes among the keys, one for each forced move: each a
	// sixth of the arena or less when it is freed, under compactArena's
	// quarter, so only the forced moves move it.
	for i := range keys {
		if _, err := c.Put(ctx, key(i), value(i, "a")); err != nil {
			t.Fatal(err)
		}
		if i%4 == 0 {
			if _, err := c.Put(ctx, fmt.Sprintf("/hole/a/%06d", i), "h"); err != nil {
				t.Fatal(err)
			}
		}
		if i%4 == 2 {
			if _, err := c.Put(ctx, fmt.Sprintf("/hole/b/%06d", i), "h"); err != nil {
				t.Fatal(err)
			}
		}
	}
	free := func(t *testing.T, prefix string) int64 {
		t.Helper()
		del, err := c.Delete(ctx, prefix, clientv3.WithPrefix())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := c.Compact(ctx, del.Header.Revision); err != nil {
			t.Fatal(err)
		}
		return del.Header.Revision
	}
	from := free(t, "/hole/a/") + 1
	for i := range keys {
		if _, err := c.Put(ctx, key(i), value(i, "b")); err != nil {
			t.Fatal(err)
		}
	}
	l := loopOf(tc.ids[0])
	// move starts a move of the arena once ready says the reply or the
	// catch-up has sent part of what it sends, with more to come; the loop
	// then steps it, a few slots a turn, while they go on. done waits for
	// its end and checks the arena moved down.
	type started struct{ top int }
	var overlap func(t *testing.T, ready func(n *node) bool)
	move := func(t *testing.T, ready func(n *node) bool) started {
		t.Helper()
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			got := make(chan started, 1)
			l.post(func() error {
				if !ready(l.n) || l.n.st.amove != nil {
					got <- started{top: -1}
					return nil
				}
				got <- started{top: l.n.st.kmem.top}
				st := l.n.st
				st.startArenaMove()
				// The collection and the sort at once: the slots then move,
				// a few a turn, while the reply or catch-up has more to send.
				for st.amove != nil && !st.amove.sorted {
					st.stepArena()
				}
				return nil
			})
			if s := <-got; s.top >= 0 {
				overlap(t, ready)
				return s
			}
			if time.Now().After(deadline) {
				t.Fatal("the reply or catch-up never had part sent and part to come")
			}
		}
	}
	// overlap waits until the move has ended, every slot moved and the old
	// places taken by others, while the reply or catch-up still has more to
	// send: the client reads nothing yet, so it waits on its window. What
	// it sends after must read each key where the move put it.
	overlap = func(t *testing.T, ready func(n *node) bool) {
		t.Helper()
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			got := make(chan bool, 1)
			l.post(func() error {
				got <- l.n.st.amove == nil && ready(l.n)
				return nil
			})
			if <-got {
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("the move did not end while the reply or catch-up had more to send")
			}
		}
	}
	done := func(t *testing.T, s started, moves uint64) {
		t.Helper()
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(10 * time.Millisecond) {
			got := make(chan [2]uint64, 1)
			l.post(func() error {
				st := l.n.st
				if st.amove != nil {
					got <- [2]uint64{0, 0}
					return nil
				}
				got <- [2]uint64{st.arenaMoves, uint64(st.kmem.top)}
				return nil
			})
			if r := <-got; r[0] != 0 {
				if r[0] != moves+1 || int(r[1]) >= s.top {
					t.Fatalf("the move took the arena's top from %d to %d, %d moves", s.top, r[1], r[0]-moves)
				}
				return
			}
			if time.Now().After(deadline) {
				t.Fatal("the move did not end")
			}
		}
	}
	movesNow := func() uint64 {
		got := make(chan uint64, 1)
		l.post(func() error { got <- l.n.st.arenaMoves; return nil })
		return <-got
	}

	t.Run("watch", func(t *testing.T) {
		conn := rawConn(t, tc.endpoints[0], tc.clientTLS())
		fr := h2Start(t, conn)
		h2Call(t, fr, 1, "/etcdserverpb.Watch/Watch")
		req, err := proto.Marshal(&pb.WatchRequest{RequestUnion: &pb.WatchRequest_CreateRequest{CreateRequest: &pb.WatchCreateRequest{
			Key: []byte("/range/"), RangeEnd: prefixEnd([]byte("/range/")), StartRevision: from,
		}}})
		if err != nil {
			t.Fatal(err)
		}
		writeMsg(t, fr, 1, req, false)
		moves := movesNow()
		// The catch-up has sent some events, and has more to send.
		s := move(t, func(n *node) bool {
			for _, x := range n.w.ws {
				if x.active && x.syncRev > from {
					return len(n.w.unsynced) > 0
				}
			}
			return false
		})
		got := 0
		var data []byte
		readFrames(t, conn, func(f http2.Frame) bool {
			df, ok := f.(*http2.DataFrame)
			if !ok {
				return true
			}
			data = append(data, df.Data()...)
			for len(data) >= 5 {
				k := int(binary.BigEndian.Uint32(data[1:]))
				if len(data) < 5+k {
					break
				}
				var resp pb.WatchResponse
				if err := proto.Unmarshal(data[5:5+k], &resp); err != nil {
					t.Fatal(err)
				}
				data = data[5+k:]
				for _, ev := range resp.Events {
					if string(ev.Kv.Key) != key(got) || string(ev.Kv.Value) != value(got, "b") {
						t.Fatalf("event %d is %q with %d bytes, want %s with its value", got, ev.Kv.Key, len(ev.Kv.Value), key(got))
					}
					got++
				}
			}
			return got < keys
		})
		done(t, s, moves)
	})

	// The watch is done: the second holes are freed below the keys, with a
	// compaction its history no longer needs.
	free(t, "/hole/b/")
	t.Run("range", func(t *testing.T) {
		conn := rawConn(t, tc.endpoints[0], tc.clientTLS())
		fr := h2Start(t, conn)
		h2Call(t, fr, 1, "/etcdserverpb.KV/Range")
		req, err := proto.Marshal(&pb.RangeRequest{Key: []byte("/range/"), RangeEnd: prefixEnd([]byte("/range/")), Serializable: true})
		if err != nil {
			t.Fatal(err)
		}
		writeMsg(t, fr, 1, req, true)
		moves := movesNow()
		// The reply has had records written, and has more to write.
		s := move(t, func(n *node) bool {
			for _, b := range n.bigs {
				if b.begun && b.taken > 0 && b.taken < b.n {
					return true
				}
			}
			return false
		})
		var p rangeParser
		got := 0
		p.kv = func(kv *mvccpb.KeyValue) error {
			if string(kv.Key) != key(got) || string(kv.Value) != value(got, "b") {
				return fmt.Errorf("record %d is %q with %d bytes, want %s with its value", got, kv.Key, len(kv.Value), key(got))
			}
			got++
			return nil
		}
		if status := readCall(t, conn, 1, p.add); status != "0" || got != keys {
			t.Fatalf("grpc-status %s, %d records of %d", status, got, keys)
		}
		done(t, s, moves)
	})
}

// TestACheckpointCopiesItsKeysAcrossAnArenaMove is #998's ruling: a
// checkpoint of more keys than one turn encodes (ckptChunkBytes), with a
// move of the arena forced after its first turn and holes below its keys
// so that they move. The loaded checkpoint must hold every key with its
// value: the checkpoint walks key ids and copies each key into its chunk.
func TestACheckpointCopiesItsKeysAcrossAnArenaMove(t *testing.T) {
	n, l := ckptNode(t)
	st := n.st
	const keys = 60000 // of 70 bytes: about 5 MB of keys, two turns' chunks
	key := func(i int) string { return fmt.Sprintf("/ckpt/d%d/%060d", i%16, i) }
	for i := range keys {
		putValue(t, st, l, key(i), fmt.Sprintf("v%d", i))
		if i%4 == 0 {
			putValue(t, st, l, fmt.Sprintf("/hole/%060d", i), "h")
		}
	}
	for i := 0; i < keys; i += 4 {
		id, _ := st.find(fmt.Appendf(nil, "/hole/%060d", i))
		st.rev++
		if _, _, err := st.del(id, st.rev, false); err != nil {
			t.Fatal(err)
		}
		st.endApply()
	}
	st.compact(st.rev)
	st.trimSteps(1 << 30)
	st.endApply()
	takeEveryValue(t)
	n.ckptFrom = int64(len(l.b))
	if err := n.startCkpt(42, 1, 0); err != nil {
		t.Fatal(err)
	}
	// A move of a few thousand slots a turn, started once the checkpoint
	// has handed a chunk of keys to its writer and has keys still to
	// encode, and stepped once a turn while it goes on (#1028's review).
	wasStep := arenaStep
	arenaStep = 256
	t.Cleanup(func() { arenaStep = wasStep })
	top, moves := st.kmem.top, st.arenaMoves
	started, during := false, 0
	for n.ckpt != nil {
		if err := n.ckptStep(n.ckpt.sent > 0); err != nil {
			t.Fatal(err)
		}
		switch r := n.ckpt; {
		case r == nil:
		case !started && r.phase == ckptKeys && r.sent > 0 && r.next < r.end:
			// The collection and the sort at once: the slots then move,
			// a step a turn, while the checkpoint encodes its keys.
			st.startArenaMove()
			for st.amove != nil && !st.amove.sorted {
				st.stepArena()
			}
			started = true
		case st.amove != nil:
			before := st.amove.next
			st.stepArena()
			if st.amove != nil && st.amove.next > before {
				during++
			}
		}
	}
	for st.amove != nil {
		st.stepArena()
	}
	if !started || during == 0 {
		t.Fatalf("the move started %v and moved slots in %d steps while the checkpoint encoded its keys", started, during)
	}
	if st.arenaMoves != moves+1 || st.kmem.top >= top {
		t.Fatalf("the move took the arena's top from %d to %d, %d moves", top, st.kmem.top, st.arenaMoves-moves)
	}
	f, err := os.Open(filepath.Join(n.ckptDir, ckptName(42)))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = f.Close() }()
	loaded, err := newStore()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = loaded.close() })
	if _, err := loadCkpt(f, 1, loaded); err != nil {
		t.Fatal(err)
	}
	loaded.log = st.log
	for i := range keys {
		if got, live := valueAt(t, loaded, key(i), st.rev); !live || got != fmt.Sprintf("v%d", i) {
			t.Fatalf("%s loads as %q live %v, want v%d", key(i), got, live, i)
		}
	}
	if live := scanKeys(loaded, "/hole/", "/hole0"); len(live) != 0 {
		t.Fatalf("%d deleted keys load from the checkpoint", len(live))
	}
	// The checkpoint taken across the move loads to the state it was taken
	// from: offsets are no part of it.
	if got, want := loaded.stateHash(), st.stateHash(); got != want {
		t.Fatalf("the checkpoint taken across a move loads to state %x, the store holds %x", got, want)
	}
}

// TestAnArenaMoveFitsATurn measures, with WL_ARENA_MEASURE set, each step
// of a move of the arena (stepArena), a step a turn:
//   - keys only, at the key counts of the 171 MiB and 2 GiB caps in #998's
//     design (about 160,000 keys, and twelve times that), with key ids
//     shuffled against offsets: a fill of 40-byte keys, half of them deleted
//     at random, keys of 100 bytes in the freed ids, then random deletes
//     until a quarter of the arena is free;
//   - directories, at about the largest tables the key cap allows at 2 GiB
//     (#1028's review): 320,000 keys, each under 24 directories of its own,
//     some 8 million slots, every third key's deleted.
//
// The slowest step must stay under the slow-turn line (slowTurn).
func TestAnArenaMoveFitsATurn(t *testing.T) {
	if os.Getenv("WL_ARENA_MEASURE") == "" {
		t.Skip("a measurement: set WL_ARENA_MEASURE")
	}
	measure := func(t *testing.T, name string, st *store) {
		t.Helper()
		st.endApply()
		if st.amove == nil {
			t.Fatal("the arena did not start a move")
		}
		top, slots := st.kmem.top, 0
		var slowest, sorting time.Duration
		steps := 0
		for st.amove != nil {
			m := st.amove
			wasSorted := m.sorted
			at := time.Now()
			st.stepArena()
			d := time.Since(at)
			if !wasSorted && m.sorted {
				// The step that ends the collection and sorts the slots.
				sorting, slots = d, len(m.slots)
			}
			slowest = max(slowest, d)
			steps++
		}
		t.Logf("%s: arena %d MiB to %d MiB, %d slots collected, %d steps of %d slots: slowest %v, the sort %v; tables %d MiB",
			name, top>>20, st.kmem.top>>20, slots, steps, arenaStep, slowest, sorting, (st.outside()-st.mapped-int64(st.slab.top))>>20)
		if slowest >= slowTurn {
			t.Errorf("%s: a step of the move took %v, past the slow-turn line of %v", name, slowest, slowTurn)
		}
	}
	for _, c := range []struct {
		name string
		keys int
	}{{"171MiB", 160_000}, {"2GiB", 12 * 160_000}} {
		t.Run(c.name, func(t *testing.T) {
			st, l := newTestStore(t)
			rng := rand.New(rand.NewPCG(998, 0))
			name := func(i, pad int) string { return fmt.Sprintf("/m/d%02d/%0*d", i%64, pad-8, i) }
			for i := range c.keys {
				putValue(t, st, l, name(i, 40), "v")
			}
			var live []string
			for i, p := range rng.Perm(c.keys) {
				if i < c.keys/2 {
					del(t, st, name(p, 40))
				} else {
					live = append(live, name(p, 40))
				}
			}
			st.compact(st.rev)
			st.trimSteps(1 << 30)
			st.endApply()
			for st.amove != nil {
				st.stepArena()
			}
			for i := range c.keys / 2 {
				k := name(c.keys+i, 100)
				putValue(t, st, l, k, "v")
				live = append(live, k)
			}
			rng.Shuffle(len(live), func(i, j int) { live[i], live[j] = live[j], live[i] })
			// Free a quarter and a bit of the arena's used extent.
			want := int64(st.kmem.top-minClass)/arenaFreeShare + 64<<10
			freed, k := int64(0), 0
			for ; freed < want; k++ {
				id, _ := st.find([]byte(live[k]))
				_, size := classOf(int(st.keys[id].klen))
				freed += int64(size)
				del(t, st, live[k])
			}
			st.rev++
			st.compact(st.rev)
			st.trimSteps(1 << 30)
			measure(t, c.name, st)
		})
	}
	t.Run("dirs2GiB", func(t *testing.T) {
		st, l := newTestStore(t)
		const keys = 320_000
		path := func(i int) string {
			var b strings.Builder
			fmt.Fprintf(&b, "/k%06d", i)
			for d := range 24 {
				fmt.Fprintf(&b, "/%c%c", 'a'+d, 'a'+i%26)
			}
			b.WriteString("/x")
			return b.String()
		}
		for i := range keys {
			putValue(t, st, l, path(i), "v")
		}
		for i := 0; i < keys; i += 3 {
			del(t, st, path(i))
		}
		st.rev++
		st.compact(st.rev)
		st.trimSteps(1 << 30)
		measure(t, "dirs2GiB", st)
	})
}

// del deletes key from st at its next revision, as an apply does.
func del(t *testing.T, st *store, key string) {
	t.Helper()
	id, ok := st.find([]byte(key))
	if !ok {
		t.Fatalf("%s is not in the store", key)
	}
	st.rev++
	if _, _, err := st.del(id, st.rev, false); err != nil {
		t.Fatal(err)
	}
	st.endApply()
}
