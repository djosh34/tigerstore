package wl

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	pb "go.etcd.io/raft/v3/raftpb"
)

// committedOps reads node i's log and returns the keys of the puts under
// /log/ and the announcements it committed, after checking every batch
// reads.
func committedOps(t *testing.T, tc *testCluster, i int) ([]string, []*Announcement) {
	t.Helper()
	l, err := ReadLog(nil, tc.dataDir(i))
	if err != nil {
		t.Fatal(err)
	}
	first, commit, ents := l.Base+1, l.Commit, l.Entries
	if first != 1 || commit == 0 || commit > first+uint64(len(ents))-1 {
		t.Fatalf("node %d: entries %d to %d, commit %d", i+1, first, first+uint64(len(ents))-1, commit)
	}
	var keys []string
	var anns []*Announcement
	for _, e := range ents[:commit-first+1] {
		if e.GetType() != pb.EntryNormal || len(e.GetData()) == 0 {
			continue
		}
		b, err := ParseBatch(e.GetData())
		if err != nil {
			t.Fatalf("node %d entry %d: %v", i+1, e.GetIndex(), err)
		}
		if b.Format < baseFormat || b.Format > maxFormat {
			t.Fatalf("node %d entry %d is of format %d", i+1, e.GetIndex(), b.Format)
		}
		for _, o := range b.Ops {
			m, err := o.Message()
			if err != nil {
				t.Fatalf("node %d entry %d: %v", i+1, e.GetIndex(), err)
			}
			switch m := m.(type) {
			case *etcdpb.PutRequest:
				if strings.HasPrefix(string(m.Key), "/log/") {
					keys = append(keys, string(m.Key))
				}
			case *Announcement:
				anns = append(anns, m)
			}
		}
	}
	return keys, anns
}

func TestTheLogOfAStoppedNodeReadsBack(t *testing.T) {
	tc := newTestCluster(t)
	c := tc.client(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var want []string
	for i := range 20 {
		k := fmt.Sprintf("/log/%02d", i)
		if _, err := c.Put(ctx, k, "v"); err != nil {
			t.Fatal(err)
		}
		want = append(want, k)
	}
	runs := func(run uint64) {
		t.Helper()
		for i := range 3 {
			keys, anns := committedOps(t, tc, i)
			if !slices.Equal(keys, want) {
				t.Fatalf("node %d committed puts %v, want %v", i+1, keys, want)
			}
			// Every member announced this run's support, then confirmed.
			for _, id := range []uint64{1, 2, 3} {
				confirmed := false
				for _, a := range anns {
					if a.ID == id && a.Run == run && a.Format == maxFormat && a.Epoch != 0 {
						confirmed = true
					}
				}
				if !confirmed {
					t.Fatalf("node %d's log has no confirmation of member %d's run %d: %+v", i+1, id, run, anns)
				}
			}
		}
	}
	// The confirmations follow the announcements by a publish interval.
	time.Sleep(3 * publishEvery)
	tc.stop(t)
	runs(1)
	tc.start(t)
	c = tc.client(t)
	if _, err := c.Put(ctx, "/log/after", "v"); err != nil {
		t.Fatal(err)
	}
	want = append(want, "/log/after")
	time.Sleep(3 * publishEvery)
	tc.stop(t)
	runs(2)
}

func TestABatchReadsBackAsWritten(t *testing.T) {
	b := Batch{Origin: 7, Seq: 3<<32 | 9, Format: baseFormat, Ops: []Op{
		{Kind: kPut, Req: appendBytesField(nil, 1, []byte("k"))},
		{Kind: kMemberAttrs, Req: appendAnnouncement(nil, &member{id: 7, format: 2, run: 3}, 11)},
	}}
	got, err := ParseBatch(AppendBatch(nil, b))
	if err != nil || got.Origin != b.Origin || got.Seq != b.Seq || got.Format != b.Format || len(got.Ops) != 2 {
		t.Fatalf("read back %+v, %v", got, err)
	}
	m, err := got.Ops[1].Message()
	if a, ok := m.(*Announcement); err != nil || !ok || *a != (Announcement{ID: 7, Format: 2, Run: 3, Epoch: 11}) {
		t.Fatalf("the announcement read back as %+v, %v", m, err)
	}
	if _, err := ParseBatch([]byte("not a batch at all, no")); !errors.Is(err, ErrNotBatch) {
		t.Fatalf("a non-batch gave %v", err)
	}
}

// A stopped node's log reads back from behind its newest checkpoint: the
// checkpoint's index and term, then every entry after it, each op of
// every kind decoding as etcd's request; and its records lie where the
// pointer says the log starts. The nodes take checkpoints in a first run,
// and none in a second, whose ops of every kind lie after the newest.
func TestALogBehindACheckpointReadsBackWithEveryKindOfOp(t *testing.T) {
	smallCheckpoints(t)
	tc := newTestCluster(t)
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for i := range 50 {
		if _, err := c.Put(ctx, fmt.Sprintf("/b/%02d", i), strings.Repeat("v", 200)); err != nil {
			t.Fatal(err)
		}
	}
	tc.stop(t)
	ckptMin = 1 << 30
	tc.start(t)
	c = tc.clientOf(t, tc.endpoints[0])
	steps := []func() error{
		func() error { _, err := c.Put(ctx, "/b/again", "v"); return err },
		func() error { _, err := c.Delete(ctx, "/b/00"); return err },
		func() error {
			_, err := c.Txn(ctx).If(clientv3.Compare(clientv3.Value("/b/01"), "=", "x")).Then(clientv3.OpPut("/b/01", "y")).Else(clientv3.OpPut("/b/02", "z")).Commit()
			return err
		},
		func() error {
			g, err := c.Grant(ctx, 60)
			if err != nil {
				return err
			}
			if _, err := c.KeepAliveOnce(ctx, g.ID); err != nil {
				return err
			}
			_, err = c.Revoke(ctx, g.ID)
			return err
		},
		func() error {
			r, err := c.Get(ctx, "/b/03")
			if err != nil {
				return err
			}
			_, err = c.Compact(ctx, r.Header.Revision)
			return err
		},
		func() error {
			_, err := c.AlarmDisarm(ctx, &clientv3.AlarmMember{MemberID: tc.ids[0], Alarm: etcdpb.AlarmType_NOSPACE})
			return err
		},
		func() error { _, err := c.Downgrade(ctx, clientv3.DowngradeEnable, "3.6"); return err },
		func() error { _, err := c.Downgrade(ctx, clientv3.DowngradeCancel, ""); return err },
		func() error { _, err := c.UserAdd(ctx, "root", "rootpw"); return err },
		func() error { _, err := c.UserGrantRole(ctx, "root", "root"); return err },
		func() error { _, err := c.AuthEnable(ctx); return err },
	}
	for _, step := range steps {
		if err := step(); err != nil {
			t.Fatal(err)
		}
	}
	root, err := clientv3.New(clientv3.Config{Endpoints: tc.endpoints[:1], TLS: tc.clientTLS(), Username: "root", Password: "rootpw", DialTimeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = root.Close() }()
	if _, err := root.Put(ctx, "/b/after", "w"); err != nil {
		t.Fatal(err)
	}
	tc.stop(t)
	l, err := ReadLog(nil, tc.dataDir(0))
	if err != nil {
		t.Fatal(err)
	}
	if l.Base == 0 || l.BaseTerm == 0 || len(l.Entries) == 0 || l.Entries[0].GetIndex() != l.Base+1 {
		t.Fatalf("the log reads back from %d (term %d) with %d entries; want it behind a checkpoint", l.Base, l.BaseTerm, len(l.Entries))
	}
	kinds := map[string]bool{}
	for _, e := range l.Entries {
		if e.GetType() != pb.EntryNormal || len(e.GetData()) == 0 {
			continue
		}
		b, err := ParseBatch(e.GetData())
		if err != nil {
			t.Fatalf("entry %d: %v", e.GetIndex(), err)
		}
		for _, o := range b.Ops {
			m, err := o.Message()
			if err != nil {
				t.Fatalf("entry %d: %v", e.GetIndex(), err)
			}
			kinds[fmt.Sprintf("%T", m)] = true
		}
	}
	// Every kind the second run proposed; the put after auth came on
	// carries its caller.
	kindsWanted := []string{
		"*etcdserverpb.PutRequest", "*etcdserverpb.DeleteRangeRequest", "*etcdserverpb.TxnRequest",
		"*etcdserverpb.LeaseGrantRequest", "*etcdserverpb.LeaseKeepAliveRequest", "*etcdserverpb.LeaseRevokeRequest",
		"*etcdserverpb.CompactionRequest", "*etcdserverpb.AlarmRequest", "*etcdserverpb.DowngradeRequest",
		"*etcdserverpb.InternalRaftRequest", "*wl.Caller",
	}
	for _, k := range kindsWanted {
		if !kinds[k] {
			t.Errorf("no %s read back after the checkpoint; got %v", k, kinds)
		}
	}
	ptr, err := os.ReadFile(filepath.Join(tc.dataDir(0), "ckpt", "CURRENT"))
	if err != nil {
		t.Fatal(err)
	}
	p, err := ReadPointer(ptr)
	if err != nil {
		t.Fatal(err)
	}
	seg := func(k int64) []byte {
		b, err := os.ReadFile(filepath.Join(tc.dataDir(0), "wal", fmt.Sprintf("%016x.seg", k)))
		if err != nil {
			return nil
		}
		return b
	}
	recs := Records(seg, p.LogFrom)
	if len(recs) == 0 || recs[0].Off != p.LogFrom {
		t.Fatalf("the records from %d: %v", p.LogFrom, recs)
	}
	for i := 1; i < len(recs); i++ {
		if recs[i].Off != recs[i-1].Off+recs[i-1].Len {
			t.Fatalf("record %d at %d does not follow the one before at %d of %d bytes", i, recs[i].Off, recs[i-1].Off, recs[i-1].Len)
		}
	}
}

// ReadWholeLog reads the entries before the newest checkpoint too while
// no checkpoint has cut the log, from the log's first entry; once a
// checkpoint cut it, it reads as ReadLog does, from the checkpoint on.
func TestTheWholeLogReadsBackBeforeACheckpoint(t *testing.T) {
	for _, cut := range []bool{false, true} {
		t.Run(fmt.Sprintf("cut %v", cut), func(t *testing.T) {
			if cut {
				smallCheckpoints(t)
			} else {
				minWas, windowWas := ckptMin, storageWindow
				ckptMin, storageWindow = 4<<10, 10
				t.Cleanup(func() { ckptMin, storageWindow = minWas, windowWas })
			}
			tc := newTestCluster(t)
			c := tc.clientOf(t, tc.endpoints[0])
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			if _, err := c.Put(ctx, "/w/start", "s"); err != nil {
				t.Fatal(err)
			}
			for i := range 50 {
				if _, err := c.Put(ctx, fmt.Sprintf("/w/%02d", i), strings.Repeat("v", 200)); err != nil {
					t.Fatal(err)
				}
			}
			// A checkpoint cuts the log only up to the one before it
			// (cutPoint from ckptFrom): one checkpoint, as a slow run
			// takes, leaves it uncut. The cut case writes on until the
			// node's pointer names a cut (#738).
			for i := 50; cut; i++ {
				p, err := readPointer(envOf(nil), filepath.Join(tc.dataDir(0), "ckpt"))
				if err != nil {
					t.Fatal(err)
				}
				if p != nil && p.cut > 0 {
					break
				}
				if _, err := c.Put(ctx, fmt.Sprintf("/w/%02d", i), strings.Repeat("v", 200)); err != nil {
					t.Fatal(err)
				}
			}
			tc.stop(t)
			whole, err := ReadWholeLog(nil, tc.dataDir(0))
			if err != nil {
				t.Fatal(err)
			}
			after, err := ReadLog(nil, tc.dataDir(0))
			if err != nil {
				t.Fatal(err)
			}
			if after.Base == 0 {
				t.Fatal("no checkpoint was taken")
			}
			hasStart := false
			for _, e := range whole.Entries {
				if e.GetType() != pb.EntryNormal || len(e.GetData()) == 0 {
					continue
				}
				b, err := ParseBatch(e.GetData())
				if err != nil {
					t.Fatalf("entry %d: %v", e.GetIndex(), err)
				}
				for _, o := range b.Ops {
					if m, err := o.Message(); err == nil {
						if p, ok := m.(*etcdpb.PutRequest); ok && string(p.Key) == "/w/start" {
							hasStart = true
						}
					}
				}
			}
			switch {
			case !cut && (whole.Base != 0 || whole.Entries[0].GetIndex() != 1 || !hasStart):
				t.Fatalf("the uncut log reads back from %d, entry %d first, the start in it %v; want all of it", whole.Base, whole.Entries[0].GetIndex(), hasStart)
			case cut && (whole.Base != after.Base || len(whole.Entries) != len(after.Entries)):
				t.Fatalf("the cut log reads back from %d with %d entries, ReadLog from %d with %d", whole.Base, len(whole.Entries), after.Base, len(after.Entries))
			}
			if whole.Commit != after.Commit {
				t.Fatalf("the whole log commits %d, ReadLog %d", whole.Commit, after.Commit)
			}
		})
	}
}

// Records reads a log that starts inside a segment on through the
// segments after it. It once stopped at the end of the first: it took
// that segment, cut to where the log starts, for a short last one, so the
// simulator found no segment a ring's marks claimed below and placed no
// damage after a checkpoint (race-sim's TestWLRefusesAMisdirectedWrite on
// 148a3fe3).
func TestRecordsReadOnPastTheFirstSegment(t *testing.T) {
	old := segSize
	if err := SetSegmentSize(block); err != nil {
		t.Fatal(err)
	}
	defer func() { segSize = old }()
	// Sync marks, 17 bytes each, from 40 bytes before segment 1's end to
	// past segment 3's start.
	from := 2*segSize - 40
	var log []byte
	var want []int64
	for off := from; off < 3*segSize+100; off += recHead + 8 {
		b := make([]byte, recHead+8)
		binary.LittleEndian.PutUint32(b[4:], 8)
		b[8] = recSynced
		binary.LittleEndian.PutUint64(b[recHead:], uint64(off))
		binary.LittleEndian.PutUint32(b, crc32.Update(recSeed(off), castagnoli, b[4:]))
		log = append(log, b...)
		want = append(want, off)
	}
	disk := append(make([]byte, from), log...)
	disk = append(disk, make([]byte, 4*segSize-int64(len(disk)))...)
	seg := func(k int64) []byte {
		if k >= 4 {
			return nil
		}
		return disk[k*segSize : (k+1)*segSize]
	}
	recs := Records(seg, from)
	if len(recs) != len(want) {
		t.Fatalf("%d records from %d, want %d, to %d", len(recs), from, len(want), want[len(want)-1])
	}
	for i, r := range recs {
		if r.Off != want[i] || r.Kind != KindSynced || r.Claims != want[i] {
			t.Fatalf("record %d: %+v, want a mark at %d", i, r, want[i])
		}
	}
}

// TestAnArchivedLogReadsFromItsFirstEntry is #948: a node whose ring of
// eight segments of 16 KiB wraps under puts cuts its log behind each
// checkpoint, while a copy keeps every segment it held, as chaos's
// archive does. The node's own files, its checkpoints and the copies of
// the segments below its oldest read from entry 1 (ReadArchivedLog), and
// hold every put; ReadLog reads them from the checkpoint. Without the
// first segment, ReadArchivedLog reads as ReadLog.
func TestAnArchivedLogReadsFromItsFirstEntry(t *testing.T) {
	smallCheckpoints(t)
	was := segSize
	segSize = 16 << 10
	t.Cleanup(func() { segSize = was })
	tc := newTestClusterWith(t, func(tc *testCluster) { tc.logRing = ringMinSegs * segSize })
	arch := t.TempDir()
	stop := make(chan struct{})
	archived := make(chan error, 1)
	go func() {
		for {
			names, err := os.ReadDir(tc.walDir(0))
			if err != nil && !errors.Is(err, os.ErrNotExist) {
				archived <- err
				return
			}
			for _, e := range names {
				if strings.HasSuffix(e.Name(), ".seg") {
					// A file renamed to a spare meanwhile is gone: its
					// copy from before stays.
					if b, err := os.ReadFile(filepath.Join(tc.walDir(0), e.Name())); err == nil {
						if err := os.WriteFile(filepath.Join(arch, e.Name()), b, 0o600); err != nil {
							archived <- err
							return
						}
					}
				}
			}
			select {
			case <-stop:
				archived <- nil
				return
			case <-time.After(2 * time.Millisecond):
			}
		}
	}()
	c := tc.clientOf(t, tc.endpoints[0])
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	puts := 0
	put := func(key string) {
		t.Helper()
		if _, err := c.Put(ctx, key, strings.Repeat("v", 300)); err != nil {
			t.Fatal(err)
		}
		puts++
	}
	put("/a/start")
	// On until the ring wrapped: the log is past its eight segments.
	for !slices.Contains(segNames(t, tc.walDir(0)), filepath.Base(segPath("", 2*ringMinSegs))) {
		put(fmt.Sprintf("/a/%03d", puts%200))
	}
	close(stop)
	if err := <-archived; err != nil {
		t.Fatal(err)
	}
	tc.stop(t)

	merged := t.TempDir()
	if err := os.CopyFS(filepath.Join(merged, "ckpt"), os.DirFS(filepath.Join(tc.dataDir(0), "ckpt"))); err != nil {
		t.Fatal(err)
	}
	if err := os.CopyFS(filepath.Join(merged, "wal"), os.DirFS(tc.walDir(0))); err != nil {
		t.Fatal(err)
	}
	own := segNames(t, tc.walDir(0))
	if slices.Contains(own, filepath.Base(segPath("", 0))) {
		t.Fatalf("the node's log was never cut: it holds %v", own)
	}
	cut, err := ReadArchivedLog(merged)
	if err != nil {
		t.Fatal(err)
	}
	fromCkpt, err := ReadLog(nil, merged)
	if err != nil {
		t.Fatal(err)
	}
	if fromCkpt.Base == 0 || len(cut) != 1 || cut[0].Base != fromCkpt.Base || cut[0].Commit != fromCkpt.Commit {
		t.Fatalf("without the first segment: %d runs; want one as ReadLog reads it, base %d, commit %d", len(cut), fromCkpt.Base, fromCkpt.Commit)
	}
	for _, name := range segNames(t, arch) {
		if name < own[0] {
			b, err := os.ReadFile(filepath.Join(arch, name))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(merged, "wal", name), b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
	}
	runs, err := ReadArchivedLog(merged)
	if err != nil {
		t.Fatal(err)
	}
	if len(runs) != 1 {
		t.Fatalf("the archived log reads as %d runs, want one: the node installed no snapshot", len(runs))
	}
	l := runs[0]
	if l.Base != 0 || len(l.Entries) == 0 || l.Commit < fromCkpt.Commit || l.Commit > uint64(len(l.Entries)) {
		t.Fatalf("the archived log: base %d, %d entries, commit %d; want entries from 1 to at least the commit %d", l.Base, len(l.Entries), l.Commit, fromCkpt.Commit)
	}
	keys := map[string]bool{}
	for _, e := range l.Entries {
		if e.GetType() != pb.EntryNormal || len(e.GetData()) == 0 {
			continue
		}
		b, err := ParseBatch(e.GetData())
		if err != nil {
			t.Fatalf("entry %d: %v", e.GetIndex(), err)
		}
		for _, o := range b.Ops {
			if m, err := o.Message(); err == nil {
				if p, ok := m.(*etcdpb.PutRequest); ok {
					keys[string(p.Key)] = true
				}
			}
		}
	}
	if !keys["/a/start"] || len(keys) < min(puts, 201) {
		t.Fatalf("the archived log holds %d keys of the %d puts, /a/start %v", len(keys), puts, keys["/a/start"])
	}
	t.Logf("%d puts; the node holds segments from %s, the checkpoint is at %d, and the archived log reads %d entries from 1, commit %d", puts, own[0], fromCkpt.Base, len(l.Entries), l.Commit)
}

// segNames are the names of the segments in dir, in order.
func segNames(t *testing.T, dir string) []string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".seg") {
			names = append(names, e.Name())
		}
	}
	return names
}
