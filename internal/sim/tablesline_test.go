package sim

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// TestUpdatesStopAtTheTablesLineAndResumeAfterCompactAndDisarm is #1034's
// fix end to end: a cluster of three at a budget, its nodes' tables line
// set low (wl.Config.TablesLine), as the simulator's tables are refused
// at their own room before a quarter of any budget. 100 keys, then eight
// clients updating them through every node with no compaction, until each
// is refused NOSPACE: a definite refusal, as the checker counts it. Some
// node's alarm is up. A compaction at the store's revision and a disarm
// of every NOSPACE alarm, as an operator does, and the updates are taken
// again, through every node.
func TestUpdatesStopAtTheTablesLineAndResumeAfterCompactAndDisarm(t *testing.T) {
	if simrun.Drive(t, 1034) {
		return
	}
	simrun.Bubble(t, func(t *testing.T) {
		cfg := DefaultConfig(1034)
		cfg.Faults = Faults{}
		cfg.MemoryBytes = 256 << 20
		// An empty store's tables are its hash index's first 8 MiB: the
		// line leaves some 37,000 updates' history past them, short of
		// the simulator's own room for history (maxHist).
		cfg.tablesLine = 10 << 20
		s, err := newSim(cfg)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if t.Failed() {
				explainSim(t, cfg, s)
			}
			if err := s.shutdown(); err != nil {
				t.Error(err)
			}
		}()
		for _, n := range s.nodes {
			if err := s.start(n); err != nil {
				t.Fatal(err)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Second)
		defer cancel()
		try := func(n *node, req proto.Message) (proto.Message, error) {
			cctx, ccancel := context.WithTimeout(ctx, 2*time.Second)
			defer ccancel()
			return s.callWL(n.proc, req, cctx)
		}
		call := func(n *node, req proto.Message) proto.Message {
			t.Helper()
			for deadline := time.Now().Add(20 * time.Second); ; time.Sleep(200 * time.Millisecond) {
				resp, err := try(n, req)
				if err == nil {
					return resp
				}
				if time.Now().After(deadline) {
					t.Fatalf("%T through node %d: %v", req, n.id, err)
				}
			}
		}
		time.Sleep(3 * time.Second)
		s.mu.Lock()
		lead := s.leaderIdx()
		s.mu.Unlock()
		if lead < 0 {
			t.Fatal("no leader after 3 s")
		}
		leader := s.nodes[lead]
		const keys = 100
		key := func(i int) []byte { return fmt.Appendf(nil, "/lease/%03d", i%keys) }
		for i := range keys {
			call(leader, &pb.PutRequest{Key: key(i), Value: []byte("v")})
		}
		var taken, refused atomic.Int64
		var wg sync.WaitGroup
		for g := range 8 {
			wg.Go(func() {
				n := s.nodes[g%len(s.nodes)]
				for i := 0; ctx.Err() == nil; i++ {
					_, err := try(n, &pb.PutRequest{Key: key(g*13 + i), Value: []byte("renewed-at")})
					switch {
					case err == nil:
						taken.Add(1)
					case ambiguous(err):
						// A call cut by a leader change or a timeout: tried again.
					default:
						if !refusedNoSpace(err) {
							t.Errorf("client %d through node %d: %v, a definite refusal other than NOSPACE", g, n.id, err)
						}
						refused.Add(1)
						return
					}
				}
			})
		}
		wg.Wait()
		if refused.Load() != 8 {
			t.Fatalf("%d of 8 clients refused NOSPACE after %d updates", refused.Load(), taken.Load())
		}
		list := call(leader, &pb.AlarmRequest{Action: pb.AlarmRequest_GET}).(*pb.AlarmResponse)
		var raised []*pb.AlarmMember
		for _, a := range list.Alarms {
			if a.Alarm == pb.AlarmType_NOSPACE {
				raised = append(raised, a)
			}
		}
		if len(raised) == 0 {
			t.Fatalf("after %d updates refused NOSPACE, the alarms are %v, want a NOSPACE", taken.Load(), list.Alarms)
		}
		r := call(leader, &pb.RangeRequest{Key: key(0)}).(*pb.RangeResponse)
		call(leader, &pb.CompactionRequest{Revision: r.Header.Revision})
		// Each pass lists the alarms again, disarms every NOSPACE up, as an
		// operator's etcdctl alarm disarm does, and puts through every node.
		// Each member raises its own through the log: one whose raise
		// committed after the list above stayed up through the disarms of
		// the members listed, and refused every update (#1063). The wait ends
		// only once every node took its put, as a raise still on its way may
		// commit after any one of them (#1126's review).
		disarmed := map[uint64]bool{}
		for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(200 * time.Millisecond) {
			var up []*pb.AlarmMember
			for _, a := range call(leader, &pb.AlarmRequest{Action: pb.AlarmRequest_GET}).(*pb.AlarmResponse).Alarms {
				if a.Alarm != pb.AlarmType_NOSPACE {
					continue
				}
				up = append(up, a)
				// Counted only if it was up as its disarm applied: one raised
				// ahead may have cleared by itself since the list. So too a
				// disarm whose reply was lost is left out, its retry finding
				// the alarm down: the count is the disarms confirmed.
				resp := call(leader, &pb.AlarmRequest{Action: pb.AlarmRequest_DEACTIVATE, MemberID: a.MemberID, Alarm: a.Alarm})
				if len(resp.(*pb.AlarmResponse).Alarms) > 0 {
					disarmed[a.MemberID] = true
				}
			}
			var err error
			var through *node
			for i, n := range s.nodes {
				through = n
				if _, err = try(n, &pb.PutRequest{Key: key(i), Value: []byte("after, through every node")}); err != nil {
					break
				}
			}
			if err == nil {
				break
			}
			// A node that briefly knows no leader, or a refused connection,
			// answers without a write, as the puts through every node retried
			// before they were in the wait (#1126's re-check). Any other
			// definite error fails.
			again := refusedNoSpace(err) || ambiguous(err) ||
				errors.Is(err, rpctypes.ErrGRPCNoLeader) || errors.Is(err, errConnRefused)
			if !again {
				t.Fatalf("an update through node %d after the compaction: %v", through.id, err)
			}
			if time.Now().After(deadline) {
				t.Fatalf("no pass's updates all answered taken 30 s after the compaction and the disarms; the last pass's alarms up as it began %v, and its update through node %d: %v", up, through.id, err)
			}
		}
		t.Logf("%d updates taken before NOSPACE, alarms %v; taken again through every node after the compaction and the confirmed disarms of members %v", taken.Load(), raised, slices.Sorted(maps.Keys(disarmed)))
	})
}

// refusedNoSpace reports whether err is etcd's NOSPACE refusal.
func refusedNoSpace(err error) bool {
	return errors.Is(err, rpctypes.ErrGRPCNoSpace)
}

// The checker takes a NOSPACE alarm raised ahead that clears with no
// disarm (#1039's ruling): wl marks such an alarm's entry with a field
// etcd's AlarmRequest has not (4, the raiser's ID), and the raiser's own
// disarm is a deactivate in the log as an operator's. Replayed, the write
// the alarm refused stays out of the checkers' log, and the one after the
// disarm applies.
func TestTheCheckerTakesAnAlarmRaisedAheadThatClearsItself(t *testing.T) {
	ahead, err := proto.Marshal(&pb.AlarmRequest{Action: pb.AlarmRequest_ACTIVATE, MemberID: 3, Alarm: pb.AlarmType_NOSPACE})
	if err != nil {
		t.Fatal(err)
	}
	ahead = protowire.AppendVarint(protowire.AppendTag(ahead, 4, protowire.VarintType), 3)
	raised := &pb.AlarmRequest{}
	if err := proto.Unmarshal(ahead, raised); err != nil {
		t.Fatal(err)
	}
	log := []proto.Message{
		raised,
		&pb.PutRequest{Key: []byte("/k"), Value: []byte("refused")},
		&pb.AlarmRequest{Action: pb.AlarmRequest_DEACTIVATE, MemberID: 3, Alarm: pb.AlarmType_NOSPACE},
		&pb.PutRequest{Key: []byte("/k"), Value: []byte("after")},
	}
	st, out, _, err := replay(nil, log)
	if err != nil {
		t.Fatal(err)
	}
	if len(out) != 1 || st.Rev() != 2 {
		t.Fatalf("the replay kept %d writes, at revision %d, want the put after the disarm alone at 2", len(out), st.Rev())
	}
}
