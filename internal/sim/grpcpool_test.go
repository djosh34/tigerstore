package sim

import (
	"runtime"
	"strings"
	"testing"

	"github.com/djosh34/tigerstore/internal/simrun"
)

// The run's gRPC clients keep no received message's buffer once the call
// is done (#813). Under gosim a sync.Pool never lets go of what it holds,
// so gRPC's default buffer pool, from which its proto codec materializes
// every message it unmarshals, kept each buffer at its largest: a 160 MB
// TestAgedBulk run held its final reads' three answers of the whole
// keyspace, 458 MiB, to its end. Here, after TestBulkLoad's run of 2 MiB
// and its final reads, nothing gRPC's mem package allocated is live past
// a collection.
func TestTheRunsGRPCClientsKeepNoReceivedBuffer(t *testing.T) {
	simrun.Each(t, []uint64{1}, func(t *testing.T, seed uint64) Stats {
		if !simrun.InGosim {
			t.Skip("outside gosim a sync.Pool lets go of what it holds at a collection")
		}
		// Every buffer of 64 KiB and more is in the profile.
		runtime.MemProfileRate = 64 << 10
		cfg := DefaultConfig(seed)
		cfg.Duration, cfg.BulkBytes = 10*Second, 8*bulkValue
		cfg.Faults.DiskBudget = 16 << 20
		cfg.Faults.DiskCapacity = int(2 * cfg.Faults.DiskBudget)
		res := run(t, cfg)
		runtime.GC()
		runtime.GC()
		if held, site := grpcMemHeld(); held > grpcMemSlack {
			t.Fatalf("after the run, gRPC's buffers hold %d KiB, as %s", held>>10, site)
		}
		return res.Stats
	}, nil)
}

// grpcMemSlack is what gRPC's mem package may hold after a run: less than
// one sampled buffer. Before, it held 6,168 KiB here.
const grpcMemSlack = 64 << 10

// grpcMemHeld is the bytes in use that gRPC's mem package allocated, as
// of the last collection, and the largest such allocation's site. What
// its package initialization allocated, its pools' own structures, is
// left out (seen in the coverage build).
func grpcMemHeld() (int64, string) {
	n, _ := runtime.MemProfile(nil, true)
	recs := make([]runtime.MemProfileRecord, n+64)
	n, _ = runtime.MemProfile(recs, true)
	var held, most int64
	var site string
	for _, r := range recs[:n] {
		if r.InUseBytes() == 0 {
			continue
		}
		// Under gosim a function's package path is the translated
		// package's, which ends in gRPC's.
		var in, inInit string
		frames := runtime.CallersFrames(r.Stack())
		for {
			f, more := frames.Next()
			if strings.Contains(f.Function, "google.golang.org/grpc/mem.") && in == "" {
				in = f.Function
			}
			if strings.Contains(f.Function, "google.golang.org/grpc/mem.init") {
				inInit = f.Function
			}
			if !more {
				break
			}
		}
		if in == "" || inInit != "" {
			continue
		}
		held += r.InUseBytes()
		if r.InUseBytes() > most {
			most, site = r.InUseBytes(), in
		}
	}
	return held, site
}
