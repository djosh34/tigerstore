//go:build !(sim || simio)

package wl

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"log"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"golang.org/x/sys/unix"
)

// The log's segments open with O_DSYNC, each write durable as it
// returns, and without it under --unsafe-no-fsync, as etcd's WAL writes
// without its fdatasync; O_DIRECT is kept where the file system takes it
// (#1108). The system comes from the config, as the node's does.
func TestUnsafeNoFsyncOpensSegmentsWithoutODsync(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "seg")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		env, err := newSysEnv(&Config{UnsafeNoFsync: noSync})
		if err != nil {
			t.Fatal(err)
		}
		fd, err := env.openDirect(path)
		if err != nil {
			t.Fatal(err)
		}
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
		_ = sysClose(fd)
		if err != nil {
			t.Fatal(err)
		}
		if dsync := flags&unix.O_DSYNC != 0; dsync == noSync {
			t.Errorf("--unsafe-no-fsync %v: the segment opened with O_DSYNC %v; want %v", noSync, dsync, !noSync)
		}
		// O_DIRECT is kept unless the file system refuses it.
		direct, err := unix.Open(path, unix.O_WRONLY|unix.O_DIRECT|unix.O_CLOEXEC, 0)
		if err == nil {
			_ = sysClose(direct)
			if flags&unix.O_DIRECT == 0 {
				t.Errorf("--unsafe-no-fsync %v: the segment opened without O_DIRECT, which the file system takes", noSync)
			}
		} else if !errors.Is(err, unix.EINVAL) {
			t.Fatal(err)
		}
	}
}

// countSyncs is a syncer that counts its syncs.
type countSyncs struct{ n int }

func (c *countSyncs) Sync() error { c.n++; return nil }

// The node's system, from its config, syncs, and skips the sync under
// --unsafe-no-fsync (#1108).
func TestUnsafeNoFsyncSkipsTheSync(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		env, err := newSysEnv(&Config{UnsafeNoFsync: noSync})
		if err != nil {
			t.Fatal(err)
		}
		var c countSyncs
		if err := env.sync(&c); err != nil {
			t.Fatal(err)
		}
		if want := map[bool]int{false: 1, true: 0}[noSync]; c.n != want {
			t.Errorf("--unsafe-no-fsync %v: %d syncs; want %d", noSync, c.n, want)
		}
	}
}

// A fresh node's identity, written before the node runs, syncs its file
// and its directory, and neither under --unsafe-no-fsync (#1113's review:
// Astra 1, Opus 1).
func TestUnsafeNoFsyncSavesTheIdentityWithoutSyncs(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		dir := filepath.Join(t.TempDir(), "data")
		before := syncsMade.Load()
		if err := SaveIdentity(nil, dir, Identity{ID: 1, Cluster: 2, First: true, Members: []Member{{ID: 1, Name: "n1"}}}, noSync); err != nil {
			t.Fatal(err)
		}
		made := syncsMade.Load() - before
		if want := map[bool]int64{false: 2, true: 0}[noSync]; made != want {
			t.Errorf("--unsafe-no-fsync %v: saving a fresh identity made %d syncs; want %d, its file and its directory", noSync, made, want)
		}
		if _, ok, err := ReadIdentity(nil, dir); err != nil || !ok {
			t.Fatalf("--unsafe-no-fsync %v: the identity reads back %v, %v", noSync, ok, err)
		}
	}
}

// Every explicit sync of the node goes through sysEnv.sync, and only the
// system reads the flag: a sync made around the helper would still sync
// under --unsafe-no-fsync (#1108's ruling: one guarded helper, and
// nothing else checks the flag). It walks each declaration's syntax, so
// a sync is placed by the function it is in, whether called or taken as
// a method value (#1113's review: Astra 3, Opus 3).
func TestEverySyncGoesThroughTheHelper(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	// The helper, fdFile, and the builds' own syncs: the only declarations
	// that may name a sync.
	syncers := map[string]bool{"(sysEnv).sync": true, "(fdFile).Sync": true, "sysFsync": true, "(*simFile).Sync": true}
	// What may read the flag: its field, and the system.
	flag := map[string]map[string]bool{
		"noSync":        {"sys_os.go": true},
		"UnsafeNoFsync": {"config.go": true, "sys_os.go": true},
	}
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			name := declName(decl)
			ast.Inspect(decl, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.SelectorExpr:
					switch x.Sel.Name {
					case "Sync", "Fsync", "Fdatasync":
						if !syncers[name] {
							t.Errorf("%s: %s names %s, around sysEnv.sync", fset.Position(x.Pos()), name, x.Sel.Name)
						}
					}
					if files, ok := flag[x.Sel.Name]; ok && !files[f] {
						t.Errorf("%s: %s reads %s, which only the system reads", fset.Position(x.Pos()), name, x.Sel.Name)
					}
				case *ast.Ident:
					if x.Name == "sysFsync" && !syncers[name] {
						t.Errorf("%s: %s calls sysFsync, around sysEnv.sync", fset.Position(x.Pos()), name)
					}
				}
				return true
			})
		}
	}
}

// declName is a declaration's name, "(T).M" for a method; "" for others.
func declName(decl ast.Decl) string {
	fn, ok := decl.(*ast.FuncDecl)
	if !ok {
		return ""
	}
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	recv := fn.Recv.List[0].Type
	star := ""
	if s, ok := recv.(*ast.StarExpr); ok {
		star, recv = "*", s.X
	}
	if id, ok := recv.(*ast.Ident); ok {
		return fmt.Sprintf("(%s%s).%s", star, id.Name, fn.Name.Name)
	}
	return fn.Name.Name
}

// A node started with --unsafe-no-fsync says so in its log, serves, and
// times no fsync, as etcd observes no WAL fsync with it; one started
// without it does neither (#1108; #1113's review: Astra 4, Opus 2).
func TestAnUnsafeNoFsyncNodeLogsAndTimesNoFsync(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		t.Run(fmt.Sprintf("unsafe-no-fsync %v", noSync), func(t *testing.T) {
			loopOf := watchLoops(t)
			var mu sync.Mutex
			var out bytes.Buffer
			tc := newTestClusterOf(t, 1, func(tc *testCluster) {
				tc.config = func(c *Config) {
					c.UnsafeNoFsync = noSync
					c.Logger = log.New(writerFunc(func(p []byte) (int, error) {
						mu.Lock()
						defer mu.Unlock()
						return out.Write(p)
					}), "", 0)
				}
			})
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			c := tc.rawClient(t, tc.endpoints[0])
			for {
				if _, err := c.Get(ctx, "/k"); err == nil {
					break
				} else if ctx.Err() != nil {
					t.Fatalf("the node serves no read 30 s after its start: %v", err)
				}
				time.Sleep(50 * time.Millisecond)
			}
			for i := range 5 {
				if _, err := c.Put(ctx, fmt.Sprintf("/k/%d", i), "v"); err != nil {
					t.Fatal(err)
				}
			}
			var writes, fsyncs uint64
			l := loopOf(tc.ids[0])
			if !onLoop(l, func() {
				writes, fsyncs = sampleCount(t, l.n.prom.WALWrite), sampleCount(t, l.n.prom.WALFsync)
			}) {
				t.Fatal("the node's loop ran nothing posted")
			}
			if writes == 0 {
				t.Fatalf("the node timed no log write after 5 puts")
			}
			if (fsyncs == 0) != noSync {
				t.Errorf("--unsafe-no-fsync %v: %d fsyncs timed for %d log writes", noSync, fsyncs, writes)
			}
			mu.Lock()
			defer mu.Unlock()
			if logged := strings.Contains(out.String(), "fsync disabled (--unsafe-no-fsync)"); logged != noSync {
				t.Errorf("--unsafe-no-fsync %v: the warning logged %v", noSync, logged)
			}
		})
	}
}

// sampleCount is the samples a histogram took.
func sampleCount(t *testing.T, h interface{ Write(*dto.Metric) error }) uint64 {
	t.Helper()
	var m dto.Metric
	if err := h.Write(&m); err != nil {
		t.Fatal(err)
	}
	return m.GetHistogram().GetSampleCount()
}
