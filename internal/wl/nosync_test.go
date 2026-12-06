//go:build !(sim || simio)

package wl

import (
	"bytes"
	"context"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// The log's segments open with O_DSYNC, each write durable as it
// returns, and without it under --unsafe-no-fsync, as etcd's WAL writes
// without its fdatasync (#1108).
func TestUnsafeNoFsyncOpensSegmentsWithoutODsync(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		path := filepath.Join(t.TempDir(), "seg")
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		fd, err := sysEnv{noSync: noSync}.openDirect(path)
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
	}
}

// countSyncs is a syncer that counts its syncs.
type countSyncs struct{ n int }

func (c *countSyncs) Sync() error { c.n++; return nil }

// sysEnv.sync syncs, and skips the sync under --unsafe-no-fsync (#1108).
func TestUnsafeNoFsyncSkipsTheSync(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		var c countSyncs
		if err := (sysEnv{noSync: noSync}).sync(&c); err != nil {
			t.Fatal(err)
		}
		if want := map[bool]int{false: 1, true: 0}[noSync]; c.n != want {
			t.Errorf("--unsafe-no-fsync %v: %d syncs; want %d", noSync, c.n, want)
		}
	}
}

// Every explicit sync of the node goes through sysEnv.sync, and only the
// system reads the flag: a sync made around it would still sync under
// --unsafe-no-fsync (#1108's ruling: one guarded helper, and nothing
// else checks the flag).
func TestEverySyncGoesThroughTheHelper(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	direct := regexp.MustCompile(`\.Sync\(\)|\bsysFsync\(|\bunix\.Fsync\(|\bunix\.Fdatasync\(`)
	// The helper itself, fdFile, and the two builds' own definitions.
	allowed := map[string]bool{
		"sys_os.go:	return f.Sync()": true,
		"sys_os.go:func sysFsync(fd int) error                              { return unix.Fsync(fd) }":   true,
		"sys_sim.go:func (sysEnv) sync(f syncer) error { return f.Sync() }":                              true,
		"sys_sim.go:func sysFsync(fd int) error                              { return fds().Fsync(fd) }": true,
		"sys.go:func (f fdFile) Sync() error { return sysFsync(int(f)) }":                                true,
	}
	readers := map[string]bool{}
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for i, line := range strings.Split(string(b), "\n") {
			code, _, _ := strings.Cut(line, "//")
			if direct.MatchString(code) && !allowed[f+":"+line] {
				t.Errorf("%s:%d syncs around sysEnv.sync: %s", f, i+1, strings.TrimSpace(line))
			}
			if strings.Contains(code, "noSync") {
				readers[f] = true
			}
		}
	}
	if len(readers) != 1 || !readers["sys_os.go"] {
		t.Errorf("noSync is read in %v; want sys_os.go alone", readers)
	}
}

// A node started with --unsafe-no-fsync says so in its log, and serves
// (#1108).
func TestUnsafeNoFsyncIsLogged(t *testing.T) {
	var mu sync.Mutex
	var out bytes.Buffer
	tc := newTestClusterOf(t, 1, func(tc *testCluster) {
		tc.config = func(c *Config) {
			c.UnsafeNoFsync = true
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
	mu.Lock()
	defer mu.Unlock()
	if !strings.Contains(out.String(), "fsync disabled (--unsafe-no-fsync)") {
		t.Fatalf("a node started with --unsafe-no-fsync logged no warning:\n%s", out.String())
	}
}
