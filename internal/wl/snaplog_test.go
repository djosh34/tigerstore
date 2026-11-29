package wl

import (
	"bytes"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
)

// installLogShell keeps a node's log lines; an install also tells it the
// members changed.
type installLogShell struct {
	shell
	logger *log.Logger
}

func (s *installLogShell) logf(format string, args ...any) { s.logger.Printf(format, args...) }
func (s *installLogShell) membersChanged()                 {}

// An install logs one line with the keys it loaded, the bytes of the
// file and how long the loop was held: the loop answers nothing while it
// loads, so the line is how an operator sees the stall (#811).
func TestASnapshotInstallLogsItsKeysBytesAndStall(t *testing.T) {
	const keys = 500
	n, l := ckptNode(t)
	for i := range keys {
		putValue(t, n.st, l, fmt.Sprintf("/snap/%04d", i), "value")
	}
	writeCkptAt(t, n, 7)
	b, err := os.ReadFile(filepath.Join(n.ckptDir, ckptName(7)))
	if err != nil {
		t.Fatal(err)
	}
	recv := filepath.Join(t.TempDir(), "received")
	if err := os.WriteFile(recv, b, 0o600); err != nil {
		t.Fatal(err)
	}
	m, _ := ckptNode(t)
	if m.wal, err = openWAL(sysEnv{}, t.TempDir(), sizeFor(0).stage, 0, 0, nil); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(m.wal.close)
	var out bytes.Buffer
	m.shell = &installLogShell{logger: log.New(&out, "", 0)}
	sn := &pb.Snapshot{Data: []byte(recv), Metadata: &pb.SnapshotMetadata{Index: new(uint64(9)), Term: new(uint64(1)), ConfState: m.confState}}
	if err := m.installSnapshot(sn); err != nil {
		t.Fatal(err)
	}
	line := regexp.MustCompile(`installed a snapshot at index 9, revision \d+: (\d+) keys, (\d+) bytes, the loop held for (\S+)`).FindStringSubmatch(out.String())
	if line == nil {
		t.Fatalf("the install logged no line with its keys, bytes and stall: %q", out.String())
	}
	if got, _ := strconv.Atoi(line[1]); got != keys {
		t.Errorf("the line gives %d keys, want %d", got, keys)
	}
	if got, _ := strconv.Atoi(line[2]); got != len(b) {
		t.Errorf("the line gives %d bytes, want the file's %d", got, len(b))
	}
	if line[3] == "" || line[3][0] == '-' {
		t.Errorf("the line gives the loop held for %q", line[3])
	}
}
