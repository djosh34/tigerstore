// Package committed reads the Raft log from the WALs of stopped nodes, for
// the checks of the chaos and rolling-upgrade runs: the log of
// internal/wl, which the node runs, and main's, which the previous
// release ran and the offline upgrade from it reads.
package committed

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/djosh34/tigerstore/internal/osfs"
	tigerwal "github.com/djosh34/tigerstore/internal/wal"
	"github.com/djosh34/tigerstore/internal/wl"
	"go.etcd.io/raft/v3/raftpb"
)

// Node is the log that one stopped node's WAL holds.
type Node struct {
	Dir    string
	Commit uint64
	// Entries[i] is the entry at index First+i.
	First   uint64
	Entries []*raftpb.Entry
}

// Last is the index of the node's last entry.
func (n Node) Last() uint64 { return n.First + uint64(len(n.Entries)) - 1 }

// Validate checks that the node holds every entry from its first up to
// its commit index, if it committed any of them.
func (n Node) Validate() error {
	if n.Commit+1 < n.First || n.Commit > n.Last() {
		return fmt.Errorf("missing committed entries: commit %d, entries %d to %d", n.Commit, n.First, n.Last())
	}
	return nil
}

// Prefix returns the committed log from index first to the newest commit
// of ns, each entry from any log that holds it committed, after checking
// that the logs' committed entries agree. A log may start late, as one
// that installed a snapshot, and hold several runs of a node's log
// (ReadArchived): every entry a quorum appended is in some log, so only
// an index no log holds fails.
func Prefix(ns []Node, first uint64) ([]*raftpb.Entry, error) {
	if len(ns) == 0 {
		return nil, errors.New("no recovered WALs")
	}
	var top uint64
	for _, n := range ns {
		top = max(top, n.Commit)
	}
	if top < first {
		return nil, fmt.Errorf("no log commits index %d", first)
	}
	log := make([]*raftpb.Entry, top-first+1)
	from := make([]string, len(log))
	for _, n := range ns {
		for i := max(n.First, first); i <= n.Commit; i++ {
			a, k := n.Entries[i-n.First], i-first
			if b := log[k]; b == nil {
				log[k], from[k] = a, n.Dir
			} else if a.GetTerm() != b.GetTerm() || a.GetType() != b.GetType() || !bytes.Equal(a.Data, b.Data) {
				return nil, fmt.Errorf("conflicting committed entries at index %d in %s and %s", i, n.Dir, from[k])
			}
		}
	}
	for k, e := range log {
		if e == nil {
			return nil, fmt.Errorf("no log holds committed index %d", first+uint64(k))
		}
	}
	return log, nil
}

// Read reads the log of the stopped internal/wl node whose data dir is dir.
func Read(dir string) (Node, error) {
	l, err := wl.ReadLog(nil, dir)
	return Node{Dir: dir, Commit: l.Commit, First: l.Base + 1, Entries: l.Entries}, err
}

// ReadArchived reads the log of the stopped internal/wl node whose data
// dir is dir from its offset 0, below its newest checkpoint too, when the
// dir holds the log's first segment, as chaos's merge of its archive
// does: a Node for each run of entries that follow one another
// (wl.ReadArchivedLog), which Prefix joins with the other nodes' logs.
// Without the first segment it reads as Read.
func ReadArchived(dir string) ([]Node, error) {
	runs, err := wl.ReadArchivedLog(dir)
	var ns []Node
	for _, l := range runs {
		ns = append(ns, Node{Dir: dir, Commit: l.Commit, First: l.Base + 1, Entries: l.Entries})
	}
	return ns, err
}

// ReadMain reads the log of the stopped node of main's engine in dir from
// a private copy of its files, so that recovery's repairs never touch
// them.
func ReadMain(dir string) (Node, error) {
	src := filepath.Join(dir, "wal")
	names, err := os.ReadDir(src)
	if err != nil {
		return Node{}, err
	}
	tmp, err := os.MkdirTemp("", "committed-wal-")
	if err != nil {
		return Node{}, err
	}
	defer os.RemoveAll(tmp) //nolint:errcheck // a leftover temporary copy is harmless
	for _, n := range names {
		b, e := os.ReadFile(filepath.Join(src, n.Name()))
		if e != nil {
			return Node{}, e
		}
		if e = os.WriteFile(filepath.Join(tmp, n.Name()), b, 0o600); e != nil {
			return Node{}, e
		}
	}
	fs, err := osfs.New(tmp)
	if err != nil {
		return Node{}, err
	}
	w, r, err := tigerwal.Open(fs.WithoutSync())
	if err != nil {
		return Node{}, err
	}
	n := Node{Commit: r.HardState.Commit, First: r.Root.Index + 1, Dir: dir}
	// An archive of every segment, as the chaos runs' -env keeps, holds
	// the log from its first entry, below the checkpoint too.
	if w.Has(1) {
		n.First = 1
	}
	for i := n.First; i <= r.Last; i++ {
		e, err := w.Entry(i)
		if err != nil {
			return Node{}, errors.Join(err, w.Close())
		}
		n.Entries = append(n.Entries, e)
	}
	return n, w.Close()
}
