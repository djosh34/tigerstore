package wl

import (
	"bytes"
	"encoding/binary"
	"hash/maphash"
	"slices"
	"unsafe"
)

// The tree orders the keys for ranges: the live ones, and the deleted
// ones a read at the compacted revision or later may still see. A directory is a key prefix
// up to and including a '/'; it holds its keys and its subdirectories in
// one sorted array, each named by what follows the directory's path (a
// subdirectory's name ends in '/'), so walking the tree depth first gives
// the keys in byte order. Most names differ in their first 12 bytes,
// which each child keeps inline: a binary search seldom leaves the array.
// Kubernetes' keys are /registry/<resource>/<namespace>/<name>, so a
// directory holds one namespace of one resource, and a create or delete
// touches a small array.

type child struct {
	pfx [12]byte
	id  uint32 // key id, or dir id | dirBit
}

const (
	dirBit = 1 << 31
	noDir  = ^uint32(0)
)

type dirEnt struct {
	poff   uint64
	plen   uint32
	parent uint32
	// The children in order, in chunks of at most chunkMax: an insert or
	// a delete shifts one chunk, however large the directory.
	chunks [][]child
	// The watchers whose range covers every key of the directory, and
	// whether some watcher covers part of it, as of watch generation wgen.
	wgen  uint32
	wfull []int32
	wpart bool
}

// A directory left with no child, once compaction removed its last key,
// goes (removeDir): its path's bytes go back to the key slab, its id to
// free, and its parent goes the same way if it is left empty. Kept until
// a restart, namespace churn grew the directories without bound (#722).

type tree struct {
	treeWork // empty, with inlined no-op methods, unless built with wlcost
	st       *store
	dirs     []dirEnt
	free     []uint32 // the ids of directories removed, to reuse
	table    []uint64 // dir hash table: tag << 32 | dir id + 1
	mask     uint64
	seed     maphash.Seed
}

func (t *tree) init(st *store) {
	t.st = st
	t.table = make([]uint64, dirStart)
	t.mask = dirStart - 1
	t.seed = maphash.MakeSeed()
	t.dirs = append(t.dirs, dirEnt{parent: noDir})
	t.put(nil, 0)
}

func (t *tree) path(d uint32) []byte {
	e := &t.dirs[d]
	return t.st.kmem.bytes(e.poff, int(e.plen))
}

func (t *tree) put(path []byte, d uint32) {
	if 2*len(t.dirs) > len(t.table) {
		table := make([]uint64, 2*len(t.table))
		rehash(t.table, table)
		t.table, t.mask = table, uint64(len(table)-1)
	}
	putEntry(t.table, maphash.Bytes(t.seed, path), d)
}

func (t *tree) lookup(path []byte) (uint32, bool) {
	h := maphash.Bytes(t.seed, path)
	for i := h & t.mask; ; i = (i + 1) & t.mask {
		e := t.table[i]
		if e == 0 {
			return 0, false
		}
		if entryHash(e) == uint32(h) {
			d := uint32(e) - 1
			if bytes.Equal(t.path(d), path) {
				return d, true
			}
		}
	}
}

// dirOf returns the directory path of a key.
func dirOf(key []byte) []byte {
	return key[:bytes.LastIndexByte(key, '/')+1]
}

// A key's directory is the deepest prefix of it that ends in '/' within
// maxDirDepth such prefixes and maxDirPath bytes; past them, the rest of
// the key, '/' and all, is its name in that directory. Each directory
// keeps its whole path, so a key under 65,536 slashes made directories of
// 2 GiB of paths, past the directory arena, in a committed apply every
// node failed on again at each start (#689's review); now a new key's
// directories take at most maxDirDepth*maxDirPath bytes. The order holds:
// no directory past the bounds sorts beside such a name. Kubernetes' keys
// have four or five levels.
const (
	maxDirDepth = 32
	maxDirPath  = 512
)

// keyDir returns the directory path of key within the bounds.
func keyDir(key []byte) []byte {
	end, depth := 0, 0
	for i, b := range key {
		if b != '/' {
			continue
		}
		if i+1 > maxDirPath || depth == maxDirDepth {
			break
		}
		end, depth = i+1, depth+1
	}
	return key[:end]
}

// ensure returns the directory of path, making it and its parents.
func (t *tree) ensure(path []byte) (uint32, error) {
	if d, ok := t.lookup(path); ok {
		return d, nil
	}
	parent, err := t.ensure(dirOf(path[:len(path)-1]))
	if err != nil {
		return 0, err
	}
	poff, err := t.st.kmem.alloc(len(path))
	if err != nil {
		return 0, err
	}
	copy(t.st.kmem.mem[poff:], path)
	e := dirEnt{poff: poff, plen: uint32(len(path)), parent: parent}
	var d uint32
	if k := len(t.free); k > 0 {
		d, t.free = t.free[k-1], t.free[:k-1]
		t.dirs[d] = e
	} else {
		d = uint32(len(t.dirs))
		if len(t.dirs) == cap(t.dirs) {
			// Doubled here, not by append, whose growth the key cap could
			// not count exactly (dirGrowth).
			dirs := make([]dirEnt, len(t.dirs), 2*cap(t.dirs))
			copy(dirs, t.dirs)
			t.dirs = dirs
		}
		t.dirs = append(t.dirs, e)
	}
	t.st.arenaAlloc(poff, d|arenaDir)
	t.put(path, d)
	pl := t.dirs[parent].plen
	t.insertChild(parent, path[pl:], d|dirBit)
	return d, nil
}

func pfxOf(name []byte) (p [12]byte) {
	copy(p[:], name)
	return p
}

func cmpPfx(a, b *[12]byte) int {
	x, y := binary.BigEndian.Uint64(a[:8]), binary.BigEndian.Uint64(b[:8])
	if x != y {
		if x < y {
			return -1
		}
		return 1
	}
	u, v := binary.BigEndian.Uint32(a[8:]), binary.BigEndian.Uint32(b[8:])
	if u != v {
		if u < v {
			return -1
		}
		return 1
	}
	return 0
}

// name is a child's name in directory d.
func (t *tree) name(d uint32, c child) []byte {
	pl := t.dirs[d].plen
	if c.id&dirBit != 0 {
		return t.path(c.id &^ dirBit)[pl:]
	}
	return t.st.key(c.id)[pl:]
}

// chunkMax is the most children a chunk holds before it splits.
const chunkMax = 2048

// searchIn returns the first child in cs whose name in directory d is not
// before name, and whether it equals it.
func (t *tree) searchIn(d uint32, cs []child, name []byte) (int, bool) {
	p := pfxOf(name)
	lo, hi := 0, len(cs)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if treeWorkEnabled {
			t.countWork(1)
		}
		c := cmpPfx(&cs[m].pfx, &p)
		if c == 0 {
			c = bytes.Compare(t.name(d, cs[m]), name)
		}
		if c < 0 {
			lo = m + 1
		} else {
			hi = m
		}
	}
	return lo, lo < len(cs) && bytes.Equal(t.name(d, cs[lo]), name)
}

// search returns the position, chunk and index, of the first child of d
// whose name is not before name, and whether it equals it. The index may
// be its chunk's length: the position after the chunk's last child.
func (t *tree) search(d uint32, name []byte) (int, int, bool) {
	chunks := t.dirs[d].chunks
	if len(chunks) == 0 {
		return 0, 0, false
	}
	// The last chunk whose first child is not after name.
	lo, hi := 1, len(chunks)
	for lo < hi {
		m := int(uint(lo+hi) >> 1)
		if treeWorkEnabled {
			t.countWork(1)
		}
		if bytes.Compare(t.name(d, chunks[m][0]), name) <= 0 {
			lo = m + 1
		} else {
			hi = m
		}
	}
	ci := lo - 1
	i, found := t.searchIn(d, chunks[ci], name)
	return ci, i, found
}

func (t *tree) insertChild(d uint32, name []byte, id uint32) {
	e := &t.dirs[d]
	if len(e.chunks) == 0 {
		e.chunks = [][]child{{{pfx: pfxOf(name), id: id}}}
		return
	}
	ci, i, _ := t.search(d, name)
	if treeWorkEnabled {
		c := e.chunks[ci]
		t.countWork(len(c) - i)
		if len(c) == cap(c) {
			t.countWork(len(c)) // growing the backing array can copy it all
		}
	}
	c := slices.Insert(e.chunks[ci], i, child{pfx: pfxOf(name), id: id})
	if len(c) <= chunkMax {
		e.chunks[ci] = c
		return
	}
	half := len(c) / 2
	if treeWorkEnabled {
		t.countWork(len(c) - half)
	}
	right := append(make([]child, 0, chunkMax), c[half:]...)
	e.chunks[ci] = c[:half:chunkMax]
	if treeWorkEnabled {
		t.countWork(len(e.chunks) - ci - 1)
		if len(e.chunks) == cap(e.chunks) {
			t.countWork(len(e.chunks))
		}
	}
	e.chunks = slices.Insert(e.chunks, ci+1, right)
}

// insert adds key id, which is not in the tree.
func (t *tree) insert(id uint32) error {
	k := &t.st.keys[id]
	if k.dir == noDir {
		d, err := t.ensure(keyDir(t.st.key(id)))
		if err != nil {
			return err
		}
		k.dir = d
	}
	t.insertChild(k.dir, t.st.key(id)[t.dirs[k.dir].plen:], id)
	return nil
}

// remove takes key id out of the tree, and its directory with it if
// that is left empty. The key no longer names a directory: one put again
// finds or makes its directory as a new key does.
func (t *tree) remove(id uint32) {
	k := &t.st.keys[id]
	d := k.dir
	k.dir = noDir
	if t.removeChild(d, t.st.key(id)[t.dirs[d].plen:]) {
		t.removeDir(d)
	}
}

// removeChild takes the child of name out of directory d, and reports
// whether d is left with no child.
func (t *tree) removeChild(d uint32, name []byte) bool {
	ci, i, ok := t.search(d, name)
	if !ok {
		return false
	}
	e := &t.dirs[d]
	if treeWorkEnabled {
		t.countWork(len(e.chunks[ci]) - i)
	}
	e.chunks[ci] = slices.Delete(e.chunks[ci], i, i+1)
	if len(e.chunks[ci]) == 0 && len(e.chunks) > 1 {
		if treeWorkEnabled {
			t.countWork(len(e.chunks) - ci)
		}
		e.chunks = slices.Delete(e.chunks, ci, ci+1)
	}
	return len(e.chunks) == 1 && len(e.chunks[0]) == 0
}

// removeDir removes directory d, which has no child, and its parents
// that it leaves empty; the root stays. Each directory there is is in
// the index, from ensure on.
func (t *tree) removeDir(d uint32) {
	for d != 0 {
		e := t.dirs[d]
		path := t.path(d)
		for i := maphash.Bytes(t.seed, path) & t.mask; t.table[i] != 0; i = (i + 1) & t.mask {
			if uint32(t.table[i])-1 == d {
				removeEntry(t.table, i)
				break
			}
		}
		parent := e.parent
		empty := t.removeChild(parent, path[t.dirs[parent].plen:])
		t.st.kmem.free(e.poff, int(e.plen))
		t.dirs[d] = dirEnt{parent: noDir}
		t.free = append(t.free, d)
		if !empty {
			return
		}
		d = parent
	}
}

// dirEntSize is a directory's entry in dirs.
const dirEntSize = int64(unsafe.Sizeof(dirEnt{}))

// dirOwnHeap is what a live directory holds on Go's heap past its entry
// in dirs and its place in the table: its chunks' slice of one chunk, and
// its child in its parent's chunk, each in a block of Go's with room to
// grow. A key's own child the line counts per key (goPerTableMilli).
const dirOwnHeap = 64

// heapBytes is what the tree's directories hold on Go's heap past an
// empty tree's: dirs to its capacity and the table, which never shrink,
// and each live directory's own (dirOwnHeap). The key cap counts it with
// the tables (tablesAfter): with a directory per key, four deep, Go's
// heap grew 1.4 bytes a table byte, past what the line leaves it (#1036's
// Astra review). An empty tree's, the root and the table at its first
// size, is Go's heap at the start, which the buffers' (sizes.worst, as
// measured) counts.
func (t *tree) heapBytes() int64 {
	return int64(cap(t.dirs)-1)*dirEntSize + int64(len(t.table)-dirStart)*8 + int64(len(t.dirs)-len(t.free)-1)*dirOwnHeap
}

// dirGrowth is what c directories more, on top of held ones a write
// admitted before holds, grow heapBytes by: each its own (dirOwnHeap),
// and, past the free ids, dirs as its capacity doubles (newDir) and the
// table as it doubles at half full (put).
func (t *tree) dirGrowth(held, c int64) int64 {
	if c == 0 {
		return 0
	}
	n, free, room := int64(len(t.dirs)), int64(len(t.free)), int64(cap(t.dirs))
	n0, n1 := n+max(held-free, 0), n+max(held+c-free, 0)
	capOf := func(k int64) int64 {
		c := room
		for k > c {
			c *= 2
		}
		return c
	}
	grow := c*dirOwnHeap + (capOf(n1)-capOf(n0))*dirEntSize
	size := int64(len(t.table))
	for 2*n0 > size {
		size *= 2 // a doubling a held write counted
	}
	for ; 2*n1 > size; size *= 2 {
		grow += size * 8
	}
	return grow
}

// bytes estimates the tree's memory: its directories, their table, and a
// child per key.
func (t *tree) bytes() int64 {
	return int64(len(t.dirs))*int64(unsafe.Sizeof(dirEnt{})) + int64(len(t.table))*8 + int64(t.st.nkeys)*int64(unsafe.Sizeof(child{}))
}

// scan calls fn for each live key in [start, end) in order until fn
// returns false; a nil end has no bound.
func (t *tree) scan(start, end []byte, fn func(id uint32) bool) {
	t.visit(0, start, end, fn)
}

func (t *tree) visit(d uint32, start, end []byte, fn func(id uint32) bool) bool {
	e := &t.dirs[d]
	pl := int(e.plen)
	chunks := e.chunks
	ci, i := 0, 0
	seekC, seekI := -1, -1 // the child that holds start
	if start != nil && len(start) > pl && len(chunks) > 0 {
		rem := start[pl:]
		ci, i, _ = t.search(d, rem)
		// The child before the position: a directory there may hold start.
		pc, pi := ci, i-1
		if pi < 0 && pc > 0 {
			pc, pi = pc-1, len(chunks[pc-1])-1
		}
		if pi >= 0 {
			if c := chunks[pc][pi]; c.id&dirBit != 0 && bytes.HasPrefix(rem, t.name(d, c)) {
				ci, i, seekC, seekI = pc, pi, pc, pi
			}
		}
		if seekC < 0 {
			if i == len(chunks[ci]) && ci+1 < len(chunks) {
				ci, i = ci+1, 0
			}
			if i < len(chunks[ci]) {
				if c := chunks[ci][i]; c.id&dirBit != 0 && bytes.HasPrefix(rem, t.name(d, c)) {
					seekC, seekI = ci, i
				}
			}
		}
	}
	for ; ci < len(chunks); ci, i = ci+1, 0 {
		for ; i < len(chunks[ci]); i++ {
			c := chunks[ci][i]
			if c.id&dirBit != 0 {
				sub := c.id &^ dirBit
				if end != nil && bytes.Compare(t.path(sub), end) >= 0 {
					return false
				}
				var s []byte
				if ci == seekC && i == seekI {
					s = start
				}
				if !t.visit(sub, s, end, fn) {
					return false
				}
				continue
			}
			if end != nil && bytes.Compare(t.st.key(c.id), end) >= 0 {
				return false
			}
			// The chunks may change under fn only if fn writes, which no
			// reader does.
			if !fn(c.id) {
				return false
			}
		}
	}
	return true
}
