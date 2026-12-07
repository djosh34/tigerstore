package wl

import (
	"errors"
	"math/bits"
	"unsafe"
)

// mmapSlice reserves room for n values of a pointer-free type T.
func mmapSlice[T any](n int) ([]T, error) {
	var z T
	b, err := mmapBytes(n * int(unsafe.Sizeof(z)))
	if err != nil {
		return nil, err
	}
	return unsafe.Slice((*T)(unsafe.Pointer(&b[0])), n), nil
}

// munmapSlice gives back what mmapSlice reserved.
func munmapSlice[T any](s []T) error {
	var z T
	return unixMunmap(unsafe.Slice((*byte)(unsafe.Pointer(unsafe.SliceData(s))), len(s)*int(unsafe.Sizeof(z))))
}

// slab hands out byte ranges of a big mapping in size classes, eight per
// doubling, with a free list per class threaded through the free slots.
// Offset 0 is never handed out, so 0 means "none".
type slab struct {
	mem   []byte
	top   int
	heads [classes]uint64
	used  int64 // bytes of the slots handed out
	// held is how far the slab's pages are resident though its top lies
	// lower: pages dropPages could not give back, or, in the records'
	// slab, pages a shrink left to give back a step at a time (giveBack).
	// resident counts them.
	held int
	// refused is set once the system refused to take the records' slab's
	// pages back (giveBack): they stay held, and no turn tries again.
	refused bool
	// bump, while the key arena is moved down across turns (arenaMove),
	// hands out slots only past top: a freed slot below may lie where the
	// move puts the slots it has not moved yet.
	bump bool
}

const (
	minClass = 64
	classes  = 8 * 20
)

func newSlab(n int) (*slab, error) {
	mem, err := mmapBytes(n)
	if err != nil {
		return nil, err
	}
	return &slab{mem: mem, top: minClass}, nil
}

// classOf returns the class of n bytes and its slot size.
func classOf(n int) (int, int) {
	if n <= minClass {
		return 0, minClass
	}
	k := bits.Len(uint(n-1)) - 1 // 2^k < n <= 2^(k+1)
	base := 1 << k
	step := base >> 3
	j := (n - 1 - base) / step
	return (k-6)*8 + j + 1, base + (j+1)*step
}

var errSlabFull = errors.New("the store's slab is full")

// reuses reports whether a slot of n bytes would come from the free slots
// of its class, not from past the slab's top.
func (s *slab) reuses(n int) bool {
	c, _ := classOf(n)
	return s.heads[c] != 0 && !s.bump
}

func (s *slab) alloc(n int) (uint64, error) {
	c, size := classOf(n)
	if h := s.heads[c]; h != 0 && !s.bump {
		s.heads[c] = *(*uint64)(unsafe.Pointer(&s.mem[h]))
		s.used += int64(size)
		return h, nil
	}
	off := s.top
	if off+size > len(s.mem) {
		return 0, errSlabFull
	}
	s.top += size
	s.used += int64(size)
	return uint64(off), nil
}

func (s *slab) free(off uint64, n int) {
	if off == 0 {
		return
	}
	c, size := classOf(n)
	s.used -= int64(size)
	*(*uint64)(unsafe.Pointer(&s.mem[off])) = s.heads[c]
	s.heads[c] = off
}

// resident is how far the slab's pages are taken: its top, or what it
// could not give back past it (held).
func (s *slab) resident() int { return max(s.top, s.held) }

func (s *slab) bytes(off uint64, n int) []byte { return s.mem[off : int(off)+n : int(off)+n] }

// slotEnd is where the slot of n bytes at off ends.
func slotEnd(off uint64, n int) int {
	_, size := classOf(n)
	return int(off) + size
}

// shrink lowers the slab's top to to, a page boundary, and leaves the
// pages past it held, to give back a step a turn (giveBack): the free
// lists keep only the free slots that end by to. Every slot handed out
// must end by to. A slab that holds no record starts again from its
// bottom: the free slots below to may be of classes no record takes
// again, as after records change size, and the next records grew the top
// past the limit at once (#779).
func (s *slab) shrink(to int) {
	if s.used == 0 {
		clear(s.heads[:])
		s.held = max(s.held, s.top)
		s.top = minClass
		return
	}
	if to >= s.top {
		return
	}
	for c := range s.heads {
		size := minClass
		if c > 0 {
			size = classSize(c)
		}
		var prev uint64
		for h := s.heads[c]; h != 0; {
			next := *(*uint64)(unsafe.Pointer(&s.mem[h]))
			if int(h)+size <= to {
				if prev == 0 {
					s.heads[c] = h
				} else {
					*(*uint64)(unsafe.Pointer(&s.mem[prev])) = h
				}
				prev = h
			}
			h = next
		}
		if prev == 0 {
			s.heads[c] = 0
		} else {
			*(*uint64)(unsafe.Pointer(&s.mem[prev])) = 0
		}
	}
	s.held = max(s.held, s.top)
	s.top = to
}

// slabDropStep is the most of the records' slab's pages one turn gives
// back (giveBack): an emptied slab after records changed size gave back
// nearly all of it at once, some 29 ms a GiB on one host: some 0.8 s on
// the loop at a 128 GiB budget, whose limit is half the fixed slab, and up
// to 1.4 s for the whole slab, past the 1 s election timeout (#962's
// review).
const slabDropStep = 256 << 20

// slabDrop is dropPages for the records' slab (giveBack); a test makes the
// system refuse it.
var slabDrop = dropPages

// giveBack gives back the pages a shrink left past the slab's top (held),
// left bytes at most, from the highest down, and returns what it gave
// back; giving reports whether pages are left to give back. Pages past
// the top are free: a slot handed out since lies below it. Pages the system refuses, locked ones before Linux
// 5.18, stay held, counted as resident, and are not tried again, as the
// key arena's are (#1028's review, #1117).
func (s *slab) giveBack(left int) int {
	if s.held <= s.top || s.refused || left < pageSize {
		if s.held <= s.top {
			s.held = 0
		}
		return 0
	}
	// The page the top lies in stays: slots below the top may be in it.
	from := (max(s.top, s.held-left) + pageSize - 1) &^ (pageSize - 1)
	if from >= s.held {
		s.held = 0
		return 0
	}
	if !slabDrop(s.mem[from:s.held]) {
		s.refused = true
		return 0
	}
	// The system takes the pages to the one held ends in (madvise rounds
	// up): they count against the turn's step (#962's second re-check).
	gave := (s.held+pageSize-1)&^(pageSize-1) - from
	s.held = from
	if s.held <= (s.top+pageSize-1)&^(pageSize-1) {
		s.held = 0
	}
	return gave
}

// giving reports whether the slab has pages to give back on a later turn.
func (s *slab) giving() bool { return s.held > s.top && !s.refused }

// classSize is the slot size of class c > 0: classOf's, the other way.
func classSize(c int) int {
	k, j := (c-1)/8+6, (c-1)%8
	base := 1 << k
	return base + (j+1)*(base>>3)
}
