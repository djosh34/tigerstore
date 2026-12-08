package wl

import "errors"

// Protobuf by hand: requests are read in place, replies written straight
// into records.

var errProto = errors.New("malformed protobuf")

func putUvarint(b []byte, v uint64) int {
	i := 0
	for v >= 0x80 {
		b[i] = byte(v) | 0x80
		v >>= 7
		i++
	}
	b[i] = byte(v)
	return i + 1
}

func appendUvarint(b []byte, v uint64) []byte {
	for v >= 0x80 {
		b = append(b, byte(v)|0x80)
		v >>= 7
	}
	return append(b, byte(v))
}

func sizeVarint(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func appendTag(b []byte, num, typ int) []byte { return appendUvarint(b, uint64(num)<<3|uint64(typ)) }

func appendVarintField(b []byte, num int, v uint64) []byte {
	return appendUvarint(appendTag(b, num, 0), v)
}

func appendBytesField(b []byte, num int, p []byte) []byte {
	b = appendUvarint(appendTag(b, num, 2), uint64(len(p)))
	return append(b, p...)
}

// sizeVarintField is the size of a varint field, 0 for a zero value
// that proto3 leaves out.
func sizeVarintField(num int, v uint64) int {
	if v == 0 {
		return 0
	}
	return sizeVarint(uint64(num)<<3) + sizeVarint(v)
}

func sizeBytesField(num int, n int) int {
	return sizeVarint(uint64(num)<<3|2) + sizeVarint(uint64(n)) + n
}

func uvarint(b []byte) (uint64, int) {
	var v uint64
	for i := 0; i < len(b) && i < 10; i++ {
		c := b[i]
		v |= uint64(c&0x7f) << (7 * i)
		if c < 0x80 {
			return v, i + 1
		}
	}
	return 0, -1
}

// field reads the next field of m: its number, wire type, varint value
// or bytes, and the rest of m. It is the log's reader too, so what it
// takes and refuses stays as it is: every node, of every release, must
// read an entry the same way. Where it differs from protobuf-go, a
// client's request is put right before it is read (wireNorm).
func field(m []byte) (num int, typ int, v uint64, p []byte, rest []byte, err error) {
	t, n := uvarint(m)
	if n < 0 {
		return 0, 0, 0, nil, nil, errProto
	}
	m = m[n:]
	num, typ = int(t>>3), int(t&7)
	switch typ {
	case 0:
		v, n = uvarint(m)
		if n < 0 {
			return 0, 0, 0, nil, nil, errProto
		}
		return num, typ, v, nil, m[n:], nil
	case 2:
		l, n := uvarint(m)
		if n < 0 || uint64(len(m)-n) < l {
			return 0, 0, 0, nil, nil, errProto
		}
		return num, typ, 0, m[n : n+int(l)], m[n+int(l):], nil
	case 1:
		// Fixed-size fields: no field of etcd's requests is one, so, as
		// protobuf-go reads a field of the wrong wire type, it is unknown
		// and its bytes are skipped.
		if len(m) < 8 {
			return 0, 0, 0, nil, nil, errProto
		}
		return num, typ, 0, nil, m[8:], nil
	case 5:
		if len(m) < 4 {
			return 0, 0, 0, nil, nil, errProto
		}
		return num, typ, 0, nil, m[4:], nil
	}
	return 0, 0, 0, nil, nil, errProto
}

// maxFieldNum is protobuf's largest field number, and groupDepth
// protobuf-go's limit on how deep groups nest in an unknown field.
const (
	maxFieldNum = 1<<29 - 1
	groupDepth  = 10000
)

// wireNorm makes a client's message msg one that field reads as
// protobuf-go, and so etcd, reads msg (#1094). protobuf-go refuses a
// field number of 0 or past maxFieldNum, which field takes, and skips a
// well-formed group as an unknown field, which field refuses. So wireNorm
// refuses the first and returns msg without its groups: msg itself when
// it has none, else a copy. It runs where a request is first read, never
// on the log's bytes, and what goes to the log is what it returns: an
// entry holds nothing that field, in this release or one before, reads
// another way. It looks at msg's own fields, not at those of the messages
// in them, a Txn's operations or a Watch's create request, which field
// reads as before.
func wireNorm(msg []byte) ([]byte, error) {
	var out []byte
	kept := 0 // msg up to here is in out, once it has a group
	for m := msg; len(m) > 0; {
		t, n := uvarint(m)
		if n < 0 || t>>3-1 >= maxFieldNum {
			return nil, errProto
		}
		if t&7 != 3 {
			_, _, _, _, rest, err := field(m)
			if err != nil {
				return nil, err
			}
			m = rest
			continue
		}
		rest, ok := skipGroup(m[n:], int(t>>3), groupDepth)
		if !ok {
			return nil, errProto
		}
		at := len(msg) - len(m)
		out = append(out, msg[kept:at]...)
		kept = len(msg) - len(rest)
		m = rest
	}
	if kept == 0 {
		return msg, nil
	}
	return append(out, msg[kept:]...), nil
}

// skipGroup skips the fields of group num, whose start tag was read, up
// to and with its end tag: what is left of m, and whether the group was
// well formed, with groups nested in it at most depth deep.
func skipGroup(m []byte, num, depth int) ([]byte, bool) {
	if depth < 0 {
		return nil, false
	}
	for {
		t, n := uvarint(m)
		if n < 0 {
			return nil, false
		}
		if t&7 == 4 {
			return m[n:], int(t>>3) == num
		}
		if t>>3-1 >= maxFieldNum {
			return nil, false
		}
		if t&7 == 3 {
			rest, ok := skipGroup(m[n:], int(t>>3), depth-1)
			if !ok {
				return nil, false
			}
			m = rest
			continue
		}
		_, _, _, _, rest, err := field(m)
		if err != nil {
			return nil, false
		}
		m = rest
	}
}

// rangeReq is a RangeRequest read in place.
type rangeReq struct {
	key, end     []byte
	limit, rev   int64
	serializable bool
	keysOnly     bool
	countOnly    bool
	// Sort order and target, and the revision filters: etcd's.
	sortOrder, sortTarget uint64
	minMod, maxMod        int64
	minCreate, maxCreate  int64
}

func parseRange(m []byte, r *rangeReq) error {
	*r = rangeReq{}
	for len(m) > 0 {
		num, _, v, p, rest, err := field(m)
		if err != nil {
			return err
		}
		m = rest
		switch num {
		case 1:
			r.key = p
		case 2:
			r.end = p
		case 3:
			r.limit = int64(v)
		case 4:
			r.rev = int64(v)
		case 7:
			r.serializable = v != 0
		case 8:
			r.keysOnly = v != 0
		case 9:
			r.countOnly = v != 0
		case 5:
			r.sortOrder = v
		case 6:
			r.sortTarget = v
		case 10:
			r.minMod = int64(v)
		case 11:
			r.maxMod = int64(v)
		case 12:
			r.minCreate = int64(v)
		case 13:
			r.maxCreate = int64(v)
		}
	}
	return nil
}

type putReq struct {
	key, value  []byte
	lease       int64
	prevKV      bool
	ignoreValue bool
	ignoreLease bool
}

func parsePut(m []byte, r *putReq) error {
	*r = putReq{}
	for len(m) > 0 {
		num, _, v, p, rest, err := field(m)
		if err != nil {
			return err
		}
		m = rest
		switch num {
		case 1:
			r.key = p
		case 2:
			r.value = p
		case 3:
			r.lease = int64(v)
		case 4:
			r.prevKV = v != 0
		case 5:
			r.ignoreValue = v != 0
		case 6:
			r.ignoreLease = v != 0
		}
	}
	return nil
}

type delReq struct {
	key, end []byte
	prevKV   bool
}

func parseDel(m []byte, r *delReq) error {
	*r = delReq{}
	for len(m) > 0 {
		num, _, v, p, rest, err := field(m)
		if err != nil {
			return err
		}
		m = rest
		switch num {
		case 1:
			r.key = p
		case 2:
			r.end = p
		case 3:
			r.prevKV = v != 0
		}
	}
	return nil
}

// compare is a Txn's Compare.
type compare struct {
	result, target int
	key, end       []byte
	num            int64  // version, create or mod revision, or lease
	value          []byte // for a value compare
}

func parseCompare(m []byte, c *compare) error {
	*c = compare{}
	for len(m) > 0 {
		num, _, v, p, rest, err := field(m)
		if err != nil {
			return err
		}
		m = rest
		switch num {
		case 1:
			c.result = int(v)
		case 2:
			c.target = int(v)
		case 3:
			c.key = p
		case 4, 5, 6, 8:
			c.num = int64(v)
		case 7:
			c.value = p
		case 64:
			c.end = p
		}
	}
	return nil
}

// boolUvarint is b as a uvarint field's value: 1 or 0.
func boolUvarint(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}
