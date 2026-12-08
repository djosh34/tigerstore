package wl

import (
	"bytes"
	"math"
	"slices"
)

// MaxRequestBytes is etcd's default --max-request-bytes, and the most wl
// takes: its buffers, batches, peer frames and checkpoints are sized for
// it.
const MaxRequestBytes = 1536 << 10

// MaxTxnOpsCeiling is the most --max-txn-ops wl takes (#968's review).
const MaxTxnOpsCeiling = 1024

// Requests are checked as they come in, before they are proposed, as
// etcd's server checks them: a request the apply would reject never
// reaches the log, and no Txn stops halfway through its apply.

const (
	maxTxnOps       = 128
	maxRequestBytes = MaxRequestBytes

	msgEmptyKey      = "etcdserver: key is not provided"
	msgValueProvided = "etcdserver: value is provided"
	msgLeaseProvided = "etcdserver: lease is provided"
	msgTooManyOps    = "etcdserver: too many operations in txn request"
	msgDuplicateKey  = "etcdserver: duplicate key given in txn request"
	msgKeyNotFound   = "etcdserver: key not found"
	msgTooLarge      = "etcdserver: request is too large"
	msgSortOption    = "etcdserver: invalid sort option"
)

func invalid(msg string) error { return requestErr(codeInvalidArgument, msg) }

// raftRequestBytes is what etcd's InternalRaftRequest adds around a
// write of n bytes: its header of hdr bytes (headerBytes), and the
// write's tag, one byte, and length.
func raftRequestBytes(n, hdr int) int { return headerField(hdr) + 1 + sizeVarint(uint64(n)) }

// headerField is the size of an InternalRaftRequest's header of hdr
// bytes: field 100, two bytes of tag, and its length.
func headerField(hdr int) int { return 2 + sizeVarint(uint64(hdr)) + hdr }

// requestID is the request ID the header is sized with: 10 bytes, etcd's
// longest. etcd's ID is its member ID's low 16 bits, then 48 bits of time
// and count (idutil.Generator), so its width depends on etcd's member ID,
// a hash of the peer URLs and the cluster token for a member it started
// with: 10 bytes whenever bit 15 of it is set. A tigerstore member's ID
// can't match it, so wl counts the longest; the difftest's etcd takes 10
// bytes (#988).
const requestID = math.MaxUint64

// headerBytes is what the header of etcd's InternalRaftRequest holds for
// a write of s: the request ID (requestID), and the caller's name and
// auth revision. With auth on, that is the identity authAllows found, a
// token's user too; with it off, a client certificate's name, with
// --client-cert-auth (#952). An identity found while auth was on counts
// no more once it is off (#988's review).
func (n *node) headerBytes(c *client, s *stream) int {
	who := 0
	if n.auth.enabled {
		who = int(s.who)
	}
	if !n.auth.enabled && n.clientCertAuth && c.certedOf(s) {
		// etcd's AuthInfoFromTLS: the certificate's name, if it has one,
		// and the auth store's revision, whatever it reached while auth
		// was on; only with --client-cert-auth (#1088).
		who = sizeStringField(2, c.nameOf(s)) + sizeVarintField(3, n.auth.revision)
	}
	return sizeVarintField(1, requestID) + who
}

// checkRequest checks a write or a Txn of kind before it is proposed. As
// etcd's server, it limits a Txn to maxOps operations (--max-txn-ops),
// and the size of the request as etcd would replicate it, with hdr, its
// header (headerBytes), to limit (node.requestLimit): in etcd's order,
// which checks what a request holds before its size as proposed (#1082).
func checkRequest(kind uint8, msg []byte, hdr, limit, maxOps int) error {
	var err error
	switch kind {
	case kPut:
		err = checkPut(msg)
	case kDel:
		err = checkDel(msg)
	case kTxn:
		err = checkTxn(msg, maxOps)
		for branch := 2; err == nil && branch <= 3; branch++ {
			err = intervals(msg, branch)
		}
	}
	if err == nil && raftRequestBytes(len(msg), hdr)+len(msg) > limit {
		return invalid(msgTooLarge)
	}
	return err
}

func checkRange(r *rangeReq, msg []byte) error {
	if len(r.key) == 0 {
		return invalid(msgEmptyKey)
	}
	for m := msg; len(m) > 0; {
		num, _, v, _, rest, err := field(m)
		if err != nil {
			return badRequest(err)
		}
		if (num == 5 && v > 2) || (num == 6 && v > 4) { // sort order, sort target
			return invalid(msgSortOption)
		}
		m = rest
	}
	return nil
}

// checkRangeStream is etcd's checkRangeStreamRequest: a RangeStream
// neither sorts nor filters.
func checkRangeStream(r *rangeReq) error {
	if !r.defaultOrder() {
		return requestErr(codeUnimplemented, "RangeStream does not support custom sort orders")
	}
	if r.filters() {
		return requestErr(codeUnimplemented, "RangeStream does not support revision filters")
	}
	return nil
}

func checkPut(msg []byte) error {
	var r putReq
	if err := parsePut(msg, &r); err != nil {
		return badRequest(err)
	}
	switch {
	case len(r.key) == 0:
		return invalid(msgEmptyKey)
	case r.ignoreValue && len(r.value) != 0:
		return invalid(msgValueProvided)
	case r.ignoreLease && r.lease != 0:
		return invalid(msgLeaseProvided)
	}
	return nil
}

func checkDel(msg []byte) error {
	var r delReq
	if err := parseDel(msg, &r); err != nil {
		return badRequest(err)
	}
	if len(r.key) == 0 {
		return invalid(msgEmptyKey)
	}
	return nil
}

// checkTxn checks a Txn and the Txns inside it, which together may have
// at most maxOps operations in a list.
func checkTxn(msg []byte, maxOps int) error {
	var counts [4]int
	for m := msg; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return badRequest(err)
		}
		m = rest
		if num < 1 || num > 3 {
			continue
		}
		counts[num]++
		if num == 1 {
			var c compare
			if err := parseCompare(p, &c); err != nil {
				return badRequest(err)
			}
			if len(c.key) == 0 {
				return invalid(msgEmptyKey)
			}
		}
	}
	opc := max(counts[1], counts[2], counts[3])
	if opc > maxOps {
		return invalid(msgTooManyOps)
	}
	for branch := 2; branch <= 3; branch++ {
		if err := checkBranch(msg, branch, maxOps-opc); err != nil {
			return err
		}
	}
	return nil
}

// checkBranch checks each operation of a Txn branch.
func checkBranch(msg []byte, branch, maxOps int) error {
	for m := msg; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return badRequest(err)
		}
		m = rest
		if num != branch {
			continue
		}
		onum, _, _, op, _, err := field(p)
		if len(p) == 0 {
			return invalid(msgKeyNotFound)
		}
		if err != nil {
			return badRequest(err)
		}
		switch onum {
		case 1:
			var r rangeReq
			if err := parseRange(op, &r); err != nil {
				return badRequest(err)
			}
			if err := checkRange(&r, op); err != nil {
				return err
			}
		case 2:
			if err := checkPut(op); err != nil {
				return err
			}
		case 3:
			if err := checkDel(op); err != nil {
				return err
			}
		case 4:
			if err := checkTxn(op, maxOps); err != nil {
				return err
			}
		default:
			return invalid(msgKeyNotFound)
		}
	}
	return nil
}

// intervals is etcd's checkIntervals for a Txn's branch: no key is put
// twice, nor put and deleted, in the branch and the Txns nested in it,
// but for a key a nested Txn puts in both of its branches, of which only
// one runs. A small branch with no nested Txn, a Kubernetes write's, is
// checked pair by pair without allocating. A larger one takes the puts
// sorted and the deletes in an index (delIndex), and one with nested
// Txns etcd's steps (nestedIntervals), in O(n log n): pair by pair, a
// Txn of 10000 puts held the loop for about 1.8 s once --max-txn-ops
// let one in (#968's review; the check came with #689).
func intervals(msg []byte, branch int) error {
	nested, ops := false, 0
	for m := msg; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return badRequest(err)
		}
		m = rest
		if num == branch {
			ops++
			if onum, _, _, _, _, err := field(p); err == nil && onum == 4 {
				nested = true
			}
		}
	}
	if nested {
		_, _, err := nestedIntervals(msg, branch)
		return err
	}
	if ops > intervalsPairs {
		return flatIntervals(msg, branch)
	}
	// Each put against the other puts and the deletes of the branch.
	i := -1
	for m := msg; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return badRequest(err)
		}
		m = rest
		if num != branch {
			continue
		}
		i++
		onum, _, _, op, _, err := field(p)
		if err != nil || onum != 2 {
			continue
		}
		var r putReq
		if err := parsePut(op, &r); err != nil {
			return badRequest(err)
		}
		j := -1
		for o := msg; len(o) > 0; {
			num, _, _, q, rest, err := field(o)
			if err != nil {
				return badRequest(err)
			}
			o = rest
			if num != branch {
				continue
			}
			if j++; j == i {
				continue
			}
			onum, _, _, op2, _, err := field(q)
			if err != nil {
				continue
			}
			switch onum {
			case 2:
				var r2 putReq
				if err := parsePut(op2, &r2); err != nil {
					return badRequest(err)
				}
				if bytes.Equal(r.key, r2.key) {
					return invalid(msgDuplicateKey)
				}
			case 3:
				var d delReq
				if err := parseDel(op2, &d); err != nil {
					return badRequest(err)
				}
				if overlaps(r.key, d.key, d.end) {
					return invalid(msgDuplicateKey)
				}
			}
		}
	}
	return nil
}

// intervalsPairs is the most operations a branch with no nested Txn has
// for intervals to check it pair by pair; the tests lower it.
var intervalsPairs = 16

// flatIntervals checks a branch with no nested Txn: its puts sorted, for
// a key put twice, and each against the index of its deletes.
func flatIntervals(msg []byte, branch int) error {
	var keys [][]byte
	var dels delIndex
	for m := msg; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return badRequest(err)
		}
		m = rest
		if num != branch {
			continue
		}
		onum, _, _, op, _, err := field(p)
		if err != nil {
			continue
		}
		switch onum {
		case 2:
			var r putReq
			if err := parsePut(op, &r); err != nil {
				return badRequest(err)
			}
			keys = append(keys, r.key)
		case 3:
			var d delReq
			if err := parseDel(op, &d); err != nil {
				return badRequest(err)
			}
			dels.add(d.key, d.end)
		}
	}
	slices.SortFunc(keys, bytes.Compare)
	for i, k := range keys {
		if i > 0 && bytes.Equal(keys[i-1], k) || dels.has(k) {
			return invalid(msgDuplicateKey)
		}
	}
	return nil
}

// nestedIntervals is etcd's checkIntervals itself, for a branch with
// nested Txns: it returns the keys the branch puts and the deletes it
// takes.
func nestedIntervals(msg []byte, branch int) (map[string]bool, *delIndex, error) {
	type op struct {
		kind int
		body []byte
	}
	var ops []op
	for m := msg; len(m) > 0; {
		num, _, _, p, rest, err := field(m)
		if err != nil {
			return nil, nil, badRequest(err)
		}
		m = rest
		if num != branch {
			continue
		}
		onum, _, _, body, _, err := field(p)
		if err != nil {
			return nil, nil, badRequest(err)
		}
		ops = append(ops, op{onum, body})
	}
	dels := &delIndex{}
	for _, o := range ops {
		if o.kind == 3 {
			var r delReq
			if err := parseDel(o.body, &r); err != nil {
				return nil, nil, badRequest(err)
			}
			dels.add(r.key, r.end)
		}
	}
	puts := map[string]bool{}
	for _, o := range ops {
		if o.kind != 4 {
			continue
		}
		putsThen, delsThen, err := nestedIntervals(o.body, 2)
		if err != nil {
			return nil, nil, err
		}
		putsElse, delsElse, err := nestedIntervals(o.body, 3)
		if err != nil {
			return nil, nil, err
		}
		for k := range putsThen {
			if puts[k] || dels.has([]byte(k)) {
				return nil, nil, invalid(msgDuplicateKey)
			}
			puts[k] = true
		}
		for k := range putsElse {
			if (puts[k] && !putsThen[k]) || dels.has([]byte(k)) {
				return nil, nil, invalid(msgDuplicateKey)
			}
			puts[k] = true
		}
		dels.union(delsThen)
		dels.union(delsElse)
	}
	for _, o := range ops {
		if o.kind != 2 {
			continue
		}
		var r putReq
		if err := parsePut(o.body, &r); err != nil {
			return nil, nil, badRequest(err)
		}
		k := string(r.key)
		if puts[k] || dels.has(r.key) {
			return nil, nil, invalid(msgDuplicateKey)
		}
		puts[k] = true
	}
	return puts, dels, nil
}

// delIndex is the deletes a branch takes, as overlaps tests a put's key
// against them: the single keys (a delete with no end) in a set, and the
// ranges merged into disjoint spans sorted by start, which a key falls in
// by a binary search. A range whose end is not past its start holds no
// key, as overlaps finds it.
type delIndex struct {
	points map[string]bool
	spans  [][2][]byte
}

func (x *delIndex) add(start, end []byte) {
	if len(end) == 0 {
		if x.points == nil {
			x.points = map[string]bool{}
		}
		x.points[string(start)] = true
		return
	}
	if bytes.Compare(start, end) >= 0 {
		return
	}
	// The spans from the first that ends at or past start, while they
	// start at or before end, merge with it: touching spans merge too.
	i, _ := slices.BinarySearchFunc(x.spans, start, func(s [2][]byte, k []byte) int { return bytes.Compare(s[1], k) })
	lo, hi, j := start, end, i
	for ; j < len(x.spans) && bytes.Compare(x.spans[j][0], hi) <= 0; j++ {
		if bytes.Compare(x.spans[j][0], lo) < 0 {
			lo = x.spans[j][0]
		}
		if bytes.Compare(x.spans[j][1], hi) > 0 {
			hi = x.spans[j][1]
		}
	}
	x.spans = slices.Replace(x.spans, i, j, [2][]byte{lo, hi})
}

func (x *delIndex) union(o *delIndex) {
	for k := range o.points {
		x.add([]byte(k), nil)
	}
	for _, s := range o.spans {
		x.add(s[0], s[1])
	}
}

// has reports whether key falls in a delete of the index.
func (x *delIndex) has(key []byte) bool {
	if x.points[string(key)] {
		return true
	}
	// The first span that ends past key.
	i, found := slices.BinarySearchFunc(x.spans, key, func(s [2][]byte, k []byte) int { return bytes.Compare(s[1], k) })
	if found {
		i++
	}
	return i < len(x.spans) && bytes.Compare(x.spans[i][0], key) <= 0
}

// overlaps is etcd's checkIntervals' test of a put's key against a
// delete's range: its interval tree takes the end as it is, so "\x00",
// which deletes every key from start, is an empty interval there and
// meets no put, as in etcd.
func overlaps(key, start, end []byte) bool {
	if len(end) == 0 {
		return bytes.Equal(key, start)
	}
	return bytes.Compare(key, start) >= 0 && bytes.Compare(key, end) < 0
}
