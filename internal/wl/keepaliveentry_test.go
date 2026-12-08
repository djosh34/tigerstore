package wl

import (
	"bytes"
	"errors"
	"testing"

	etcdpb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"
)

// TestAKeepAliveEntryReadsAsItsLease is #988's re-check (B): the log takes
// a keepalive as its lease ID alone, field 1, which every reader of the
// log reads as the lease the message named: the apply and renewProposed
// (leaseID), and logread (etcd's LeaseKeepAliveRequest). The golden bytes
// are what main's readers were checked on (the PR's body).
func TestAKeepAliveEntryReadsAsItsLease(t *testing.T) {
	const id = 0x694d81a3b2c4d5e6
	msg := appendVarintField(nil, 1, id)
	msg = appendBytesField(msg, 99, make([]byte, 1000))
	got, err := keepAliveEntry(msg)
	if err != nil {
		t.Fatal(err)
	}
	golden := []byte{0x08, 0xe6, 0xab, 0x93, 0x96, 0xbb, 0xb4, 0xe0, 0xa6, 0x69}
	if !bytes.Equal(got, golden) {
		t.Fatalf("the entry of a padded keepalive of lease %x: % x; want % x", id, got, golden)
	}
	if l, err := leaseID(got); err != nil || l != id {
		t.Errorf("leaseID of the entry: %x, %v; want %x", l, err, id)
	}
	var r etcdpb.LeaseKeepAliveRequest
	if err := proto.Unmarshal(got, &r); err != nil || r.GetID() != id {
		t.Errorf("the entry as a LeaseKeepAliveRequest: %x, %v; want %x", r.GetID(), err, id)
	}
}

// TestALeaseIDIsReadAsProtobufReadsIt is #988's narrow check (2): a field
// 1 of another wire type than a varint is an unknown field to protobuf-go,
// as to etcd, which renews the lease the varint named. leaseID took it as
// the ID: a keepalive of lease 5 with a bytes field 1 after it renewed
// lease 0. Each reads the lease etcd reads.
func TestALeaseIDIsReadAsProtobufReadsIt(t *testing.T) {
	for _, msg := range [][]byte{
		{0x08, 0x05, 0x0a, 0x00},                   // a bytes field 1
		{0x08, 0x05, 0x09, 1, 2, 3, 4, 5, 6, 7, 8}, // a fixed64 field 1
		{0x08, 0x05, 0x0d, 1, 2, 3, 4},             // a fixed32 field 1
		{0x0a, 0x00, 0x08, 0x05},                   // a bytes field 1 first
		{0x08, 0x05, 0x08, 0x07},                   // the last varint wins
	} {
		var r etcdpb.LeaseKeepAliveRequest
		if err := proto.Unmarshal(msg, &r); err != nil {
			t.Fatalf("% x: %v", msg, err)
		}
		got, err := leaseID(msg)
		if err != nil || got != r.GetID() {
			t.Errorf("leaseID of % x: %d, %v; want %d, as protobuf reads it", msg, got, err, r.GetID())
		}
		e, err := keepAliveEntry(msg)
		if err != nil {
			t.Errorf("the entry of % x: %v", msg, err)
			continue
		}
		if id, _ := leaseID(e); id != r.GetID() {
			t.Errorf("the entry of % x reads as lease %d; want %d", msg, id, r.GetID())
		}
	}
}

// TestAClientsMessageIsReadAsProtobufReadsIt is #1094: field, which every
// request parser uses, refuses a group, which protobuf-go, and so etcd,
// skips as an unknown field, and takes field number 0, which protobuf-go
// refuses. A client's message goes through wireNorm first: each input is
// then refused or taken as proto.Unmarshal does, and names the same lease
// and the same key.
func TestAClientsMessageIsReadAsProtobufReadsIt(t *testing.T) {
	deep := func(depth int) []byte {
		msg := []byte{0x08, 0x05}
		for range depth {
			msg = append(msg, 0x0b)
		}
		for range depth {
			msg = append(msg, 0x0c)
		}
		return msg
	}
	for _, msg := range [][]byte{
		{0x08, 0x05, 0x0b, 0x0c},                         // an empty group 1
		{0x08, 0x05, 0x13, 0x08, 0x07, 0x1b, 0x1c, 0x14}, // a group 2 of a varint and a group 3
		{0x0b, 0x0a, 0x01, 0x0c, 0x0c, 0x08, 0x05},       // an end tag's byte inside a group's bytes field
		{0x0b, 0x0c, 0x0a, 0x01, 0x6b, 0x13, 0x14},       // a key between two groups
		{0x08, 0x05, 0x0b},                               // a group that does not end
		{0x08, 0x05, 0x0b, 0x14},                         // a group ended as another
		{0x08, 0x05, 0x0c},                               // an end tag with no group
		{0x08, 0x05, 0x0b, 0x00, 0x00, 0x0c},             // field number 0 in a group
		{0x08, 0x05, 0x02, 0x00},                         // field number 0, bytes
		{0x08, 0x05, 0x00, 0x00},                         // field number 0, a varint
		{0x08, 0x05, 0xf8, 0xff, 0xff, 0xff, 0x0f, 0x01}, // the largest field number
		{0x08, 0x05, 0x80, 0x80, 0x80, 0x80, 0x10, 0x01}, // one past it
		{0x08, 0x05, 0x0e}, {0x08, 0x05, 0x0f},           // wire types 6 and 7
		deep(groupDepth + 1), deep(groupDepth + 2),
	} {
		var ka etcdpb.LeaseKeepAliveRequest
		var put etcdpb.PutRequest
		want := proto.Unmarshal(msg, &ka)
		_ = proto.Unmarshal(msg, &put)
		short := msg[:min(len(msg), 16)]
		norm, err := wireNorm(msg)
		if (err != nil) != (want != nil) {
			t.Errorf("wireNorm of % x: %v; protobuf: %v", short, err, want)
			continue
		}
		if err != nil {
			continue
		}
		if got, err := leaseID(norm); err != nil || got != ka.GetID() {
			t.Errorf("leaseID of % x: %d, %v; protobuf reads %d", short, got, err, ka.GetID())
		}
		var p putReq
		if err := parsePut(norm, &p); err != nil || !bytes.Equal(p.key, put.GetKey()) {
			t.Errorf("parsePut of % x: key %q, %v; protobuf reads %q", short, p.key, err, put.GetKey())
		}
	}
}

// TestTheLogsReaderReadsAsItDid is #1094's review: field reads the log's
// entries too, at every apply and replay, so it must take and refuse what
// it always did. A put with a field number 0, which a release before
// #1094 took and logged, still applies as that put; refused now, a node
// replaying the entry would skip a write the others applied. A group,
// which no release logged, is still refused: wireNorm takes it out of a
// client's message before the log.
func TestTheLogsReaderReadsAsItDid(t *testing.T) {
	var p putReq
	logged := []byte{0x0a, 0x01, 'k', 0x02, 0x00, 0x12, 0x01, 'v'}
	if err := parsePut(logged, &p); err != nil || string(p.key) != "k" || string(p.value) != "v" {
		t.Fatalf("a logged put with a field number 0: key %q, value %q, %v; want it read as the put of k to v, as before", p.key, p.value, err)
	}
	if err := checkPut(logged); err != nil {
		t.Fatalf("checkPut of a logged put with a field number 0: %v; want it taken, as before", err)
	}
	if err := parsePut([]byte{0x0a, 0x01, 'k', 0x0b, 0x0c}, &p); !errors.Is(err, errProto) {
		t.Fatalf("a put with a group, read without wireNorm: %v; want %v, as before", err, errProto)
	}
	if _, err := wireNorm(logged); !errors.Is(err, errProto) {
		t.Fatalf("a client's put with a field number 0: %v; want it refused, as protobuf refuses it", err)
	}
}
