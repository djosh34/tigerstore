package wl

import (
	"bytes"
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

// TestFieldsAreReadAsProtobufReadsThem is #1094: field, which every
// request parser uses, refused a group, which protobuf-go, and so etcd,
// skips as an unknown field, and took field number 0, which protobuf-go
// refuses. Each input is refused or taken as proto.Unmarshal does, and
// names the same lease.
func TestFieldsAreReadAsProtobufReadsThem(t *testing.T) {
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
		var r etcdpb.LeaseKeepAliveRequest
		want := proto.Unmarshal(msg, &r)
		got, err := leaseID(msg)
		if (err != nil) != (want != nil) || err == nil && got != r.GetID() {
			t.Errorf("leaseID of % x: %d, %v; protobuf reads %d, %v", msg[:min(len(msg), 16)], got, err, r.GetID(), want)
		}
		var p putReq
		if err := parsePut(msg, &p); (err != nil) != (proto.Unmarshal(msg, &etcdpb.PutRequest{}) != nil) {
			t.Errorf("parsePut of % x: %v; protobuf: %v", msg[:min(len(msg), 16)], err, want)
		}
	}
}
