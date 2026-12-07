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
