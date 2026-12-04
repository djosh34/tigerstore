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
