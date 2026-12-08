package sim

import (
	"math"
	"testing"

	pb "go.etcd.io/etcd/api/v3/etcdserverpb"
	"google.golang.org/protobuf/proto"
)

// A fork that grants a lease ID its image used forgets the image's times
// for it (beforeFork's math.MinInt64), so the fork's own expiry and revoke
// of it are checked; under -race a fork's leader can hand out such an ID
// (#796). Another image ID, and a time of the fork's own, stay.
func TestAForkForgetsTheImagesTimesOfALeaseItGrantsAgain(t *testing.T) {
	s := &Sim{
		expiredAt: map[int64]int64{5: math.MinInt64, 6: math.MinInt64, 7: 100},
		revokedAt: map[int64]int64{5: math.MinInt64},
	}
	s.noteLeaseOps([]proto.Message{&pb.LeaseGrantRequest{ID: 5, TTL: 10}, &pb.LeaseGrantRequest{ID: 7, TTL: 10}})
	if _, ok := s.expiredAt[5]; ok {
		t.Fatal("lease 5, granted again in the fork, keeps the image's expiry")
	}
	if _, ok := s.revokedAt[5]; ok {
		t.Fatal("lease 5, granted again in the fork, keeps the image's revoke")
	}
	if s.expiredAt[6] != math.MinInt64 || s.expiredAt[7] != 100 {
		t.Fatalf("other leases' times changed: %v", s.expiredAt)
	}
}
