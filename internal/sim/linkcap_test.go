package sim

import (
	"math"
	"testing"
	"time"
)

// The cap on the time to the next link change follows the wave on now:
// three times its scaled mean, and none in a wave of no faults (#772).
func TestTheLinkChangeCapFollowsTheWave(t *testing.T) {
	s := &Sim{t0: time.Now(), cfg: Config{Waves: []Wave{{At: 0, Scale: 4}}}}
	at := s.now()
	got := s.capLinkChange(math.MaxInt64, Second)
	if want := at + 12*Second; got < want || got > want+Second {
		t.Fatalf("a wave of scale 4 capped the next change at %s after now, want 12 s", seconds(got-at))
	}
	s.cfg.Waves[0].Scale = 0
	if got := s.capLinkChange(math.MaxInt64, Second); got != math.MaxInt64 {
		t.Fatalf("a wave of no faults capped the next change at %s", seconds(got))
	}
}
