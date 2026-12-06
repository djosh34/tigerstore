package wl

import "sync/atomic"

// nodeMetrics is the node's state that goroutines off the loop read: the
// HTTP endpoints and the metrics (prom.go).
type nodeMetrics struct {
	isLeader  atomic.Int64
	hasLeader atomic.Int64
	peerSent  atomic.Uint64
	// alarms are the raised alarms' texts, as the apply last left them;
	// learner is whether the node is one.
	alarms  atomic.Pointer[[]string]
	learner atomic.Bool
	// authOn is whether auth is on, as the apply last left it
	// (authChanged).
	authOn atomic.Bool
}

// authChanged publishes whether auth is on, for the gateway's 400, as
// the node starts and wherever auth changes: an AuthEnable or AuthDisable
// as it applies, and a checkpoint's auth store as it is taken. The HTTP
// goroutines read it at once, not at the end of the turn (#1095's
// re-check).
func (n *node) authChanged() {
	if n.metrics != nil {
		n.metrics.authOn.Store(n.auth != nil && n.auth.enabled)
	}
}
