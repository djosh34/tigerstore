package wl

import "github.com/djosh34/tigerstore/internal/simrun"

func (n *node) diag(where string) {
	w := n.wal
	if w == nil || w.ring == nil {
		return
	}
	simrun.Diagnostic740("DIAG %s t=%d node=%d lead=%d applied=%d last=%d ckptIdx=%d ckpt=%v due=%v off=%d base=%d free=%d room=%d wanted=%d pledge=%d batch=%d append=%d waiting=%d low=%v short=%v ckptFrom=%d ckptCut=%d hole=%d done=%d want=%d inflight=%v\n", where, n.now.UnixNano(), n.id, n.lead, n.applied, n.storage.lastIndex(), n.storage.snap.GetMetadata().GetIndex(), n.ckpt != nil, n.ringDue(), w.off, w.rbase, w.ringFree(), w.ringRoom(), w.wanted, n.ringPledged, n.batchPledge, n.appendPledged, w.waitingBytes(), w.ringLow(), w.ringShort(), n.ckptFrom, n.ckptCut, w.hole, w.done.Load(), w.want.Load(), w.inflight)
}
