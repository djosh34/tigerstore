package wl

import (
	"cmp"
	"slices"
)

// The tables' alarm (#1034): every node raises its own NOSPACE alarm
// through Raft once the store's tables, counted as the key cap counts
// them (tableBytes), pass their line, the tables' line of its own budget
// less a margin for writes in flight (alarmLineOf), as etcd's quota
// applier raises it on every member whose database passes the quota. The
// key cap refuses new keys below that line, but updates of the keys the
// store has are never refused there: each one keeps its key's earlier
// state as a 56-byte history entry until a compaction, and the quota,
// etcd's 2 GiB whatever the budget, let some 51 million of them in. At
// 171 MiB, 4 million updates of 1,000 keys took the tables to 221 MiB and
// the slab's limit to -77 MiB.
//
// The alarm refuses puts, lease grants and Txns that put on every node
// from its entry in the log on (noSpaceForbids), so a member with a
// smaller budget than the others stops the writes they admit. Deletes and
// compactions go on. The tables stay resident at their high-water marks,
// which tableBytes counts, so a compaction does not bring the count down:
// its trim frees history entries, which updates take again before the
// history grows. So the alarm is raised only past the line with no freed
// history entry left, and a compaction and a disarm clear it; once
// updates took every freed entry with the tables still past the line, it
// is raised again, as etcd raises it at its next write over the quota
// (#1038's ruling).
//
// A node checks after each apply and at the start of its loop, but not
// while it replays the log it recovered, whose own alarm, if any, is
// further on in it, nor while a compaction's trim goes on, which brings
// the count down: a disarm then would be undone before the trim ends. The
// check that ends either skip runs as it ends (afterApply, and the loop
// as an idle trim ends), so a skip never hides a pass.

// tablesMargin is the room the alarm's line leaves below the tables'
// line (tablesLineOf), the most the tables may take: the writes other
// members admit while a member's alarm is on its way through the log
// still apply. Their history took a member with a smaller budget than the
// others 2,264 bytes past its line (TestTheMembersAdmitAtTheSmallestMembersLine).
// Half the key cap's floor keeps the alarm's line above the key cap, so
// that new keys are refused at the cap, which raises no alarm, first.
const tablesMargin = keyCapFloor / 2

// alarmLineOf is how much the store's tables may take on a node with
// budget and followers before it raises its NOSPACE alarm, 0 for no line:
// the tables' line (tablesLineOf) less tablesMargin.
func alarmLineOf(budget int64, followers int) int64 {
	if budget <= 0 {
		return 0
	}
	return max(tablesLineOf(budget, followers)-tablesMargin, 1)
}

// tablesLine is this node's alarm's line, which its own alarm holds to:
// Config.TablesLine, or its budget's.
func (n *node) tablesLine() int64 {
	if n.st.budget <= 0 {
		return 0
	}
	return cmp.Or(n.linePinned, alarmLineOf(n.st.budget, n.lineFollowers()))
}

// admitLine is the line the node admits writes against, and the member
// whose it is: the least of its own and every member's that announced a
// budget, as the key cap's (node.keyCap). Every member applies the
// history any member admits.
func (n *node) admitLine() (int64, uint64) {
	line, of := n.tablesLine(), n.id
	for i := range n.members {
		if l := alarmLineOf(n.members[i].budget, n.lineFollowers()); l > 0 && (line == 0 || l < line) {
			line, of = l, n.members[i].id
		}
	}
	return line, of
}

// checkTables raises this member's NOSPACE alarm if the next update,
// after the entries committed and not yet applied, would take the store's
// tables past its line (nextUpdatePasses). It runs as the commit advances
// too, so a node that lags in applying raises its alarm as the crossing
// is committed (inflight.go).
func (n *node) checkTables() {
	line := n.tablesLine()
	if line == 0 || n.applied < n.recoveredCommit || n.st.trimming {
		return
	}
	if n.nextUpdatePasses(line) {
		n.raiseNoSpace()
	}
}

// nextUpdatePasses reports whether one more update, a history push, after
// the pushes of the entries committed and not yet applied (backlogPushes,
// #1039), would take the store's tables past line, freed history slots or
// not. Freed
// slots an update takes without growing the tables leave room. But with
// more live keys than freed slots, the entries counted ahead for their
// deletes outweigh the slots and every update grows the tables: an alarm
// held for no freed slot left let the other members' updates 56,000 bytes
// past a member's line before the slots ran out (#1038's re-check; the
// manager's ruling (a), which narrowed "no freed history entry left").
func (n *node) nextUpdatePasses(line int64) bool {
	return n.st.tablesAfter(0, n.backlogSurePushes()+1, 0) > line
}

// update counts an update of id, a live key, which pushes its state to
// the history, as the tables' line holds it (tablesFull). A key put back
// after its delete is the key cap's, as a create (keyGrowth.add). A key a
// Txn puts twice is counted once, as the apply refuses the second.
func (g *keyGrowth) update(id uint32) {
	if !slices.Contains(g.had, id) {
		g.had = append(g.had, id)
	}
}

// tablesFull reports whether the store's tables, with the growth held for
// the writes admitted and not yet applied and h's, a request's, would pass
// the node's line: the request is refused NOSPACE (refuseTables). It
// first adds to h the history of its updates of live keys: pushes, which
// take the freed history slots past those the held writes and h's own
// take, and grow the tables only past them (tablesAfter). Held as the key
// cap holds new keys, the history of the writes this node admits never
// takes its tables past the line; those admitted by other members at once
// are what checkTables's alarm stops.
func (n *node) tablesFull(h *capHold) bool {
	if h.updates > 0 {
		st, held := n.st, n.heldCap()
		keys, pushes, creates := held.keys+h.keys, held.pushes+h.pushes, held.creates+h.creates
		h.bytes += st.tablesAfter(keys, pushes+h.updates, creates) - st.tablesAfter(keys, pushes, creates)
		h.pushes += h.updates
		h.updates = 0
	}
	line, _ := n.admitLine()
	return line != 0 && h.bytes != 0 && n.tablesWith(*h) > line
}

// refuseTables refuses a write that would take the tables past the line
// with etcd's NOSPACE error and, unless a compaction's trim goes on,
// raises the NOSPACE alarm of the member whose line it is, which stops
// the writes the other members admit too. The tables are the same on
// every member, but for a trim's progress, so this node's count is that
// member's; its own check raises the same alarm as it applies them.
func (n *node) refuseTables(c *client, s *stream) {
	n.reject(c, s, requestErr(codeResourceExhausted, msgNoSpace))
	n.raiseTablesNoSpace()
}

// raiseTablesNoSpace raises the NOSPACE alarm of the member whose line a
// refused write is past, as checkTables does: only if the next update
// would pass that line (nextUpdatePasses), no compaction's trim is going
// on, and the start's replay is done. A write refused while an update
// still fits a freed slot is refused alone, as the alarm holds until a
// disarm (#1038's Astra review, narrowed by the ruling (a)).
func (n *node) raiseTablesNoSpace() {
	line, of := n.admitLine()
	if line == 0 || n.st.trimming || n.applied < n.recoveredCommit || !n.nextUpdatePasses(line) {
		return
	}
	if of != n.id {
		n.raiseNoSpaceOf(of)
		return
	}
	n.raiseNoSpace()
}

// stepMoves goes on with the store's moves a turn of the loop: a step of
// the key arena's (stepArena), and the history's move if due (stepHist),
// after which the tables are checked. The trim's end skips the check while
// slots are free, and a move whose tail the system kept can leave the
// tables past the line with none, which no apply follows to check on an
// idle node (#1038's Astra review).
func (n *node) stepMoves() {
	st := n.st
	// A trim goes on on a turn with no apply's end and no idle trim since
	// the last: a member whose applies lag behind a busy loop got
	// neither, its trim never ended, and its check, skipped while the trim
	// runs, never saw the tables cross the line (#1039's Astra review).
	if st.trimming && !st.trimmedSince {
		st.trimTurn()
		// What follows a trim's end, as at an apply's end and on an idle
		// turn: the moves of the arena and the history down. Left out, a
		// trim that ended here never started the arena's move.
		st.compactArena()
		st.compactHist()
		if !st.trimming {
			n.checkTables()
		}
	}
	st.trimmedSince = false
	st.stepArena()
	if st.stepHist() {
		n.checkTables()
	}
}

// raiseNoSpaceOf raises member's NOSPACE alarm, another member's, as
// raiseNoSpace raises this node's own: unless it is raised, or this node
// asked for an alarm since the last apply.
func (n *node) raiseNoSpaceOf(member uint64) {
	if _, raised := slices.BinarySearchFunc(n.alarms, alarm{member: member, typ: alarmNoSpace}, compareAlarms); raised || n.noSpaceAsked == n.applied {
		return
	}
	n.noSpaceAsked = n.applied
	var req []byte
	req = appendVarintField(req, 1, alarmActivate)
	req = appendVarintField(req, 2, member)
	req = appendVarintField(req, 3, alarmNoSpace)
	n.addOp(noHandle, kAlarm, req)
}
