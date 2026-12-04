package sim

// wlFaultsConfig is DefaultConfig on wl nodes (Config.wl), every fault
// main's runs among them (TestWLRunsTheFaults). A snapshot stream's damage and late start run
// through wl's hook (wlHooks.SnapshotChunk).
func wlFaultsConfig(seed uint64) Config {
	cfg := DefaultConfig(seed)
	cfg.FormUnderFaults = true
	return cfg
}

// wlMembershipConfig is membershipConfig on wl nodes, which form their
// cluster first in 7 seeds of 8 (formsFirst), as main's do.
func wlMembershipConfig(seed uint64) Config {
	cfg := membershipConfig(seed)
	return cfg
}

// wlLinearizableConfig is linearizableConfig on wl nodes, which form
// their cluster first in 7 seeds of 8 (formsFirst), as main's do.
func wlLinearizableConfig(seed uint64) Config {
	cfg := linearizableConfig(seed)
	return cfg
}

// wlStalledLeaderConfig is stalledLeaderConfig (planted_test.go) on wl
// nodes: no faults but the leader's disk, stalled at 5 s until healing.
func wlStalledLeaderConfig(seed uint64) Config {
	cfg := DefaultConfig(seed)
	cfg.FormUnderFaults = true
	cfg.Faults = Faults{}
	cfg.StallLeaderAt = 5 * Second
	cfg.LiveFrom = cfg.StallLeaderAt + 10*Second
	cfg.Duration = 25 * Second
	return cfg
}

// wlDeposedLeaderConfig runs wl nodes with no faults but the leader at
// 5 s paused for deposePause, which deposes it, and then, a follower,
// paused from 12 s until healing at 25 s. Only a deposed leader keeps
// lease deadlines as a follower, so the deposition is what B10 needs: a
// node that then expires a lease on its own clock applies the log to
// another state than the others. The deposition alone catches it on some
// seeds (1, 5, 16 and 17 with the second pause removed, #982's re-check);
// the second pause, past every lease's TTL (at most maxTTL), gives the
// run more chances, and with it seeds 1, 2, 3, 5, 16 and 17 catch it at
// the run's end.
func wlDeposedLeaderConfig(seed uint64) Config {
	cfg := DefaultConfig(seed)
	cfg.FormUnderFaults = true
	cfg.Faults = Faults{}
	cfg.DeposeLeaderAt = 5 * Second
	cfg.Duration = 25 * Second
	return cfg
}

// wlCheckpointCrashConfig runs wl nodes with no faults but crashes partway
// through a checkpoint (Config.ckptCrash), each checkpoint written a key a
// write, one every DefaultConfig's disk budget of log.
func wlCheckpointCrashConfig(seed uint64) Config {
	cfg := DefaultConfig(seed)
	cfg.FormUnderFaults = true
	cfg.Faults = Faults{DiskBudget: cfg.Faults.DiskBudget}
	cfg.ckptCrash, cfg.ckptChunkKeys = true, 1
	return cfg
}

// wlDamagedSnapshotConfig is damagedSnapshotConfig on wl nodes: a
// follower held down past the leader's window fetches a snapshot, whose
// first stream is damaged. The disk budget is DefaultConfig's: it is wl's
// checkpoint interval (wlnode.go), and without it no checkpoint cuts the
// log, so the follower catches up from the log and no snapshot is sent.
func wlDamagedSnapshotConfig(seed uint64) Config {
	cfg := damagedSnapshotConfig(seed)
	cfg.FormUnderFaults = true
	cfg.Faults.DiskBudget = DefaultConfig(seed).Faults.DiskBudget
	return cfg
}
