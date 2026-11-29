#!/usr/bin/env bash
# Runs #913's cold-range cohort (TestFetchOriginalMeasurement, the baseline
# fixture of #897's campaign, run 46043046558) with the same environment as
# that campaign: once without profiles, as a check of the profiles' own
# cost, then three times with CPU, block, mutex and goroutine profiles and an
# execution trace over the cohort alone. From each trace it derives the
# off-CPU views (syscall, scheduler, sync and network waits) and writes the
# top of every profile as text.
#
#   .github/measure/913-profile.sh <wl test binary> <out dir>
set -euo pipefail
bin=$1
out=$2
mkdir -p "$out"
run() {
	local name=$1
	shift
	env FETCH_MEASURE_NOWAIT_REFUSED=1 GOMEMLIMIT=1536MiB "$@" \
		"$bin" -test.run '^TestFetchOriginalMeasurement$' -test.v -test.timeout 6m >"$out/$name.log" 2>&1
	grep -o 'FETCH_MEASURE {.*}' "$out/$name.log" | sed 's/^FETCH_MEASURE //' >"$out/$name.json"
	python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(sys.argv[1], "p95", d["latency_ms"]["p95"], "wall", d["wall_ms"], "values", d["fetch"]["values"], "jobs", d["fetch"]["jobs"], "refusals", d["refusals"]["total"], "records", d.get("records"))' "$out/$name.json"
}
run control
for i in 1 2 3; do
	dir=$out/profile-$i
	mkdir -p "$dir"
	run "profile-$i" FETCH_PROFILE_DIR="$dir"
	for kind in syscall sched sync net; do
		go tool trace -pprof="$kind" "$dir/trace.out" >"$dir/$kind.pprof"
	done
	for p in cpu block mutex syscall sched sync net; do
		go tool pprof -top -nodecount=40 "$bin" "$dir/$p.pprof" >"$dir/$p.top.txt" 2>&1 || true
	done
	go tool pprof -top -cum -nodecount=60 "$bin" "$dir/cpu.pprof" >"$dir/cpu.cum.txt" 2>&1 || true
done
