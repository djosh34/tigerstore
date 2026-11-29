#!/usr/bin/env bash
# #913 PR 2's bench: the cold-range cohort (TestFetchOriginalMeasurement,
# the baseline fixture of #897's campaign) without profiles, on PR 1's head
# and on PR 2's head, five pairs, alternating which runs first. Both test
# binaries carry this branch's measurement overlay (the internal/wl
# fetch_measure files and sys_os.go's counted preads), as #913's profile did.
#
#   .github/measure/913-pr2.sh <pr1 wl.test> <pr2 wl.test> <out dir>
set -euo pipefail
pr1=$1
pr2=$2
out=$3
mkdir -p "$out"
run() {
	local name=$1 bin=$2
	env FETCH_MEASURE_NOWAIT_REFUSED=1 GOMEMLIMIT=1536MiB \
		"$bin" -test.run '^TestFetchOriginalMeasurement$' -test.v -test.timeout 6m >"$out/$name.log" 2>&1
	grep -o 'FETCH_MEASURE {.*}' "$out/$name.log" | sed 's/^FETCH_MEASURE //' >"$out/$name.json"
	python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); print(sys.argv[1], "p95", d["latency_ms"]["p95"], "wall", d["wall_ms"], "values", d["fetch"]["values"], "jobs", d["fetch"]["jobs"], "refusals", d["refusals"]["total"])' "$out/$name.json"
}
for i in 1 2 3 4 5; do
	if [ $((i % 2)) = 1 ]; then
		run "pr1-$i" "$pr1"
		run "pr2-$i" "$pr2"
	else
		run "pr2-$i" "$pr2"
		run "pr1-$i" "$pr1"
	fi
done
