#!/usr/bin/env bash
# Runs the k8s.io/apiserver etcd3 storage tests of one Kubernetes version
# against tigerstore: a fresh 3-node TLS cluster for every RunEtcd call.
#
#   apiservertest/run.sh <k8s.io/apiserver version, e.g. v0.37.0> [go test flags...]
#
# It builds tigerstore and the factory, makes certificates, copies the
# module from the module cache, replaces its embedded-etcd test server
# with the adapter (apiservertest/prepare) and runs the tests of
# pkg/storage/etcd3 and pkg/storage/testing unchanged, and fails if one is
# skipped. WORK keeps the copy and the test output (default: a temporary
# directory). With RACE set, tigerstore is built with -race and stops at
# its first race report; the adapter fails a test whose server log has
# one. Each phase prints a timestamped line. A set still running after
# DEADLINE seconds (default 22 minutes, inside ci's 25-minute step) prints
# every process with its state and sends SIGQUIT to the test binaries,
# which print every goroutine's stack and fail (#636).
set -euo pipefail

version=${1:?usage: apiservertest/run.sh <version> [go test flags...]}
shift
repo=$(cd "$(dirname "$0")/.." && pwd)
work=${WORK:-$(mktemp -d)}
mkdir -p "$work"
work=$(cd "$work" && pwd)

phase() { echo "run.sh $(date -u +%H:%M:%S): $*" >&2; }
# descendants prints every process below pid $1.
descendants() {
	local p
	for p in $(pgrep -P "$1"); do
		echo "$p"
		descendants "$p"
	done
}
# The watchdog waits in the background and is killed when the script ends.
deadline=${DEADLINE:-1320}
(
	sleep "$deadline"
	phase "still running after $deadline s; every process, then SIGQUIT to the test binaries"
	ps -eo pid,ppid,etime,stat,wchan:32,args --forest >&2
	quit=0
	for p in $(descendants $$); do
		if ps -o args= -p "$p" | grep -Eq '^[^ ]*\.test( |$)'; then
			kill -QUIT "$p" 2>/dev/null && quit=$((quit + 1))
		fi
	done
	phase "sent SIGQUIT to $quit test binaries"
) &
watchdog=$!
# shmDir is TestCompact's directory on the tmpfs while it runs (#802): the
# trap removes it if the run fails or is killed. Every command in the trap
# is guarded: under set -e a failing one ends the script with its status,
# and the watchdog, its sleep killed, may have exited before the kill
# (#1110).
shmDir=""
trap 'pkill -P "$watchdog" 2>/dev/null || true; kill "$watchdog" 2>/dev/null || true; [ -z "$shmDir" ] || rm -rf "$shmDir" || true' EXIT

phase "building tigerstore and the factory"
go build ${RACE:+-race} -o "$work/tigerstore" "$repo/cmd/tigerstore"
[ -n "${RACE:-}" ] && export GORACE=halt_on_error=1
go build -o "$work/factory" "$repo/apiservertest/factory"
"$repo/scripts/dev-certs.sh" "$work/certs" >/dev/null

phase "copying k8s.io/apiserver@$version"
dir=$(cd "$repo" && go mod download -json "k8s.io/apiserver@$version" | jq -r .Dir)
module="$work/apiserver-$version"
rm -rf "$module"
cp -r "$dir" "$module"
chmod -R u+w "$module"
(cd "$repo" && go run ./apiservertest/prepare "$module")
gofmt -l "$module/pkg/storage/etcd3/testserver" "$module/pkg/storage/etcd3/store_test.go" | (! grep .)

export TIGERSTORE="$work/tigerstore" STORAGE_TEST_FACTORY="$work/factory" STORAGE_TEST_CERTS="$work/certs"
export STORAGE_TEST_CA="$work/certs/ca.pem" STORAGE_TEST_CERT="$work/certs/client.pem" STORAGE_TEST_KEY="$work/certs/client-key.pem"
cd "$module"
# The adapter must not leave the embedded etcd server in the tests.
if go list -deps -test ./pkg/storage/etcd3/... ./pkg/storage/testing | grep -q '^go.etcd.io/etcd/server/v3'; then
	echo "the storage tests still import go.etcd.io/etcd/server/v3" >&2
	exit 1
fi
# Compile every test binary first, so that linking does not compete with
# the first tests for the disk and the CPU.
phase "compiling the tests"
go test -count=1 -run '^$' ./pkg/storage/etcd3/... ./pkg/storage/testing
# TestCompact runs alone, its clusters' data on a tmpfs (#802,
# https://github.com/djosh34/tigerstore/issues/802): after each step of its
# fake clock it gives the compactor 100 ms of wall time
# (waitForClockWaiters) for a cycle of two writes through Raft on three
# nodes. Kubernetes' own test server runs etcd with --unsafe-no-fsync,
# which tigerstore ignored when the test was split off (#1108): the
# runner's shared disk made the nodes' fsyncs miss the 100 ms. It honours
# the flag since #1113, so the nodes sync nothing. The split stays
# (#1114): on the tmpfs the nodes' writes wait for no disk at all, and
# running alone keeps the other packages' clusters off its CPUs; the test
# was not measured on the disk with the flag honoured. Every other test runs
# as before, its data on the disk; -skip prints no --- SKIP, so #48's
# check below covers both runs. There is no fallback: with /dev/shm
# missing, not a tmpfs, or short of room for a cluster's three 64 MiB
# rings, their checkpoints and the test binary, the run fails.
#
# A caller who picks tests (-run, -skip or -bench, in any spelling) gets
# one run of what they pick, all on the disk, as before #802: the split
# would override their choice, as apiserver-compare.yml's -run '^$' and
# its -run rounds.
pkgs=(./pkg/storage/etcd3/... ./pkg/storage/testing)
selector=""
for arg in "$@"; do
	if [[ $arg =~ ^--?(test\.)?(run|skip|bench)(=|$) ]]; then
		selector=$arg
	fi
done
if [ -n "$selector" ]; then
	run=(go test -count=1 -timeout=20m -v "$@" "${pkgs[@]}")
	phase "running the tests the caller picks ($selector), all on the disk, TestCompact too: ${run[*]}"
	"${run[@]}" | tee "$work/test-$version.log"
else
	shm=/dev/shm
	shmNeed=$((512 << 20))
	if [ ! -d "$shm" ] || [ "$(stat -f -c %T "$shm")" != tmpfs ]; then
		echo "$shm is not a tmpfs; TestCompact needs one (#802)" >&2
		exit 1
	fi
	run=(go test -count=1 -timeout=20m -v -skip '^TestCompact$' "$@" "${pkgs[@]}")
	phase "running the tests, all but TestCompact: ${run[*]}"
	"${run[@]}" | tee "$work/test-$version.log"
	shmFree=$(df --output=avail -B1 "$shm" | tail -1 | tr -d ' ')
	# A df that gives no number fails here: inside the if below, [ fails
	# on one with status 2, which reads as room enough (#1112).
	if ! [[ $shmFree =~ ^[0-9]+$ ]]; then
		echo "$shm: df gave no number of bytes free: $shmFree (#802)" >&2
		exit 1
	fi
	if [ "$shmFree" -lt "$shmNeed" ]; then
		echo "$shm has $shmFree bytes free, TestCompact needs $shmNeed (#802)" >&2
		exit 1
	fi
	shmDir=$(mktemp -d -p "$shm" apiserver-compact.XXXXXX)
	run=(go test -count=1 -timeout=5m -v "$@" -run '^TestCompact$' ./pkg/storage/etcd3)
	phase "running TestCompact alone, its data on $shm (tmpfs, $shmFree bytes free) in $shmDir, go's work in $work (#802): TMPDIR=$shmDir GOTMPDIR=$work ${run[*]}"
	TMPDIR=$shmDir GOTMPDIR=$work "${run[@]}" | tee -a "$work/test-$version.log"
	rm -rf "$shmDir"
	shmDir=""
fi
phase "the tests passed"
# #48 allows no skipped test.
if grep -q -- '--- SKIP' "$work/test-$version.log"; then
	echo "a test was skipped:" >&2
	grep -- '--- SKIP' "$work/test-$version.log" >&2
	exit 1
fi
