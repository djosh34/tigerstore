#!/usr/bin/env bash
# Starts or stops a 3-node cluster on 127.0.0.1 with client and peer TLS,
# the leader pinned to its own CPUs.
#
#   bench/cluster.sh start <kind> <server binary> <dir> <leader cpus> <cpus> <cpus>
#   bench/cluster.sh check <dir>
#   bench/cluster.sh ring <dir>
#   bench/cluster.sh stop <dir>
#
# <kind> is etcd or tigerstore. Both get the same flags, ports, certificates
# and disk: tigerstore is a drop-in etcd, so it takes etcd's flags. A CPU
# list is a taskset list such as 1 or 2-3. Once a write succeeds, start
# asks for the leader and pins every thread of the leader's process to the
# first list and the followers to the others. It writes the leader's
# client endpoint to <dir>/leader, all endpoints to <dir>/endpoints, the
# node pids (leader first) to <dir>/pids, and the placement to
# <dir>/placement.json. check fails if the leader or the term changed
# since start. ring fails unless every node of a tigerstore cluster logged
# the log ring the bench means: the quota's 8 GiB, or BENCH_RING_BYTES
# (#1030); start writes the cluster's kind to <dir>/kind for it.
# stop kills the nodes and deletes <dir>.
#
# CERTS is a directory made by scripts/dev-certs.sh (required). ETCDCTL
# names the etcdctl (default: etcdctl next to the server binary, then on
# PATH). BENCH_PORT is the first port (default 20000, below Linux's ephemeral
# ports, so no outgoing connection holds one). BENCH_GOMEMLIMIT
# goes to every node as GOMEMLIMIT, and a tigerstore node takes it as its
# memory budget; without it, each tigerstore node gets a quarter of the
# host's memory as its budget, so that the three of them and the load
# generator fit. TMPFS_NODES lists node numbers (1 to 3) whose data
# directories go to TMPFS_DIR, a tmpfs, instead of <dir>. LEAD names the
# node that must lead: start moves the leadership to it if another node won
# the election. BENCH_FLAGS are more flags for every tigerstore node.
set -euo pipefail

port=${BENCH_PORT:-20000}
# quota is every node's --quota-backend-bytes, etcd's suggested maximum,
# so long write runs do not hit the 2 GiB default. A tigerstore node with
# no disk budget formats its log's ring at the quota's size.
quota=$((8 << 30))
etcdctl=${ETCDCTL:-etcdctl}
certs=${CERTS:-}

# ctl runs etcdctl against $endpoints with the client certificate.
ctl() {
	"$etcdctl" --endpoints "$endpoints" --cacert "$certs/ca.pem" \
		--cert "$certs/client.pem" --key "$certs/client-key.pem" --command-timeout 2s "$@"
}

# status prints the leader's endpoint and the term, and fails unless every
# node answers and names the same single leader. In #756's trial run a
# status passed on the two nodes that answered while the third still
# formatted its ring; the next status, just after it came up, found it at
# term 1 with no leader, and the start failed. So a status that does not
# list every node fails, and the start's wait goes on.
status() {
	local st leader
	st=$(ctl endpoint status -w json) || return 1
	# etcdctl versions name fields in snake or camel case.
	leader=$(jq -r 'map(select(.Status.leader == (.Status.header.member_id // .Status.header.memberId))) | if length == 1 then .[0].Endpoint else "" end' <<<"$st")
	if [ -z "$leader" ] || [ "$(jq 'length' <<<"$st")" -ne "$(tr ',' '\n' <<<"$endpoints" | grep -c .)" ] ||
		[ "$(jq '[.[].Status.leader] | unique | length' <<<"$st")" -ne 1 ]; then
		echo "no single leader: $st" >&2
		return 1
	fi
	echo "${leader#https://} $(jq '[.[].Status | (.raft_term // .raftTerm)] | max' <<<"$st")"
}

# lead <node> moves the leadership to node n<node> and waits until every
# node names it.
lead() {
	local want=127.0.0.1:$((port + 10 * $1)) id st
	st=$(status) || exit 1
	if [ "${st%% *}" = "$want" ]; then return 0; fi
	id=$(ctl member list | awk -F', ' -v n="n$1" '$3 == n {print $1}')
	ctl move-leader "$id" >/dev/null
	for _ in $(seq 50); do
		st=$(status 2>/dev/null) || st=""
		if [ "${st%% *}" = "$want" ]; then return 0; fi
		sleep 0.2
	done
	echo "n$1 did not become the leader" >&2
	exit 1
}

# place finds the leader, pins every thread of each node to its CPUs, the
# leader to the first list, and records where everything is.
place() {
	local kind=$1 dir=$2 endpoints=$3 pids=$4
	shift 4
	local cpus=("$@") leader term st
	read -r -a pid <<<"${pids//,/ }"
	read -r -a ep <<<"${endpoints//,/ }"
	st=$(status) || exit 1
	read -r leader term <<<"$st"
	local order=() i
	for i in 0 1 2; do
		if [ "${ep[i]}" = "$leader" ]; then
			order=("$i" "${order[@]}")
		else
			order+=("$i")
		fi
	done
	local placed=""
	for i in 0 1 2; do
		taskset -apc "${cpus[i]}" "${pid[order[i]]}" >/dev/null
		placed+="${placed:+,}${pid[order[i]]}"
	done
	echo "$leader" >"$dir/leader"
	echo "$term" >"$dir/term"
	echo "$placed" >"$dir/pids"
	jq -n --arg kind "$kind" --arg leader "$leader" --arg term "$term" --arg pids "$placed" --arg cpus "${cpus[*]}" \
		'{kind: $kind, leader: $leader, term: $term, pids_leader_first: $pids, cpus_leader_first: $cpus}' >"$dir/placement.json"
}

start() {
	local kind=$1 bin=$2 dir=$3
	shift 3
	local cpus=("$@")
	if [ "${#cpus[@]}" -ne 3 ]; then
		echo "need 3 CPU lists" >&2
		exit 2
	fi
	case $kind in
	etcd | tigerstore) ;;
	*)
		echo "unknown kind $kind" >&2
		exit 2
		;;
	esac
	if [ -e "$dir" ]; then
		echo "$dir exists; stop the old cluster first" >&2
		exit 2
	fi
	mkdir -p "$dir"
	local datadirs=()
	for i in 1 2 3; do
		datadirs+=("$dir/n$i")
		if [[ " ${TMPFS_NODES:-} " == *" $i "* ]]; then
			datadirs[i - 1]=${TMPFS_DIR:?TMPFS_NODES needs TMPFS_DIR}/n$i
			if [ -e "${datadirs[i - 1]}" ]; then
				echo "${datadirs[i - 1]} exists" >&2
				exit 2
			fi
		fi
	done
	printf '%s\n' "${datadirs[@]}" >"$dir/datadirs"

	certs=${CERTS:?CERTS must name a dev-certs.sh directory}
	local initial="" endpoints=""
	for i in 1 2 3; do
		initial+="${initial:+,}n$i=https://127.0.0.1:$((port + 10 * i + 1))"
		endpoints+="${endpoints:+,}127.0.0.1:$((port + 10 * i))"
	done

	local pids=""
	for i in 1 2 3; do
		local client="https://127.0.0.1:$((port + 10 * i))"
		local peer="https://127.0.0.1:$((port + 10 * i + 1))"
		# etcd-only flags: tigerstore always verifies peer certificates and
		# logs little.
		local extra=(--quota-backend-bytes "$quota")
		if [ "$kind" = etcd ]; then
			extra+=(--log-level warn --peer-client-cert-auth)
		else
			if [ "${BENCH_GOMEMLIMIT:-off}" = off ]; then
				extra+=(--memory-budget-bytes $(($(awk '/^MemTotal:/ {print $2}' /proc/meminfo) * 1024 / 4)))
			fi
			local flags
			read -r -a flags <<<"${BENCH_FLAGS:-}"
			extra+=("${flags[@]}")
		fi
		GOMEMLIMIT=${BENCH_GOMEMLIMIT:-off} taskset -c "${cpus[i - 1]}" "$bin" \
			--name "n$i" \
			--data-dir "${datadirs[i - 1]}" \
			--listen-client-urls "$client" \
			--advertise-client-urls "$client" \
			--listen-peer-urls "$peer" \
			--initial-advertise-peer-urls "$peer" \
			--initial-cluster "$initial" \
			--initial-cluster-token bench \
			--cert-file "$certs/node$i.pem" --key-file "$certs/node$i-key.pem" \
			--trusted-ca-file "$certs/ca.pem" --client-cert-auth \
			--peer-cert-file "$certs/node$i.pem" --peer-key-file "$certs/node$i-key.pem" \
			--peer-trusted-ca-file "$certs/ca.pem" \
			"${extra[@]}" \
			>"$dir/n$i.log" 2>&1 &
		pids+="${pids:+,}$!"
	done
	echo "$endpoints" >"$dir/endpoints"
	echo "$pids" >"$dir/pids"
	echo "$kind" >"$dir/kind"

	etcdctl=${ETCDCTL:-$(dirname "$bin")/etcdctl}
	if [ ! -x "$etcdctl" ]; then
		etcdctl=etcdctl
	fi
	# A fresh tigerstore node formats its log's ring before it serves: 8
	# GiB on each of three nodes from the bench's quota, about 72 s on
	# the runner's shared disk (#602).
	local until=$((SECONDS + 300))
	while [ "$SECONDS" -lt "$until" ]; do
		if ctl put /bench/ready 1 >/dev/null 2>&1; then
			# A node that formatted its ring last may not have heard of the
			# leader the others elected yet (#751's bench): wait until all
			# three name one.
			local agreed=""
			for _ in $(seq 100); do
				if status >/dev/null 2>&1; then
					agreed=yes
					break
				fi
				sleep 0.3
			done
			if [ -z "$agreed" ]; then status >/dev/null || exit 1; fi
			if [ -n "${LEAD:-}" ]; then lead "$LEAD"; fi
			place "$kind" "$dir" "$endpoints" "$pids" "${cpus[@]}"
			return 0
		fi
		for pid in ${pids//,/ }; do
			if ! kill -0 "$pid" 2>/dev/null; then
				echo "a $kind node exited; logs:" >&2
				tail -n 20 "$dir"/n*.log >&2
				exit 1
			fi
		done
		sleep 0.3
	done
	echo "$kind cluster did not accept a write within 300 s; logs:" >&2
	tail -n 20 "$dir"/n*.log >&2
	exit 1
}

check() {
	local dir=$1 leader term st
	endpoints=$(cat "$dir/endpoints")
	st=$(status) || return 1
	read -r leader term <<<"$st"
	if [ "$leader" != "$(cat "$dir/leader")" ] || [ "$term" != "$(cat "$dir/term")" ]; then
		echo "the leader changed during the run: $(cat "$dir/leader") term $(cat "$dir/term"), now $leader term $term" >&2
		return 1
	fi
}

# ring fails unless every tigerstore node in <dir> formatted the log ring
# the bench means, BENCH_RING_BYTES, else the quota's (8 GiB), as each
# node logs it at start. A run on another ring measures that ring, not the
# node: #897's campaign ran under CI's test ring of 512 MiB
# (ETCD_UNSAFE_LOG_RING_BYTES), and its cells refused for it (#917). A run
# that means another ring, as #917's ladder does, sets BENCH_RING_BYTES.
ring() {
	local dir=$1 want=${BENCH_RING_BYTES:-$quota} kind i log line segs size
	kind=$(cat "$dir/kind") || return 1
	# etcd has no log ring.
	if [ "$kind" = etcd ]; then return 0; fi
	for i in 1 2 3; do
		log=$dir/n$i.log
		# A tigerstore node that logged no ring fails too: else a change to
		# the line, or a log missing, passed every run unchecked.
		if ! line=$(grep -m 1 -o "the log's ring: [0-9]* segments of [0-9]* bytes" "$log" 2>/dev/null); then
			echo "n$i logged no log ring (\"the log's ring: N segments of M bytes\") in $log: the ring check cannot pass it" >&2
			return 1
		fi
		read -r segs size <<<"$(tr -cs '0-9' ' ' <<<"$line")"
		if [ $((segs * size)) -ne "$want" ]; then
			echo "n$i formatted a log ring of $((segs * size)) bytes ($segs segments of $size), not the bench's $want: an ETCD_UNSAFE_LOG_RING_BYTES, --unsafe-log-ring-bytes or --disk-budget-bytes in its environment or BENCH_FLAGS? A run on another ring sets BENCH_RING_BYTES" >&2
			return 1
		fi
	done
}

stop() {
	local dir=$1
	if [ -f "$dir/pids" ]; then
		local pids pid
		pids=$(tr ',' ' ' <"$dir/pids")
		for pid in $pids; do
			kill "$pid" 2>/dev/null || true
		done
		for pid in $pids; do
			for _ in $(seq 100); do
				kill -0 "$pid" 2>/dev/null || break
				sleep 0.1
			done
			kill -9 "$pid" 2>/dev/null || true
		done
	fi
	if [ -f "$dir/datadirs" ]; then
		local path
		while IFS= read -r path; do
			rm -rf -- "$path"
		done <"$dir/datadirs"
	fi
	rm -rf "$dir"
}

case ${1:-} in
start)
	shift
	start "$@"
	;;
check)
	check "$2"
	;;
ring)
	ring "$2"
	;;
stop)
	stop "$2"
	;;
*)
	echo "usage: $0 start <kind> <bin> <dir> <leader cpus> <cpus> <cpus> | check <dir> | ring <dir> | stop <dir>" >&2
	exit 2
	;;
esac
