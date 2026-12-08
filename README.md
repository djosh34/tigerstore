# tigerstore

A drop-in etcd replacement for Kubernetes: the etcd v3 API that kube-apiserver uses, consensus with [go.etcd.io/raft](https://github.com/etcd-io/raft), and its own storage. The Raft log is the value store. [docs/design.md](docs/design.md) describes what is built and what comes next.

It serves every gRPC method of etcd v3.7.2's API (KV, Watch, Lease, Cluster, Maintenance and Auth), the Lock and Election services and the gRPC health service, with gzip compression, and etcd's grpc-gateway under `/v3/`. The client port also answers `/health`, `/readyz`, `/livez`, `/version`, `/metrics` with etcd's metric names, `/debug/vars` and, with `--enable-pprof`, `/debug/pprof/`. It takes etcd's flags, `ETCD_*` variables and `--config-file`, saves snapshots for `etcdctl snapshot save` and restores them with `tigerstore snapshot restore`, and runs etcd's gRPC proxy and TCP gateway as `tigerstore grpc-proxy start` and `tigerstore gateway start`. [Differences from etcd v3.7.2](#differences-from-etcd-v372) lists what is not the same.

## Install

Each [release](https://github.com/djosh34/tigerstore/releases) has a binary for linux amd64 and arm64, their checksums in `SHA256SUMS`, and the image `ghcr.io/djosh34/tigerstore:<version>` for both platforms:

```sh
v=v0.1.0 arch=amd64               # or arm64
curl -fLO https://github.com/djosh34/tigerstore/releases/download/$v/tigerstore-$v-linux-$arch
curl -fLO https://github.com/djosh34/tigerstore/releases/download/$v/SHA256SUMS
sha256sum -c --ignore-missing SHA256SUMS
install -m 755 tigerstore-$v-linux-$arch tigerstore
./tigerstore --version
docker run --rm ghcr.io/djosh34/tigerstore:$v --version
```

Or build it from this repository with Go 1.27: `go build -o tigerstore ./cmd/tigerstore`. `--version` prints tigerstore's version and etcd's. `/version` on the client port answers with etcd v3.7.2's, which kubeadm reads.

## Run a 3-node cluster on one machine

You need this repository's scripts (`git clone --branch v0.1.0 https://github.com/djosh34/tigerstore`), the `tigerstore` binary in its root, openssl and, to talk to it, etcdctl.

```sh
scripts/dev-certs.sh certs        # throwaway CA and certificates
scripts/local-cluster.sh          # nodes on client ports 2379, 22379, 12379
```

Each node is one process. `scripts/local-cluster.sh` runs, for node 1:

```sh
./tigerstore --name node1 --data-dir data/node1 \
  --initial-cluster node1=https://127.0.0.1:2380,node2=https://127.0.0.1:22380,node3=https://127.0.0.1:12380 \
  --listen-peer-urls https://127.0.0.1:2380 --initial-advertise-peer-urls https://127.0.0.1:2380 \
  --listen-client-urls https://127.0.0.1:2379 --advertise-client-urls https://127.0.0.1:2379 \
  --cert-file certs/node1.pem --key-file certs/node1-key.pem \
  --trusted-ca-file certs/ca.pem --client-cert-auth \
  --peer-cert-file certs/node1.pem --peer-key-file certs/node1-key.pem \
  --peer-trusted-ca-file certs/ca.pem
```

The flags, `ETCD_*` environment variables and `--config-file` are etcd v3.7.2's, checked as etcd checks them. Every node gets the same `--initial-cluster`; a node's Raft ID is the position of its name in that list. Peer URLs must be https: traffic between nodes is always TLS 1.3 with certificates checked on both ends.

Talk to it with etcdctl:

```sh
etcdctl --endpoints=https://127.0.0.1:2379,https://127.0.0.1:22379,https://127.0.0.1:12379 \
  --cacert certs/ca.pem --cert certs/client.pem --key certs/client-key.pem \
  put foo bar
```

Stop the cluster with `kill $(cat data/*.pid)`. Starting it again recovers each node from its data directory.

The same cluster from the image, on Linux: each node in a container on the host's network, run as your user, with 1 GiB of memory, which tigerstore takes as its memory budget.

```sh
scripts/dev-certs.sh certs
mkdir -p data
cluster=node1=https://127.0.0.1:2380,node2=https://127.0.0.1:22380,node3=https://127.0.0.1:12380
client=(2379 22379 12379) peer=(2380 22380 12380)
for i in 1 2 3; do
  c=https://127.0.0.1:${client[i-1]} p=https://127.0.0.1:${peer[i-1]}
  docker run -d --name tigerstore-node$i --network host --user "$(id -u):$(id -g)" --memory 1g \
    -v "$PWD:/work" -w /work ghcr.io/djosh34/tigerstore:v0.1.0 \
    --name node$i --data-dir data/node$i --initial-cluster "$cluster" \
    --listen-peer-urls $p --initial-advertise-peer-urls $p \
    --listen-client-urls $c --advertise-client-urls $c \
    --cert-file certs/node$i.pem --key-file certs/node$i-key.pem \
    --trusted-ca-file certs/ca.pem --client-cert-auth \
    --peer-cert-file certs/node$i.pem --peer-key-file certs/node$i-key.pem \
    --peer-trusted-ca-file certs/ca.pem
done
```

`docker stop tigerstore-node1 tigerstore-node2 tigerstore-node3` stops it, and `docker start` with the same names starts it again on its data.

## Use it as external etcd for Kubernetes

kube-apiserver talks to tigerstore as it talks to an external etcd: over TLS, with a client certificate. CI's Kubernetes jobs boot this setup with `k8stest/boot.sh`.

### kind

kind's nodes are containers, so they reach the store at the host's address on kind's Docker network, and the certificates must name that address. Create the network with a known gateway (`docker network rm kind` first if an unused one exists), make certificates for it, and start the three nodes with their client ports on it:

```sh
docker network create kind --subnet 172.30.0.0/16 --gateway 172.30.0.1
CERT_IPS=172.30.0.1 scripts/dev-certs.sh certs
CLIENT_HOST=172.30.0.1 scripts/local-cluster.sh
mkdir -p kind-certs && cp certs/ca.pem certs/client.pem certs/client-key.pem kind-certs/
cat > kind.yaml <<EOF
kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
nodes:
  - role: control-plane
    extraMounts:
      - hostPath: $PWD/kind-certs
        containerPath: /etc/kubernetes/pki/external
        readOnly: true
  - role: worker
kubeadmConfigPatches:
  - |
    apiVersion: kubeadm.k8s.io/v1beta4
    kind: ClusterConfiguration
    etcd:
      external:
        endpoints:
          - https://172.30.0.1:2379
          - https://172.30.0.1:22379
          - https://172.30.0.1:12379
        caFile: /etc/kubernetes/pki/external/ca.pem
        certFile: /etc/kubernetes/pki/external/client.pem
        keyFile: /etc/kubernetes/pki/external/client-key.pem
EOF
kind create cluster --name tigerstore --config kind.yaml
kubectl get nodes
etcdctl --endpoints=https://172.30.0.1:2379 --cacert certs/ca.pem --cert certs/client.pem --key certs/client-key.pem \
  get /registry/namespaces --prefix --keys-only
```

The peers stay on 127.0.0.1. A host firewall must let kind's network reach ports 2379, 22379 and 12379 on the host.

### kubeadm

Run one tigerstore node on each of three hosts, here 10.0.0.11, 10.0.0.12 and 10.0.0.13, with certificates that name all three:

```sh
CERT_IPS="10.0.0.11 10.0.0.12 10.0.0.13" scripts/dev-certs.sh certs   # once, then copy certs/ to each host
# on host i (1, 2 or 3), whose address is in ip:
./tigerstore --name node$i --data-dir /var/lib/tigerstore \
  --initial-cluster node1=https://10.0.0.11:2380,node2=https://10.0.0.12:2380,node3=https://10.0.0.13:2380 \
  --listen-peer-urls https://$ip:2380 --initial-advertise-peer-urls https://$ip:2380 \
  --listen-client-urls https://$ip:2379 --advertise-client-urls https://$ip:2379 \
  --cert-file certs/node$i.pem --key-file certs/node$i-key.pem \
  --trusted-ca-file certs/ca.pem --client-cert-auth \
  --peer-cert-file certs/node$i.pem --peer-key-file certs/node$i-key.pem \
  --peer-trusted-ca-file certs/ca.pem
```

On the control-plane host, put `ca.pem`, `client.pem` and `client-key.pem` in `/etc/kubernetes/pki/external/`, and start Kubernetes with `sudo kubeadm init --config kubeadm.yaml`:

```yaml
# kubeadm.yaml
apiVersion: kubeadm.k8s.io/v1beta4
kind: ClusterConfiguration
etcd:
  external:
    endpoints:
      - https://10.0.0.11:2379
      - https://10.0.0.12:2379
      - https://10.0.0.13:2379
    caFile: /etc/kubernetes/pki/external/ca.pem
    certFile: /etc/kubernetes/pki/external/client.pem
    keyFile: /etc/kubernetes/pki/external/client-key.pem
```

kubeadm then runs no etcd of its own. `kubectl get --raw /readyz/etcd` asks the API server whether it reaches the store. The certificates of `scripts/dev-certs.sh` expire after 30 days; a cluster you keep needs your own CA.

## Replace a member whose disk was lost or whose log is refused

A node that finds a damaged record in its log stops, and a restart refuses that log. A node whose disk was erased must not start again under its old name with empty storage: it would vote and acknowledge as if it still held what it had promised, and an acknowledged write could be lost. Bring either back as a new member, as with etcd, while the other two are up:

```sh
ctl="etcdctl --endpoints=https://127.0.0.1:2379,https://127.0.0.1:22379 \
  --cacert certs/ca.pem --cert certs/client.pem --key certs/client-key.pem"
$ctl member list                             # the ID of the broken member, here node3
$ctl member remove <ID>
$ctl member add node3 --peer-urls=https://127.0.0.1:12380
rm -rf data/node3                            # start on empty storage
./tigerstore --name node3 --data-dir data/node3 --initial-cluster-state existing \
  --initial-cluster node1=https://127.0.0.1:2380,node2=https://127.0.0.1:22380,node3=https://127.0.0.1:12380 \
  ...                                        # the node's other flags, as before
```

The new member gets a new ID and catches up from the leader, with a snapshot once the leader no longer has the log from its start. With `--strict-reconfig-check` (the default), a removal or an add waits until the node that takes it has been connected to its peers for 5 s; until then it answers that the cluster is unhealthy, and the call can be repeated. The `replace-member` step of the nightly chaos run (`cmd/chaos -env`) does this after an erased disk and after a refused log, under every checker (#161).

## Save and restore a snapshot

`etcdctl snapshot save` saves a snapshot of a running cluster in tigerstore's own format. Each node of the new cluster restores the same file into an empty data directory, with its own `--name` and the new cluster's `--initial-cluster`, and then starts on it as a new cluster:

```sh
etcdctl --endpoints=https://127.0.0.1:2379 --cacert certs/ca.pem --cert certs/client.pem --key certs/client-key.pem \
  snapshot save snap.db
./tigerstore snapshot restore snap.db --name node1 --data-dir data/node1 \
  --initial-cluster node1=https://127.0.0.1:2380,node2=https://127.0.0.1:22380,node3=https://127.0.0.1:12380
```

The restored cluster has the keys, revisions, leases, alarms, users and compaction of the snapshot, and the members of `--initial-cluster`.

## Upgrade from v0.1.0

v0.1.0 runs tigerstore's previous storage engine, and this release runs a new one with its own peer protocol and data directory, so the two cannot be in one cluster: the upgrade is offline, with a stop of the whole cluster.

1. Save a snapshot of the running cluster, as above. Stop writes to it first: a write after the snapshot is lost.
2. Stop every node.
3. On each node, restore the snapshot with this release's binary into a new, empty data directory, with the node's `--name` and the cluster's `--initial-cluster`.
4. Start every node on its new data directory with this release's binary.

The restore keeps the keys, revisions, leases, alarms, users, roles, whether auth is on and the auth revision. It keeps the history from the revision v0.1.0 compacted the store at: as after an etcd compaction, reads and watches of older revisions answer that the revision is compacted, and the restore says from which revision it kept the history. Tokens from `Authenticate` are not kept: clients log in again. This release does not start on a data directory of v0.1.0: it stops and names these steps.

### Least memory budgets since #896

The least memory budgets rose by 3 or 4 MiB, for the records a snapshot install hands the replies still held for their clients (#896): one reserve's worth more in the buffers' worst case. A node with 1 to 5 followers needs 123, 144, 164, 185 or 206 MiB, where it needed 120, 140, 161, 182 or 202 MiB. A node set to the old least refuses to start until its budget is raised (`--memory-budget-bytes`, `GOMEMLIMIT` or the cgroup's limit).

## Differences from etcd v3.7.2

tigerstore answers as etcd v3.7.2 does except for these points, from [Research: what tigerstore lacks against etcd v3.7.2](https://github.com/djosh34/tigerstore/issues/399):

- Snapshots are in tigerstore's own format: `etcdutl snapshot status` and `etcdutl snapshot restore` cannot read them.
- tigerstore cannot take over an etcd cluster's data: it does not start on an etcd data directory or restore an etcd snapshot. `etcdctl make-mirror` copies keys and values only, without revisions or leases.
- etcd cannot take over tigerstore's data either: tigerstore has no export to etcd's format.
- `tigerstore snapshot restore` has no `--bump-revision` or `--mark-compacted`.
- There is no `etcdutl defrag` or `etcdutl migrate`; `Defragment` runs the log's cleaner online.
- A downgrade moves the version tigerstore reports, but its storage never goes down, a downgrade ends only by CANCEL, and `--downgrade-check-time` is ignored.
- Peers speak tigerstore's own protocol, not etcd's Raft over HTTP, so etcd and tigerstore nodes cannot be in one cluster.
- Peer URLs must be https, with TLS 1.3 and certificates checked on both ends; `--tls-max-version TLS1.2` is refused.
- A member with several peer URLs is dialed at the first.
- A `MemberPromote` that a follower forwards and the leader refuses for a reason other than an unready learner, a missing member or a member that is no learner (such as auth, or too few started members) answers at once with the leader's error; etcd's follower retries it until the request times out.
- When `--peer-auto-tls` supplies the peer certificates and auth is on, a `MemberPromote` with a token sent to a follower answers "etcdserver: not leader", so that no token goes over peer TLS that checks no certificate; etcd forwards it to the leader.
- Member IDs have 32 bits, from 1 to 2^32-1; etcd's are 64-bit. tigerstore gives the members of `--initial-cluster`, and those `snapshot restore` writes, their positions in the list as IDs, and an added member a 32-bit one; it keeps no ID from an etcd cluster, and refuses a member ID past 2^32-1.
- A client address serves http or https, not both.
- The feature gate `SetMemberLocalAddr` is accepted but does not bind the address of outgoing peer connections.
- With DNS SRV discovery over https and no peer CA file, a peer's certificate is checked for the host of its URL, not for the discovery domain.
- `--unsafe-no-fsync` is honoured, as etcd honours it: **unsafe, for tests only.** The log's segments are written without `O_DSYNC` and no file or directory is synced, so a power loss or a crash of the machine can lose writes the node acknowledged, and can leave the data directory unreadable: a start then refuses a log or a checkpoint that does not check, as a log whose later mark survives an earlier record it claims. Remove the whole data directory then. etcd skips its WAL's fdatasync and its backend's syncs with it; Kubernetes' own test server sets it. The node logs a warning at start (#1108).
- `--snapshot-count`, `--snapshot-catchup-entries`, `--max-snapshots`, `--max-wals`, `--backend-*`, `--compaction-batch-limit` and `--compaction-sleep-interval` are accepted and ignored: tigerstore has no bbolt and cuts checkpoints by bytes.
- The feature gates `FastLeaseKeepAlive`, `TxnModeWriteWithSharedBuffer` and `LeaseCheckpointPersist` are accepted and do nothing.
- There are no lease checkpoints: a new leader gives every lease its full TTL again, as etcd does with the gate off, its default. `--feature-gates=LeaseCheckpoint=true` is refused at start, and so is `AllAlpha=true` unless it adds `LeaseCheckpoint=false,LeaseCheckpointPersist=false` (#961).
- `Hash` and `HashKV` count the versions etcd counts, but their numbers are not etcd's for the same data; the members of one cluster still compare with each other.
- A lease keepalive is a Raft write: it needs a quorum and takes a round trip more than etcd's, which renews on the leader alone.
- `LeaseLeases` and `LeaseTimeToLive` are linearizable reads, and on a follower `LeaseTimeToLive` reports the granted TTL, not the time left.
- A slow watch client holds back its own stream only: its watchers fall behind and catch up from the node's history once it reads again, as etcd's do. A stream closes when its node installs a snapshot, or when a compaction removes the revision of a large response it is sending in parts. It also closes when its client, with its windows shut and holding more than its share of the send buffers, sends another watch create or cancel on it: each is answered, the answers cannot be dropped, and etcd holds such a client back by not reading it, which this node cannot do (#931). The client sees `Unavailable`, or `Internal` when the stream ends in the middle of a message; clientv3 and kube-apiserver resume the watch after either.
- A follower that installs a Raft snapshot loads it on its event loop, and the node answers nothing until the load ends (#811). That covers every client call, `Status` and lease keep-alives included, and Raft too. etcd v3.7.2 holds back its KV reads during a restore too, serializable ones included: `mvcc.store.Restore` holds the store's lock while it scans every revision. But etcd still forwards lease keep-alives to its leader and keeps Raft going. Its `Status` waits too, as it reads the backend under the lock the restore holds.
  - **How long:** about 1.1–1.25 µs per key, plus 0.3–0.8 s per GiB of the snapshot's file read from disk, longer on a slower disk.
  - **Measured** on an aarch64 VM with 8 cores, the file not in the page cache: 1 GiB as 1M keys of 1 KiB took 1.7 s; as 16k keys of 64 KiB, 0.46 s.
  - **Estimated, not measured,** for the same cold file: 4 GiB as 4M keys of 1 KiB, about 7.5–8.5 s; as 64k keys of 64 KiB, about 1.8 s. The key count matters more than the size.
  - Each install logs a line with its keys, its bytes and how long the loop was held. Loading off the loop is #1016.
  - **Warning: at millions of keys, a client whose lease keep-alives go through the installing follower can lose a lease whose TTL is shorter than the load.** The keep-alives get no answer until it ends, and the follower keeps the connection open, so clientv3 doesn't move its keep-alive stream to another endpoint. Give such leases a TTL well past the load.
- A watch with `prev_kv` from the compaction revision is canceled with that revision; etcd sends the events at it without their previous values, which kube-apiserver rejects.
- A large Range answer goes out a piece at a time as the client takes it, uncompressed, within the node's memory budget; one past 2 GiB is refused with `ResourceExhausted`, as grpc-go refuses it for etcd. A Range sorted by value whose answer is past one piece (the larger of 2 MiB and the connection's share of the send buffers) is refused with `ResourceExhausted`, as the sort needs every value at once; sorted by key descending, or by version, create or mod revision, it is served in pieces, its sort holding 16 bytes a candidate (a key it reads that passes its revision filters) within the client buffers and their reserve: past 536,576 candidates at a budget of 99 MiB, 790,528 at 161 MiB and 12,976,128 at 3 GiB, it is refused with `ResourceExhausted` before any value is read, where etcd serves it (#970). That room is shared with the sorted Ranges the node is sending at the time, so a sorted Range past what they leave is refused when it is planned, never queued behind them (#981); within the whole room, it has read its values by then, as has one that grows past it while it waits behind a large answer on its own connection (#1136). One sorted by value over more keys than its sort holds at once is refused the same way, at 64 bytes a key within the same room (#908); within that it is served in etcd's order, ties included. A Txn whose range sorted by value has records past one piece to sort, or more than its sort holds, at 16 bytes more a key for each record it must load from disk, is refused the same way, and its writes still apply. Kubernetes never sorts by value.
- A watch's events of one revision past one message (a DeleteRange or a lease revoke over many watched keys, or one large value over another with `prev_kv`) go out a piece at a time within the node's memory budget, in one response as etcd sends them, or in etcd's fragments to a watch that asked for them. A revision of more than 2 GiB for one watch cancels that watch with a reason naming `ResourceExhausted`; grpc-go would end etcd's whole watch stream. One such response goes at a time on a client connection: another watch's waits behind it, behind a stream the client does not read too (clientv3 reads every stream it has).
- A Txn's answer, and a DeleteRange's with `prev_kv`, is built at once. It is sized from its records before any value is read, and only the values of the records it returns are read (a Txn's range sorted by value reads those it sorts, within one piece, and is sized by those it returns). One whose records pass 1,984 KiB (2 MiB, the largest message of etcd's default 1.5 MiB request limit with gRPC's overhead, less 64 KiB for the answer's other fields) is refused with `ResourceExhausted`; the writes still apply, as they do in etcd when grpc-go refuses an answer too large to send. etcd sends answers of up to 2 GiB. Kubernetes' Txns range over one key. A Txn whose range is sorted by key descending, or by version, create or mod revision, and has more candidates than the node selects at once, 16 bytes a candidate within the client buffers and their reserve (536,576 candidates at a budget of 99 MiB, 790,528 at 161 MiB and 12,976,128 at 3 GiB), is refused with `ResourceExhausted` before it reads any record, its writes applied; etcd serves it (#967). That room is shared with the sorted Ranges the node is sending at the time, so a Txn's sort past what they leave is refused the same way (#981).
- The request size limit counts a 10-byte request ID, etcd's longest. etcd's width depends on its member ID, a hash of the peer URLs and the cluster token for a member it started with, and is shorter for some, so a write a few bytes below `--max-request-bytes` can be refused where etcd takes it.
- A request sent in parts that the node's read buffers have no room for waits until they do, its connection read no further, in line with the connections that wait for those buffers (#735). It is refused with "too many requests", which etcd answers only while its apply falls behind, in three cases:
  - it waits 7 seconds for room;
  - it would take its connection's requests sent in part past the connection's share of the read buffers (at least one whole request);
  - its connection took a turn past the read buffers' half, with room of the reserve for large replies, and still holds it in part after 7 seconds. A connection takes a turn when its parts find no room.
- A node's client connections hold at most one stream per 14 KiB of the memory budget open together: 7,753 at 128 MiB, about 223,000 at 3 GiB (#741). etcd's only limit is per connection, `--max-concurrent-streams`, which tigerstore has too. An idle client's open streams, such as its watches, stay in memory, and the cap leaves room for one more client to read. A stream past it is reset with REFUSED_STREAM, which etcd sends only past `--max-concurrent-streams`. grpc-go retries it once; a second refusal fails the call with `Unavailable`. clientv3 retries that for Range, Watch and LeaseKeepAlive, but not for Put, Txn, DeleteRange or LeaseGrant.
- A call whose simple token (from `Authenticate`) names an entry the node has not applied waits for it, as etcd's does, with three differences (#736). Kubernetes' API server authenticates to etcd with a client certificate and never meets them.
  - A node whose log does not hold the entry yet refuses the call at once with "invalid auth token", where etcd waits. clientv3 authenticates again and retries a unary call with a password login; a Watch is canceled with that reason, and clientv3 closes its channel with the error.
  - The wait stops the reading of the call's whole connection, not of the call alone: the connection's other calls wait with it, for as long as the entries already in the log take to apply, and 7 seconds at most (an uncommitted tail of a node cut off from its quorum may never apply). Then the call is refused as one with an unknown token, and the others go on.
  - A client's cancel of the waiting call is read only once the wait ends.
- A node refuses to start on a memory budget (`--memory-budget-bytes`, else `GOMEMLIMIT`, the cgroup's limit or the host's memory) below the least its buffers keep for its members, and, on a node that bootstrapped the cluster, a learner more: 123 MiB for one member, 164 MiB for three, 206 MiB for five. A `MemberAdd` that takes the cluster past what the budget of the node a client asks keeps is refused there, with `FailedPrecondition` naming the least budget the cluster would need, and so is a `MemberPromote` on the leader. Only that node's budget and member list are checked, so every member must run with the same budget: the joiner's own budget is checked only at its start, against the members it was given then. A member whose budget is too small for the cluster after an add, as after adds asked of two nodes at once or a joiner started with less than the others, logs it as it applies the add, with the least budget it needs, and runs on (#760). Nothing holds such a member within its budget: its tables' line can lie below what the other members take, so it may pass its budget and be killed by the kernel; raise its budget to the others' and start it again (#1056).
- A node's store keeps its records within half of its slab, a reservation of address space: past it the slab would fill (#776). The slab is 48 GiB, and twice the memory budget past 24 GiB, so that the records may take what the budget leaves them (#778). It is at most 64 TiB, for a budget of 32 TiB or more. It doubles only where all of these hold, read at the start and at each install: the address-space limit (`ulimit -v`, `RLIMIT_AS`) and the data-size limit (`ulimit -d`, `RLIMIT_DATA`, which counts every private writable mapping since Linux 4.7) are both known unlimited; the overcommit mode (`vm.overcommit_memory`) reads 0 or 1 (strict overcommit, 2, counts every reservation against the commit limit); and `--memory-mlock` is off. Otherwise, with any limit set whatever its size, with a value that cannot be read or reads otherwise, it stays at 48 GiB, and at most 24 GiB of records stay in memory, the rest read back from the log when asked. The node logs the slab's size and why, at its start and when it installs a snapshot.
- `--memory-mlock` locks the node's pages as each is first touched (`MCL_ONFAULT`), not every reservation as it is mapped. The kernel still counts the process's whole address space against the limit on locked memory, every reservation whole, so that limit (`ulimit -l`) must cover the process's size, about 69 GiB at a 3 GiB budget (`VmSize` 72,097,008 kB measured; the store's reservations are 68,104 MiB of it), or the node needs `CAP_IPC_LOCK` (#962). Locking only what is in use, so that the limit follows the budget, is #1118.
- A node refuses a new key, or a key in a new directory, whose room would grow its store's tables (the key and history entries, the hash index and the keys' bytes, outside Go's heap) past its tables' line less 8 MiB, with etcd's NOSPACE error, `etcdserver: mvcc: database space exceeded` (#998); etcd refuses no key by count. Unlike the quota's NOSPACE, it raises no alarm: updates of the keys the store has are still taken, with nothing to disarm. The tables are counted as they are resident, and none of them gives memory back: freed key ids, history slots and key slots are taken again before a table grows, and the keys' bytes move down once a quarter of their room is free. So new keys are taken again once deletes and a compaction free key ids and slots, at the second compaction for keys deleted at the first one's revision. History a compaction frees is taken again by updates, not by new keys. Writes a member admitted and has not yet applied count at their growth until they apply, so a flood of new keys through one member stops at its cap. Those holds bound only that member's own admissions: a flood through several members at once, or through a follower that lags in applying, can pass the cap by what the others admit within the writes in flight (#1037). The cap never refuses updates, which each keep their key's earlier state until a compaction: the tables' line below holds that history. The line is what the memory budget leaves the tables with every buffer at its worst, Go's heap for the tables, and a 24th of the budget for the values' cache and a 32nd for its slack: about 994 MiB at 3 GiB, 333 MiB at 1 GiB and 24 MiB at a three-member cluster's least budget. The cap is the least of every member's that announced its budget; members with no budget, or not yet announced, as during an upgrade, are left out. Give members equal budgets: a member with a smaller one than the others applies their keys too, and its cap holds only from its announcement on.
- A node whose store's tables, counted as the key cap counts them, pass its tables' line less 4 MiB raises its own NOSPACE alarm through the log, as etcd's quota does on every member whose database passes the quota (#1034). It refuses puts, lease grants and Txns that put on every member until a compaction frees history and the alarm is disarmed, as with the quota's alarm. The tables are counted resident, so a compaction does not bring the count down: the history it frees is taken again by updates before the tables grow, and the alarm is raised only once the tables are past the line with no freed history slot left. etcd bounds history only by its quota, on disk; tigerstore keeps it in memory, and its quota, 2 GiB by default whatever the budget, let updates of a fixed set of keys take a node far past its budget. A member admits writes against the least line of the members that announced a budget, holding the history of those not yet applied, and raises that member's alarm when one would pass it; a member with a smaller budget than the others also raises its own as it applies their writes. The 4 MiB the alarm's line leaves below the tables' line holds the writes in flight (#1039): each member refuses a write with etcd's "too many requests" once the table growth it holds for its own writes not yet applied passes its share, a quarter of the 4 MiB with three voters, and so too once its commit runs more than 5,000 entries ahead of its applies, as etcd does, or its committed entries not yet applied push history past its share. A member counts that backlog ahead in its own check, so one that lags in applying raises its alarm as the crossing is committed. It counts each Txn with a compare at its branch with more puts, as either branch may run. An alarm only that count raises, which the puts certain to run would not, is raised ahead: unlike etcd, whose alarms all stay up until a disarm, the member that raised it disarms it by itself once it applied the alarm's entry and the tables, with the most the entries committed past them may push, no longer take the next update past the line, as when a compare failed. Once the puts certain to run pass the line, it holds until a disarm, as any other. `etcdctl alarm list` shows an alarm raised ahead as any other.
- `--max-request-bytes` above 1,572,864 bytes (1.5 MiB, etcd's default) is refused at startup: buffers, batches, peer frames and checkpoints are sized for requests of that size at most. Below it, the limit acts as etcd's on client writes. Membership changes are checked against tigerstore's own limit, as etcd proposes them outside `--max-request-bytes`. Lease keepalives take only gRPC's limit, as etcd renews a lease with no proposal; tigerstore logs one as its lease ID alone. A downgrade CANCEL past the limit is answered with the cluster version, after a linearizable read, and changes nothing, as etcd answers it. At 0, or below the size of a member's announcement, etcd fails its own announcement and serves no client at all. tigerstore serves reads, keepalives and membership changes, and answers CANCELs; at 0 it refuses every other client write as too large, and at a small limit it takes those that fit. At a limit below a CANCEL's size, a CANCEL never ends a downgrade, as at etcd's: a downgrade enabled before a restart with such a limit stays on until a restart with a larger one. Its own announcements, lease revokes and compactions still apply.
- `--max-txn-ops` above 1024 is refused at startup; etcd takes any value. A Txn of more operations, nested Txns and deletes included, costs the node more than linear time in parts of its checks and replies, which are bounded for 1024 at most (#1083). Up to 1024, and at 0, the limit acts as etcd's.
- `Status.dbSize`, `dbSizeInUse`, `etcd_mvcc_db_total_size_in_bytes` and `etcd_mvcc_db_total_size_in_use_in_bytes` are the size the quota compares, an estimate of etcd's database for the versions kept, so they are equal and `etcdctl endpoint status` shows no fragmentation. The log's own size is `tigerstore_disk_bytes`, with its budget in `tigerstore_disk_budget_bytes`. A compaction frees quota without a defragmentation.
- `etcd_disk_backend_commit_duration_seconds` times a sync of the log, tigerstore's nearest to etcd's backend commit.
- The log is a ring, formatted once when the data directory is made and reused in place: half of `--disk-budget-bytes`, else the quota's size (`--quota-backend-bytes`, 2 GiB by default; 512 MiB at least). The format writes the whole ring before the node serves: about 9 to 12.5 s a GiB on GitHub's arm64 runners, with three nodes formatting at once on one disk (8 GiB in 72.7 to 99.6 s). A ring the disk's free space cannot hold is refused at start, before anything is written; set `--disk-budget-bytes` then, as a quota of 2^63-1, which etcd takes, sizes one. So is a ring too small for `--max-request-bytes`: it must hold two requests at the limit with their framing, a segment, and the margin a follower keeps, so that a follower whose ring is smaller than its leader's still takes each client write once the one before it committed (#949). That covers client writes only: membership changes keep a bound of half the node's own ring (#1090), and a run of uncommitted writes carried across an election can still strand a follower with a smaller ring (#1100). A ring of real segments, 512 MiB at least, takes etcd's 1.5 MiB; with the test flag `--unsafe-log-ring-bytes`, give every member the limit the smallest ring takes, which the start's error names. Writes past what a checkpoint frees in time are refused with "too many requests", and a full ring with nothing to free raises NOSPACE. A small ring bounds writes that keep their history: a checkpoint has to take uncompacted values in before its cut frees segments. On GitHub's arm64 runners, with no compaction, a 512 MiB ring (a 1 GiB `--disk-budget-bytes`) took about 2,200 to 3,000 writes a second of 10 KiB values, or 22,000 to 27,000 of 1 KiB, and refused the rest, where the bench's 8 GiB ring (its 8 GiB quota) took every load offered with no refusal, over 10-second runs (#917). Give a node that writes fast a disk budget, or a quota, whose ring holds its writes between compactions.
- etcd's other bbolt metrics, `etcd_debugging_disk_backend_commit_{rebalance,spill,write}_duration_seconds`, `etcd_debugging_mvcc_db_compaction_{pause,total}_duration_milliseconds` and `etcd_mvcc_db_open_read_transactions`, are there and stay at zero.
- `ETCD_VERIFY` is not used; tigerstore has its own corruption checks.
- `--version` prints a `tigerstore Version:` line before etcd's lines.

## Tests

`go test ./...` runs the unit tests, a 3-node cluster over TLS in one process, and the simulator on 16 seeds. `scripts/smoke.sh` runs etcdctl against a local cluster. `scripts/difftest.sh etcd` and `scripts/difftest.sh tigerstore` run the differential tests against etcd v3.7.2 and against a local cluster (see `difftest/doc.go`). CI runs the simulator on 400 seeds per pull request and 1,600 on each push to `main` and nightly; see `.github/workflows/ci.yml`.
