#!/usr/bin/env python3
"""Run only on Actions. Each member gets its own cgroup, including page cache."""
import argparse
import http.client
import json
import os
from pathlib import Path
import subprocess
import time
import urllib.error
import urllib.request


def fields(path):
    return {key: int(value) for key, value in
            (line.split() for line in path.read_text().splitlines())}


def metrics(port):
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as response:
        text = response.read().decode()
    result = {}
    for line in text.splitlines():
        if line.startswith("#"):
            continue
        parts = line.split()
        if len(parts) == 2 and "{" not in parts[0]:
            result[parts[0]] = float(parts[1])
    return result


def healthy(port):
    """Whether a member answers /health: it has a leader, as etcd's does."""
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=5) as response:
        return json.loads(response.read().decode()).get("health") == "true"


def reclaim_near_timeout(samples, memory, exited):
    """Require sustained memory pressure and page reads, not old max events."""
    if len(samples) < 3 or exited is None:
        return False
    recent = samples[-3:]
    times = [sample.get("seconds", -1) for sample in recent]
    # Sample and observed driver-exit times share the harness's clock.
    # Progress seconds use the driver's later preload start, not this clock.
    # Require three consecutive polls and an exit observed shortly afterward.
    if (not 0 <= exited - times[-1] <= 4
            or not 0 < times[-1] - times[0] <= 6
            or any(not 0 < b - a <= 4 for a, b in zip(times, times[1:]))
            or any(len(sample.get("nodes", [])) != 3 for sample in recent)):
        return False
    for member in range(3):
        nodes = [sample["nodes"][member] for sample in recent]
        if any(node.get("current", 0) < memory * 95 // 100 for node in nodes):
            return False
        hits = [node.get("events", {}).get("max", 0) for node in nodes]
        reads = []
        for node in nodes:
            counters = [int(field.split("=")[1]) for line in node.get("io", "").splitlines()
                        for field in line.split()[1:] if field.startswith("rbytes=")]
            if not counters:
                return False
            reads.append(sum(counters))
        # Every member must still hit max and read at least 16 MiB from
        # disk in each interval; a WAL fsync stall alone is not evidence.
        if (any(b <= a for a, b in zip(hits, hits[1:]))
                or any(b - a < 16 << 20 for a, b in zip(reads, reads[1:]))):
            return False
    return True


# The driver's refusal for tigerstore's key cap (cmd/pastram's
# preloadFailure): NOSPACE with no NOSPACE alarm raised, which only the key
# cap answers, from a server with a memory budget.
KEY_CAP_REFUSAL = "with no NOSPACE alarm raised: tigerstore's key cap, at its memory budget of "
NOSPACE = "etcdserver: mvcc: database space exceeded"


def key_cap_limit(result, progress):
    """Whether a tigerstore max run ended at its key cap (#1036's ruling).

    Its tables are bounded, so max mode's limit is the key cap's NOSPACE,
    not an OOM kill. Every condition holds: no member OOM, the driver's
    refusal naming the key cap and ending in NOSPACE, nothing past the
    preload, and the values acknowledged past 3.1 times the memory.
    """
    groups = result.get("final_cgroups", [])
    last = progress[-1] if progress else {}
    failure = last.get("failure", "")
    return (result["kind"] == "tigerstore" and result["mode"] == "max"
            and not result.get("censored") and not result["kills"]
            and "mixed_start" not in result and "checker_exit" not in result
            and len(groups) == 3 and not any(g["events"]["oom_kill"] for g in groups)
            and result["failure"] == "driver exited 1; see progress.jsonl and driver.log"
            and last.get("phase") == "preload-failed"
            and KEY_CAP_REFUSAL in failure and failure.endswith(": " + NOSPACE)
            and all(row["phase"] in ("preload", "preload-failed") for row in progress)
            and last.get("live_bytes", 0) > result["memory"] * 31 // 10)


def classify(result, progress, samples=()):
    """Keep test failures distinct from measured, cgroup-confirmed limits."""
    # A kill after the last poll shows only in the final counters.
    if not result["failure"] and any(g["events"]["oom_kill"] for g in result.get("final_cgroups", [])):
        result["failure"] = "a member was OOM-killed"
    result["outcome"] = "failed" if result["failure"] else "passed"
    if not result["failure"] or result.get("censored"):
        return
    if key_cap_limit(result, progress):
        result.update(outcome="capacity-limit", limit="key-cap", termination=result["failure"], failure=None)
        return
    groups = result.get("final_cgroups", [])
    ack = result.get("last_acknowledged", {})
    oom = any(g["events"]["oom_kill"] for g in groups)
    # A member at its memory.max can also reclaim instead of being killed:
    # etcd then reads its database pages back from disk until a write
    # times out (#419). Every member must have hit the limit, and the
    # driver must have stopped on that timeout, for etcd in max mode or
    # the proof's reference-preload-limit case below, with sustained
    # pressure and disk reads near the timeout in both modes: max events
    # alone are cumulative and count page-cache reclaim, so an early hit
    # and an unrelated stall later passed in max mode (#890). Tigerstore
    # keeps to its memory budget, so for it this is a failure.
    reclaim = (result["kind"] == "etcd" and result["mode"] in ("max", "proof") and len(groups) == 3
               and all(g["events"].get("max", 0) > 0 for g in groups)
               and bool(progress) and progress[-1].get("failure") == "etcdserver: request timed out"
               and result.get("driver_exit") == 1
               and reclaim_near_timeout(samples, result["memory"], result.get("driver_exit_seconds")))
    if (len(groups) != 3 or not (oom or reclaim)
            or ack.get("objects", 0) <= 0 or ack.get("live_bytes", 0) <= 0
            or ack.get("phase") != "preload" or result["kills"]
            or "mixed_start" in result or "checker_exit" in result):
        return
    # An unrelated driver/setup/checker error must not be hidden by an OOM.
    failure = result["failure"]
    if failure != "a member was OOM-killed":
        if failure != "driver exited 1; see progress.jsonl and driver.log" or not progress:
            return
        last = progress[-1]
        if last["phase"] != "preload-failed":
            return
        if not (last.get("failure", "").startswith("rpc error: code = Unavailable desc = ")
                or (reclaim and not oom)):
            return
    if any(row["phase"] not in ("preload", "preload-failed") for row in progress):
        return
    if result["mode"] == "max" and result["kind"] != "tigerstore":
        # Tigerstore's tables are bounded by its key cap (#1036's ruling):
        # an OOM kill in max mode broke its budget, a failure.
        outcome = "capacity-limit"
    elif (result["kind"] == "etcd" and result["mode"] == "proof"
          and result["preload_bytes"] == 0
          and ack["live_bytes"] < result["memory"] * 31 // 10):
        outcome = "reference-preload-limit"
    else:
        return
    limit = "cgroup-oom" if oom else "cgroup-reclaim"
    result.update(outcome=outcome, limit=limit, termination=failure, failure=None)


def memory_bytes(text):
    """GOMEMLIMIT's form: a byte count with an optional B, KiB, MiB or GiB."""
    for suffix, shift in (("GiB", 30), ("MiB", 20), ("KiB", 10), ("B", 0)):
        if text.endswith(suffix):
            return int(text[:-len(suffix)]) << shift
    return int(text)


def server_budget(args):
    """Tigerstore's memory budget: the flag, else GOMEMLIMIT; etcd has none."""
    if args.kind != "tigerstore":
        return 0
    return args.memory if args.go_memory == "off" else memory_bytes(args.go_memory)


def driver_command(args, endpoints, out):
    # The proof target is independent of where either reference limit stops.
    # The values scale (#1036's ruling (a)): the same value bytes in fewer
    # keys, under tigerstore's key cap; the driver names the budget if the
    # cap refuses the preload anyway.
    return [str(Path(args.driver).resolve()), "-endpoints", endpoints,
            "-mode", args.mode, "-bytes", str(args.preload_bytes or args.memory * 31 // 10),
            "-duration", f"{args.seconds}s", "-out", str(out),
            "-value-scale", str(args.value_scale), "-budget", str(server_budget(args))]


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--server", required=True)
    parser.add_argument("--driver", required=True)
    parser.add_argument("--kind", choices=["tigerstore", "etcd"], required=True)
    parser.add_argument("--mode", choices=["proof", "max", "cache"], default="proof")
    parser.add_argument("--go-memory", default="off", help="same GOMEMLIMIT for either product")
    parser.add_argument("--quota", type=int, default=8 << 30)
    parser.add_argument("--disk-budget", type=int, default=0, help="tigerstore's --disk-budget-bytes, of which its log's ring takes half; 0 for none")
    parser.add_argument("--memory", type=int, default=640 << 20)
    parser.add_argument("--out", required=True)
    parser.add_argument("--seconds", type=int, default=180)
    parser.add_argument("--preload-bytes", type=int, default=0, help="nonzero is a small adapter control, not the past-RAM proof")
    parser.add_argument("--limit-seconds", type=int, default=2700)
    parser.add_argument("--value-scale", type=int, default=1, help="multiply every value's size: the same bytes in fewer keys, under tigerstore's key cap")
    args = parser.parse_args()
    out = Path(args.out).resolve()
    out.mkdir(parents=True, exist_ok=False)
    nodes = []
    groups = []
    logs = []
    samples = []
    result = vars(args).copy()
    result.update(kills=0, driver_exit=None, failure=None)
    driver = None
    root = Path("/sys/fs/cgroup")
    group = root / f"past-ram-{os.getpid()}"
    initial = ",".join(f"n{i}=https://127.0.0.1:{20101 + 10*i}" for i in range(3))
    # Both stores serve their clients and metrics on plain http client URLs
    # (tigerstore over h2c, #718): the jobs measure a member holding more
    # data than its memory, over the same transport for both.
    endpoints = ",".join(f"http://127.0.0.1:{20100 + 10*i}" for i in range(3))

    def launch(i):
        client = f"http://127.0.0.1:{20100 + 10*i}"
        peer = f"https://127.0.0.1:{20101 + 10*i}"
        command = [str(Path(args.server).resolve()), "--name", f"n{i}",
                   "--data-dir", str(out / f"data{i}"),
                   "--listen-client-urls", client, "--advertise-client-urls", client,
                   "--listen-peer-urls", peer, "--initial-advertise-peer-urls", peer,
                   "--initial-cluster", initial, "--initial-cluster-token", "past-ram",
                   "--peer-auto-tls", "--quota-backend-bytes", str(args.quota)]
        if args.kind == "tigerstore" and args.disk_budget > 0:
            # The log's ring is half the budget, and the store's data, past
            # RAM, must fit it, or checkpoints take in all of it again and
            # again while writes wait (#602). A quota of 2^63-1 alone sizes
            # a ring no disk holds, which the node refuses at start.
            command += ["--disk-budget-bytes", str(args.disk_budget)]
        if args.kind == "tigerstore":
            # A positive flag overrides GOMEMLIMIT in the current server.
            # Leave it unset for the equal-GOMEMLIMIT comparison.
            if args.go_memory == "off":
                command += ["--memory-budget-bytes", str(args.memory)]
        else:
            command += ["--log-level", "warn"]
        # Membership in the cgroup precedes exec. No allocation by the server
        # escapes its limit, and restart retains the cgroup's OOM counters.
        environment = dict(os.environ, GOMEMLIMIT=args.go_memory)
        return subprocess.Popen(["sh", "-ec", 'echo $$ > "$1/cgroup.procs"; shift; exec "$@"',
                                 "past-ram", str(groups[i]), *command],
                                stdout=logs[i], stderr=subprocess.STDOUT, env=environment)

    try:
        (root / "cgroup.subtree_control").write_text("+memory +cpu +io")
        group.mkdir()
        (group / "cgroup.subtree_control").write_text("+memory +cpu +io")
        for i in range(3):
            cg = group / str(i)
            cg.mkdir()
            groups.append(cg)
            (cg / "memory.max").write_text(str(args.memory))
            (cg / "memory.swap.max").write_text("0")
            logs.append((out / f"node{i}.log").open("ab"))
            nodes.append(launch(i))
        # The driver starts once every member has a leader: a member answers
        # its metrics before, and a write to it "no leader" (#602).
        # A fresh node formats its log ring before it serves: 8 GiB on
        # each of three nodes, about 75 to 100 s on a runner's disk.
        deadline = time.monotonic() + 300
        while True:
            try:
                if all(healthy(20100 + 10*i) for i in range(3)):
                    break
                if time.monotonic() > deadline or any(n.poll() is not None for n in nodes):
                    raise RuntimeError("cluster did not start")
                time.sleep(1)
            except (urllib.error.URLError, http.client.HTTPException, TimeoutError, ConnectionError):
                if time.monotonic() > deadline or any(n.poll() is not None for n in nodes):
                    raise RuntimeError("cluster did not start")
                time.sleep(1)
        # The disk's room once the nodes formatted their rings, on record
        # with the job's df before and after (#602's ruling on #752).
        result["disk_after_start"] = subprocess.run(["df", "-B1", str(out)], capture_output=True, text=True).stdout
        print(result["disk_after_start"], flush=True)
        with (out / "driver.log").open("wb") as log:
            driver = subprocess.Popen(driver_command(args, endpoints, out),
                                      stdout=log, stderr=subprocess.STDOUT)
            started = time.monotonic()
            ready = None
            restarted = False
            while driver.poll() is None:
                now = time.monotonic()
                mixed_finished = (out / "mixed-done").exists()
                sample = {"seconds": now-started, "nodes": []}
                for i, cg in enumerate(groups):
                    stat = fields(cg / "memory.stat")
                    member = {"current": int((cg / "memory.current").read_text()),
                              "peak": int((cg / "memory.peak").read_text()),
                              "events": fields(cg / "memory.events"),
                              "anon": stat["anon"], "file": stat["file"],
                              "cpu": fields(cg / "cpu.stat"), "io": (cg / "io.stat").read_text(),
                              "exit": nodes[i].poll()}
                    try:
                        member["metrics"] = metrics(20100 + 10*i)
                    # A member can cut its answer short, as an etcd member
                    # did with IncompleteRead (#242); the sample records it.
                    except (urllib.error.URLError, http.client.HTTPException, TimeoutError, ConnectionError) as error:
                        member["metrics_error"] = str(error)
                    sample["nodes"].append(member)
                if (out / "last-acknowledged.json").exists():
                    sample["last_acknowledged"] = json.loads((out / "last-acknowledged.json").read_text())
                samples.append(sample)
                with (out / "samples.jsonl").open("a") as log:
                    log.write(json.dumps(sample) + "\n")
                if ready is None and (out / "ready").exists():
                    ready = now
                    result["mixed_start"] = sample
                    (out / "mixed-started").write_text("sampled\n")
                if mixed_finished and "mixed_end" not in result:
                    result["mixed_end"] = sample
                    (out / "mixed-sampled").write_text("sampled\n")
                if args.mode == "proof" and ready is not None and now-ready >= 30 and result["kills"] == 0:
                    # Kill one member, not the load generator. Other endpoints
                    # remain available. The exact selected member is recorded.
                    nodes[2].kill()
                    nodes[2].wait(timeout=30)
                    result["kills"] = 1
                    result["killed_member"] = 2
                    result["kill_seconds"] = now-started
                if result["kills"] and not restarted and now-ready >= 35:
                    nodes[2] = launch(2)
                    restarted = True
                    result["restart_seconds"] = now-started
                if any(member["events"]["oom_kill"] for member in sample["nodes"]):
                    raise RuntimeError("a member was OOM-killed")
                if now-started > args.limit_seconds:
                    result["censored"] = True
                    raise RuntimeError("runner time limit, not a store capacity result")
                time.sleep(2)
            # Same origin as sample.seconds, unlike the driver's progress clock.
            result["driver_exit_seconds"] = time.monotonic() - started
            result["driver_exit"] = driver.returncode
            if driver.returncode:
                raise RuntimeError(f"driver exited {driver.returncode}; see progress.jsonl and driver.log")
            if args.mode == "proof" and (result["kills"] != 1 or not restarted):
                raise RuntimeError("kill/restart coverage missing")
    except (OSError, RuntimeError, subprocess.TimeoutExpired) as error:
        result["failure"] = str(error)
    finally:
        if driver is not None and driver.poll() is None:
            driver.kill()
            driver.wait(timeout=30)
        for node in nodes:
            if node.poll() is None:
                node.kill()
            node.wait(timeout=30)
        if args.mode == "proof" and (out / "recorded.json").exists():
            try:
                with (out / "checker.log").open("wb") as log:
                    checked = subprocess.run([str(Path(args.driver).resolve()), "-mode", "check", "-out", str(out)],
                                             stdout=log, stderr=subprocess.STDOUT, timeout=600)
                result["checker_exit"] = checked.returncode
                if checked.returncode:
                    result["failure"] = (result["failure"] or "") + "; recorded history checks failed"
            except subprocess.TimeoutExpired as error:
                result["failure"] = (result["failure"] or "") + f"; checker process timed out: {error}"
        if (out / "last-acknowledged.json").exists():
            result["last_acknowledged"] = json.loads((out / "last-acknowledged.json").read_text())
        if samples:
            result["last_sample"] = samples[-1]
        result["final_cgroups"] = [{"events": fields(cg / "memory.events"),
                                    "peak": int((cg / "memory.peak").read_text()),
                                    "cpu": fields(cg / "cpu.stat")} for cg in groups]
        for log in logs:
            log.close()
        progress = []
        if (out / "progress.jsonl").exists():
            progress = [json.loads(line) for line in (out / "progress.jsonl").read_text().splitlines()]
        classify(result, progress, samples)
        (out / "result.json").write_text(json.dumps(result, indent=2) + "\n")
        summary = {"outcome": result["outcome"], "limit": result.get("limit"),
                   "termination": result.get("termination"),
                   "failure": result["failure"], "kills": result["kills"],
                   "oom_kills": [s["events"]["oom_kill"] for s in result["final_cgroups"]],
                   "peak_bytes": [s["peak"] for s in result["final_cgroups"]]}
        summary["phases"] = [row for row in progress if row["phase"] != "preload"]
        if "last_acknowledged" in result:
            summary["last_acknowledged"] = result["last_acknowledged"]
        if samples and samples[-1].get("last_acknowledged", {}).get("objects", 0):
            count = samples[-1]["last_acknowledged"]["objects"]
            summary["sampled_index_bytes_per_key"] = [
                n["metrics"]["tigerstore_index_bytes"]/count
                if "tigerstore_index_bytes" in n.get("metrics", {}) else None
                for n in samples[-1]["nodes"]]
        if "mixed_start" in result and "mixed_end" in result:
            before, after = result["mixed_start"], result["mixed_end"]
            summary["sampled_mixed_seconds"] = after["seconds"]-before["seconds"]
            summary["server_cpu_seconds"] = sum(
                b["cpu"]["usage_usec"]-a["cpu"]["usage_usec"]
                for a, b in zip(before["nodes"], after["nodes"]))/1e6
            for metric in ["tigerstore_cache_hits_total", "tigerstore_cache_misses_total"]:
                summary[metric] = sum(b.get("metrics", {}).get(metric, 0)-a.get("metrics", {}).get(metric, 0)
                                      for a, b in zip(before["nodes"], after["nodes"]))
            def read_bytes(sample):
                return sum(int(field.split("=")[1]) for n in sample["nodes"]
                           for line in n["io"].splitlines() for field in line.split()[1:]
                           if field.startswith("rbytes="))
            summary["storage_read_bytes"] = read_bytes(after)-read_bytes(before)
        (out / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
        # Keep the cgroups until the job exits so final memory events remain
        # inspectable. Disk data is not uploaded, only logs and measurements.
    print(json.dumps(result, indent=2))
    return 1 if result["failure"] else 0


if __name__ == "__main__":
    raise SystemExit(main())
