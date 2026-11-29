"""The runner's cold-read ceiling for #913's cohort: 128 MiB read from a
file whose pages were dropped, as one reader of 1 MiB preads and as 80
readers of 1.6 MiB each in 128 KiB preads on one shared descriptor (#897's
pattern, wl's shared read descriptors). Five runs of each, alternating, each
after sync and drop_caches. Prints one JSON line."""

import json
import os
import statistics
import subprocess
import sys
import threading
import time

SIZE = 128 << 20
READERS = 80


def drop():
    subprocess.run(["sudo", "sh", "-c", "sync; echo 3 > /proc/sys/vm/drop_caches"], check=True)


def one(path):
    fd = os.open(path, os.O_RDONLY)
    t = time.monotonic()
    off = 0
    while off < SIZE:
        off += len(os.pread(fd, 1 << 20, off))
    wall = time.monotonic() - t
    os.close(fd)
    return wall


def many(path):
    fd = os.open(path, os.O_RDONLY)
    per = SIZE // READERS

    def read(i):
        off, end = i * per, SIZE if i == READERS - 1 else (i + 1) * per
        while off < end:
            off += len(os.pread(fd, min(128 << 10, end - off), off))

    ts = [threading.Thread(target=read, args=(i,)) for i in range(READERS)]
    t = time.monotonic()
    for x in ts:
        x.start()
    for x in ts:
        x.join()
    wall = time.monotonic() - t
    os.close(fd)
    return wall


def main():
    path = sys.argv[1]
    with open(path, "wb") as f:
        chunk = os.urandom(1 << 20)
        for _ in range(SIZE >> 20):
            f.write(chunk)
        f.flush()
        os.fsync(f.fileno())
    walls = {"one-1MiB": [], "80x1.6MiB-128KiB": []}
    for _ in range(5):
        for name, fn in (("one-1MiB", one), ("80x1.6MiB-128KiB", many)):
            drop()
            walls[name].append(fn(path))
    out = {}
    for name, ws in walls.items():
        out[name] = {
            "walls_s": [round(w, 4) for w in ws],
            "best_s": round(min(ws), 4),
            "median_s": round(statistics.median(ws), 4),
            "best_MBps": round(SIZE / min(ws) / 1e6, 1),
            "median_MBps": round(SIZE / statistics.median(ws) / 1e6, 1),
        }
    print("CEILING " + json.dumps(out))


if __name__ == "__main__":
    main()
