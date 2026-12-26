#!/usr/bin/env python3
"""Two claims the README makes, each measured where it could fail.

    bench/claims.py overload      # what clients see when a burst exceeds capacity
    bench/claims.py overload-open # the same, offered at a fixed rate instead
    bench/claims.py slow-clients  # what the proxy holds for clients that read slowly

overload runs the working tree against BASE (a commit, built once in a worktree)
with 500 clients opening 40 requests each at the same instant. It counts from the
first request: a warm-up window discards exactly the failures a burst causes.
overload-open offers RATE requests a second whether or not the proxy keeps up, so
it cannot be flattered by clients that wait for one answer before asking again.

slow-clients gives every client a 1 MiB response and reads it at READ_RATE. The
octets still owed are counted at the client from `content-length`, not inferred
from the number of open streams. Three arms:
    default      what ships
    64k-streams  the same memory bound, shared among more streams at once
    unbounded    windows too large to bind: what backpressure is preventing

Arms alternate order each repeat, and every run gets a fresh proxy and backend.
Results go to bench/results/ and are promoted to bench/<claim>.csv.
"""

import csv
import os
import resource
import statistics
import subprocess
import sys
import threading
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
RESULTS = HERE / "results"
TREE = ROOT / "target/release"
# Not 8080: anything else listening there answers for a dead backend.
BACKEND, PROXY, METRICS = "127.0.0.1:18080", "127.0.0.1:18443", "127.0.0.1:19090"


def env(name, default):
    return type(default)(os.environ.get(name, default))


def metrics():
    with urllib.request.urlopen(f"http://{METRICS}/metrics", timeout=2) as page:
        lines = page.read().decode().splitlines()
    return dict(line.rsplit(" ", 1) for line in lines if not line.startswith("#") and line)


def run(proxy_binary, load, tuning=None, body=1024):
    """One load against a fresh proxy. Returns loadgen's row plus the proxy's."""
    quiet = {"stdout": subprocess.DEVNULL, "stderr": subprocess.DEVNULL}
    backend = subprocess.Popen(
        [TREE / "backend"], **quiet,
        env={**os.environ, "BACKEND_LISTEN": BACKEND, "BACKEND_BODY_SIZE": str(body)})
    proxy = subprocess.Popen(
        [proxy_binary], **quiet,
        env={**os.environ, "H2PROXYD_LISTEN": PROXY, "H2PROXYD_METRICS": METRICS,
             "H2PROXYD_UPSTREAMS": BACKEND, **(tuning or {})})
    done = threading.Event()
    rss = [0]

    def sample():
        while not done.wait(0.1):
            got = subprocess.run(["ps", "-o", "rss=", "-p", str(proxy.pid)],
                                 capture_output=True, text=True).stdout
            rss[0] = max(rss[0], int(got or 0))

    sampler = threading.Thread(target=sample)
    try:
        for _ in range(50):
            try:
                metrics()
                break
            except OSError:
                time.sleep(0.1)
        else:
            sys.exit("the proxy never came up")
        sampler.start()
        out = subprocess.run(
            [TREE / "loadgen", "--url", f"https://{PROXY}/", *load],
            capture_output=True, text=True, timeout=300)
        rows = list(csv.DictReader(out.stdout.splitlines()))
        if not rows:
            sys.exit(f"loadgen reported nothing:\n{out.stderr}")
        time.sleep(1.2)  # the gauges are published once a second
        seen = metrics()
        if proxy.poll() is not None:
            sys.exit("the proxy died during the run")
    finally:
        done.set()
        if sampler.is_alive():
            sampler.join()
        for process in (proxy, backend):
            process.kill()
            process.wait()
    return rows[0] | {
        "shed": seen["h2proxy_upstream_shed_total"],
        "held_peak_bytes": seen["h2proxy_bridge_buffered_bytes_peak"],
        "rss_peak_kb": rss[0],
    }


def compare(name, arms, keep, repeats):
    """Run every arm `repeats` times; return {arm: rows}."""
    RESULTS.mkdir(exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    path = RESULTS / f"{name}-{stamp}.csv"
    rows = []
    for repeat in range(1, repeats + 1):
        for arm in list(arms)[::1 if repeat % 2 else -1]:
            got = arms[arm]()
            rows.append({"arm": arm, "repeat": repeat, **{k: got[k] for k in keep}})
            with path.open("w", newline="") as f:
                writer = csv.DictWriter(f, rows[0].keys())
                writer.writeheader()
                writer.writerows(rows)
            print("  " + ", ".join(f"{k} {v}" for k, v in rows[-1].items()), flush=True)
    (HERE / f"{name}.csv").write_text(path.read_text())
    print(f"\npromoted {path.name} to bench/{name}.csv")
    return {arm: [r for r in rows if r["arm"] == arm] for arm in arms}


def middle(rows, key, scale=1.0):
    v = [float(r[key]) / scale for r in rows]
    return f"{statistics.median(v):,.1f} ({min(v):,.1f}-{max(v):,.1f})"


def built(ref):
    """h2proxyd as of `ref`, from a worktree kept under bench/results."""
    sha = subprocess.check_output(
        ["git", "rev-parse", "--short=12", f"{ref}^{{commit}}"], cwd=ROOT, text=True).strip()
    tree = RESULTS / f".at-{sha}"
    binary = tree / "target/release/h2proxyd"
    if not binary.exists():
        RESULTS.mkdir(exist_ok=True)
        if not tree.exists():
            subprocess.check_call(
                ["git", "worktree", "add", "-q", "--detach", tree, sha], cwd=ROOT)
        subprocess.check_call(["cargo", "build", "--release", "-q", "-p", "h2proxyd"], cwd=tree)
    return binary


def overload(name="overload", shape=None, duration="5"):
    base = env("BASE", "aae412b")
    shape = shape or ["--closed-loop", "--streams", env("STREAMS", "40")]
    load = [*shape, "--connections", env("CONNS", "500"),
            "--duration", env("DURATION", duration), "--warmup", "0"]
    arms = {base: lambda b=built(base): run(b, load),
            "tree": lambda: run(TREE / "h2proxyd", load)}
    got = compare(name, arms, (
        "achieved_rps", "completed", "failed", "failed_status", "failed_refused",
        "failed_reset", "failed_transport", "p99_ms", "shed"), env("REPEATS", 5))
    for arm, rows in got.items():
        print(f"  {arm:8} failed {sum(int(r['failed']) for r in rows):,} of "
              f"{sum(int(r['completed']) + int(r['failed']) for r in rows):,}; "
              f"per run {middle(rows, 'failed')}; req/s {middle(rows, 'achieved_rps')}")


def overload_open():
    # Enough workers that the generator is not what limits the backlog.
    overload("overload-open", ["--rate", env("RATE", "40000"), "--workers", "20000"], "4")


def slow_clients():
    # One request each: the duration only has to outlast the first dispatch.
    load = ["--closed-loop", "--connections", env("CONNS", "300"), "--streams", "1", "--duration", "0.1",
            "--warmup", "0", "--read-rate", env("READ_RATE", str(256 << 10))]
    body = 1 << 20

    def arm(**tuning):
        return lambda: run(TREE / "h2proxyd", load, tuning, body)

    got = compare("slow-clients", {
        "default": arm(),
        "64k-streams": arm(H2PROXYD_STREAM_WINDOW=str(64 << 10)),
        "unbounded": arm(H2PROXYD_CONN_WINDOW=str(1 << 30), H2PROXYD_STREAM_WINDOW=str(4 << 20)),
    }, ("completed", "failed", "p50_ms", "p99_ms", "peak_owed_bytes", "held_peak_bytes",
        "rss_peak_kb"), env("REPEATS", 3))
    for arm_name, rows in got.items():
        print(f"  {arm_name:12} owed {middle(rows, 'peak_owed_bytes', 1e6)} MB, "
              f"held {middle(rows, 'held_peak_bytes', 1e6)} MB, "
              f"RSS {middle(rows, 'rss_peak_kb', 1024)} MiB, "
              f"p50 {middle(rows, 'p50_ms', 1000)} s, "
              f"failed {sum(int(r['failed']) for r in rows)}")


if __name__ == "__main__":
    claims = {"overload": overload, "overload-open": overload_open, "slow-clients": slow_clients}
    if len(sys.argv) != 2 or sys.argv[1] not in claims:
        sys.exit(__doc__)
    # A shell's default of 256 descriptors is fewer than one side of this load.
    hard = resource.getrlimit(resource.RLIMIT_NOFILE)[1]
    resource.setrlimit(resource.RLIMIT_NOFILE, (min(20000, hard), hard))
    subprocess.check_call(["cargo", "build", "--release", "-q", "-p", "h2proxyd",
                           "-p", "backend", "-p", "loadgen"], cwd=ROOT)
    claims[sys.argv[1]]()
