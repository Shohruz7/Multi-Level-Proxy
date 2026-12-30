#!/usr/bin/env python3
"""h2proxy against HAProxy and Envoy, on the same machine and the same load.

    bench/compare.py               # against the deployed bench stack, over SSM
    bench/compare.py --local       # everything on this machine's Docker
    bench/compare.py --self-test

Every proxy runs in a container on the proxy host at the same time, each on its
own port, and only the one under test gets traffic. All speak TLS 1.3 with one
cipher to the client and h2c to the same two backends, with a thread per core and no
access log. Their configurations are in bench/rivals/.

  steady   RATE req/s for SECONDS, PAIRS rounds in alternating order: latency,
           and CPU time per request read from the proxy process itself
  ceiling  offered rate stepped up until p99 passes LIMIT_MS, a request fails, or
           less than 99% completes; ROUNDS rounds
  slow     300 clients each reading 1 MiB at 256 KiB/s: peak memory
  burst    500 clients opening 40 requests each at once: requests failed
  kill     the last h2proxy build only, with one backend killed twice under
           KILL_RATE req/s: requests failed

IMAGES names h2proxy builds to include, as name=image pairs. TUNED=1 adds a second
HAProxy and a second Envoy, with the changes in TUNED below.
"""

import base64
import csv
import json
import os
import statistics
import subprocess
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path

import ec2

HERE = Path(__file__).resolve().parent
LOCAL = "--local" in sys.argv
DIR = "/tmp/h2compare"
HAPROXY = "haproxy:3.2-alpine"
ENVOY = "envoyproxy/envoy:distroless-v1.36-latest"
RATE = int(os.environ.get("RATE", "60000"))
SECONDS = int(os.environ.get("SECONDS_EACH", "20"))
PAIRS = int(os.environ.get("PAIRS", "5"))
ROUNDS = int(os.environ.get("ROUNDS", "3"))
STEPS = [int(r) for r in os.environ.get(
    "STEPS", "60000,70000,80000,90000,100000,110000,120000,130000,140000").split(",")]
PHASES = os.environ.get("PHASES", "steady,ceiling,slow,burst,kill").split(",")
KILL_RATE = int(os.environ.get("KILL_RATE", "20000"))
FIRST_PORT = 8444
# What someone tuning each rival for this load would try: (line, line with more).
TUNED = {
    "haproxy": [
        ("    nbthread @THREADS@", "    nbthread @THREADS@\n    cpu-map auto:1/1-@THREADS@ @CPUS@\n"
         "    tune.h2.be.max-concurrent-streams 200"),
        ("pool-max-conn 64", "pool-max-conn 64 pool-low-conn 8")],
    "envoy": [
        # Fifty long connections land unevenly on the threads otherwise.
        ("port_value: @PORT@ } }\n", "port_value: @PORT@ } }\n"
         "      connection_balance_config: { exact_balance: {} }\n"
         "      per_connection_buffer_limit_bytes: 262144\n"),
        ("max_concurrent_streams: 256 }", "max_concurrent_streams: 256, "
         "initial_stream_window_size: 262144, initial_connection_window_size: 1048576 }")],
}


def config(name):
    """A rival's configuration file name and text, @THINGS@ still to fill in."""
    kind, _, tuned = name.partition("-")
    source = {"haproxy": "haproxy.cfg", "envoy": "envoy.yaml"}[kind]
    text = (HERE / "rivals" / source).read_text()
    for old, new in TUNED[kind] if tuned else []:
        assert text.count(old) == 1, (name, old)
        text = text.replace(old, new)
    return f"{name}-{source}", text


def shell(command):
    got = subprocess.run(["bash", "-c", command], capture_output=True, text=True)
    if got.returncode:
        raise RuntimeError(f"{command}\n{got.stderr}")
    return got.stdout, got.stderr


class Rig:
    """Where commands run, and what the containers are called."""

    def __init__(self):
        images = dict(p.split("=", 1) for p in os.environ["IMAGES"].split(","))
        self.builds = list(images)
        rivals = {"haproxy": HAPROXY, "envoy": ENVOY}
        if os.environ.get("TUNED"):
            rivals |= {f"{kind}-tuned": image for kind, image in rivals.items()}
        self.names = [*images, *rivals]
        self.images = images | rivals
        self.ports = {n: FIRST_PORT + i for i, n in enumerate(self.names)}
        if LOCAL:
            self.proxy = self.generator = shell
            self.host = "127.0.0.1"
            self.loadgen = (f"docker run --rm --network host --cpuset-cpus 7-9 "
                            f"--ulimit nofile=20000 {os.environ['LOADGEN_IMAGE']}")
            self.cpus = "0-3"
            self.env = {"rehearsal": True}
            self.backends = ["127.0.0.1:18080", "127.0.0.1:18081"]
            self.kill = lambda: shell("docker kill cmp-backend; sleep 3; docker start cmp-backend")
        else:
            self.env = ec2.discover()
            instance = self.env["proxy_id"]
            self.proxy = lambda c: ec2.on_generator(instance, c)
            self.generator = lambda c: ec2.on_generator(self.env["generator"], c)
            self.host = self.env["proxy"].split("//")[1].split(":")[0]
            self.loadgen = "/usr/local/bin/loadgen"
            # Straight to both, not through the balancer: its one address would
            # give a proxy with one connection half the backends of one with two.
            self.backends = [f"{b['ip']}:8080" for b in self.env["backends"]]
            first = self.env["backends"][0]
            # systemd brings it back, which is the other half of the test.
            self.kill = lambda: ec2.on_generator(first["id"], "docker kill backend")
            self.cpus = os.environ.get("PROXY_CPUS", "0-3")
        low, high = map(int, self.cpus.split("-"))
        self.threads = high - low + 1

    def prepare(self):
        self.proxy(
            f"mkdir -p {DIR} && cd {DIR} && openssl req -x509 -newkey ec "
            "-pkeyopt ec_paramgen_curve:P-256 -nodes -days 7 -subj /CN=h2compare "
            "-keyout key.pem -out cert.pem 2>/dev/null && cat cert.pem key.pem > both.pem "
            "&& chmod 644 *.pem")
        pairs = [b.split(":") for b in self.backends]
        servers = "\n".join(f"    server b{i} {b}" for i, b in enumerate(self.backends))
        endpoints = "\n".join(
            "              - endpoint: { address: { socket_address: "
            f"{{ address: {host}, port_value: {port} }} }} }}" for host, port in pairs)
        for name in self.names[len(self.builds):]:
            source, text = config(name)
            for key, value in {"THREADS": self.threads, "PORT": self.ports[name], "DIR": DIR,
                               "CPUS": self.cpus,
                               "SERVERS": servers, "ENDPOINTS": endpoints}.items():
                text = text.replace(f"@{key}@", str(value))
            packed = base64.b64encode(text.encode()).decode()
            self.proxy(f"echo {packed} | base64 -d > {DIR}/{source}")
        for name in self.names:
            self.start(name)

    def start(self, name):
        port = self.ports[name]
        flags, args = f"-v {DIR}:{DIR}:ro --user 0", ""
        if name.startswith("haproxy"):
            # Not the image's entrypoint, which adds a master process: the CPU and
            # memory read below have to be the worker's.
            flags += " --entrypoint haproxy"
            args = f"-db -f {DIR}/{config(name)[0]}"
        elif name.startswith("envoy"):
            args = f"-c {DIR}/{config(name)[0]} --concurrency {self.threads} -l error --disable-hot-restart"
        else:
            flags = (f"-e H2PROXYD_LISTEN=0.0.0.0:{port} -e H2PROXYD_METRICS=127.0.0.1:{port + 1000} "
                     f"-e H2PROXYD_UPSTREAMS={','.join(self.backends)} -e RUST_LOG=warn "
                     f"-e H2PROXYD_GUARD_OBSERVE_ONLY={os.environ.get('OBSERVE_ONLY', '1')}")
        self.proxy(f"docker rm -f cmp-{name} >/dev/null 2>&1; docker run -d --name cmp-{name} "
                   f"--network host --cpuset-cpus {self.cpus} --ulimit nofile=65536 "
                   f"{flags} {self.images[name]} {args} >/dev/null")
        time.sleep(1.5)

    def process(self, name):
        """(CPU seconds used so far, peak resident MiB, resident MiB now)."""
        out = self.proxy(
            f"P=$(docker inspect -f '{{{{.State.Pid}}}}' cmp-{name}); "
            f"docker run --rm --pid host --entrypoint cat {HAPROXY} /proc/$P/stat /proc/$P/status")[0]
        fields = out.splitlines()[0].rsplit(")", 1)[1].split()
        status = dict(line.split(":", 1) for line in out.splitlines()[1:] if ":" in line)
        mib = lambda key: int(status[key].split()[0]) / 1024
        return (int(fields[11]) + int(fields[12])) / 100, mib("VmHWM"), mib("VmRSS")

    def load(self, name, *args):
        url = f"https://{self.host}:{self.ports[name]}/"
        return ec2.parse(*self.generator(
            f"{self.loadgen} --url {url} --label {name} {' '.join(map(str, args))}"))

    def stop(self):
        for name in self.names:
            self.proxy(f"docker rm -f cmp-{name} >/dev/null 2>&1 || true")


def order(names, round_):
    """Rotate and reverse, so no proxy always runs first or after the same one."""
    turned = names[round_ % len(names):] + names[:round_ % len(names)]
    return turned[::-1] if round_ % 2 else turned


def middle(values, digits=2):
    return f"{statistics.median(values):.{digits}f} ({min(values):.{digits}f}-{max(values):.{digits}f})"


def self_test():
    names = ["a", "b", "c"]
    assert [order(names, r)[0] for r in range(3)] == ["a", "a", "c"]
    assert all(sorted(order(names, r)) == names for r in range(6))
    assert middle([3, 1, 2]) == "2.00 (1.00-3.00)"
    for name in ("haproxy", "envoy", "haproxy-tuned", "envoy-tuned"):
        assert "@PORT@" in config(name)[1]
    print("ok")


def main():
    rig = Rig()
    started = datetime.now(timezone.utc)
    out = HERE / "results" / f"compare-{started:%Y%m%dT%H%M%SZ}"
    out.mkdir(parents=True)
    rows = []

    def keep(phase, round_, name, row, **extra):
        rows.append({"phase": phase, "round": round_, "proxy": name, **row,
                     "cpu_us_per_req": "", "cores_busy": "", "rss_peak_mib": "", **extra})
        with (out / "runs.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
        print(f"  {phase} {round_} {name:18} offered {row['rate_offered']:>7} achieved "
              f"{row['achieved_rps']:>7} p50 {row['p50_ms']} p99 {row['p99_ms']} failed "
              f"{row['failed']}+{row['unfinished']} {extra}", flush=True)

    rig.prepare()
    try:
        for name in rig.names:  # connections warm, code paged in; not recorded
            rig.load(name, "--rate", 2000, "--connections", 50, "--duration", 2)
        if "steady" in PHASES:
            for r in range(PAIRS):
                for name in order(rig.names, r):
                    before = rig.process(name)[0]
                    row = rig.load(name, "--rate", RATE, "--connections", 50,
                                   "--duration", SECONDS, "--warmup", 0)
                    after, _, rss = rig.process(name)
                    done = int(row["completed"]) + int(row["failed"])
                    keep("steady", r, name, row, cpu_us_per_req=f"{(after - before) * 1e6 / done:.1f}",
                         rss_peak_mib=f"{rss:.0f}")
        if "ceiling" in PHASES:
            for r in range(ROUNDS):
                for name in order(rig.names, r):
                    for step in STEPS:
                        before = rig.process(name)[0]
                        row = rig.load(name, "--rate", step, "--connections", 50,
                                       "--duration", 8, "--warmup", 2)
                        busy = (rig.process(name)[0] - before) / 10
                        keep("ceiling", r, name, row, cores_busy=f"{busy:.2f}")
                        if not ec2.sustained(row):
                            break
        if "slow" in PHASES:
            for r in range(ROUNDS):
                for name in order(rig.names, r):
                    rig.start(name)
                    url = f"https://{rig.host}:{rig.ports[name]}/bytes/1048576"
                    row = ec2.parse(*rig.generator(
                        f"{rig.loadgen} --url {url} --label {name} --closed-loop --connections 300 "
                        "--streams 1 --duration 0.1 --warmup 0 --read-rate 262144"))
                    keep("slow", r, name, row, rss_peak_mib=f"{rig.process(name)[1]:.0f}")
        if "burst" in PHASES:
            for r in range(ROUNDS):
                for name in order(rig.names, r):
                    rig.start(name)
                    keep("burst", r, name, rig.load(
                        name, "--closed-loop", "--connections", 500, "--streams", 40,
                        "--duration", 4, "--warmup", 0))
        if "kill" in PHASES:
            name = rig.builds[-1]
            rig.start(name)
            timers = [threading.Timer(at, rig.kill) for at in (10, 30)]
            for timer in timers:
                timer.start()
            row = rig.load(name, "--rate", KILL_RATE, "--connections", 50, "--duration", 50)
            for timer in timers:
                timer.join()
            counters = rig.proxy(f"docker run --rm --network host --entrypoint wget {HAPROXY} "
                                 f"-qO- http://127.0.0.1:{rig.ports[name] + 1000}/metrics")[0]
            (out / "kill-metrics.txt").write_text(counters)
            seen = dict(l.rsplit(" ", 1) for l in counters.splitlines() if l and l[0] != "#")
            kill_note = (f"{seen['h2proxy_upstream_retries_total']} retries, "
                         f"{seen['h2proxy_backend_ejections_total']} ejections")
            keep("kill", 0, name, row)
    finally:
        rig.stop()

    lines = [json.dumps(rig.env | {
        "started": started.isoformat(timespec="seconds"), "images": rig.images,
        "threads": rig.threads}, indent=2), ""]
    for phase in PHASES:
        lines.append(f"{phase}: median (range)")
        for name in rig.names:
            if not any(r["phase"] == phase and r["proxy"] == name for r in rows):
                continue
            mine = [r for r in rows if r["phase"] == phase and r["proxy"] == name]
            col = lambda key: [float(r[key]) for r in mine]
            failed = sum(int(r["failed"]) + int(r["unfinished"]) for r in mine)
            if phase == "steady":
                text = (f"p50 {middle(col('p50_ms'))} p99 {middle(col('p99_ms'))} ms, CPU "
                        f"{middle(col('cpu_us_per_req'), 1)} us/req, RSS {middle(col('rss_peak_mib'), 0)} MiB")
            elif phase == "ceiling":
                best = [max([int(r["rate_offered"]) for r in mine
                             if r["round"] == n and ec2.sustained(r)], default=0)
                        for n in range(ROUNDS)]
                text, failed = f"sustained {middle(best, 0)} req/s", "n/a"
            elif phase == "slow":
                text = (f"peak RSS {middle(col('rss_peak_mib'), 0)} MiB, p50 to finish "
                        f"{middle([v / 1000 for v in col('p50_ms')], 1)} s, owed "
                        f"{middle([v / 1e6 for v in col('peak_owed_bytes')], 0)} MB")
            elif phase == "kill":
                text = f"{mine[0]['completed']} completed, p99 {mine[0]['p99_ms']} ms, {kill_note}"
            else:
                text = f"failed per run {middle(col('failed'), 0)}, req/s {middle(col('achieved_rps'), 0)}"
            lines.append(f"  {name:18} {text}, failed or unfinished {failed}")
    summary = "\n".join(lines) + "\n"
    (out / "summary.txt").write_text(summary)
    print(f"\n{summary}\n{out}")
    if not LOCAL:
        (HERE / "compare.csv").write_text((out / "runs.csv").read_text())
        (HERE / "compare.txt").write_text(summary)


if __name__ == "__main__":
    self_test() if "--self-test" in sys.argv else main()
