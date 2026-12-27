#!/usr/bin/env python3
"""The deployed measurement: what one proxy sustains, and what it adds.

Runs from a laptop. Each load runs on the generator instance through SSM and its
result comes straight back, so nothing has to be copied off a machine that is
about to be destroyed.

  1. Sweep: offered rate stepped up, one run each. This only chooses a rate.
  2. Pairs: at that rate, proxy and direct runs alternating, five of each. This
     is the measurement; it reports medians with their ranges.

The rules are fixed here, before any run: a sweep step is sustained when at least
99% of the offered rate completed, nothing failed or went unfinished, and p99 is
within LIMIT_MS. The rate chosen is the last one before the first step that fails.

"Direct" has no TLS (the backends speak h2c), so the difference is the proxy
*and* TLS termination. Quote it that way.

    bench/ec2.py                  # about 20 minutes against the deployed stack
    RATE=30000 bench/ec2.py       # skip the sweep
    bench/ec2.py --self-test

Rehearse without AWS by naming a local generator and both targets:

    LOADGEN=target/release/loadgen PROXY_URL=https://127.0.0.1:18443/ \\
      DIRECT_URL=http://127.0.0.1:18080/ RATES=1000,2000 SECONDS_EACH=2 bench/ec2.py
"""

import csv
import json
import os
import re
import shlex
import statistics
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

HERE = Path(__file__).resolve().parent
STACK = os.environ.get("STACK", "H2ProxyStack")
LOADGEN = os.environ.get("LOADGEN")  # set only for a local rehearsal
RATES = [int(r) for r in os.environ.get(
    "RATES", "5000,10000,15000,20000,25000,30000,35000,40000,45000,50000,60000"
).split(",")]
CONNECTIONS = int(os.environ.get("CONNECTIONS", "50"))
PAIRS = int(os.environ.get("PAIRS", "5"))
SWEEP_SECONDS = int(os.environ.get("SECONDS_EACH", "15"))
PAIR_SECONDS = int(os.environ.get("SECONDS_EACH", "60"))
LIMIT_MS = 3.0  # the project's stated p99 target


def aws(*args):
    out = subprocess.run(
        ["aws", *args, "--output", "json"], capture_output=True, text=True)
    if out.returncode:
        raise RuntimeError(out.stderr.strip())
    return json.loads(out.stdout)


def on_generator(instance, command):
    """Run one command on the generator and return (stdout, stderr)."""
    sent = aws("ssm", "send-command", "--instance-ids", instance,
               "--document-name", "AWS-RunShellScript",
               "--parameters", json.dumps({"commands": [command]}))
    command_id = sent["Command"]["CommandId"]
    deadline = time.time() + 600
    while time.time() < deadline:
        time.sleep(3)
        try:
            got = aws("ssm", "get-command-invocation", "--command-id", command_id,
                      "--instance-id", instance)
        except RuntimeError as err:
            if "InvocationDoesNotExist" in str(err):
                continue  # not registered yet
            raise
        if got["Status"] == "Success":
            return got["StandardOutputContent"], got["StandardErrorContent"]
        if got["Status"] not in ("Pending", "InProgress", "Delayed"):
            raise RuntimeError(f"{got['Status']}: {got['StandardErrorContent']}")
    raise RuntimeError(f"no answer from {instance} after ten minutes")


def discover():
    """The deployed targets, and what a reader needs to interpret the numbers."""
    stack = aws("cloudformation", "describe-stacks", "--stack-name", STACK)["Stacks"][0]
    outputs = {o["OutputKey"]: o["OutputValue"] for o in stack["Outputs"]}
    found = aws("ec2", "describe-instances", "--filters",
                "Name=tag:project,Values=h2proxy",
                "Name=instance-state-name,Values=running")
    hosts = [
        {
            "name": next((t["Value"] for t in i["Tags"] if t["Key"] == "Name"), "?"),
            "type": i["InstanceType"],
            "zone": i["Placement"]["AvailabilityZone"],
            "ami": i["ImageId"],
            "ip": i["PrivateIpAddress"],
            "id": i["InstanceId"],
        }
        for r in found["Reservations"] for i in r["Instances"]
    ]
    proxies = [h for h in hosts if h["name"] == f"{STACK}/Proxies"]
    if len(proxies) != 1 or len({h["zone"] for h in hosts}) != 1:
        sys.exit("expected one proxy and one zone: deploy with -c bench=1")
    return {
        "generator": outputs["LoadGenInstanceId"],
        "proxy_id": proxies[0]["id"],
        "proxy": f"https://{proxies[0]['ip']}:8443/",
        "direct": f"http://{outputs['BackendDns']}:8080/",
        "metrics": f"http://{proxies[0]['ip']}:9090/metrics",
        "backends": [{"id": h["id"], "ip": h["ip"]} for h in hosts
                     if h["name"] == f"{STACK}/Backends"],
        "commit": next(p["ParameterValue"] for p in stack["Parameters"]
                       if p["ParameterKey"] == "ImageTag"),
        "hosts": [{k: h[k] for k in ("name", "type", "zone", "ami")}
                  for h in sorted(hosts, key=lambda h: h["name"])],
    }


def parse(stdout, stderr):
    lines = [line for line in stdout.splitlines() if line.strip()]
    if len(lines) != 2:
        raise RuntimeError(f"loadgen reported no samples:\n{stdout}{stderr}")
    row = next(csv.DictReader(lines))
    lost = re.search(r"WARNING: (\d+) requests never finished", stderr)
    row["unfinished"] = lost.group(1) if lost else "0"
    row["generator_saturated"] = str(int("generator is saturated" in stderr))
    return row


def sustained(row):
    return (float(row["achieved_rps"]) >= 0.99 * float(row["rate_offered"])
            and row["failed"] == "0" and row["unfinished"] == "0"
            and float(row["p99_ms"]) <= LIMIT_MS)


def choose_rate(sweep):
    chosen = None
    for row in sweep:
        if not sustained(row):
            break
        chosen = int(row["rate_offered"])
    return chosen


def summarise(rate, pairs):
    lines = [f"offered {rate} req/s, {CONNECTIONS} connections, "
             f"{len(pairs) // 2} runs per arm: median (range)"]
    for arm in ("proxy", "direct"):
        rows = [r for r in pairs if r["label"] == arm]
        parts = []
        for name, key in (("req/s", "achieved_rps"), ("p50 ms", "p50_ms"),
                          ("p99 ms", "p99_ms"), ("p99.9 ms", "p999_ms")):
            v = [float(r[key]) for r in rows]
            parts.append(f"{name} {statistics.median(v):g} ({min(v):g}-{max(v):g})")
        bad = sum(int(r["failed"]) + int(r["unfinished"]) for r in rows)
        lines.append(f"  {arm:6} " + ", ".join(parts) + f", failed or unfinished {bad}")
    added = [float(pairs[i + (pairs[i]["label"] != "proxy")]["p99_ms"])
             - float(pairs[i + (pairs[i]["label"] == "proxy")]["p99_ms"])
             for i in range(0, len(pairs), 2)]
    lines.append(f"  proxy + TLS adds {statistics.median(added):+.3f} ms at p99 "
                 f"({min(added):+.3f} to {max(added):+.3f}, paired)")
    if any(r["generator_saturated"] == "1" for r in pairs):
        lines.append("  WARNING: the generator was saturated; these tails are its own")
    if not all(sustained(r) for r in pairs if r["label"] == "proxy"):
        lines.append("  WARNING: the proxy did not sustain this rate in every run; "
                     "rerun with a lower RATE before quoting it")
    return "\n".join(lines)


def self_test():
    def row(rate, p99, label="proxy", **over):
        return {"label": label, "rate_offered": str(rate), "achieved_rps": str(rate),
                "failed": "0", "unfinished": "0", "generator_saturated": "0",
                "p50_ms": "0.2", "p99_ms": str(p99), "p999_ms": "2", **over}

    assert choose_rate([row(1, 1), row(2, 2), row(3, 9), row(4, 1)]) == 2
    assert choose_rate([row(1, 9)]) is None
    for bad in ({"failed": "1"}, {"unfinished": "1"}, {"achieved_rps": "90"}):
        assert not sustained(row(100, 1, **bad)), bad
    # Pairs alternate order, so the subtraction must follow the label.
    text = summarise(5, [row(5, 1.5), row(5, 1.0, "direct"),
                         row(5, 1.0, "direct"), row(5, 1.5)])
    assert "adds +0.500 ms at p99 (+0.500 to +0.500" in text, text
    assert "WARNING" not in text
    head = "label,rate_offered\n"
    assert parse(head + "proxy,5\n", "  WARNING: 7 requests never finished and")["unfinished"] == "7"
    print("ok")


def main():
    if LOADGEN:
        env = {"rehearsal": True, "proxy": os.environ["PROXY_URL"],
               "direct": os.environ["DIRECT_URL"],
               "metrics": os.environ.get("METRICS_URL")}
    else:
        env = discover()
    env |= {"started": datetime.now(timezone.utc).isoformat(timespec="seconds"),
            "connections": CONNECTIONS, "p99_limit_ms": LIMIT_MS}

    out = HERE / "results" / f"ec2-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    out.mkdir(parents=True)
    log = (out / "raw.txt").open("w")

    def shell(command):
        if LOADGEN:
            got = subprocess.run(command, shell=True, capture_output=True, text=True)
            if got.returncode:
                raise RuntimeError(got.stderr)
            result = got.stdout, got.stderr
        else:
            result = on_generator(env["generator"], command)
        log.write(f"$ {command}\n{result[0]}{result[1]}\n")
        log.flush()
        return result

    rows = []

    def load(phase, arm, rate, seconds):
        row = parse(*shell(shlex.join([
            LOADGEN or "/usr/local/bin/loadgen", "--url", env[arm], "--rate", str(rate),
            "--connections", str(CONNECTIONS), "--duration", str(seconds),
            "--warmup", "3", "--label", arm])))
        rows.append({"phase": phase, **row})
        # Rewritten after every run, so an interrupted session keeps what it has.
        with (out / "runs.csv").open("w", newline="") as f:
            writer = csv.DictWriter(f, rows[0].keys())
            writer.writeheader()
            writer.writerows(rows)
        print(f"  {phase} {arm:6} {rate:>6} req/s: achieved {row['achieved_rps']}, "
              f"p99 {row['p99_ms']} ms, failed {row['failed']}, "
              f"unfinished {row['unfinished']}", flush=True)
        return row

    rate = int(os.environ.get("RATE", "0"))
    if not rate:
        sweep = []
        for step in RATES:
            sweep.append(load("sweep", "proxy", step, SWEEP_SECONDS))
            if not sustained(sweep[-1]):
                break
        rate = choose_rate(sweep)
        if rate is None:
            sys.exit(f"the lowest rate was not sustained; see {out}")

    pairs = []
    for n in range(PAIRS):
        order = ("proxy", "direct") if n % 2 == 0 else ("direct", "proxy")
        pairs += [load("pair", arm, rate, PAIR_SECONDS) for arm in order]

    if env["metrics"]:
        shell(f"curl -sf {shlex.quote(env['metrics'])} | grep '^h2proxy_'")
    log.close()

    summary = f"{json.dumps(env, indent=2)}\n\n{summarise(rate, pairs)}\n"
    (out / "summary.txt").write_text(summary)
    print(f"\n{summary}\n{out}")
    if not LOADGEN:
        # Only a deployed run becomes the committed evidence.
        (HERE / "ec2.csv").write_text((out / "runs.csv").read_text())
        (HERE / "ec2.txt").write_text(summary)
        print("promoted to bench/ec2.csv and bench/ec2.txt")


if __name__ == "__main__":
    self_test() if "--self-test" in sys.argv else main()
