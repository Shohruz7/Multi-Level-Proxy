/**
 * Instance bootstrap scripts.
 *
 * These are kept out of the stack file because they carry the half of the
 * week-8 tuning pass that is not a proxy setting: the kernel and file-descriptor
 * limits a loaded HTTP/2 intermediary needs from the host. On a laptop those are
 * already generous (`ulimit -n` is 1048576 on the dev machine); on a fresh
 * Amazon Linux instance they are not, and an accept loop that runs out of file
 * descriptors looks exactly like a proxy that got slow.
 */

/** Kernel tuning applied before anything starts listening. */
const SYSCTLS = `
# Accept queue: the default 4096 is smaller than the connection count the
# throughput profile opens in its first second, and an overflowed accept queue
# is a dropped SYN — measured at the client as latency the proxy never saw.
net.core.somaxconn = 65535
net.ipv4.tcp_max_syn_backlog = 65535

# Ephemeral ports: the proxy is a *client* to the backends, and every pooled
# upstream connection takes one. The default range is ~28k.
net.ipv4.ip_local_port_range = 1024 65535
net.ipv4.tcp_tw_reuse = 1

# Socket buffers: one connection window is 1 MiB (docs/adr/0014), and the kernel
# should not be the thing that caps a window we deliberately raised.
net.core.rmem_max = 16777216
net.core.wmem_max = 16777216
net.ipv4.tcp_rmem = 4096 131072 16777216
net.ipv4.tcp_wmem = 4096 131072 16777216
`.trim();

/** Highest fd count a single process may hold. */
export const NOFILE = 1048576;

/** What every bootstrap needs from the stack. */
export interface HostOptions {
  registry: string;
  image: string;
  /** Where to report success or failure: the resource CloudFormation waits on. */
  signal: { stack: string; region: string; resource: string };
}

/**
 * Common prologue: the CloudFormation signal, kernel tuning, Docker, and an ECR
 * login.
 *
 * The signal is an EXIT trap set before anything can fail, so it carries the
 * script's real exit status: a broken boot rolls the deploy back in seconds
 * instead of when the timeout runs out.
 *
 * `docker login` is done with the instance role rather than a stored
 * credential, which is why the role carries `ecr:GetAuthorizationToken`.
 */
function prologue({ registry, image, signal }: HostOptions): string {
  return `#!/bin/bash
set -euxo pipefail

trap 'rc=$?; /opt/aws/bin/cfn-signal -e "$rc" --stack ${signal.stack} --resource ${signal.resource} --region ${signal.region}' EXIT
# On the AL2023 AMI already; named here so the trap does not rely on that.
dnf install -y aws-cfn-bootstrap

cat >/etc/sysctl.d/99-h2proxy.conf <<'SYSCTL'
${SYSCTLS}
SYSCTL
sysctl --system

dnf install -y docker awscli-2
systemctl enable --now docker

REGION=$(curl -sf -H "X-aws-ec2-metadata-token: $(curl -sf -X PUT http://169.254.169.254/latest/api/token -H 'X-aws-ec2-metadata-token-ttl-seconds: 60')" http://169.254.169.254/latest/meta-data/placement/region)
aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin ${registry}
docker pull ${image}
`;
}

/**
 * Hold the script, and so the success signal, until the service answers.
 *
 * `systemctl enable --now` returns once `docker run` has been started, which
 * says nothing about whether the container stayed up.
 */
function waitUntil(probe: string): string {
  return `
for attempt in $(seq 1 60); do
  if ${probe}; then exit 0; fi
  sleep 2
done
echo 'the service never answered' >&2
exit 1
`;
}

/**
 * A systemd unit that runs one container on the host network.
 *
 * `--network host` on purpose: a bridge network would put a NAT between the
 * NLB and the proxy and the proxy would see the bridge address as the client
 * IP, which is precisely the header `x-forwarded-for` exists to carry
 * (docs/adr/0021). It also removes a hop from a path this project measures.
 *
 * The stop timeouts are ordered deliberately, and the order is the one the
 * daemon's own comment asks for: the drain deadline must stay under whatever
 * the runtime waits before SIGKILL, so
 * `H2PROXYD_DRAIN_DEADLINE < docker stop -t < TimeoutStopSec`. Get it backwards
 * and every deploy kills in-flight streams that the graceful drain (ADR 0018)
 * was written to finish.
 */
function unit(
  name: string,
  image: string,
  env: Record<string, string>,
  extraPre = '',
): string {
  const envFlags = Object.entries(env)
    .map(([k, v]) => `      -e ${k}=${v} \\`)
    .join('\n');
  return `
${extraPre}
cat >/etc/systemd/system/${name}.service <<UNIT
[Unit]
Description=${name}
After=docker.service
Requires=docker.service

[Service]
Restart=always
RestartSec=2
LimitNOFILE=${NOFILE}
TimeoutStopSec=60
ExecStartPre=-/usr/bin/docker rm -f ${name}
ExecStart=/usr/bin/docker run --rm --name ${name} \\
      --network host \\
      --ulimit nofile=${NOFILE}:${NOFILE} \\
${envFlags}
      ${image}
ExecStop=/usr/bin/docker stop -t 45 ${name}

[Install]
WantedBy=multi-user.target
UNIT

systemctl daemon-reload
systemctl enable --now ${name}
`;
}

/**
 * Proxy bootstrap.
 *
 * The interesting line is the one that resolves `backendDns`. `h2proxyd` parses
 * `H2PROXYD_UPSTREAMS` as `SocketAddr` — literal addresses only, never names —
 * and that is a deliberate decision recorded in its own doc comment: resolving
 * names at startup would hide a backend that moved behind a cache with no TTL
 * anyone chose. So the *deployment* does the resolution, once, visibly, at boot.
 *
 * That is only safe because the target is a Network Load Balancer: an NLB holds
 * one stable address per subnet for its lifetime. The same line in front of an
 * ALB would be a bug, because ALB addresses change underneath you.
 */
export function proxyUserData(
  opts: HostOptions & { backendDns: string; guardEnv: Record<string, string> },
): string {
  const resolve = `
UPSTREAMS=$(getent ahostsv4 ${opts.backendDns} | awk '{print $1}' | sort -u | sed 's/$/:8080/' | paste -sd, -)
test -n "$UPSTREAMS"
`;
  return (
    prologue(opts) +
    unit(
      'h2proxyd',
      opts.image,
      {
        H2PROXYD_LISTEN: '0.0.0.0:8443',
        H2PROXYD_METRICS: '0.0.0.0:9090',
        // No backslash. The unit file is written by an *unquoted* heredoc, where
        // `\$` suppresses expansion — so escaping this wrote the literal string
        // `$UPSTREAMS` into ExecStart. systemd does not run ExecStart through a
        // shell; it expands `$VAR` from the unit's own Environment=, this unit
        // sets none, and an unset unbraced variable expands to *zero words*.
        // The result was `docker run ... -e -e H2PROXYD_DRAIN_GRACE=5 ...`,
        // which fails, restarts forever, and never answers /metrics. Expanding
        // here instead bakes the resolved addresses into the unit, which is
        // what the comment above this function describes.
        H2PROXYD_UPSTREAMS: '$UPSTREAMS',
        // Under the NLB's 45-second docker stop; see `unit` above.
        H2PROXYD_DRAIN_GRACE: '5',
        H2PROXYD_DRAIN_DEADLINE: '30',
        ...opts.guardEnv,
      },
      resolve,
    ) +
    waitUntil('curl -sf -o /dev/null http://127.0.0.1:9090/metrics')
  );
}

/** Backend bootstrap: the same hyper h2c server the local dev loop uses. */
export function backendUserData(
  opts: HostOptions & { bodySize: number },
): string {
  return (
    prologue(opts) +
    unit('backend', opts.image, {
      BACKEND_LISTEN: '0.0.0.0:8080',
      BACKEND_BODY_SIZE: String(opts.bodySize),
    }) +
    waitUntil('(exec 3<>/dev/tcp/127.0.0.1/8080) 2>/dev/null')
  );
}

/**
 * Load-generator bootstrap: `loadgen` **and** h2load.
 *
 * Both, because they answer different questions and only one of them can answer
 * the interesting one. h2load is closed-loop — it issues the next request when
 * the last completes — so it cannot offer a fixed rate and cannot suffer a
 * queue: a stall is measured once instead of in everything that piled up behind
 * it. That is coordinated omission, and it makes h2load structurally unable to
 * report a tail (bench/README.md). It stays because it is the right tool for
 * peak throughput and it is what the week-7 baselines used.
 *
 * `loadgen` is the open-loop one and is where any p99 must come from. Shipping
 * it as a container keeps the binary tied to a commit; the alternative is a
 * Rust toolchain on the box and a build nobody can trace.
 *
 * No service is installed: the generator is driven by hand over SSM Session
 * Manager, because a load test that starts itself at boot produces a number
 * nobody was watching. The image is pulled at boot so the run does not begin
 * with a download, and `loadgen` is put on PATH as a wrapper so that the
 * recipes in bench/README.md read the same here as they do on a laptop.
 */
export function loadGenUserData(opts: HostOptions): string {
  return (
    prologue(opts) +
    `
# h2load ships in the nghttp2 package on Amazon Linux 2023.
dnf install -y nghttp2

cat >/etc/security/limits.d/99-loadgen.conf <<'LIMITS'
* soft nofile ${NOFILE}
* hard nofile ${NOFILE}
LIMITS

# --network host: the generator has to see the NLB address directly, and a
# bridge network would put a NAT hop inside the thing doing the measuring.
cat >/usr/local/bin/loadgen <<'WRAP'
#!/bin/bash
exec /usr/bin/docker run --rm --network host \\
  --ulimit nofile=${NOFILE}:${NOFILE} ${opts.image} "$@"
WRAP
chmod +x /usr/local/bin/loadgen
`
  );
}
