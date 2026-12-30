# infra — the AWS stack, as code

A CDK app describing the deployment from design-doc §9.1: an internet-facing
**NLB passing TCP through** to an ASG of **Graviton** proxies, an internal NLB in
front of the h2c backends, and a same-AZ load generator.

**It has been measured twice**, on 2026-12-26 and 2026-12-29, both in bench mode, for
the two EC2 sections of
[RESULTS.md](../Documentation/RESULTS.md#ec2-one-graviton-proxy), and destroyed
straight after each. The two-zone layout has never run. What is checked, on every push,
is that the app synthesizes and that the resulting template still says what it
must — see [docs/adr/0022](../docs/adr/0022-infrastructure-as-code.md) for why
that trade was made and what it costs.

```sh
just synth          # from the repo root: assertions + cdk synth, no account needed
cd infra && npm test    # the template assertions alone
```

## Why it synthesizes without credentials

The stack is **environment-agnostic** and does **no context lookups**. That is
not incidental — it is the property that makes it checkable here at all. One
`Vpc.fromLookup` or `MachineImage.lookup` reads the real account during
synthesis, and from then on the stack can only be validated by someone holding
credentials, which in practice means it stops being validated. A test asserts the
cloud assembly requires no context, so adding a lookup fails CI rather than
quietly removing the safety net.

## What the tests assert, and why each one

They are not coverage. Each catches a specific way this stack could deploy
perfectly and be wrong:

| Assertion | The failure it catches |
|---|---|
| Every listener is `Protocol: TCP` | Someone "adds TLS at the load balancer". Traffic still flows; the proxy stops seeing raw h2 frames, and AWS's HTTP/2 implementation replaces the one this project exists to build (ADR 0005). |
| Health check is HTTP `/metrics` on 9090 | Reverting to a TCP check, which cannot tell a serving proxy from one wedged after `accept`. |
| `preserve_client_ip.enabled` | `x-forwarded-for` recording an NLB node forever (ADR 0021) — invisible to every test inside the proxy. |
| Cross-zone disabled at the edge | An inter-AZ RTT landing in the latency histogram as if the proxy had spent it (§10.3). |
| All instance types are `c7g.*` | An x86 type against an `aarch64-musl` binary (ADR 0006) — fails only after a full deploy. |
| Generator is larger than the proxy | A saturated load generator reporting its own queueing delay as server latency (§10.1). |
| `LimitNOFILE` and the sysctls are present | The default fd limit. `h2proxyd`'s accept loop deliberately survives a transient accept failure, so nothing crashes to tell you — it just gets slow. |
| `drain deadline < docker stop < TimeoutStopSec` | Backwards, every deploy SIGKILLs the in-flight streams the graceful drain (ADR 0018) exists to finish. Shows up as a handful of 5xx per rollout. |
| `getent` resolves the upstreams | `H2PROXYD_UPSTREAMS` takes `SocketAddr`s, never names. A DNS name deploys cleanly and then fails to start. |
| Every host sends `cfn-signal` for its own resource | A stack that waits for a signal nobody sends, and rolls back every deploy after ten minutes. |
| Instances depend on the VPC's routes | A host that boots before it can reach the package mirrors, and fails. |
| `ImageTag` has no default; registries are a separate stack | Numbers nobody can trace to a commit; instances booting against empty registries. |
| `bench=1` is one zone and one proxy | An inter-AZ hop in the tail, or a figure that belongs to two proxies. |
| No security group opens 22 or `0.0.0.0/0` | An SSH port nobody needs (access is over SSM), or a world-readable `/metrics` publishing every request rate and backend verdict in the project. |

## Deploying, and taking it down again

Followed end to end once, on 2026-12-26: about seven minutes to deploy and 44
to measure, more than half of it idle between runs. The driver runs on your
laptop, so keep it awake (`caffeinate -i ../bench/ec2.py` on a Mac): a pause does
not affect a run in progress, but the stack bills through it ([ADR 0022](../docs/adr/0022-infrastructure-as-code.md)).

**Images before instances.** The registries are their own stack, so they can be
filled before anything boots. Every host reports its boot to CloudFormation, so
a missing image fails the deploy within minutes instead of leaving instances
that never start.

`-c bench=1` deploys the measurement layout: one zone, one proxy, two backends
and the generator, 16 vCPUs in all. Leave it off for the two-zone layout (20
vCPUs). Add `-c zone=1` to put the measurement layout in the region's second zone. Pass
the same flags to every `cdk` command in a session.

```sh
# 0. Credentials, once. Never paste keys into a chat, including with an agent.
aws login                  # or aws configure sso
cd infra && npm ci && npm run build

REGION=$(aws configure get region)
ACCOUNT=$(aws sts get-caller-identity --query Account --output text)
REGISTRY="$ACCOUNT.dkr.ecr.$REGION.amazonaws.com"
# Commit first: the tag is what ties a number to the code behind it.
TAG=$(git rev-parse --short=12 HEAD)

# Before paying for anything. The plan must be PAID: a free plan refuses every
# type this stack uses, and only at launch, because `run-instances --dry-run`
# passes. An explicit deny from a service control policy on the calls after it
# means the organization blocks this region; try another.
aws freetier get-account-plan-state --region us-east-1 --query accountPlanType

# The vCPU quota (bench mode needs 16), and that the first zone (the one bench
# mode uses) offers every type.
aws service-quotas get-service-quota --service-code ec2 \
  --quota-code L-1216C47A --query Quota.Value
aws ec2 describe-instance-type-offerings --location-type availability-zone \
  --filters 'Name=instance-type,Values=c7g.large,c7g.xlarge,c7g.2xlarge' \
  --query 'InstanceTypeOfferings[].[Location,InstanceType]' --output text | sort

# 1. Bootstrap the account/region for CDK.
npx cdk bootstrap "aws://$ACCOUNT/$REGION"

# 2. The registries.
npx cdk deploy H2ProxyRegistryStack -c bench=1

# 3. Build and push all three images. One Dockerfile builds all three: the
#    deploy must not mix libc or toolchain.
aws ecr get-login-password --region "$REGION" \
  | docker login --username AWS --password-stdin "$REGISTRY"
for pair in h2proxyd:Proxy backend:Backend loadgen:LoadGen; do
  uri=$(aws cloudformation describe-stacks --stack-name H2ProxyRegistryStack \
    --query "Stacks[0].Outputs[?OutputKey=='${pair#*:}RepositoryUri'].OutputValue" \
    --output text)
  docker build --platform linux/arm64 --build-arg PACKAGE="${pair%%:*}" \
    -t "$uri:$TAG" .. && docker push "$uri:$TAG"
done

PROXY=$(aws cloudformation describe-stacks --stack-name H2ProxyRegistryStack \
  --query "Stacks[0].Outputs[?OutputKey=='ProxyRepositoryUri'].OutputValue" --output text)

# 4. Everything else.
npx cdk deploy H2ProxyStack -c bench=1 --parameters H2ProxyStack:ImageTag="$TAG"

# 5. The measurements, over SSM. Run them as the tester role: see below for why.
#    ec2.py writes bench/ec2.csv and bench/ec2.txt; compare.py, which needs the
#    h2proxy images named, writes bench/compare.csv and bench/compare.txt.
export AWS_PROFILE=h2proxy-tester
../bench/ec2.py
IMAGES="h2proxy=$PROXY:$TAG" ../bench/compare.py
unset AWS_PROFILE

#    For anything by hand (needs the Session Manager plugin):
aws ssm start-session --target "$(aws cloudformation describe-stacks \
  --stack-name H2ProxyStack --query \
  "Stacks[0].Outputs[?OutputKey=='LoadGenInstanceId'].OutputValue" --output text)"

# 6. **Tear it down.** See the cost note below for why this is a numbered step.
npx cdk destroy H2ProxyStack H2ProxyRegistryStack -c bench=1
```

### The tester role

The bench scripts run as `h2proxy-tester`, a role with its own stack because it is
free and stays deployed while the others come and go. AWS refuses SSM commands
sent with `aws login` credentials: `send-command` succeeds, then every invocation
ends `Failed`, `AccessDenied`, response code -1 and no output. The same command
from a role assumed with those credentials runs
([ADR 0022](../docs/adr/0022-infrastructure-as-code.md)).

It can send shell commands to instances tagged `project=h2proxy`, read their
output, and look up the stack and its hosts. It cannot deploy or destroy anything:
use your own login for that. Name the two other stacks when tearing down, because
`cdk destroy --all` takes this one too.

```sh
# Once per account:
npx cdk deploy H2ProxyTesterStack --exclusively

# Once per laptop, in ~/.aws/config. No keys: it borrows your `aws login` session.
[profile h2proxy-tester]
role_arn = arn:aws:iam::<account>:role/h2proxy-tester
source_profile = default
region = us-east-2
```

### Running the measurement

On the generator, `loadgen` is on `PATH` as a wrapper around its container, so
the recipes in [../bench/README.md](../bench/README.md) read the same here as on
a laptop. Four things are specific to this rig:

* **Pin the AZ-local NLB address.** Cross-zone is off at the edge on purpose
  (§10.3), so resolving the DNS name round-robins across AZs and silently mixes
  an inter-AZ hop into the tail. Resolve it and pick the address in the
  generator's own AZ.
* **Quote the p99 from `loadgen`, never from h2load.** h2load is closed-loop and
  cannot measure a tail ([../bench/README.md](../bench/README.md)); it is on the
  box for peak-throughput runs, which is what it is good at.

* **Measure the backends without the proxy too:** `loadgen --url
  http://<BackendDns>:8080/` takes the same internal NLB the proxy uses. That
  path has no TLS, so the difference between the two is the proxy *and* TLS
  termination, and has to be quoted that way.
* **Bench mode cannot show failover.** The proxy sees one upstream, the NLB's
  only address. For a backend-kill run, set `H2PROXYD_UPSTREAMS` to the two
  backend instances instead.

Then **re-calibrate the abuse-guard thresholds**. The proxy ships with
`H2PROXYD_GUARD_OBSERVE_ONLY=1` because the committed thresholds were measured
on loopback laptop traffic; enforcing those against traffic nobody has looked at
yet is a mitigation behaving like an outage. Run `just calibrate`'s equivalent
here, read the headroom, then turn enforcement on.

### What it costs, and what keeps costing

Rough us-east-1 on-demand; check current pricing before relying on it.

| | Idle | Under load |
|---|---:|---:|
| 2× c7g.xlarge (proxies), 2× c7g.large (backends), 1× c7g.2xlarge (generator) | ~$0.72/h | ~$0.72/h |
| 2× NLB (edge + internal), hourly | ~$0.09/h | ~$0.09/h |
| NAT gateway, hourly | ~$0.045/h | ~$0.045/h |
| **NLB LCU**, at ~50k req/s × 1 KiB across *both* balancers | — | **~$3.7/h** |

The surprise is the last row: under real load the balancers cost several times
the instances, and traffic crosses two of them. An afternoon of genuine
saturation is plausibly $20–30, almost none of it the compute.

**What keeps billing if you walk away:** the NAT gateway (~$32/month at zero
traffic), two NLBs (~$32/month), five instances (~$590/month), their EBS
volumes, and any idle public IPv4 addresses. Note that scaling the ASGs to zero
by hand does **not** work — `minCapacity: 2` puts them back. `cdk destroy H2ProxyStack
H2ProxyRegistryStack` is the off switch, and the ECR repositories are `emptyOnDelete` so they go too.

A note on the NAT gateway, since it is the largest idle line item and the
obvious thing to remove: replacing it with VPC endpoints needs five interface
endpoints (ECR API, ECR Docker, S3 gateway, SSM, SSM Messages, EC2 Messages) at
about $0.01/h each, which is *more* per hour than the NAT it replaces and only
wins on per-GB egress. For a stack that exists for an afternoon and is then
destroyed, it is not worth the five extra resources and the extra bootstrap
failure mode. For one that stays up, it is. It is left as NAT deliberately.

## Layout

```
bin/h2proxy.ts        app entry — no `env`, deliberately
lib/h2proxy-stack.ts  the topology
lib/registry-stack.ts the image registries, deployed first
lib/tester-stack.ts   the role the bench scripts run as, deployed once and kept
lib/user-data.ts      host bootstrap: sysctls, fd limits, systemd units
test/stack.test.ts    the template assertions above
```

## If `tsc` hangs locally

On at least one dev machine `npm test` (and any `tsc` run over this project)
**hangs at 0% CPU**, with the main thread parked in
`node::Realm::ExecuteBootstrapper`. It is an environment fault, not a code one:
CI on node 22 compiles the same tree fine, and `tsc --version` and a one-file
compile both work. Reproduced under node v26 and v24, inside and outside the
sandbox, and with `NODE_OPTIONS` cleared. Root cause unknown.

`just synth` handles it: it gives the local compile a bounded amount of time and
falls back to `just synth-docker`, which runs the same checks inside `node:22`.
The source is piped in over **stdin** rather than bind-mounted, because mounting
this directory into a container fails separately with `Unknown system error -35`
(EAGAIN) while reading typescript's 5.9 MB `_tsc.js`.

```sh
just synth          # local, falling back to the container if it stalls
just synth-docker   # skip straight to the container
```
