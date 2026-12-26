//! h2proxyd — the HTTP/2 multiplexing reverse-proxy daemon.
//!
//! The binary owns everything the protocol engine (`h2proxy-core`) must not:
//! sockets, TLS (rustls, ALPN `h2`), configuration, signals, and logging.
//! Errors here are `anyhow` — "log and exit", never "pick a frame to send"
//! (ADR 0008).
//!
//! Current milestone (week 6): terminate TLS 1.3, negotiate ALPN to `h2`, and
//! hand the byte stream to the protocol engine
//! ([`h2proxy_core::conn::Connection`]), which multiplexes streams and answers
//! them from a [`Proxy`] — forwarding each one to a pooled h2c connection to a
//! backend. With no backends configured it falls back to the built-in [`Echo`]
//! responder, which is what keeps the week-5 server (and its `h2load` targets
//! and h2spec run) available without a rebuild.

mod tls;

use std::net::SocketAddr;

use std::sync::Arc;
use std::time::Duration;

use anyhow::Context;
use h2proxy_core::conn::{Connection, DrainPolicy, PoolGrowth, Tuning};
use h2proxy_core::guard::Limits;
use h2proxy_core::health;
use h2proxy_core::lb::Backend;
use h2proxy_core::proxy::{Proxy, Shared};
use h2proxy_core::service::Echo;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::broadcast;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_rustls::TlsAcceptor;
use tracing::{info, warn};

/// The allocator, when built with `--features jemalloc` (ADR 0010).
///
/// The deploy target is a static musl binary, and musl's allocator contends
/// badly across threads — which is this workload exactly: a work-stealing
/// runtime allocating per-frame buffers, per-stream state and channel messages
/// on every core at once. Left off by default so ordinary builds and the test
/// suite need no C toolchain; the number it is worth is in `bench/allocator.csv`
/// rather than in this comment, because the ADR asked for a measurement and not
/// an assumption.
#[cfg(feature = "jemalloc")]
#[global_allocator]
static ALLOCATOR: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Which allocator this binary was built with, for the startup log and for the
/// benchmark harness to record next to its numbers. An A/B whose arms cannot be
/// told apart afterwards is not a measurement.
const ALLOCATOR_NAME: &str = if cfg!(feature = "jemalloc") {
    "jemalloc"
} else {
    "system"
};

/// Everything a connection needs that is the same for every connection.
///
/// One struct rather than three parameters because they arrived one per week —
/// drain in week 7, guard limits in week 7, flow-control tuning in week 8 — and
/// the next one would have been the fourth appended to an argument list nobody
/// reads. `Copy`, so a connection task takes it by value with no allocation.
#[derive(Clone, Copy)]
struct ConnConfig {
    drain: DrainPolicy,
    limits: Limits,
    tuning: Tuning,
}

/// Listen address; override with the `H2PROXYD_LISTEN` environment variable.
const DEFAULT_LISTEN: &str = "127.0.0.1:8443";

/// Prometheus scrape address; override with `H2PROXYD_METRICS`.
/// How often admission recomputes. See `spawn_admission_loop`.
const ADMISSION_PERIOD: Duration = Duration::from_millis(200);

const DEFAULT_METRICS: &str = "127.0.0.1:9090";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    init_tracing();
    init_metrics();

    let listen: SocketAddr = std::env::var("H2PROXYD_LISTEN")
        .unwrap_or_else(|_| DEFAULT_LISTEN.to_string())
        .parse()
        .context("parsing H2PROXYD_LISTEN as a socket address")?;

    // Published as a labelled series rather than only logged, so `bench/*.sh`
    // can read the build it is measuring straight off `/metrics` instead of
    // trusting that the right binary was started.
    metrics::gauge!("h2proxy_build_info", "allocator" => ALLOCATOR_NAME).set(1.0);
    info!(allocator = ALLOCATOR_NAME, "global allocator");

    let acceptor = TlsAcceptor::from(tls::server_config()?);

    // With backends configured the daemon is a proxy; without them it is the
    // week-5 server. Keeping both is what lets `h2spec` and the `h2load`
    // baselines run against the engine alone, with no backend in the numbers.
    let backends = upstreams()?;
    let tuning = tuning();
    let proxy = if backends.is_empty() {
        info!("no H2PROXYD_UPSTREAMS configured; answering from the built-in responder");
        None
    } else {
        info!(
            upstreams = ?backends.iter().map(|b| b.addr).collect::<Vec<_>>(),
            "proxying to backends over h2c",
        );
        Some(Shared::with_tuning(
            backends,
            max_conns_per_backend(),
            health_policy(),
            tuning,
        ))
    };
    if let Some(shared) = &proxy {
        spawn_stats_sampler(shared);
        spawn_admission_loop(shared);
    }
    let config = ConnConfig {
        drain: drain_policy(),
        limits: guard_limits(),
        tuning,
    };
    let (drain, limits) = (config.drain, config.limits);
    if limits.observe_only {
        info!("abuse guard in OBSERVE-ONLY mode: peaks recorded, nothing enforced");
    }
    info!(
        grace_s = drain.grace.as_secs_f64(),
        deadline_s = drain.deadline.as_secs_f64(),
        "drain policy",
    );

    let listener = TcpListener::bind(listen)
        .await
        .with_context(|| format!("binding TCP listener on {listen}"))?;
    info!(%listen, "h2proxyd listening; offering ALPN \"h2\" over TLS 1.3");

    // A closed broadcast channel is the shutdown signal: every connection task
    // holds a receiver, so dropping the sole sender wakes them all. This is the
    // seam the graceful GOAWAY drain (design doc §5.3) attaches to in week 7.
    let (shutdown_tx, _) = broadcast::channel::<()>(1);
    let mut conns = JoinSet::new();

    loop {
        tokio::select! {
            biased;
            _ = shutdown_signal() => {
                info!("shutdown signal received; no longer accepting connections");
                break;
            }
            accepted = listener.accept() => {
                let (stream, peer) = match accepted {
                    Ok(pair) => pair,
                    // A transient accept error (e.g. fd exhaustion) must not
                    // take down the whole listener.
                    Err(e) => {
                        warn!(error = %e, "accept failed; continuing");
                        continue;
                    }
                };

                // Nagle would hold a small frame until the client acknowledged the
                // one before it; the upstream leg already opts out (pool.rs).
                let _ = stream.set_nodelay(true);

                let acceptor = acceptor.clone();
                let shutdown = shutdown_tx.subscribe();
                let proxy = proxy.clone();
                conns.spawn(handle_connection(
                    acceptor, stream, peer, shutdown, proxy, config,
                ));
            }
        }
    }

    // Tell in-flight tasks to stop, then wait for the drain to finish. Each
    // connection sends its advisory GOAWAY, keeps serving for the grace, commits
    // a final GOAWAY, and closes when its last stream ends (§6.8).
    let started = std::time::Instant::now();
    drop(shutdown_tx);
    while conns.join_next().await.is_some() {}
    info!(seconds = started.elapsed().as_secs_f64(), "clients drained");

    // Now the upstream half. The pool owns the sender for every upstream
    // connection's inbox, so those tasks cannot notice they are finished while
    // anything still holds `Shared` — dropping it here is what closes their
    // inboxes and lets them wind down. The sampler holds only a `Weak`, so it is
    // never the thing keeping them alive.
    let upstreams = proxy.as_ref().map(|shared| Arc::clone(&shared.stats));
    drop(proxy);
    if let Some(stats) = upstreams {
        let deadline = std::time::Instant::now() + UPSTREAM_DRAIN_DEADLINE;
        while stats.upstream_connections() > 0 && std::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let left = stats.upstream_connections();
        if left > 0 {
            warn!(
                connections = left,
                "upstream connections still open at exit"
            );
        }
    }
    info!(
        seconds = started.elapsed().as_secs_f64(),
        "all connections drained; exiting",
    );
    Ok(())
}

/// Terminate TLS for one accepted connection, confirm ALPN negotiated `h2`, and
/// hand the byte stream to the protocol engine ([`Connection`]), which owns it
/// until the peer closes or the drain signal fires.
async fn handle_connection(
    acceptor: TlsAcceptor,
    stream: TcpStream,
    peer: SocketAddr,
    mut shutdown: broadcast::Receiver<()>,
    proxy: Option<Arc<Shared>>,
    config: ConnConfig,
) {
    // Race the handshake against shutdown so a stalled TLS negotiation can't
    // hold the drain open.
    let tls_stream = tokio::select! {
        biased;
        _ = shutdown.recv() => return,
        accepted = acceptor.accept(stream) => match accepted {
            Ok(s) => s,
            Err(e) => {
                warn!(%peer, error = %e, "TLS handshake failed");
                return;
            }
        }
    };

    // Copy the negotiated ALPN out so the borrow of `tls_stream` ends before it
    // moves into the engine.
    let alpn = tls_stream.get_ref().1.alpn_protocol().map(<[u8]>::to_vec);
    match alpn.as_deref() {
        Some(tls::ALPN_H2) => {
            info!(%peer, alpn = "h2", "TLS 1.3 handshake complete; ALPN negotiated h2");
        }
        Some(other) => {
            warn!(
                %peer,
                alpn = %String::from_utf8_lossy(other),
                "handshake complete but peer did not select h2",
            );
            return;
        }
        None => {
            warn!(%peer, "handshake complete but no ALPN protocol was negotiated");
            return;
        }
    }

    // Hand off to the protocol engine: preface + SETTINGS, then the frame loop,
    // the stream table, and the outbound scheduler. What answers the requests is
    // the one thing that changes between the two modes — the engine cannot tell
    // the difference, which is the whole point of the `Service` seam.
    let settings = config.tuning.server_settings();
    let summary = match proxy {
        Some(shared) => {
            // Taken before `Proxy::new`, which counts this connection against
            // the budget the handle publishes.
            let admission = shared.admission();
            let service = Proxy::new(shared)
                .with_peer(peer.ip())
                .trusting_forwarded_headers(trust_forwarded());
            Connection::with_service(tls_stream, shutdown, settings, service)
                .with_drain_policy(config.drain)
                .with_limits(config.limits)
                .with_connection_window(config.tuning.connection_window)
                .with_admission(admission)
                .run()
                .await
        }
        None => {
            Connection::with_service(
                tls_stream,
                shutdown,
                settings,
                Echo::new(default_body_size()),
            )
            .with_drain_policy(config.drain)
            .with_limits(config.limits)
            .with_connection_window(config.tuning.connection_window)
            .run()
            .await
        }
    };

    // The engine reports; the binary instruments (so `h2proxy-core` stays free
    // of the metrics dependency).
    if summary.handshake_completed {
        metrics::counter!("h2proxy_handshakes_total").increment(1);
    }
    metrics::counter!("h2proxy_frames_received_total").increment(summary.frames_received);
    metrics::counter!("h2proxy_header_blocks_decoded_total")
        .increment(summary.header_blocks_decoded);
    metrics::counter!("h2proxy_streams_opened_total").increment(summary.streams_opened);
    metrics::counter!("h2proxy_requests_total").increment(summary.requests_dispatched);
    metrics::counter!("h2proxy_streams_reset_total").increment(summary.streams_reset);
    metrics::counter!("h2proxy_data_bytes_sent_total").increment(summary.data_bytes_sent);
    metrics::counter!("h2proxy_flow_control_stalls_total").increment(summary.flow_control_stalls);
    metrics::gauge!("h2proxy_stream_concurrency_max")
        .set(f64::from(summary.peak_concurrent_streams));
    // The calibration inputs (design doc §6). Published as high-water marks
    // across the process, because what matters for a threshold is the worst any
    // one connection reached, not an average that hides it.
    record_guard_peaks(&summary);
    if let Some(signal) = summary.guard_tripped {
        metrics::counter!(
            "h2proxy_connections_terminated_total",
            "reason" => signal.as_str(),
        )
        .increment(1);
    }
    info!(
        %peer,
        handshake = summary.handshake_completed,
        frames = summary.frames_received,
        header_blocks = summary.header_blocks_decoded,
        streams = summary.streams_opened,
        resets = summary.streams_reset,
        peak_streams = summary.peak_concurrent_streams,
        data_bytes = summary.data_bytes_sent,
        stalls = summary.flow_control_stalls,
        "connection closed",
    );
}

/// Publish the guard's per-connection peaks as process-wide high-water marks.
///
/// This is the input to threshold tuning. A threshold is only defensible next to
/// the peak legitimate traffic actually produced — `just calibrate` runs the
/// honest profiles in observe-only mode and reads the headroom off these gauges,
/// which is the difference between a tuned system and a plausible one.
fn record_guard_peaks(summary: &h2proxy_core::conn::ConnectionSummary) {
    use std::sync::atomic::{AtomicU64, Ordering};
    // One high-water mark per signal, as bits of an f64 so the update is a plain
    // CAS loop and the sampler needs no lock.
    static PEAKS: [AtomicU64; 3] = [AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0)];
    const NAMES: [&str; 3] = [
        "h2proxy_guard_peak_reset_rate",
        "h2proxy_guard_peak_unanswered_rate",
        "h2proxy_guard_peak_control_rate",
    ];
    let observed = [
        summary.guard_peaks.resets_per_sec,
        summary.guard_peaks.unanswered_per_sec,
        summary.guard_peaks.control_per_sec,
    ];
    for ((slot, name), value) in PEAKS.iter().zip(NAMES).zip(observed) {
        let _ = slot.fetch_update(Ordering::Relaxed, Ordering::Relaxed, |current| {
            (value > f64::from_bits(current)).then(|| value.to_bits())
        });
        metrics::gauge!(name).set(f64::from_bits(slot.load(Ordering::Relaxed)));
    }
    metrics::gauge!("h2proxy_guard_peak_consecutive_empty")
        .set(f64::from(summary.guard_peaks.max_consecutive_empty));
    metrics::gauge!("h2proxy_guard_peak_continuations")
        .set(f64::from(summary.guard_peaks.max_continuations));
}

/// The backends to proxy to, from `H2PROXYD_UPSTREAMS` — a comma-separated list
/// of `host:port`. Empty (or unset) keeps the built-in responder.
///
/// Static configuration on purpose: a dynamic control plane is a stated non-goal
/// (see the README), and resolving names at startup would hide a backend that
/// moved behind a cache with no TTL anyone chose.
fn upstreams() -> anyhow::Result<Vec<Backend>> {
    let raw = std::env::var("H2PROXYD_UPSTREAMS").unwrap_or_default();
    raw.split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .map(|entry| {
            entry
                .parse::<SocketAddr>()
                .map(Backend::new)
                .with_context(|| format!("parsing upstream {entry:?} as a socket address"))
        })
        .collect()
}

/// How many connections the pool may open to a single backend, via
/// `H2PROXYD_MAX_UPSTREAM_CONNS`.
///
/// A ceiling, not a target: the pool fills one connection before opening
/// another, so a backend advertising a generous `MAX_CONCURRENT_STREAMS` stays
/// at one however many clients arrive. That collapse is the number to watch in
/// `h2proxy_upstream_pool_connections`.
fn max_conns_per_backend() -> usize {
    std::env::var("H2PROXYD_MAX_UPSTREAM_CONNS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8)
}

/// Drive the admission control loop (ADR 0023).
///
/// Its own task at its own period, rather than a few lines inside the metrics
/// sampler. The two cadences answer to different things: metrics are read by
/// dashboards and harnesses that expect one-second resolution, while admission is
/// a feedback loop whose period *is* its reaction time.
///
/// Sharing the one-second tick is what made the first version a ratchet. Recovery
/// moved one step per sample, so the sample period set how long a transient cost —
/// and a three-second benchmark never got back to speed. 200 ms is five times the
/// resolution for one timer, and it is also what lets `MAX_PENDING` come back down,
/// since the queue only has to absorb one period of overshoot.
fn spawn_admission_loop(shared: &Arc<Shared>) {
    // `Weak` for the same reason the sampler uses one: a strong reference here
    // would keep every upstream inbox sender alive and stop the drain finishing.
    let shared = Arc::downgrade(shared);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(ADMISSION_PERIOD);
        loop {
            tick.tick().await;
            let Some(shared) = shared.upgrade() else {
                return;
            };
            shared.recompute_admission();
        }
    });
}

/// Publish the proxy's live counters once a second.
///
/// Sampled rather than reported at connection close, because upstream
/// connections are long-lived by design: a pool that is working correctly might
/// not close a connection for hours, and a gauge that only moves on teardown
/// would read zero through an entire load test.
fn spawn_stats_sampler(shared: &Arc<Shared>) {
    // A `Weak`, deliberately. A sampler holding a strong reference would keep
    // the pool — and therefore every upstream connection's inbox sender — alive
    // for the life of the process, so the upstream tasks could never observe
    // that their last client had gone and the drain would always hit its
    // deadline instead of finishing.
    let shared = Arc::downgrade(shared);
    tokio::spawn(async move {
        let mut tick = tokio::time::interval(Duration::from_secs(1));
        loop {
            tick.tick().await;
            let Some(shared) = shared.upgrade() else {
                return;
            };
            let stats = &shared.stats;

            metrics::gauge!("h2proxy_admission_streams_per_conn")
                .set(shared.admission_advertised() as f64);
            metrics::gauge!("h2proxy_admission_total").set(shared.admit_total() as f64);
            metrics::gauge!("h2proxy_client_connections").set(stats.client_conns() as f64);

            // Gauges: quantities that go up and down.
            metrics::gauge!("h2proxy_upstream_pool_connections")
                .set(stats.upstream_connections() as f64);
            metrics::gauge!("h2proxy_upstream_streams_active").set(stats.upstream_streams() as f64);
            metrics::gauge!("h2proxy_client_streams_active").set(stats.client_streams() as f64);
            // The peaks are maintained by the engine on every open, not derived
            // from the two gauges above. Publishing them on the same one-second
            // tick is fine precisely because they do not decay: a scrape that
            // misses a tick misses nothing.
            metrics::gauge!("h2proxy_upstream_streams_peak")
                .set(stats.peak_upstream_streams() as f64);
            metrics::gauge!("h2proxy_client_streams_peak").set(stats.peak_client_streams() as f64);
            metrics::gauge!("h2proxy_bridge_buffered_bytes").set(stats.buffered() as f64);
            metrics::gauge!("h2proxy_bridge_buffered_bytes_peak").set(stats.peak_buffered() as f64);
            metrics::gauge!("h2proxy_backends_healthy").set(
                shared
                    .health
                    .healthy_count(&shared.backends, Instant::now()) as f64,
            );

            // Per-connection state, reduced to the extremes.
            //
            // The extremes rather than the mean, because the questions these
            // answer are about the *worst* connection: one starved reader among
            // eight healthy ones is invisible in an average and is exactly the
            // failure being looked for. The pool's own `conn_snapshots` clears
            // the high-water marks as it reads them, so each sample describes
            // the last second rather than all of history.
            let snaps = shared.pool.conn_snapshots();
            if !snaps.is_empty() {
                let worst_read_ratio = snaps
                    .iter()
                    .filter_map(|s| s.read_ratio())
                    .fold(f64::INFINITY, f64::min);
                // `INFINITY` means no connection ran a pass this second - every
                // one of them was parked. That is an idle proxy, not a starved
                // one, and publishing 0.0 for it would be a false alarm.
                if worst_read_ratio.is_finite() {
                    metrics::gauge!("h2proxy_upstream_read_ratio_min").set(worst_read_ratio);
                }
                metrics::gauge!("h2proxy_upstream_conn_queue_peak")
                    .set(snaps.iter().map(|s| s.queued_peak).max().unwrap_or(0) as f64);
                metrics::gauge!("h2proxy_upstream_conn_out_peak_bytes")
                    .set(snaps.iter().map(|s| s.out_peak).max().unwrap_or(0) as f64);
                metrics::gauge!("h2proxy_upstream_conn_streams_max")
                    .set(snaps.iter().map(|s| s.live).max().unwrap_or(0) as f64);
            }

            // Counters: monotonic totals. `absolute` rather than `increment`
            // because the engine owns the running value — this republishes it
            // rather than trying to track deltas, which would drift on every
            // missed tick. These were `gauge!` before, which made a `_total`
            // series a gauge and quietly broke `rate()` for anyone scraping it.
            metrics::counter!("h2proxy_upstream_connects_total").absolute(stats.connects());
            metrics::counter!("h2proxy_upstream_connect_failures_total")
                .absolute(stats.connect_failures());
            metrics::counter!("h2proxy_upstream_requests_total").absolute(stats.requests());
            metrics::counter!("h2proxy_upstream_retries_total").absolute(stats.retries());
            metrics::counter!("h2proxy_upstream_shed_total").absolute(stats.shed_total());
            metrics::counter!("h2proxy_backend_ejections_total")
                .absolute(shared.health.ejections());
            metrics::counter!("h2proxy_upstream_probes_total").absolute(stats.probes());
            metrics::counter!("h2proxy_upstream_probe_failures_total")
                .absolute(stats.probe_failures());
            for class in 1..=5u16 {
                metrics::counter!("h2proxy_responses_total", "class" => format!("{class}xx"))
                    .absolute(stats.responses(class as usize));
            }

            // The RED histogram. `metrics` has no "publish precomputed buckets"
            // API, so the buckets are emitted as the counters Prometheus expects
            // a histogram to be made of — `_bucket{le=…}`, `_sum`, `_count`.
            // That keeps the `metrics` dependency in the binary, where it has
            // always been, instead of leaking it into the engine for the sake of
            // one histogram.
            let buckets = stats.latency_buckets();
            for (count, bound) in buckets.iter().zip(h2proxy_core::proxy::LATENCY_BUCKETS) {
                let le = if bound.is_infinite() {
                    "+Inf".to_string()
                } else {
                    bound.to_string()
                };
                metrics::counter!("h2proxy_request_duration_seconds_bucket", "le" => le)
                    .absolute(*count);
            }
            metrics::counter!("h2proxy_request_duration_seconds_count")
                .absolute(stats.latency_count());
            metrics::gauge!("h2proxy_request_duration_seconds_sum")
                .set(stats.latency_sum_seconds());
        }
    });
}

/// How the connections wind down on SIGTERM, from `H2PROXYD_DRAIN_GRACE` and
/// `H2PROXYD_DRAIN_DEADLINE` (both in seconds).
///
/// Configurable because the right deadline is a property of the *deployment*,
/// not of the proxy: it has to stay under whatever the container runtime will
/// wait before SIGKILL, and that number belongs to whoever wrote the manifest.
fn drain_policy() -> DrainPolicy {
    let seconds = |name: &str, fallback: Duration| {
        std::env::var(name)
            .ok()
            .and_then(|v| v.parse::<f64>().ok())
            .filter(|v| v.is_finite() && *v >= 0.0)
            .map_or(fallback, Duration::from_secs_f64)
    };
    let default = DrainPolicy::default();
    DrainPolicy {
        grace: seconds("H2PROXYD_DRAIN_GRACE", default.grace),
        deadline: seconds("H2PROXYD_DRAIN_DEADLINE", default.deadline),
    }
}

/// How long to wait for upstream connections to finish after the clients have
/// gone. Sized to sit inside the same container-stop budget as the client drain.
const UPSTREAM_DRAIN_DEADLINE: Duration = Duration::from_secs(15);

/// Read a numeric override, keeping the default when it is missing or unusable.
///
/// Deliberately lenient: a typo in an environment variable must not stop a proxy
/// from starting, because the failure mode of "refuses to boot on a bad env var"
/// is an outage during a deploy, while the failure mode of "logs and uses the
/// default" is a warning nobody acted on.
fn env_num<T: std::str::FromStr + PartialOrd + Copy>(name: &str, fallback: T) -> T {
    match std::env::var(name).ok().map(|v| v.parse::<T>()) {
        None => fallback,
        Some(Ok(value)) => value,
        Some(Err(_)) => {
            warn!(var = name, "unparseable value; using the default");
            fallback
        }
    }
}

fn env_secs(name: &str, fallback: Duration) -> Duration {
    let seconds = env_num(name, fallback.as_secs_f64());
    if seconds.is_finite() && seconds >= 0.0 {
        Duration::from_secs_f64(seconds)
    } else {
        fallback
    }
}

/// The abuse-guard thresholds (design doc §6). Every one is overridable, because
/// the right threshold is a property of the traffic and the traffic is not known
/// until it is measured — see `just calibrate`.
fn guard_limits() -> Limits {
    let d = Limits::default();
    Limits {
        reset_burst: env_num("H2PROXYD_RESET_BURST", d.reset_burst),
        reset_rate: env_num("H2PROXYD_RESET_RATE", d.reset_rate),
        unanswered_burst: env_num("H2PROXYD_UNANSWERED_BURST", d.unanswered_burst),
        unanswered_rate: env_num("H2PROXYD_UNANSWERED_RATE", d.unanswered_rate),
        control_burst: env_num("H2PROXYD_CONTROL_BURST", d.control_burst),
        control_rate: env_num("H2PROXYD_CONTROL_RATE", d.control_rate),
        max_consecutive_empty: env_num("H2PROXYD_MAX_EMPTY_FRAMES", d.max_consecutive_empty),
        max_continuations: env_num("H2PROXYD_MAX_CONTINUATIONS", d.max_continuations),
        // The calibration run sets this; so does a cautious first rollout.
        observe_only: std::env::var("H2PROXYD_GUARD_OBSERVE_ONLY").is_ok_and(|v| v != "0"),
    }
}

/// The flow-control sizes, from `H2PROXYD_CONN_WINDOW`,
/// `H2PROXYD_STREAM_WINDOW` (both in octets) and
/// `H2PROXYD_MAX_CONCURRENT_STREAMS`.
///
/// These were compile-time constants until week 8, which was honest while there
/// was nothing to measure them against and stopped being honest the moment there
/// was. `bench/tune.sh` sweeps them; a constant cannot be swept without a
/// rebuild per point, and a rebuild per point is how a sweep quietly becomes
/// three data points and an opinion.
///
/// The connection window is clamped to at least the protocol default, because
/// the handshake's stream-0 WINDOW_UPDATE is `window - 65535` and a smaller
/// value would compute a negative increment — a nonsensical frame, from a
/// typo, at handshake time.
fn tuning() -> Tuning {
    let d = Tuning::default();
    let connection_window = env_num("H2PROXYD_CONN_WINDOW", d.connection_window)
        .clamp(h2proxy_core::flow::DEFAULT_INITIAL_WINDOW_SIZE, i32::MAX);
    let tuning = Tuning {
        connection_window,
        stream_window: env_num("H2PROXYD_STREAM_WINDOW", d.stream_window).clamp(1, i32::MAX),
        max_concurrent_streams: env_num(
            "H2PROXYD_MAX_CONCURRENT_STREAMS",
            d.max_concurrent_streams,
        )
        .max(1),
        max_pending: env_num("H2PROXYD_MAX_PENDING", d.max_pending as i64).max(0) as usize,
        growth: pool_growth(d.growth),
    };
    if tuning != d {
        info!(
            connection_window = tuning.connection_window,
            stream_window = tuning.stream_window,
            max_concurrent_streams = tuning.max_concurrent_streams,
            max_pending = tuning.max_pending,
            growth = ?tuning.growth,
            "flow control tuned away from the defaults",
        );
    }
    tuning
}

/// `H2PROXYD_POOL_GROWTH=queue|eager` — when the pool opens another upstream
/// connection. See [`PoolGrowth`]; `bench/confirm.sh` drives both arms.
///
/// An unrecognised value warns and keeps the default rather than refusing to
/// start. A benchmark knob that can prevent the daemon from booting is a knob
/// that will one day prevent it from booting in production, and the failure
/// mode of guessing wrong here is a slower proxy rather than an unsafe one.
fn pool_growth(fallback: PoolGrowth) -> PoolGrowth {
    match std::env::var("H2PROXYD_POOL_GROWTH") {
        Err(_) => fallback,
        Ok(raw) => match raw.trim().to_ascii_lowercase().as_str() {
            "queue" => PoolGrowth::Queue,
            "eager" => PoolGrowth::Eager,
            other => {
                warn!(
                    value = other,
                    "H2PROXYD_POOL_GROWTH must be 'queue' or 'eager'; keeping the default"
                );
                fallback
            }
        },
    }
}

/// Health-checking and ejection policy (design doc §5.2).
fn health_policy() -> health::Policy {
    let d = health::Policy::default();
    health::Policy {
        eject_after: env_num("H2PROXYD_EJECT_AFTER", d.eject_after),
        base_backoff: env_secs("H2PROXYD_EJECT_BACKOFF", d.base_backoff),
        max_backoff: env_secs("H2PROXYD_EJECT_MAX_BACKOFF", d.max_backoff),
        ping_idle: env_secs("H2PROXYD_PING_IDLE", d.ping_idle),
        ping_timeout: env_secs("H2PROXYD_PING_TIMEOUT", d.ping_timeout),
        idle_timeout: env_secs("H2PROXYD_UPSTREAM_IDLE", d.idle_timeout),
    }
}

/// Whether to append to a client-supplied `x-forwarded-for` rather than replace
/// it. Off unless something trustworthy runs in front — see
/// [`Proxy::trusting_forwarded_headers`].
fn trust_forwarded() -> bool {
    std::env::var("H2PROXYD_TRUST_FORWARDED").is_ok_and(|v| v != "0")
}

/// Body size the built-in responder returns for a request that does not ask for
/// a specific one, via `H2PROXYD_BODY_SIZE`. Mirrors the `backend` crate's
/// `BACKEND_BODY_SIZE`, so a benchmark profile can size both ends the same way
/// without a rebuild.
fn default_body_size() -> usize {
    std::env::var("H2PROXYD_BODY_SIZE")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(1024)
}

/// Resolve when the process is asked to stop: SIGTERM (container stop) or
/// SIGINT (Ctrl-C) on Unix, Ctrl-C elsewhere.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm =
            signal(SignalKind::terminate()).expect("failed to install SIGTERM handler");
        let mut sigint = signal(SignalKind::interrupt()).expect("failed to install SIGINT handler");
        tokio::select! {
            _ = sigterm.recv() => {}
            _ = sigint.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Install the Prometheus `/metrics` exporter and seed the RED/gauge series so
/// they exist before there is any traffic (design doc §7). The real values are
/// wired as the engine lands (weeks 5–7); these are the stub hooks. A bind
/// failure (e.g. the port is taken) is logged and skipped rather than fatal —
/// the proxy must still serve without metrics.
fn init_metrics() {
    use std::net::SocketAddr;

    use metrics_exporter_prometheus::PrometheusBuilder;

    let addr: SocketAddr = match std::env::var("H2PROXYD_METRICS")
        .unwrap_or_else(|_| DEFAULT_METRICS.to_string())
        .parse()
    {
        Ok(addr) => addr,
        Err(e) => {
            warn!(error = %e, "invalid H2PROXYD_METRICS; skipping metrics exporter");
            return;
        }
    };

    if let Err(e) = PrometheusBuilder::new().with_http_listener(addr).install() {
        warn!(error = %e, %addr, "could not start metrics exporter; continuing without it");
        return;
    }

    metrics::describe_counter!("h2proxy_requests_total", "Client requests proxied");
    metrics::describe_gauge!(
        "h2proxy_upstream_pool_connections",
        "Warm upstream connections in the pool"
    );
    metrics::describe_gauge!(
        "h2proxy_upstream_streams_active",
        "Streams currently in flight to backends"
    );
    metrics::describe_gauge!(
        "h2proxy_upstream_streams_peak",
        "High-water mark of h2proxy_upstream_streams_active, counted at every \
         open rather than sampled"
    );
    // Admission (ADR 0023). The pair to watch together: if shed_total moves
    // while this is above its floor, a client is ignoring SETTINGS.
    metrics::describe_gauge!(
        "h2proxy_admission_streams_per_conn",
        "Streams each client connection is currently advertised as able to open"
    );
    // The quantity the loop actually steers. Published because the per-connection
    // number alone hid a defect: a loop steering the wrong total looked healthy
    // from outside while it throttled the proxy fivefold.
    metrics::describe_gauge!(
        "h2proxy_admission_total",
        "Total streams admission is currently willing to admit across all clients"
    );
    metrics::describe_gauge!("h2proxy_client_connections", "Live client connections");
    // Per-connection state, reduced to the worst connection. These exist because
    // the week-9 latency cliff was argued for a dozen experiments before it was
    // measured, and most of what was being argued about is on this list.
    //
    // `read_ratio_min` is the one that settles the read-starvation question: a
    // `biased` select that puts writes and the inbox ahead of the socket read
    // starves reads only when there is always a write and always a message
    // pending, which is a statement about a ratio and cannot be settled by
    // reading the code.
    metrics::describe_gauge!(
        "h2proxy_upstream_read_ratio_min",
        "Lowest fraction of I/O-loop passes spent reading, across upstream connections"
    );
    metrics::describe_gauge!(
        "h2proxy_upstream_conn_queue_peak",
        "Deepest wait-for-a-slot queue on any one upstream connection in the last sample"
    );
    metrics::describe_gauge!(
        "h2proxy_upstream_conn_out_peak_bytes",
        "Most octets queued for writing on any one upstream connection in the last sample"
    );
    metrics::describe_gauge!(
        "h2proxy_upstream_conn_streams_max",
        "Most streams in flight on any one upstream connection"
    );
    // The bounded-memory claim, as a number you can watch: response octets held
    // between a backend and a client because the client has not taken them yet.
    // Under a fast-upstream/slow-client mismatch this stays flat at roughly one
    // connection window per upstream connection instead of tracking the
    // response size (§4.2, ADR 0016).
    metrics::describe_gauge!(
        "h2proxy_bridge_buffered_bytes",
        "Response octets received from backends but not yet delivered to clients"
    );
    metrics::describe_gauge!(
        "h2proxy_bridge_buffered_bytes_peak",
        "High-water mark of h2proxy_bridge_buffered_bytes"
    );
    metrics::describe_counter!(
        "h2proxy_upstream_connects_total",
        "Upstream connections attempted"
    );
    metrics::describe_counter!(
        "h2proxy_upstream_connect_failures_total",
        "Upstream connections that failed to establish"
    );
    metrics::describe_gauge!(
        "h2proxy_client_streams_active",
        "Client streams currently being proxied (zero in built-in-responder mode)"
    );
    metrics::describe_gauge!(
        "h2proxy_client_streams_peak",
        "High-water mark of h2proxy_client_streams_active, counted at every open \
         rather than sampled. The concurrency number: the active gauge is \
         published once a second and cannot see a peak between two ticks"
    );
    metrics::describe_counter!(
        "h2proxy_upstream_requests_total",
        "Requests actually forwarded to a backend; the gap from \
         h2proxy_requests_total is what the proxy answered itself (502/503)"
    );
    metrics::describe_counter!(
        "h2proxy_upstream_retries_total",
        "Second attempts made after a retryable upstream failure"
    );
    metrics::describe_counter!(
        "h2proxy_upstream_shed_total",
        "Requests refused with 503 because an upstream's queue was at its bound; \
         the number that says overload was handled rather than absorbed as latency"
    );
    metrics::describe_counter!(
        "h2proxy_backend_ejections_total",
        "Times a backend was removed from rotation by health checking"
    );
    metrics::describe_gauge!("h2proxy_backends_healthy", "Backends currently in rotation");
    metrics::describe_counter!(
        "h2proxy_upstream_probes_total",
        "Liveness PINGs sent to backends whose connection had gone quiet"
    );
    metrics::describe_counter!(
        "h2proxy_upstream_probe_failures_total",
        "Upstream connections closed because a liveness PING went unanswered"
    );
    metrics::describe_counter!(
        "h2proxy_responses_total",
        "Responses to clients, by status class"
    );
    // The D and E of RED. Emitted as the counters Prometheus expects a histogram
    // to be made of, because the engine holds the buckets and owns no metrics
    // dependency (design doc §7).
    metrics::describe_counter!(
        "h2proxy_connections_terminated_total",
        "Connections closed by the abuse guard, labelled with the signal that tripped"
    );
    metrics::describe_gauge!(
        "h2proxy_guard_peak_reset_rate",
        "Highest RST_STREAM rate any one connection reached, for threshold calibration"
    );
    metrics::describe_gauge!(
        "h2proxy_guard_peak_unanswered_rate",
        "Highest rate of resets on unanswered streams — the Rapid Reset signature"
    );
    metrics::describe_gauge!(
        "h2proxy_guard_peak_control_rate",
        "Highest PING+SETTINGS rate any one connection reached"
    );
    metrics::describe_counter!(
        "h2proxy_request_duration_seconds_bucket",
        "Cumulative count of proxied requests completing within each latency bound"
    );
    metrics::describe_counter!(
        "h2proxy_handshakes_total",
        "Connections that completed the preface + SETTINGS exchange"
    );
    metrics::describe_counter!(
        "h2proxy_frames_received_total",
        "HTTP/2 frames decoded from clients"
    );
    metrics::describe_counter!(
        "h2proxy_header_blocks_decoded_total",
        "Complete HPACK header blocks decoded from clients"
    );
    metrics::describe_counter!("h2proxy_streams_opened_total", "Client streams opened");
    metrics::describe_counter!(
        "h2proxy_streams_reset_total",
        "Streams aborted with RST_STREAM, in either direction"
    );
    metrics::describe_gauge!(
        "h2proxy_stream_concurrency_max",
        "Most streams live at once on a single connection"
    );
    metrics::describe_counter!(
        "h2proxy_data_bytes_sent_total",
        "DATA payload octets written to clients"
    );
    // The interesting one: a nonzero stall count under load is the observable
    // proof that flow control is doing something rather than being nominally
    // present.
    metrics::describe_counter!(
        "h2proxy_flow_control_stalls_total",
        "Times the outbound scheduler had octets queued but no window to send them in"
    );
    // Seed each series at zero so a scrape returns them before any traffic.
    metrics::counter!("h2proxy_requests_total").increment(0);
    metrics::gauge!("h2proxy_upstream_pool_connections").set(0.0);
    metrics::gauge!("h2proxy_upstream_streams_active").set(0.0);
    metrics::gauge!("h2proxy_upstream_streams_peak").set(0.0);
    // `h2proxy_upstream_read_ratio_min` is deliberately *not* seeded. Zero on
    // that series means "some connection did no reading at all", which is the
    // alarm condition; publishing it before any traffic exists would be a
    // standing false alarm. Absent-until-there-is-data is the honest default for
    // a gauge whose zero is meaningful.
    metrics::gauge!("h2proxy_client_connections").set(0.0);
    metrics::gauge!("h2proxy_admission_total").set(0.0);
    metrics::gauge!("h2proxy_upstream_conn_queue_peak").set(0.0);
    metrics::gauge!("h2proxy_upstream_conn_out_peak_bytes").set(0.0);
    metrics::gauge!("h2proxy_upstream_conn_streams_max").set(0.0);
    metrics::gauge!("h2proxy_bridge_buffered_bytes").set(0.0);
    metrics::gauge!("h2proxy_bridge_buffered_bytes_peak").set(0.0);
    metrics::counter!("h2proxy_upstream_connects_total").absolute(0);
    metrics::counter!("h2proxy_upstream_connect_failures_total").absolute(0);
    metrics::gauge!("h2proxy_client_streams_active").set(0.0);
    metrics::gauge!("h2proxy_client_streams_peak").set(0.0);
    metrics::counter!("h2proxy_upstream_requests_total").absolute(0);
    metrics::counter!("h2proxy_upstream_retries_total").absolute(0);
    metrics::counter!("h2proxy_upstream_shed_total").absolute(0);
    metrics::counter!("h2proxy_backend_ejections_total").absolute(0);
    metrics::gauge!("h2proxy_backends_healthy").set(0.0);
    metrics::counter!("h2proxy_upstream_probes_total").absolute(0);
    metrics::counter!("h2proxy_upstream_probe_failures_total").absolute(0);
    metrics::counter!("h2proxy_handshakes_total").increment(0);
    metrics::counter!("h2proxy_frames_received_total").increment(0);
    metrics::counter!("h2proxy_header_blocks_decoded_total").increment(0);
    metrics::counter!("h2proxy_streams_opened_total").increment(0);
    metrics::counter!("h2proxy_streams_reset_total").increment(0);
    metrics::gauge!("h2proxy_stream_concurrency_max").set(0.0);
    metrics::counter!("h2proxy_data_bytes_sent_total").increment(0);
    metrics::gauge!("h2proxy_guard_peak_reset_rate").set(0.0);
    metrics::gauge!("h2proxy_guard_peak_unanswered_rate").set(0.0);
    metrics::gauge!("h2proxy_guard_peak_control_rate").set(0.0);
    metrics::counter!("h2proxy_flow_control_stalls_total").increment(0);

    info!(%addr, "metrics exporter listening at /metrics");
}

/// Initialize `tracing` with an env-filter, defaulting to info-level for the
/// daemon. Override with `RUST_LOG` (e.g. `RUST_LOG=h2proxyd=debug`).
fn init_tracing() {
    use tracing_subscriber::{EnvFilter, fmt};

    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("h2proxyd=info,warn"));
    fmt().with_env_filter(filter).init();
}
