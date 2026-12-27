//! The generator's connections: TLS 1.3 with ALPN `h2` and no certificate
//! verification, or plain h2c when the URL says `http://`.
//!
//! h2c is what the backends speak (ADR 0017), so it is what lets one generator
//! measure the backend with and without the proxy in front of it.
//!
//! The proxy generates a self-signed certificate in process (design doc §9.3,
//! `h2proxyd/src/tls.rs`), so there is no CA to trust and nothing to install.
//! Verification is therefore switched off — which is the same thing `h2load -k`
//! and `curl -k` do against this target, and is confined to this benchmark
//! binary. It has no business anywhere else in the workspace.

use std::sync::Arc;

use anyhow::{Context, bail};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

/// Accepts any certificate.
///
/// Deliberately total: the alternative — pinning the proxy's freshly generated
/// self-signed cert — would mean the generator could only run against a proxy it
/// had started itself, which is exactly the case a deployed run is not.
#[derive(Debug)]
struct AcceptAny(Arc<rustls::crypto::CryptoProvider>);

impl ServerCertVerifier for AcceptAny {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Ok(HandshakeSignatureValid::assertion())
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// Open one h2 connection, over TLS or in the clear as the URL's scheme says,
/// and return its request sender.
pub async fn connect(
    uri: &http::Uri,
    window: u32,
) -> anyhow::Result<h2::client::SendRequest<bytes::Bytes>> {
    let host = uri.host().context("--url needs a host")?;
    let (tls, default_port) = match uri.scheme_str() {
        Some("https") => (true, 443),
        Some("http") => (false, 80),
        _ => bail!("--url must start with https:// or http://"),
    };

    let addr = format!("{host}:{}", uri.port_u16().unwrap_or(default_port));
    let socket = TcpStream::connect(&addr)
        .await
        .with_context(|| format!("connecting to {addr}"))?;
    // Nagle would batch small frames behind a round trip and add latency this
    // benchmark would then attribute to the proxy.
    let _ = socket.set_nodelay(true);

    if !tls {
        return handshake(socket, window).await;
    }

    // One cipher, so that proxies being compared do the same work: left to choose,
    // rustls picks AES-256 from the default offer and BoringSSL picks AES-128.
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider.cipher_suites =
        vec![rustls::crypto::aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256];
    let provider = Arc::new(provider);
    let mut config = rustls::ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .context("selecting TLS 1.3")?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(AcceptAny(provider)))
        .with_no_client_auth();
    // Without this the server sees no ALPN, refuses to speak h2, and the run
    // fails at the handshake rather than producing a confusing number.
    config.alpn_protocols = vec![b"h2".to_vec()];

    let server_name =
        ServerName::try_from(host.to_string()).context("host is not a valid server name")?;
    let stream = TlsConnector::from(Arc::new(config))
        .connect(server_name, socket)
        .await
        .context("TLS handshake")?;
    handshake(stream, window).await
}

/// The h2 handshake, identical on both transports.
///
/// The `h2` connection future is spawned and detached: it is the thing that
/// actually drives frames on the socket, and without it every request would be
/// created and none would ever be sent.
async fn handshake<T>(io: T, window: u32) -> anyhow::Result<h2::client::SendRequest<bytes::Bytes>>
where
    T: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    let (sender, connection) = h2::client::Builder::new()
        .initial_window_size(window)
        .initial_connection_window_size(window)
        .handshake(io)
        .await
        .context("h2 handshake")?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    Ok(sender)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn an_http_url_speaks_h2c_end_to_end() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut server = h2::server::handshake(socket).await.unwrap();
            while let Some(Ok((_, mut respond))) = server.accept().await {
                let response = http::Response::builder()
                    .header("content-length", 5)
                    .body(())
                    .unwrap();
                let mut body = respond.send_response(response, false).unwrap();
                body.send_data("hello".into(), true).unwrap();
            }
        });

        let uri: http::Uri = format!("http://{addr}/").parse().unwrap();
        let sender = connect(&uri, 65_535).await.unwrap();
        let reader = crate::Reader {
            rate: Some(50),
            owed: Arc::default(),
        };
        let sample = crate::one_request(sender, uri, tokio::time::Instant::now(), &reader).await;
        assert_eq!(sample.outcome, crate::Outcome::Ok);

        // Five octets at fifty a second, all of them owed at first and none left.
        assert!(sample.service_us >= 100_000, "{} us", sample.service_us);
        let count = |n: &std::sync::atomic::AtomicI64| n.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!((count(&reader.owed.peak), count(&reader.owed.now)), (5, 0));
    }

    #[tokio::test]
    async fn a_url_without_a_known_scheme_is_refused() {
        for url in ["127.0.0.1:8080", "ftp://127.0.0.1/"] {
            let err = connect(&url.parse().unwrap(), 65_535).await.unwrap_err();
            assert!(err.to_string().contains("--url"), "{url}: {err}");
        }
    }
}
