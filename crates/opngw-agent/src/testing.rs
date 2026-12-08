//! Helpers of the tests: a CA with a gateway and an environment identity, and a stand-in for the
//! gateways' bindings listener.

use std::net::SocketAddr;
use std::sync::Arc;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio::net::{TcpListener, TcpStream};

pub(crate) fn fail<E: std::fmt::Debug>(e: E) -> ! {
    panic!("{e:?}")
}

pub(crate) struct Pki {
    pub(crate) ca_pem: String,
    pub(crate) gateway: (String, String),
    pub(crate) environment: (String, String),
}

pub(crate) fn pki() -> Pki {
    let ca_key = rcgen::KeyPair::generate().unwrap_or_else(|e| fail(e));
    let mut ca_params =
        rcgen::CertificateParams::new(Vec::<String>::new()).unwrap_or_else(|e| fail(e));
    ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
    let ca = ca_params.self_signed(&ca_key).unwrap_or_else(|e| fail(e));
    let issuer = rcgen::Issuer::from_params(&ca_params, &ca_key);
    let leaf = |uri: &str, server: bool| {
        let key = rcgen::KeyPair::generate().unwrap_or_else(|e| fail(e));
        let mut params =
            rcgen::CertificateParams::new(Vec::<String>::new()).unwrap_or_else(|e| fail(e));
        params.subject_alt_names = vec![rcgen::SanType::URI(
            uri.try_into().unwrap_or_else(|e| fail(e)),
        )];
        params.extended_key_usages = vec![if server {
            rcgen::ExtendedKeyUsagePurpose::ServerAuth
        } else {
            rcgen::ExtendedKeyUsagePurpose::ClientAuth
        }];
        let cert = params.signed_by(&key, &issuer).unwrap_or_else(|e| fail(e));
        (cert.pem(), key.serialize_pem())
    };
    Pki {
        ca_pem: ca.pem(),
        gateway: leaf("spiffe://opngw/gateway/g1", true),
        environment: leaf("spiffe://opngw/environment/a/production", false),
    }
}

/// Stand-in for the gateways' bindings listener: client certificate of the CA required, the
/// binding named by SNI decides the target (`routes`).
pub(crate) async fn gateway(pki: &Pki, routes: Vec<(&'static str, SocketAddr)>) -> SocketAddr {
    let mut roots = rustls::RootCertStore::empty();
    for cert in CertificateDer::pem_slice_iter(pki.ca_pem.as_bytes()) {
        roots
            .add(cert.unwrap_or_else(|e| fail(e)))
            .unwrap_or_else(|e| fail(e));
    }
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
        Arc::new(roots),
        Arc::clone(&provider),
    )
    .build()
    .unwrap_or_else(|e| fail(e));
    let chain: Vec<CertificateDer<'static>> =
        CertificateDer::pem_slice_iter(pki.gateway.0.as_bytes())
            .collect::<Result<_, _>>()
            .unwrap_or_else(|e| fail(e));
    let key = PrivateKeyDer::from_pem_slice(pki.gateway.1.as_bytes()).unwrap_or_else(|e| fail(e));
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap_or_else(|e| fail(e))
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain, key)
        .unwrap_or_else(|e| fail(e));
    // Like the gateways: HTTP/2 when the proxy asks for it (opngw ADR-0162 §4).
    let mut config = config;
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .unwrap_or_else(|e| fail(e));
    let address = listener.local_addr().unwrap_or_else(|e| fail(e));
    let routes = Arc::new(routes);
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let acceptor = acceptor.clone();
            let routes = Arc::clone(&routes);
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(stream).await else {
                    return;
                };
                let name = tls.get_ref().1.server_name().unwrap_or_default();
                let Some(target) = routes.iter().find(|(n, _)| *n == name).map(|(_, a)| *a) else {
                    return;
                };
                let Ok(mut upstream) = TcpStream::connect(target).await else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut tls, &mut upstream).await;
            });
        }
    });
    address
}
