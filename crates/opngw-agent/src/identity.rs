//! Component identities (opngw ADR-0162 §2): the runner generates a key pair per component
//! workload, has the control plane sign its CSR (`Identities`) and copies certificate, key and the
//! installation's root CA into the component's containers at [`IDENTITY_DIR`]. The private key
//! never leaves the runner. Certificates are valid for 7 days; the runner renews them with a new
//! key pair when less than [`RENEW_BEFORE`] is left and copies them into the running containers.
//!
//! A control plane without the RPC (`Unimplemented`) or without a PKI is not an error: containers
//! start without an identity, and the runner asks again later.

use std::collections::{BTreeSet, HashMap};
use std::time::{Duration, Instant};

use opngw_core::workload::Workload;
use opngw_proto::runner::runner_client::RunnerClient;
use opngw_proto::runner::{IdentitiesRequest, IdentityRequest};
use tonic::transport::Channel;

/// Where a component finds its identity: `tls.crt` (certificate and workload CA), `tls.key`
/// (PKCS#8) and `ca.pem` (the installation's root CA).
pub const IDENTITY_DIR: &str = "/etc/opngw-identity";
/// Variable that tells the SDKs where the identity is.
pub const IDENTITY_VARIABLE: &str = "OPNGW_IDENTITY_DIR";
/// An identity is renewed when less than this is left (seconds).
const RENEW_BEFORE: i64 = 2 * 24 * 3600;
/// How long the runner waits before it asks a control plane that refused again.
const RETRY: Duration = Duration::from_mins(10);
/// Most identities per call (the control plane's limit).
const BATCH: usize = 256;

/// An issued identity: the key stays here.
#[derive(Clone)]
struct Issued {
    key_pem: String,
    cert_pem: String,
    ca_pem: String,
    not_after: i64,
}

/// Never shows the key (logs, panics, diagnostics).
impl std::fmt::Debug for Issued {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Issued")
            .field("not_after", &self.not_after)
            .finish_non_exhaustive()
    }
}

/// workerd text bindings that carry an isolate's identity (opngw ADR-0162 addendum 2026-12-08):
/// certificate chain, key and the installation's root CA, visible only to that worker.
pub const ISOLATE_BINDINGS: [&str; 3] = [
    "OPNGW_IDENTITY_CERT",
    "OPNGW_IDENTITY_KEY",
    "OPNGW_IDENTITY_CA",
];

/// The identities of the runner's component workloads.
#[derive(Debug, Default)]
pub struct Identities {
    issued: HashMap<String, Issued>,
    /// Until when the control plane is not asked (it lacks the RPC or a PKI).
    paused_until: Option<Instant>,
    /// Workloads the control plane refused, and since when: asked again after [`RETRY`].
    refused: HashMap<String, Instant>,
}

/// Whether a container workload gets an identity: application components, not the generated
/// PostgreSQL (read-only root file system, reached through bindings). Isolates never reach here:
/// the runner separates them from the containers first.
#[must_use]
pub fn eligible(workload: &Workload) -> bool {
    !workload.application.is_empty() && !workload.postgres_backup
}

fn unix_now() -> i64 {
    time::OffsetDateTime::now_utc().unix_timestamp()
}

/// A new key pair (PKCS#8 PEM) and a CSR for it (PEM); the control plane takes only the public
/// key, names come from the assignment.
fn key_and_csr() -> Result<(String, String), String> {
    let key = rcgen::KeyPair::generate().map_err(|e| e.to_string())?;
    let csr = rcgen::CertificateParams::default()
        .serialize_request(&key)
        .and_then(|csr| csr.pem())
        .map_err(|e| e.to_string())?;
    Ok((key.serialize_pem(), csr))
}

impl Identities {
    /// The archive to copy to `/` of a workload's containers, if it has an identity.
    #[must_use]
    pub fn archive(&self, workload: &str) -> Option<Vec<u8>> {
        let issued = self.issued.get(workload)?;
        let dir = IDENTITY_DIR.trim_start_matches('/');
        let mut writer = crate::tar::Writer::new(Vec::new());
        writer.directory(&format!("{dir}/")).ok()?;
        writer
            .bytes(&format!("{dir}/tls.crt"), issued.cert_pem.as_bytes())
            .ok()?;
        writer
            .bytes(&format!("{dir}/tls.key"), issued.key_pem.as_bytes())
            .ok()?;
        writer
            .bytes(&format!("{dir}/ca.pem"), issued.ca_pem.as_bytes())
            .ok()?;
        writer.finish().ok()
    }

    /// An isolate's identity as text bindings ([`ISOLATE_BINDINGS`]), if it has one.
    #[must_use]
    pub fn texts(&self, workload: &str) -> Option<[(String, String); 3]> {
        let issued = self.issued.get(workload)?;
        let [cert, key, ca] = ISOLATE_BINDINGS;
        Some([
            (cert.to_owned(), issued.cert_pem.clone()),
            (key.to_owned(), issued.key_pem.clone()),
            (ca.to_owned(), issued.ca_pem.clone()),
        ])
    }

    /// TLS to a component with `mtls` (opngw ADR-0162 §3) for its readiness check: its own
    /// certificate as the client's, the installation's root as the only trust anchor, and its
    /// component name as the server name. `None` without an identity.
    #[must_use]
    pub fn probe_tls(
        &self,
        workload: &str,
        component: &str,
    ) -> Option<(
        std::sync::Arc<rustls::ClientConfig>,
        rustls_pki_types::ServerName<'static>,
    )> {
        use rustls_pki_types::pem::PemObject;
        let issued = self.issued.get(workload)?;
        let mut roots = rustls::RootCertStore::empty();
        for cert in rustls_pki_types::CertificateDer::pem_slice_iter(issued.ca_pem.as_bytes()) {
            roots.add(cert.ok()?).ok()?;
        }
        let chain = rustls_pki_types::CertificateDer::pem_slice_iter(issued.cert_pem.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .ok()?;
        let key =
            rustls_pki_types::PrivateKeyDer::from_pem_slice(issued.key_pem.as_bytes()).ok()?;
        let mut config = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
            rustls::crypto::ring::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .ok()?
        .with_root_certificates(roots)
        .with_client_auth_cert(chain, key)
        .ok()?;
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        let name = rustls_pki_types::ServerName::try_from(component.to_owned()).ok()?;
        Some((std::sync::Arc::new(config), name))
    }

    /// Workloads whose identity is missing or due for renewal.
    #[must_use]
    pub fn due<'a>(&self, workloads: impl IntoIterator<Item = &'a Workload>) -> Vec<String> {
        let now = unix_now();
        let mut due: Vec<String> = workloads
            .into_iter()
            .filter(|w| eligible(w))
            .filter(|w| {
                self.refused
                    .get(&w.id)
                    .is_none_or(|at| at.elapsed() >= RETRY)
            })
            .filter(|w| {
                self.issued
                    .get(&w.id)
                    .is_none_or(|issued| issued.not_after - now < RENEW_BEFORE)
            })
            .map(|w| w.id.clone())
            .collect();
        due.sort();
        due.dedup();
        due
    }

    /// Forgets the identities of workloads no longer assigned.
    pub fn retain(&mut self, assigned: &BTreeSet<&str>) {
        self.issued.retain(|id, _| assigned.contains(id.as_str()));
        self.refused.retain(|id, _| assigned.contains(id.as_str()));
    }

    /// Has the control plane sign new key pairs for `workloads`; returns the workloads that got
    /// one. Refusals are logged; a control plane without the RPC or a PKI pauses the requests.
    pub async fn sign(
        &mut self,
        control: &mut RunnerClient<Channel>,
        token: &str,
        workloads: &[String],
    ) -> Vec<String> {
        if workloads.is_empty()
            || self
                .paused_until
                .is_some_and(|until| Instant::now() < until)
        {
            return Vec::new();
        }
        let mut renewed = Vec::new();
        for batch in workloads.chunks(BATCH) {
            let mut keys = HashMap::new();
            let mut requests = Vec::with_capacity(batch.len());
            for workload in batch {
                match key_and_csr() {
                    Ok((key, csr)) => {
                        keys.insert(workload.clone(), key);
                        requests.push(IdentityRequest {
                            workload: workload.clone(),
                            csr_pem: csr,
                        });
                    }
                    Err(error) => tracing::warn!(workload, error, "cannot generate a key pair"),
                }
            }
            let Ok(request) = crate::run::authorized(IdentitiesRequest { requests }, token) else {
                return renewed;
            };
            let identities = match control.identities(request).await {
                Ok(response) => response.into_inner().identities,
                Err(status) => {
                    if matches!(
                        status.code(),
                        tonic::Code::Unimplemented | tonic::Code::FailedPrecondition
                    ) {
                        tracing::info!(
                            reason = status.message(),
                            "no component identities from this control plane"
                        );
                    } else {
                        tracing::warn!(
                            error = status.message(),
                            "cannot sign component identities"
                        );
                    }
                    self.paused_until = Some(Instant::now() + RETRY);
                    return renewed;
                }
            };
            for identity in identities {
                if !identity.error.is_empty() {
                    tracing::warn!(
                        workload = identity.workload,
                        error = identity.error,
                        "component identity refused"
                    );
                    self.refused.insert(identity.workload, Instant::now());
                    continue;
                }
                let Some(key_pem) = keys.remove(&identity.workload) else {
                    continue;
                };
                self.issued.insert(
                    identity.workload.clone(),
                    Issued {
                        key_pem,
                        cert_pem: identity.cert_pem,
                        ca_pem: identity.ca_pem,
                        not_after: identity.not_after,
                    },
                );
                self.refused.remove(&identity.workload);
                renewed.push(identity.workload);
            }
        }
        self.paused_until = None;
        renewed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A component with `mtls` (opngw ADR-0162 §3) is checked over TLS with its own identity:
    /// its certificate as the client's, the root as trust, its name as the server's.
    #[tokio::test]
    async fn mtls_components_are_probed_with_their_own_identity() {
        use rustls_pki_types::pem::PemObject;
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        let ca_cert = ca.self_signed(&ca_key).unwrap();
        let issuer = rcgen::Issuer::new(ca, ca_key);
        let key = rcgen::KeyPair::generate().unwrap();
        let leaf = rcgen::CertificateParams::new(vec!["api".to_owned()])
            .unwrap()
            .signed_by(&key, &issuer)
            .unwrap();
        let mut identities = Identities::default();
        identities.issued.insert(
            "w1".into(),
            Issued {
                key_pem: key.serialize_pem(),
                cert_pem: leaf.pem(),
                ca_pem: ca_cert.pem(),
                not_after: i64::MAX,
            },
        );
        assert!(identities.probe_tls("w2", "api").is_none());

        // The component: TLS with the same certificate, client certificates of the root required.
        let mut roots = rustls::RootCertStore::empty();
        roots.add(ca_cert.der().clone()).unwrap();
        let provider = std::sync::Arc::new(rustls::crypto::ring::default_provider());
        let verifier = rustls::server::WebPkiClientVerifier::builder_with_provider(
            std::sync::Arc::new(roots),
            provider.clone(),
        )
        .build()
        .unwrap();
        let config = rustls::ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_client_cert_verifier(verifier)
            .with_single_cert(
                vec![leaf.der().clone()],
                rustls_pki_types::PrivateKeyDer::from_pem_slice(key.serialize_pem().as_bytes())
                    .unwrap(),
            )
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(std::sync::Arc::new(config));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let acceptor = acceptor.clone();
                tokio::spawn(async move {
                    let Ok(stream) = acceptor.accept(stream).await else {
                        return;
                    };
                    let service = hyper::service::service_fn(|_| async {
                        Ok::<_, std::convert::Infallible>(hyper::Response::new(
                            http_body_util::Full::new(hyper::body::Bytes::new()),
                        ))
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(hyper_util::rt::TokioIo::new(stream), service)
                        .await;
                });
            }
        });
        let timeout = std::time::Duration::from_secs(5);
        let tls = identities.probe_tls("w1", "api");
        assert_eq!(
            crate::docker::probe(&address, "/healthz", timeout, tls).await,
            Ok(())
        );
        // Another name, and plain HTTP to a TLS listener: not ready.
        let other = identities.probe_tls("w1", "web");
        assert!(
            crate::docker::probe(&address, "/healthz", timeout, other)
                .await
                .is_err()
        );
        assert!(
            crate::docker::probe(&address, "/healthz", timeout, None)
                .await
                .is_err()
        );
    }

    fn workload(id: &str) -> Workload {
        Workload {
            id: id.into(),
            application: "a1".into(),
            environment: "production".into(),
            component: "api".into(),
            ..Workload::default()
        }
    }

    #[test]
    fn components_need_identities_until_they_have_fresh_ones() {
        let mut identities = Identities::default();
        let database = Workload {
            postgres_backup: true,
            ..workload("db")
        };
        let standalone = Workload {
            application: String::new(),
            ..workload("pg")
        };
        let all = [workload("api"), workload("web"), database, standalone];
        assert_eq!(identities.due(&all), ["api", "web"]);
        assert!(identities.archive("api").is_none());
        let issued = |not_after| Issued {
            key_pem: "KEY".into(),
            cert_pem: "CERT".into(),
            ca_pem: "CA".into(),
            not_after,
        };
        identities
            .issued
            .insert("api".into(), issued(unix_now() + 7 * 24 * 3600));
        identities
            .issued
            .insert("web".into(), issued(unix_now() + 3600));
        // Fresh is kept, close to expiry is renewed.
        assert_eq!(identities.due(&all), ["web"]);
        identities.retain(&BTreeSet::from(["api"]));
        assert_eq!(identities.issued.len(), 1);
        // Isolates get the same identity as text bindings; the key never shows in diagnostics.
        let texts = identities.texts("api").unwrap();
        assert_eq!(
            texts[1],
            ("OPNGW_IDENTITY_KEY".to_owned(), "KEY".to_owned())
        );
        assert!(!format!("{identities:?}").contains("KEY\""));
        let archive = identities.archive("api").unwrap();
        let text = String::from_utf8_lossy(&archive);
        for name in [
            "etc/opngw-identity/tls.crt",
            "etc/opngw-identity/tls.key",
            "etc/opngw-identity/ca.pem",
        ] {
            assert!(text.contains(name), "{name}");
        }
    }

    #[test]
    fn keys_stay_here_and_only_their_public_half_is_sent() {
        use rcgen::PublicKeyData;
        let (key, csr) = key_and_csr().unwrap();
        assert!(key.contains("PRIVATE KEY"));
        assert!(csr.contains("CERTIFICATE REQUEST"));
        let parsed = rcgen::CertificateSigningRequestParams::from_pem(&csr).unwrap();
        let pair = rcgen::KeyPair::from_pem(&key).unwrap();
        assert_eq!(parsed.public_key.der_bytes(), pair.der_bytes());
    }
}
