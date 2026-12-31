use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use std::{fs, io};

use axum::Router;
use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, State};
use axum::http::StatusCode;
use axum::routing::post;
use axum_server::Handle;
use axum_server::tls_rustls::{RustlsConfig, from_tcp_rustls};
use garde::Validate;
use rustls::pki_types::pem::{Error as PemError, PemObject};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::{VerifierBuilderError, WebPkiClientVerifier};
use rustls::{RootCertStore, ServerConfig};
use serde::Deserialize;
#[cfg(test)]
use serde::Serialize;
use serde_json::value::RawValue;
use thiserror::Error;
use tokio::sync::Notify;
use tokio::time::timeout;

use uuid::Uuid;

use crate::ingest::audit::AuditBatch;
use crate::ingest::batch::MAX_PAYLOAD_BYTES;
use crate::ingest::delivery::{DeliveryQueue, Publisher};
use crate::secret::Secret;
use crate::shutdown_signal;

const AUDIT_PATH: &str = "/v1/ingest/kubernetes-audit";
// Leave time to respond before kube-apiserver's 30-second request timeout.
const QUEUE_TIMEOUT: Duration = Duration::from_secs(25);

#[derive(Deserialize, Validate)]
#[garde(allow_unvalidated)]
struct EventList<'a> {
    #[serde(rename = "apiVersion")]
    _api_version: AuditVersion,
    #[serde(rename = "kind")]
    _kind: AuditKind,
    #[serde(borrow)]
    #[garde(length(min = 1), custom(|items, &()| audit_items_are_objects(items)))]
    items: Vec<&'a RawValue>,
}

fn audit_items_are_objects(items: &[&RawValue]) -> garde::Result {
    // Stop at the first invalid item to keep the validation report bounded.
    if items.iter().all(|item| item.get().starts_with('{')) {
        return Ok(());
    }
    Err(garde::Error::new("must contain only JSON objects"))
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
enum AuditVersion {
    #[serde(rename = "audit.k8s.io/v1")]
    V1,
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
enum AuditKind {
    EventList,
}

const WEBHOOK_BATCH_NAMESPACE: Uuid = Uuid::from_u128(0x07da_243f_fee8_4c89_92ae_817e_375b_827d);

pub(crate) struct WebhookConfig {
    pub(crate) address: SocketAddr,
    pub(crate) client_ca: PathBuf,
    pub(crate) cert: PathBuf,
    pub(crate) key: PathBuf,
}

#[derive(Debug, Error)]
pub(crate) enum WebhookError {
    #[error("could not read the Audit webhook client CA: {0}")]
    ClientCaFile(#[source] io::Error),
    #[error("could not read the Audit webhook server certificate: {0}")]
    CertificateFile(#[source] io::Error),
    #[error("could not read the Audit webhook server key: {0}")]
    KeyFile(#[source] io::Error),
    #[error("invalid Audit webhook certificate PEM: {0}")]
    CertificatePem(#[from] PemError),
    #[error("invalid Audit webhook server key PEM")]
    KeyPem,
    #[error("could not configure Audit webhook client authentication: {0}")]
    ClientVerifier(#[from] VerifierBuilderError),
    #[error("invalid Audit webhook TLS configuration: {0}")]
    Tls(#[from] rustls::Error),
    #[error("could not serve the Audit webhook: {0}")]
    Server(#[from] io::Error),
}

pub(crate) fn tls_config(config: &WebhookConfig) -> Result<RustlsConfig, WebhookError> {
    let client_ca = fs::read(&config.client_ca).map_err(WebhookError::ClientCaFile)?;
    let mut roots = RootCertStore::empty();
    for root in CertificateDer::pem_slice_iter(&client_ca) {
        roots.add(root?)?;
    }

    let cert = fs::read(&config.cert).map_err(WebhookError::CertificateFile)?;
    let chain = CertificateDer::pem_slice_iter(&cert).collect::<Result<Vec<_>, _>>()?;
    let key = Secret::new(fs::read(&config.key).map_err(WebhookError::KeyFile)?);
    let key = PrivateKeyDer::from_pem_slice(key.reveal()).map_err(|_| WebhookError::KeyPem)?;

    // This trust store is dedicated to kube-apiserver clients. The outgoing gRPC CA
    // can belong to a different PKI and must not grant access to the webhook.
    let verifier = WebPkiClientVerifier::builder(Arc::new(roots)).build()?;
    let mut tls = ServerConfig::builder()
        .with_client_cert_verifier(verifier)
        .with_single_cert(chain, key)?;
    tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(RustlsConfig::from_config(Arc::new(tls)))
}

pub(crate) async fn serve(
    config: &WebhookConfig,
    queue: Arc<DeliveryQueue<impl Publisher + Send + Sync + 'static>>,
    ready: &Notify,
) -> Result<(), WebhookError> {
    let tls = tls_config(config)?;
    let listener = TcpListener::bind(config.address)?;
    let address = listener.local_addr()?;
    let handle = Handle::new();
    let server = from_tcp_rustls(listener, tls)?
        .handle(handle.clone())
        .serve(router(queue).into_make_service());
    tracing::info!(
        address = %address,
        path = AUDIT_PATH,
        "Audit webhook listening with mTLS"
    );
    ready.notify_one();
    tokio::pin!(server);
    tokio::select! {
        result = &mut server => result?,
        result = shutdown_signal() => {
            result?;
            handle.graceful_shutdown(None);
            server.await?;
        }
    }
    Ok(())
}

fn router<P: Publisher + Send + Sync + 'static>(queue: Arc<DeliveryQueue<P>>) -> Router {
    Router::new()
        .route(AUDIT_PATH, post(accept::<P>))
        .layer(DefaultBodyLimit::max(MAX_PAYLOAD_BYTES))
        .with_state(queue)
}

async fn accept<P: Publisher>(
    State(queue): State<Arc<DeliveryQueue<P>>>,
    body: Bytes,
) -> StatusCode {
    let Ok(events) = serde_json::from_slice::<EventList<'_>>(&body) else {
        return StatusCode::BAD_REQUEST;
    };
    if events.validate().is_err() {
        return StatusCode::BAD_REQUEST;
    }
    // A retried webhook with the same bytes must keep its ID across agent restarts.
    let id = Uuid::new_v5(&WEBHOOK_BATCH_NAMESPACE, &body);
    let Ok(batch) = AuditBatch::new(id, body.to_vec()) else {
        return StatusCode::BAD_REQUEST;
    };

    match timeout(QUEUE_TIMEOUT, queue.write(batch, None)).await {
        Ok(Ok(id)) => {
            tracing::debug!(batch_id = %id, "Audit webhook batch queued");
            StatusCode::NO_CONTENT
        }
        Ok(Err(error)) => {
            tracing::warn!(batch_id = %id, error = %error, "Audit webhook queue write failed");
            StatusCode::SERVICE_UNAVAILABLE
        }
        Err(_) => {
            tracing::warn!(batch_id = %id, "Audit webhook queue write timed out");
            StatusCode::SERVICE_UNAVAILABLE
        }
    }
}

#[cfg(test)]
mod tests {
    use std::future::{Future, ready};
    use std::sync::Mutex;

    use axum::body::Body;
    use axum::http::{Method, Request};
    use thiserror::Error;
    use tower::ServiceExt;
    use uuid::Uuid;

    use super::*;
    use crate::ingest::batch::Batch;
    use crate::ingest::delivery::Receipt;
    use crate::ingest::spool::{DEFAULT_MAX_FILES, Spool, TEST_SPOOL_LIMIT_BYTES};

    type ReceivedBatches = Arc<Mutex<Vec<(Uuid, Vec<u8>)>>>;

    struct PublisherStub {
        batches: ReceivedBatches,
        fail: bool,
    }

    #[derive(Debug, Error)]
    enum PublishFailure {
        #[error("broker unavailable")]
        Unavailable,
        #[error("batch storage lock poisoned")]
        Poisoned,
    }

    impl Publisher for PublisherStub {
        type Error = PublishFailure;

        fn publish(
            &self,
            batch: Batch,
        ) -> impl Future<Output = Result<Receipt, Self::Error>> + Send {
            let batch_id = batch.id;
            let result = self
                .batches
                .lock()
                .map_err(|_| PublishFailure::Poisoned)
                .and_then(|mut batches| {
                    batches.push((batch_id, batch.payload));
                    if self.fail {
                        return Err(PublishFailure::Unavailable);
                    }
                    Ok(Receipt {
                        batch_id,
                        duplicate: false,
                    })
                });
            ready(result)
        }
    }

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct AuditEvent {
        #[serde(rename = "auditID")]
        audit_id: String,
        level: &'static str,
        stage: &'static str,
        user_agent: String,
    }

    #[derive(Serialize)]
    #[serde(rename_all = "camelCase")]
    struct AuditFixture {
        api_version: AuditVersion,
        kind: AuditKind,
        items: Vec<AuditEvent>,
    }

    fn audit_event_list(seed: u64) -> AuditFixture {
        let mut rng = fastrand::Rng::with_seed(seed);
        AuditFixture {
            api_version: AuditVersion::V1,
            kind: AuditKind::EventList,
            items: (0..2)
                .map(|_| AuditEvent {
                    audit_id: Uuid::from_u128(rng.u128(..)).to_string(),
                    level: "Metadata",
                    stage: "RequestReceived",
                    user_agent: format!("fixture/{:x}", rng.u32(..)),
                })
                .collect(),
        }
    }

    async fn post_body(
        app: Router,
        body: Vec<u8>,
    ) -> Result<StatusCode, Box<dyn std::error::Error>> {
        let request = Request::builder()
            .method(Method::POST)
            .uri(AUDIT_PATH)
            .body(Body::from(body))?;
        Ok(app.oneshot(request).await?.status())
    }

    #[tokio::test]
    async fn test_preserves_payload_and_batch_id_across_requests_and_restart()
    -> Result<(), Box<dyn std::error::Error>> {
        let batches = ReceivedBatches::default();
        let directory = tempfile::tempdir()?;
        let unavailable = Arc::new(DeliveryQueue::new(
            PublisherStub {
                batches: batches.clone(),
                fail: true,
            },
            Spool::open(
                directory.path().into(),
                "spool".into(),
                TEST_SPOOL_LIMIT_BYTES,
                DEFAULT_MAX_FILES,
                "test".into(),
            )
            .await?,
        ));
        let body = serde_json::to_vec(&audit_event_list(1))?;

        assert_eq!(
            post_body(router(Arc::clone(&unavailable)), body.clone()).await?,
            StatusCode::NO_CONTENT
        );
        assert!(!unavailable.replay().await);
        drop(unavailable);

        let restarted = Arc::new(DeliveryQueue::new(
            PublisherStub {
                batches: batches.clone(),
                fail: false,
            },
            Spool::open(
                directory.path().into(),
                "spool".into(),
                TEST_SPOOL_LIMIT_BYTES,
                DEFAULT_MAX_FILES,
                "test".into(),
            )
            .await?,
        ));
        assert_eq!(
            post_body(router(Arc::clone(&restarted)), body.clone()).await?,
            StatusCode::NO_CONTENT
        );
        assert!(restarted.replay().await);

        let batches = batches.lock().map_err(|_| PublishFailure::Poisoned)?;
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].1, body);
        assert_eq!(batches[0], batches[1]);
        Ok(())
    }

    #[tokio::test]
    async fn test_rejects_invalid_and_oversized_requests_before_delivery()
    -> Result<(), Box<dyn std::error::Error>> {
        let batches = ReceivedBatches::default();
        let directory = tempfile::tempdir()?;
        let queue = Arc::new(DeliveryQueue::new(
            PublisherStub {
                batches: batches.clone(),
                fail: false,
            },
            Spool::open(
                directory.path().into(),
                "spool".into(),
                TEST_SPOOL_LIMIT_BYTES,
                DEFAULT_MAX_FILES,
                "test".into(),
            )
            .await?,
        ));
        let app = router(Arc::clone(&queue));

        assert_eq!(
            post_body(app.clone(), b"{".to_vec()).await?,
            StatusCode::BAD_REQUEST
        );
        let mut other_kind = serde_json::to_value(audit_event_list(2))?;
        other_kind["kind"] = serde_json::Value::String("Event".into());
        let other_kind = serde_json::to_vec(&other_kind)?;
        assert_eq!(
            post_body(app.clone(), other_kind).await?,
            StatusCode::BAD_REQUEST
        );
        for items in [serde_json::json!([]), serde_json::json!([{}, null])] {
            let mut body = serde_json::to_value(audit_event_list(2))?;
            body["items"] = items;
            assert_eq!(
                post_body(app.clone(), serde_json::to_vec(&body)?).await?,
                StatusCode::BAD_REQUEST
            );
        }
        assert_eq!(
            post_body(app, vec![b' '; MAX_PAYLOAD_BYTES + 1]).await?,
            StatusCode::PAYLOAD_TOO_LARGE,
        );
        assert!(queue.replay().await);
        assert!(
            batches
                .lock()
                .map_err(|_| PublishFailure::Poisoned)?
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_returns_unavailable_when_a_queued_uuid_has_different_content()
    -> Result<(), Box<dyn std::error::Error>> {
        let batches = ReceivedBatches::default();
        let directory = tempfile::tempdir()?;
        let queue = Arc::new(DeliveryQueue::new(
            PublisherStub {
                batches: batches.clone(),
                fail: false,
            },
            Spool::open(
                directory.path().into(),
                "spool".into(),
                TEST_SPOOL_LIMIT_BYTES,
                DEFAULT_MAX_FILES,
                "test".into(),
            )
            .await?,
        ));
        let body = serde_json::to_vec(&audit_event_list(3))?;
        let id = Uuid::new_v5(&WEBHOOK_BATCH_NAMESPACE, &body);
        queue
            .write(AuditBatch::new(id, b"conflicting payload".to_vec())?, None)
            .await?;

        assert_eq!(
            post_body(router(queue), body).await?,
            StatusCode::SERVICE_UNAVAILABLE
        );
        assert!(
            batches
                .lock()
                .map_err(|_| PublishFailure::Poisoned)?
                .is_empty()
        );
        Ok(())
    }
}
