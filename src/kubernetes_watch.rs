use std::fmt::Debug;

use axum::http::Request;
use futures::{Stream, StreamExt};
use kube::client::Body;
use kube::runtime::{WatchStreamExt, watcher};
use kube::{Api, Client, Resource};
use serde::de::DeserializeOwned;
use tower::service_fn;

use crate::readiness::SourceReadiness;

pub(crate) fn watch<K: Resource + Clone + Debug + DeserializeOwned + Send + 'static>(
    client: Client,
    api: impl FnOnce(Client) -> Api<K>,
    config: watcher::Config,
    ready: &SourceReadiness,
) -> impl Stream<Item = watcher::Result<watcher::Event<K>>> + Send {
    let client = monitored_client(client, ready.clone());
    let ready = ready.clone();
    watcher(api(client), config)
        .inspect(move |event| match event {
            Ok(watcher::Event::Init) | Err(_) => ready.set(false),
            // A recoverable error can be followed by an event on the same HTTP stream.
            Ok(watcher::Event::Apply(_) | watcher::Event::Delete(_)) => ready.set(true),
            Ok(watcher::Event::InitApply(_) | watcher::Event::InitDone) => {}
        })
        .default_backoff()
}

fn monitored_client(client: Client, ready: SourceReadiness) -> Client {
    let namespace = client.default_namespace().to_owned();
    let service = service_fn(move |request: Request<Body>| {
        let client = client.clone();
        let ready = ready.clone();
        async move {
            let is_watch = request
                .uri()
                .query()
                .is_some_and(|query| query.split('&').any(|parameter| parameter == "watch=true"));
            if is_watch {
                ready.set(false);
            }
            let response = client.send(request).await?;
            // kube emits InitDone before opening the watch. A successful watch
            // response also confirms recovery when there are no object updates.
            if is_watch && response.status().is_success() {
                ready.set(true);
            }
            Ok::<_, kube::Error>(response)
        }
    });
    Client::new(service, namespace)
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use axum::http::{Response, StatusCode};
    use k8s_openapi::api::core::v1::Pod;
    use kube::api::{ListMeta, ListParams, ObjectList, TypeMeta, WatchParams};
    use kube::core::Status;

    use super::*;
    use crate::readiness::{all_ready, channel};

    #[tokio::test]
    async fn test_ready_requires_watch_access_and_recovers_without_object_events()
    -> Result<(), Box<dyn std::error::Error>> {
        let list = ObjectList::<Pod> {
            types: TypeMeta::list::<Pod>(),
            metadata: ListMeta {
                resource_version: Some("42".to_owned()),
                ..ListMeta::default()
            },
            items: Vec::new(),
        };
        let list_body = serde_json::to_vec(&list)?;
        let forbidden = serde_json::to_vec(
            &Status::failure("watch is forbidden", "Forbidden")
                .with_code(StatusCode::FORBIDDEN.as_u16()),
        )?;
        let allowed = Arc::new(AtomicBool::new(false));
        let watch_allowed = Arc::clone(&allowed);
        let service = service_fn(move |request: Request<Body>| {
            let query = request.uri().query().unwrap_or_default();
            let (status, body) = if query.contains("watch=true") {
                if watch_allowed.load(Ordering::Relaxed) {
                    (StatusCode::OK, Body::empty())
                } else {
                    (StatusCode::FORBIDDEN, Body::from(forbidden.clone()))
                }
            } else {
                (StatusCode::OK, Body::from(list_body.clone()))
            };
            let mut response = Response::new(body);
            *response.status_mut() = status;
            std::future::ready(Ok::<_, Infallible>(response))
        });
        let (sources, readiness) = channel(2);
        let client = monitored_client(Client::new(service, "apps"), sources[0].clone());
        let api = Api::<Pod>::all(client);

        sources[1].set(true);
        let listed = api.list(&ListParams::default()).await?;
        let version = listed
            .metadata
            .resource_version
            .ok_or("missing resource version")?;
        let params = WatchParams::default();
        assert!(!all_ready(&readiness.borrow()));
        assert!(matches!(
            api.watch(&params, &version).await,
            Err(kube::Error::Api(status)) if status.code == StatusCode::FORBIDDEN.as_u16()
        ));
        assert!(!all_ready(&readiness.borrow()));

        allowed.store(true, Ordering::Relaxed);
        drop(api.watch(&params, &version).await?);
        assert!(all_ready(&readiness.borrow()));

        allowed.store(false, Ordering::Relaxed);
        assert!(api.watch(&params, &version).await.is_err());
        assert!(!all_ready(&readiness.borrow()));
        Ok(())
    }
}
