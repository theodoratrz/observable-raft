use crate::node::Node;
use hyper::{Body, Request, Response, Server};
use prometheus::{Encoder, TextEncoder};
use std::convert::Infallible;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use tokio_util::sync::CancellationToken;

/// Serves this node's Prometheus registry at `/metrics` on `addr`.
pub async fn start_metrics_server(
    node: Arc<Mutex<Node>>,
    addr: SocketAddr,
    shutdown: CancellationToken,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let make_svc = hyper::service::make_service_fn(move |_conn| {
        let node = node.clone();
        async move {
            Ok::<_, Infallible>(hyper::service::service_fn(move |_req: Request<Body>| {
                let node = node.clone();
                async move {
                    let encoder = TextEncoder::new();
                    let metric_families = {
                        let node = node.lock().unwrap();
                        node.refresh_gauges();
                        node.metrics().map(|m| m.gather()).unwrap_or_default()
                    };

                    let mut buffer = Vec::new();
                    if let Err(e) = encoder.encode(&metric_families, &mut buffer) {
                        tracing::error!(error = %e, "Failed to encode metrics");
                    }

                    let response = Response::builder()
                        .header("Content-Type", encoder.format_type())
                        .body(Body::from(buffer))
                        .unwrap();
                    Ok::<_, Infallible>(response)
                }
            }))
        }
    });

    let server = Server::try_bind(&addr)?
        .serve(make_svc)
        .with_graceful_shutdown(async move { shutdown.cancelled().await });

    tracing::info!(%addr, "Metrics server listening");

    server.await?;
    Ok(())
}
